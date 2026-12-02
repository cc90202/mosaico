//! Data uploaded over Flight is read back unchanged over Flight.

use std::sync::Arc;

use ::tests::{actions, batches};
use arrow::array::RecordBatch;
use arrow::datatypes::{Field, Schema};
use mosaicod_core::types;
use mosaicod_ext::arrow::testing::dummy_batch;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::daemon::{self, Daemon};
use crate::env::TestEnv;

/// The sequence the scenarios work on.
const SEQUENCE: &str = "roundtrip";

/// The topic the data is uploaded to.
const TOPIC: &str = "roundtrip/samples";

/// A topic that is never created.
const MISSING_TOPIC: &str = "roundtrip/missing";

/// How many rows a batch the daemon returns can have at most.
const MAX_BATCH_ROWS: usize = 4_096;

/// How many rows each uploaded batch has. The sizes differ, and the first and the last batch
/// have more rows than [`MAX_BATCH_ROWS`], so the daemon can't return them as they were
/// uploaded.
const BATCH_ROWS: [usize; 3] = [5_000, 1, 12_000];

/// The timestamp of the first uploaded row.
const FIRST_TIMESTAMP: i64 = 10_000;

/// The distance between the timestamps of two consecutive rows.
const TIMESTAMP_STEP: i64 = 5;

/// `batch` with an entry added to the metadata of its schema and one to the metadata of each
/// of its fields, as a client can do. Each field gets a value of its own, so metadata that
/// moves from a field to another is a difference.
fn with_client_metadata(batch: RecordBatch) -> RecordBatch {
    let fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let mut metadata = field.metadata().clone();
            metadata.insert("unit".to_owned(), format!("unit of {}", field.name()));
            field.as_ref().clone().with_metadata(metadata)
        })
        .collect();
    let mut metadata = batch.schema().metadata().clone();
    metadata.insert("client_key".to_owned(), "client_value".to_owned());
    let schema = Schema::new_with_metadata(fields, metadata);

    batch
        .with_schema(Arc::new(schema))
        .expect("adding metadata should keep the columns")
}

/// Batches uploaded to a topic of a new sequence are read back, after the session is
/// finalized, with the schema and the rows that were sent, metadata included, in the same
/// order, however the daemon cuts the batches it returns. A finalized session can't be
/// finalized again. Every answer is read to the end, so an error that the daemon reports late
/// fails the test.
#[sqlx::test(migrations = false)]
async fn uploaded_batches_are_read_back_unchanged(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    let max_batch_rows = MAX_BATCH_ROWS.to_string();
    let mut daemon = Daemon::start_with(
        &env,
        Some(0),
        &[("MOSAICOD_MAX_BATCH_SIZE", &max_batch_rows)],
    );
    let mut client = daemon.connect().await;

    let mut first_row = 0;
    let sent = BATCH_ROWS.map(|rows| {
        let batch = dummy_batch(
            rows,
            FIRST_TIMESTAMP + first_row * TIMESTAMP_STEP,
            TIMESTAMP_STEP,
            first_row,
            1,
        );
        first_row += i64::try_from(rows).unwrap();
        with_client_metadata(batch)
    });

    // The requests have no timeout of their own: an answer that never ends must not block
    // the test.
    let (schema, received) = tokio::time::timeout(daemon::TIMEOUT, async {
        actions::sequence_create(&mut client, SEQUENCE, "")
            .await
            .unwrap();
        let (_, session) = actions::session_create(&mut client, SEQUENCE)
            .await
            .unwrap();
        let topic = actions::topic_create(&mut client, &session, TOPIC, "")
            .await
            .unwrap();
        let answers = actions::do_put_to_end(&mut client, &topic, TOPIC, sent.to_vec())
            .await
            .unwrap();
        assert!(
            answers.is_empty(),
            "an upload should have no answer: {answers:?}"
        );
        actions::session_finalize(&mut client, &session)
            .await
            .unwrap();
        // The daemon refuses a second finalization only if it stored the first one.
        let again = actions::session_finalize(&mut client, &session)
            .await
            .unwrap_err();
        assert_eq!(again.code(), tonic::Code::FailedPrecondition, "{again}");

        let schema = actions::get_schema(&mut client, TOPIC).await.unwrap();
        let info = actions::get_flight_info(&mut client, TOPIC, None)
            .await
            .unwrap();
        let [endpoint] = info.endpoint.as_slice() else {
            panic!("a topic should have one endpoint: {info:?}");
        };
        let ticket = endpoint.ticket.clone().expect("the endpoint has no ticket");
        let received = actions::do_get_with_ticket(&mut client, ticket)
            .await
            .unwrap();
        (schema, received)
    })
    .await
    .unwrap_or_else(|_| panic!("the round trip did not end in time:\n{}", daemon.log()));

    let sent_schema = sent[0].schema();
    assert_eq!(schema, *sent_schema, "the schema of the topic");
    if let Err(mismatch) = batches::compare(&sent, &received) {
        panic!("the rows read back differ from the uploaded ones: {mismatch:?}");
    }
    let received_rows: Vec<usize> = received.iter().map(RecordBatch::num_rows).collect();
    assert!(
        received_rows.iter().all(|&rows| rows <= MAX_BATCH_ROWS),
        "no batch should have more than {MAX_BATCH_ROWS} rows: {received_rows:?}"
    );
}

/// Reading a topic that doesn't exist, and uploading to one, fail with the `NotFound` status
/// code, which clients rely on, whether the daemon refuses the request or fails its answer.
#[sqlx::test(migrations = false)]
async fn missing_topic_is_reported_as_not_found(_pool: PgPoolOptions, database: PgConnectOptions) {
    let env = TestEnv::new(database);
    let mut daemon = Daemon::start(&env, 0);
    let mut client = daemon.connect().await;

    let (schema, info, read, upload) = tokio::time::timeout(daemon::TIMEOUT, async {
        actions::sequence_create(&mut client, SEQUENCE, "")
            .await
            .unwrap();

        let schema = actions::get_schema(&mut client, MISSING_TOPIC).await;
        let info = actions::get_flight_info(&mut client, MISSING_TOPIC, None).await;
        let read = actions::do_get(&mut client, MISSING_TOPIC).await;
        let upload = actions::do_put_to_end(
            &mut client,
            &types::Uuid::new(),
            MISSING_TOPIC,
            vec![dummy_batch(1, FIRST_TIMESTAMP, TIMESTAMP_STEP, 0, 1)],
        )
        .await;
        (
            schema.map(|_| ()),
            info.map(|_| ()),
            read.map(|_| ()),
            upload.map(|_| ()),
        )
    })
    .await
    .unwrap_or_else(|_| panic!("the daemon did not answer in time:\n{}", daemon.log()));

    for (request, result) in [
        ("get_schema", schema),
        ("get_flight_info", info),
        ("do_get", read),
        ("do_put", upload),
    ] {
        let Err(status) = result else {
            panic!("{request} should fail on a missing topic");
        };
        assert_eq!(status.code(), tonic::Code::NotFound, "{request}: {status}");
    }
}
