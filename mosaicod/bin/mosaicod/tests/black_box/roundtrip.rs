//! Data uploaded over Flight is read back unchanged over Flight.

use ::tests::{actions, batches};
use arrow::array::RecordBatch;
use mosaicod_core::types;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::daemon::{self, Daemon};
use crate::env::TestEnv;
use crate::transfer;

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

    let sent = transfer::batches_to_upload(&BATCH_ROWS);

    // The requests have no timeout of their own: an answer that never ends must not block
    // the test.
    let (schema, received) = tokio::time::timeout(daemon::TIMEOUT, async {
        let session = transfer::upload(&mut client, SEQUENCE, TOPIC, &sent).await;
        // The daemon refuses a second finalization only if it stored the first one.
        let again = actions::session_finalize(&mut client, &session)
            .await
            .unwrap_err();
        assert_eq!(again.code(), tonic::Code::FailedPrecondition, "{again}");

        transfer::read_back(&mut client, TOPIC).await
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
            transfer::batches_to_upload(&[1]),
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
