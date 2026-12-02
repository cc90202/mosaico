//! The upload of a topic and its read back over Flight: the steps that scenarios share.
//!
//! The requests have no timeout of their own: the scenarios bound them.

use std::sync::Arc;

use ::tests::actions;
use ::tests::common::Client;
use arrow::array::RecordBatch;
use arrow::datatypes::{Field, Schema};
use mosaicod_core::types;
use mosaicod_ext::arrow::testing::dummy_batch;

/// The timestamp of the first row of the batches to upload.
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

/// Batches to upload to a topic, one for each entry of `rows`, which gives its number of
/// rows. The rows of the batches follow one another, and every batch carries the metadata a
/// client can add to the schema and to its fields.
pub fn batches_to_upload(rows: &[usize]) -> Vec<RecordBatch> {
    let mut first_row = 0;
    rows.iter()
        .map(|&rows| {
            let batch = dummy_batch(
                rows,
                FIRST_TIMESTAMP + first_row * TIMESTAMP_STEP,
                TIMESTAMP_STEP,
                first_row,
                1,
            );
            first_row += i64::try_from(rows).expect("the number of rows fits in an `i64`");
            with_client_metadata(batch)
        })
        .collect()
}

/// Creates the sequence `sequence`, opens a session on it, creates the topic `topic`,
/// uploads `batches` to it and finalizes the session. The answer of the upload is read to
/// the end, so an error that the daemon reports late is not missed.
///
/// Returns the identifier of the finalized session.
///
/// # Panics
///
/// Panics if a request fails or the upload has an answer.
pub async fn upload(
    client: &mut Client,
    sequence: &str,
    topic: &str,
    batches: &[RecordBatch],
) -> types::Uuid {
    actions::sequence_create(client, sequence, "")
        .await
        .expect("failed to create the sequence");
    let (_, session) = actions::session_create(client, sequence)
        .await
        .expect("failed to create the session");
    let topic_id = actions::topic_create(client, &session, topic, "")
        .await
        .expect("failed to create the topic");
    let answers = actions::do_put_to_end(client, &topic_id, topic, batches.to_vec())
        .await
        .expect("failed to upload the batches");
    assert!(
        answers.is_empty(),
        "an upload should have no answer: {answers:?}"
    );
    actions::session_finalize(client, &session)
        .await
        .expect("failed to finalize the session");

    session
}

/// Reads the topic `topic` as a client does: its schema, then its rows through the ticket of
/// the endpoint that the daemon names for it. The answer is read to the end.
///
/// Returns the schema and the batches of the topic.
///
/// # Panics
///
/// Panics if a request fails, or the topic doesn't have exactly one endpoint with a ticket.
pub async fn read_back(client: &mut Client, topic: &str) -> (Schema, Vec<RecordBatch>) {
    let schema = actions::get_schema(client, topic)
        .await
        .expect("failed to read the schema of the topic");
    let info = actions::get_flight_info(client, topic, None)
        .await
        .expect("failed to read the endpoints of the topic");
    let [endpoint] = info.endpoint.as_slice() else {
        panic!("a topic should have one endpoint: {info:?}");
    };
    let ticket = endpoint.ticket.clone().expect("the endpoint has no ticket");
    let batches = actions::do_get_with_ticket(client, ticket)
        .await
        .expect("failed to read the rows of the topic");

    (schema, batches)
}
