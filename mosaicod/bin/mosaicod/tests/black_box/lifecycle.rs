//! The daemon stops gracefully on `SIGTERM` and keeps the uploaded data across a restart.

use ::tests::batches;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::daemon::{self, Daemon};
use crate::env::TestEnv;
use crate::transfer;

/// The sequence the scenario works on.
const SEQUENCE: &str = "lifecycle";

/// The topic the data is uploaded to.
const TOPIC: &str = "lifecycle/samples";

/// How many rows each uploaded batch has.
const BATCH_ROWS: [usize; 2] = [300, 700];

/// Reads every row of the table of the applied migrations, as text.
const MIGRATIONS: &str = "SELECT row_to_json(m)::text FROM _sqlx_migrations m ORDER BY version";

/// A daemon that received an upload, and that the client is still connected to, stops on
/// `SIGTERM` by itself: it exits with the code `0` before the timeout expires, without a
/// forced kill (see [`Daemon::stop`]). Another daemon, started on the same database and
/// store, returns the uploaded data with the schema and the rows that were sent, metadata
/// included: the data lives in the database and in the store, not in the process that
/// received it. The second daemon registers itself as a running instance in the database
/// the first one migrated, leaves its migrations as they are, and stops on `SIGTERM` like
/// the first one, so no daemon of the scenario is ended by a forced kill.
#[sqlx::test(migrations = false)]
async fn uploaded_data_is_read_back_after_a_graceful_stop_and_a_restart(
    pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    let pool = env.connect(pool).await;
    let sent = transfer::batches_to_upload(&BATCH_ROWS);

    let mut first = Daemon::start(&env, 0);
    let mut client = first.connect().await;
    // The requests have no timeout of their own: an answer that never ends must not block
    // the test.
    tokio::time::timeout(
        daemon::TIMEOUT,
        transfer::upload(&mut client, SEQUENCE, TOPIC, &sent),
    )
    .await
    .unwrap_or_else(|_| panic!("the upload did not end in time:\n{log}", log = first.log()));
    // The client stays connected until the daemon has stopped.
    first.stop().await;
    drop(client);
    drop(first);
    let migrations: Vec<String> = sqlx::query_scalar(MIGRATIONS)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(!migrations.is_empty(), "the first daemon should migrate");

    let mut second = Daemon::start(&env, 0);
    let mut client = second.connect().await;
    let (schema, received) =
        tokio::time::timeout(daemon::TIMEOUT, transfer::read_back(&mut client, TOPIC))
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the read back did not end in time:\n{log}",
                    log = second.log()
                )
            });

    assert_eq!(schema, *sent[0].schema(), "the schema of the topic");
    if let Err(mismatch) = batches::compare(&sent, &received) {
        panic!("the rows read after the restart differ from the uploaded ones: {mismatch:?}");
    }
    let after_restart: Vec<String> = sqlx::query_scalar(MIGRATIONS)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(after_restart, migrations);
    assert!(
        second.is_registered(&pool).await,
        "the second daemon should use the database of the first one"
    );
    second.stop().await;

    pool.close().await;
}
