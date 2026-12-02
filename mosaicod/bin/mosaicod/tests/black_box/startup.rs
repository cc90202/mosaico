//! How the daemon starts and stops.

use std::fs;
use std::net::{SocketAddr, TcpListener};

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

use crate::daemon::{self, Daemon};
use crate::env::TestEnv;

/// A line of the startup banner that every successful start prints, unless the output
/// format is JSON.
const BANNER: &str = "Press Ctrl+C to stop.";

/// The length of the timestamp of a JSON log record: a UTC date with microseconds.
const TIMESTAMP_LEN: usize = "2026-12-02T10:00:00.000000Z".len();

/// Reads every row of the table of the applied migrations, as text.
const MIGRATIONS: &str = "SELECT row_to_json(m)::text FROM _sqlx_migrations m ORDER BY version";

/// Tells whether the process `$1` is registered as a running instance of the daemon.
const IS_REGISTERED: &str = "SELECT EXISTS (SELECT FROM instance_registry_t WHERE pid = $1)";

/// A port that is already in use makes the daemon exit with an error that names the address,
/// instead of reporting success, and the startup banner is never printed. The port is taken
/// from `--port`, or from `MOSAICOD_PORT` when the option is not passed.
#[sqlx::test(migrations = false)]
async fn server_exits_with_an_error_when_the_port_is_in_use(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    /// Where the daemon takes its port from.
    #[derive(Debug, Clone, Copy)]
    enum PortSource {
        Option,
        Environment,
    }

    let env = TestEnv::new(database);
    for source in [PortSource::Option, PortSource::Environment] {
        let busy = TcpListener::bind("127.0.0.1:0").expect("failed to occupy a port");
        let busy_addr = busy.local_addr().unwrap();
        let busy_port = busy_addr.port().to_string();

        let mut daemon = match source {
            PortSource::Option => Daemon::start(&env, busy_addr.port()),
            PortSource::Environment => {
                Daemon::start_with(&env, None, &[("MOSAICOD_PORT", &busy_port)])
            }
        };
        let status = daemon.wait().await;
        let log = daemon.log();

        assert!(
            !status.success(),
            "{source:?}: mosaicod should fail on a port in use, it exited with {status}:\n{log}"
        );
        assert!(
            log.contains(&format!("cannot listen on {busy_addr}")),
            "{source:?}: the error should name the address:\n{log}"
        );
        assert!(
            !log.contains(BANNER),
            "{source:?}: the startup banner should not be printed when the start fails:\n{log}"
        );
    }
}

/// An error found after the port was bound, here a TLS certificate that can't be read, makes
/// the daemon exit with that error instead of reporting success, and the startup banner is
/// never printed.
#[sqlx::test(migrations = false)]
async fn server_exits_with_an_error_when_the_tls_certificate_is_missing(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    let mut daemon = Daemon::start_with(
        &env,
        Some(0),
        &[
            ("MOSAICOD_TLS_ENABLED", "true"),
            ("MOSAICOD_TLS_CERT_FILE", "/nonexistent/cert.pem"),
            ("MOSAICOD_TLS_PRIVATE_KEY_FILE", "/nonexistent/key.pem"),
        ],
    );
    let status = daemon.wait().await;
    let log = daemon.log();

    assert_eq!(
        status.code(),
        Some(1),
        "mosaicod should fail on a missing certificate, it exited with {status}:\n{log}"
    );
    assert!(
        log.contains("Unable to read certificate"),
        "the error should say that the certificate can't be read:\n{log}"
    );
    assert!(
        !log.contains(BANNER),
        "the startup banner should not be printed when the start fails:\n{log}"
    );
}

/// With `--port 0` the daemon listens on a port chosen by the operating system, reports it
/// in the log and in the startup banner, answers on it, and stops cleanly on `SIGTERM`.
#[sqlx::test(migrations = false)]
async fn server_reports_the_port_chosen_by_the_os(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    let mut daemon = Daemon::start(&env, 0);

    let (addr, log) = listen_then_stop(&mut daemon).await;
    assert!(
        log.contains(BANNER),
        "the startup banner should be printed:\n{log}"
    );
    assert!(
        log.lines()
            .any(|line| line.contains("Local") && line.ends_with(&addr.to_string())),
        "the startup banner should show the bound address {addr}:\n{log}"
    );
    assert!(
        !log.contains("127.0.0.1:0"),
        "the requested port 0 should not be shown as the address:\n{log}"
    );
}

/// With `--port 0`, the JSON output format and the default log level, where neither the
/// startup banner nor the `listening on` log line is printed, the bound address is still
/// reported, in one JSON record on the standard output that has the keys of a log record.
#[sqlx::test(migrations = false)]
async fn server_reports_the_bound_address_in_json_at_the_default_log_level(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    let mut daemon = Daemon::start_with(
        &env,
        Some(0),
        &[
            ("MOSAICOD_LOG_FORMAT", "json"),
            // The filter of the default log level, `warning`.
            ("RUST_LOG", "mosaico=warn"),
        ],
    );

    let (addr, log) = listen_then_stop(&mut daemon).await;
    let stdout = daemon.stdout();
    let records: Vec<&str> = stdout
        .lines()
        .filter(|line| daemon::listening_fields(line).is_some())
        .collect();
    let [record] = records[..] else {
        panic!("the standard output should hold one JSON record with the address:\n{log}")
    };
    let fields = daemon::listening_fields(record);
    assert_eq!(
        fields.and_then(|fields| daemon::json_str(fields, "address")),
        Some(addr.to_string().as_str()),
        "the record should hold the bound address:\n{log}"
    );
    assert_eq!(daemon::json_str(record, "level"), Some("INFO"), "{log}");
    assert_eq!(
        daemon::json_str(record, "target"),
        Some("mosaicod_commands::print"),
        "{log}"
    );
    let timestamp = daemon::json_str(record, "timestamp").unwrap_or_default();
    assert!(
        timestamp.len() == TIMESTAMP_LEN && timestamp.ends_with('Z'),
        "the record should hold a timestamp like the log records do, got {timestamp:?}:\n{log}"
    );
    assert!(
        !log.contains(BANNER) && !log.contains("grpc server listening on"),
        "only the JSON record should report the address:\n{log}"
    );
}

/// With the plain output format and the default log level, where the `listening on` log line
/// is not printed, the startup banner still reports the bound address: a client connects
/// to the daemon without waiting for the timeout.
#[sqlx::test(migrations = false)]
async fn server_reports_the_bound_address_in_the_banner_at_the_default_log_level(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    // The filter of the default log level, `warning`.
    let mut daemon = Daemon::start_with(&env, Some(0), &[("RUST_LOG", "mosaico=warn")]);

    daemon.connect().await;

    let log = daemon.log();
    assert!(
        !log.contains("grpc server listening on"),
        "only the startup banner should report the address:\n{log}"
    );
}

/// A daemon started again on the same environment, after the first one stopped, answers on
/// the database the first one migrated, where it registers itself as a running instance,
/// and leaves its migrations as they are.
#[sqlx::test(migrations = false)]
async fn server_restarts_on_the_same_environment(pool: PgPoolOptions, database: PgConnectOptions) {
    let env = TestEnv::new(database);
    let pool = env.connect(pool).await;

    let mut first = Daemon::start(&env, 0);
    listen_then_stop(&mut first).await;
    drop(first);
    let migrations: Vec<String> = sqlx::query_scalar(MIGRATIONS)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(!migrations.is_empty(), "the first daemon should migrate");

    let mut second = Daemon::start(&env, 0);
    second.connect().await;

    let after_restart: Vec<String> = sqlx::query_scalar(MIGRATIONS)
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(after_restart, migrations);
    let registered: bool = sqlx::query_scalar(IS_REGISTERED)
        .bind(i32::try_from(second.pid()).expect("a process identifier fits in an `i32`"))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(
        registered,
        "the second daemon should use the database of the first one"
    );

    pool.close().await;
}

/// A `.env` file above the daemon's working directory, where a developer may keep one, is
/// not loaded: its settings don't reach the daemon.
#[sqlx::test(migrations = false)]
async fn server_ignores_an_env_file_above_its_working_directory(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    let working_dir = env.working_dir();
    let parent = working_dir
        .parent()
        .expect("the working directory has a parent");
    // A limit of concurrent writes that makes the daemon fail at startup.
    fs::write(
        parent.join(".env"),
        format!("MOSAICOD_MAX_CONCURRENT_WRITES={max}\n", max = usize::MAX),
    )
    .expect("failed to write the `.env` file");

    let mut daemon = Daemon::start(&env, 0);

    daemon.connect().await;
}

/// A panic of the gRPC server task makes the daemon exit with an error, instead of leaving
/// it running without a server. Whether the panic is reported as an error or aborts the
/// process depends on the build: when the daemon exits by itself, it does so with the error
/// of the failed task.
#[sqlx::test(migrations = false)]
async fn server_exits_with_an_error_when_the_grpc_task_panics(
    _pool: PgPoolOptions,
    database: PgConnectOptions,
) {
    let env = TestEnv::new(database);
    // The limit of concurrent writes sizes a semaphore that panics above its maximum number
    // of permits: it is the one setting that makes the gRPC server task panic at startup.
    let max_concurrent_writes = usize::MAX.to_string();
    let mut daemon = Daemon::start_with(
        &env,
        Some(0),
        &[("MOSAICOD_MAX_CONCURRENT_WRITES", &max_concurrent_writes)],
    );
    let status = daemon.wait().await;
    let log = daemon.log();

    assert!(
        !status.success(),
        "mosaicod should fail when the gRPC server task panics, it exited with {status}:\n{log}"
    );
    assert!(
        log.contains("MAX_PERMITS permits"),
        "the failure should be the panic of the semaphore of concurrent writes:\n{log}"
    );
    // A daemon that aborts on panic is ended by a signal and has no exit code.
    if let Some(code) = status.code() {
        assert_eq!(code, 1, "mosaicod should exit with an error:\n{log}");
        assert!(
            log.contains("grpc server task failed"),
            "the error of the failed task should be reported:\n{log}"
        );
    }
    assert!(
        !log.contains(BANNER),
        "the startup banner should not be printed when the start fails:\n{log}"
    );
}

/// Checks that `daemon` answers the `info` action on the address it reports, with a port
/// other than `0`, then stops it with `SIGTERM` and checks that it exits cleanly.
///
/// Returns the reported address and the daemon's output.
async fn listen_then_stop(daemon: &mut Daemon<'_>) -> (SocketAddr, String) {
    let addr = daemon.listening_addr().await;
    assert_ne!(addr.port(), 0, "the reported port should be the bound one");
    daemon.connect_to(addr).await;

    daemon.terminate();
    let status = daemon.wait().await;
    let log = daemon.log();

    assert!(
        status.success(),
        "mosaicod should stop cleanly on SIGTERM, it exited with {status}:\n{log}"
    );

    (addr, log)
}
