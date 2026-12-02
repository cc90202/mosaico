//! How the daemon starts and stops.

use std::net::{SocketAddr, TcpListener, TcpStream};

use crate::daemon::{self, Daemon};

/// A line of the startup banner that every successful start prints, unless the output
/// format is JSON.
const BANNER: &str = "Press Ctrl+C to stop.";

/// The length of the timestamp of a JSON log record: a UTC date with microseconds.
const TIMESTAMP_LEN: usize = "2026-12-02T10:00:00.000000Z".len();

/// A port that is already in use makes the daemon exit with an error that names the address,
/// instead of reporting success, and the startup banner is never printed. The port is taken
/// from `--port`, or from `MOSAICOD_PORT` when the option is not passed.
#[test]
fn server_exits_with_an_error_when_the_port_is_in_use() {
    /// Where the daemon takes its port from.
    #[derive(Debug, Clone, Copy)]
    enum PortSource {
        Option,
        Environment,
    }

    for source in [PortSource::Option, PortSource::Environment] {
        let busy = TcpListener::bind("127.0.0.1:0").expect("failed to occupy a port");
        let busy_addr = busy.local_addr().unwrap();
        let busy_port = busy_addr.port().to_string();

        let mut daemon = match source {
            PortSource::Option => Daemon::start("busy-port-option", busy_addr.port()),
            PortSource::Environment => Daemon::start_with(
                "busy-port-environment",
                None,
                &[("MOSAICOD_PORT", &busy_port)],
            ),
        };
        let status = daemon.wait();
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
#[test]
fn server_exits_with_an_error_when_the_tls_certificate_is_missing() {
    let mut daemon = Daemon::start_with(
        "missing-certificate",
        Some(0),
        &[
            ("MOSAICOD_TLS_ENABLED", "true"),
            ("MOSAICOD_TLS_CERT_FILE", "/nonexistent/cert.pem"),
            ("MOSAICOD_TLS_PRIVATE_KEY_FILE", "/nonexistent/key.pem"),
        ],
    );
    let status = daemon.wait();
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
/// in the log and in the startup banner, and stops cleanly on `SIGTERM`.
#[test]
fn server_reports_the_port_chosen_by_the_os() {
    let mut daemon = Daemon::start("port-zero", 0);

    let (addr, log) = listen_then_stop(&mut daemon);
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
#[test]
fn server_reports_the_bound_address_in_json_at_the_default_log_level() {
    let mut daemon = Daemon::start_with(
        "json-port-zero",
        Some(0),
        &[
            ("MOSAICOD_LOG_FORMAT", "json"),
            // The filter of the default log level, `warning`.
            ("RUST_LOG", "mosaico=warn"),
        ],
    );

    let (addr, log) = listen_then_stop(&mut daemon);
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

/// A panic of the gRPC server task makes the daemon exit with an error, instead of leaving
/// it running without a server. Whether the panic is reported as an error or aborts the
/// process depends on the build: when the daemon exits by itself, it does so with the error
/// of the failed task.
#[test]
fn server_exits_with_an_error_when_the_grpc_task_panics() {
    // The limit of concurrent writes sizes a semaphore that panics above its maximum number
    // of permits: it is the one setting that makes the gRPC server task panic at startup.
    let max_concurrent_writes = usize::MAX.to_string();
    let mut daemon = Daemon::start_with(
        "grpc-task-panic",
        Some(0),
        &[("MOSAICOD_MAX_CONCURRENT_WRITES", &max_concurrent_writes)],
    );
    let status = daemon.wait();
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

/// Checks that `daemon` listens on the address it reports, with a port other than `0`, then
/// stops it with `SIGTERM` and checks that it exits cleanly.
///
/// Returns the reported address and the daemon's output.
fn listen_then_stop(daemon: &mut Daemon) -> (SocketAddr, String) {
    let addr = daemon.listening_addr();
    assert_ne!(addr.port(), 0, "the reported port should be the bound one");
    TcpStream::connect(addr).unwrap_or_else(|e| {
        panic!(
            "mosaicod should be listening on the reported address {addr}: {e}\n{log}",
            log = daemon.log()
        )
    });

    daemon.terminate();
    let status = daemon.wait();
    let log = daemon.log();

    assert!(
        status.success(),
        "mosaicod should stop cleanly on SIGTERM, it exited with {status}:\n{log}"
    );

    (addr, log)
}
