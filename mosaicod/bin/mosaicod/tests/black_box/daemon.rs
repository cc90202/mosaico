//! Helpers to run `mosaicod server` as a child process.

use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

/// How long a test waits for the daemon before failing.
const TIMEOUT: Duration = Duration::from_secs(60);

/// How often the daemon's state is polled.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// What comes before the address in the `grpc server listening on <addr>` log line.
const LOG_MARKER: &str = "listening on ";

/// The message of the JSON record that reports the address the daemon listens on.
const LISTENING_MESSAGE: &str = "listening";

/// A `mosaicod server` process whose standard output and standard error go to two log files.
///
/// The process is killed, and the log files removed, when this value is dropped.
pub struct Daemon {
    child: Child,
    stdout: Capture,
    stderr: Capture,
}

/// A log file that captures one output stream of the daemon.
struct Capture {
    path: PathBuf,
    /// Read handle on the file, opened when the file was created.
    file: fs::File,
}

impl Capture {
    /// Creates the log file of the stream `stream` of the daemon `name`, and returns it with
    /// the handle the daemon writes to.
    fn create(name: &str, stream: &str) -> (Self, fs::File) {
        let path = std::env::temp_dir().join(format!(
            "mosaicod-black-box-{pid}-{name}.{stream}.log",
            pid = std::process::id()
        ));
        // A leftover of an earlier run is removed, then the file is created exclusively: an
        // existing file or symbolic link at this path is never written through. Only the
        // owner can read it, since the daemon's output shows its settings.
        fs::remove_file(&path).ok();
        let out = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap_or_else(|e| {
                panic!(
                    "failed to create the daemon log {path}: {e}",
                    path = path.display()
                )
            });
        let file = fs::File::open(&path).expect("failed to open the daemon log for reading");

        (Self { path, file }, out)
    }

    /// What the daemon wrote to the stream so far.
    fn read(&self) -> String {
        let mut content = Vec::new();
        let mut file = &self.file;
        file.seek(SeekFrom::Start(0))
            .and_then(|_| file.read_to_end(&mut content))
            .unwrap_or_else(|e| {
                panic!(
                    "failed to read the daemon log {path}: {e}",
                    path = self.path.display()
                )
            });
        String::from_utf8_lossy(&content).into_owned()
    }
}

impl Daemon {
    /// Starts `mosaicod server` on `127.0.0.1:port`.
    ///
    /// The settings that change what the tests observe are set explicitly, so the
    /// developer's environment can't change them.
    ///
    /// # Panics
    ///
    /// Panics if the log files can't be created or the daemon can't be started.
    pub fn start(name: &str, port: u16) -> Self {
        Self::start_with(name, Some(port), &[])
    }

    /// Like [`Daemon::start`], with the variables of `env` added to the daemon's environment.
    /// They take precedence over the ones set by default. Without a `port`, the `--port`
    /// option is not passed to the daemon.
    ///
    /// # Panics
    ///
    /// Panics if the log files can't be created or the daemon can't be started.
    pub fn start_with(name: &str, port: Option<u16>, env: &[(&str, &str)]) -> Self {
        let (stdout, out) = Capture::create(name, "out");
        let (stderr, err) = Capture::create(name, "err");

        let mut command = Command::new(env!("CARGO_BIN_EXE_mosaicod"));
        command.args(["server", "--host", "127.0.0.1"]);
        if let Some(port) = port {
            command.args(["--port", &port.to_string()]);
        }
        let child = command
            // Set rather than removed: the daemon would otherwise take it from a `.env` file.
            .env("RUST_LOG", "mosaico=info")
            .env("MOSAICOD_LOG_FORMAT", "plain")
            .env("MOSAICOD_TLS_ENABLED", "false")
            .env("MOSAICOD_API_KEY_ENABLED", "false")
            .envs(env.iter().copied())
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .spawn()
            .expect("failed to start mosaicod");

        Self {
            child,
            stdout,
            stderr,
        }
    }

    /// The daemon's standard output so far: the logs and the startup banner.
    ///
    /// # Panics
    ///
    /// Panics if the log file can't be read.
    pub fn stdout(&self) -> String {
        self.stdout.read()
    }

    /// The daemon's output so far: its standard output, followed by its standard error.
    ///
    /// # Panics
    ///
    /// Panics if a log file can't be read.
    pub fn log(&self) -> String {
        self.stdout.read() + &self.stderr.read()
    }

    /// Waits until the daemon reports the address it listens on, on its standard output, and
    /// returns it.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the daemon exits or the timeout expires first.
    pub fn listening_addr(&mut self) -> SocketAddr {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(addr) = parse_listening_addr(&self.stdout()) {
                return addr;
            }
            if let Some(status) = self.child.try_wait().expect("failed to poll mosaicod") {
                panic!(
                    "mosaicod exited with {status} before listening:\n{log}",
                    log = self.log()
                );
            }
            assert!(
                Instant::now() < deadline,
                "mosaicod did not start listening in time:\n{log}",
                log = self.log()
            );
            thread::sleep(POLL_INTERVAL);
        }
    }

    /// Asks the daemon to stop with `SIGTERM`.
    pub fn terminate(&self) {
        let status = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .expect("failed to run kill");
        assert!(status.success(), "kill -TERM failed with {status}");
    }

    /// Waits for the daemon to exit and returns its exit status.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the timeout expires first.
    pub fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.child.try_wait().expect("failed to poll mosaicod") {
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "mosaicod did not exit in time:\n{log}",
                log = self.log()
            );
            thread::sleep(POLL_INTERVAL);
        }
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        // The process may already have exited: errors are irrelevant here.
        self.child.kill().ok();
        self.child.wait().ok();
        fs::remove_file(&self.stdout.path).ok();
        fs::remove_file(&self.stderr.path).ok();
    }
}

/// The value of the string field `key` of the JSON object `json`, wherever the field is in
/// the object.
pub fn json_str<'a>(json: &'a str, key: &str) -> Option<&'a str> {
    let (_, rest) = json.split_once(&format!(r#""{key}":""#))?;
    rest.split('"').next()
}

/// The `fields` object of `line`, if the line is a complete JSON record that reports the
/// address the daemon listens on.
pub fn listening_fields(line: &str) -> Option<&str> {
    if !(line.starts_with('{') && line.ends_with('}')) {
        return None;
    }
    let (_, rest) = line.split_once(r#""fields":{"#)?;
    let (fields, _) = rest.split_once('}')?;
    (json_str(fields, "message") == Some(LISTENING_MESSAGE)).then_some(fields)
}

/// Finds the address in the `grpc server listening on <addr>` log line, or in the JSON
/// record that reports it when the output format is JSON.
fn parse_listening_addr(log: &str) -> Option<SocketAddr> {
    log.lines().find_map(|line| {
        let addr = if let Some(fields) = listening_fields(line) {
            json_str(fields, "address")?
        } else {
            let (_, rest) = line.split_once(LOG_MARKER)?;
            rest.split_whitespace().next()?
        };
        addr.parse().ok()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_listening_addr_reads_the_log_line_and_the_json_record() {
        let logs = [
            "2026-12-02T06:10:08Z  INFO grpc server listening on 127.0.0.1:42527\n",
            concat!(
                r#"{"timestamp":"2026-12-02T06:10:08.000000Z","level":"INFO","#,
                r#""fields":{"message":"listening","address":"127.0.0.1:42527"},"#,
                r#""target":"mosaicod_commands::print"}"#,
                "\n"
            ),
            // The same record with its keys in another order.
            concat!(
                r#"{"target":"mosaicod_commands::print","#,
                r#""fields":{"address":"127.0.0.1:42527","message":"listening"},"#,
                r#""level":"INFO","timestamp":"2026-12-02T06:10:08.000000Z"}"#,
                "\n"
            ),
        ];

        for log in logs {
            assert_eq!(
                parse_listening_addr(log),
                Some("127.0.0.1:42527".parse().unwrap()),
                "the address should be read from: {log}"
            );
        }
    }

    #[test]
    fn parse_listening_addr_ignores_other_lines() {
        let logs = [
            "WARN TLS is currently disabled.\n",
            // A JSON log record with another message.
            concat!(
                r#"{"timestamp":"2026-12-02T06:10:08.000000Z","level":"WARN","#,
                r#""fields":{"message":"TLS is currently disabled."},"#,
                r#""target":"mosaicod_grpc::server"}"#,
                "\n"
            ),
        ];

        for log in logs {
            assert_eq!(parse_listening_addr(log), None, "no address is in: {log}");
        }
    }
}
