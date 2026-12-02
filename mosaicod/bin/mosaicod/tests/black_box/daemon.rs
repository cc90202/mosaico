//! Helpers to run `mosaicod server` as a child process.

use std::ffi::OsString;
use std::fmt;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::marker::PhantomData;
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ::tests::actions;
use ::tests::common::{Client, ClientBuilder};
use tokio::task::{JoinError, JoinHandle};

use crate::env::{self, TestEnv};

/// How long a test waits for the daemon before failing.
pub const TIMEOUT: Duration = Duration::from_secs(60);

/// How often the daemon's output is read while waiting for it.
const POLL_INTERVAL: Duration = Duration::from_millis(50);

/// What comes before the address in the `grpc server listening on <addr>` log line.
const LOG_MARKER: &str = "listening on ";

/// The message of the JSON record that reports the address the daemon listens on.
const LISTENING_MESSAGE: &str = "listening";

/// The words of the row of the startup banner that shows the bound address, before the
/// address. The daemon listens on a loopback address, which the banner calls local.
const BANNER_ROW: [&str; 2] = ["=", "Local"];

/// The variable of the test process that holds the database password. The daemon inherits
/// it, and [`PASSWORD_FILE_VAR`], besides the variables its [`TestEnv`] passes on to reach
/// the database.
const PASSWORD_VAR: &str = "MOSAICOD_DB_PASSWORD";

/// The variable of the test process that holds the path of a file with the database
/// password, for a developer who doesn't set [`PASSWORD_VAR`].
const PASSWORD_FILE_VAR: &str = "MOSAICOD_DB_PASSWORD_FILE";

/// An empty configuration file, so the daemon doesn't look for the developer's one.
const EMPTY_CONFIG_FILE: &str = "/dev/null";

/// How many daemons this process started: the number gives every daemon its own log files.
static STARTED: AtomicUsize = AtomicUsize::new(0);

/// A `mosaicod server` process whose standard output and standard error go to two log files.
///
/// The process is killed, then the log files are removed, when this value is dropped.
pub struct Daemon<'env> {
    child: Child,
    stdout: Capture,
    stderr: Capture,
    /// The daemon uses the database and the store of its [`TestEnv`], which must outlive it.
    test_env: PhantomData<&'env TestEnv>,
}

/// Why a daemon that was asked to stop did not stop gracefully.
#[derive(Debug, PartialEq, Eq)]
enum StopError {
    /// The daemon had already exited before `SIGTERM` was sent: whatever its exit status,
    /// the signal did not stop it.
    AlreadyExited(ExitStatus),
    /// The command that sends `SIGTERM` did not end by the deadline, and was killed.
    NotSignaledInTime,
    /// The daemon was not seen to exit by the deadline: it was still running, or it exited
    /// later.
    NotExitedInTime,
    /// The daemon exited, but not with the exit code `0`.
    Exited(ExitStatus),
}

impl fmt::Display for StopError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyExited(status) => {
                write!(f, "it had already exited with {status} before the signal")
            }
            Self::NotSignaledInTime => {
                write!(f, "the signal could not be sent by the deadline")
            }
            Self::NotExitedInTime => write!(f, "it was not seen to exit by the deadline"),
            Self::Exited(status) => write!(f, "it exited with {status}, not with the code 0"),
        }
    }
}

impl std::error::Error for StopError {}

/// A log file that captures one output stream of the daemon. The file is removed when this
/// value is dropped, also when the daemon could not be started.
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

impl Drop for Capture {
    fn drop(&mut self) {
        // Nothing can be done about a file that can't be removed.
        fs::remove_file(&self.path).ok();
    }
}

impl<'env> Daemon<'env> {
    /// Starts `mosaicod server` on `127.0.0.1:port`, using the database and store of
    /// `test_env`.
    ///
    /// The daemon's environment is set explicitly (see [`daemon_environment`]) and the daemon
    /// runs in the working directory of `test_env`, so the developer's settings can't change
    /// what the tests observe.
    ///
    /// # Panics
    ///
    /// Panics if the log files can't be created or the daemon can't be started.
    pub fn start(test_env: &'env TestEnv, port: u16) -> Self {
        Self::start_with(test_env, Some(port), &[])
    }

    /// Like [`Daemon::start`], with the variables of `vars` added to the daemon's environment.
    /// They take precedence over the ones set by default. Without a `port`, the `--port`
    /// option is not passed to the daemon.
    ///
    /// # Panics
    ///
    /// Panics if `vars` holds a variable that selects the database or the store, which
    /// belong to `test_env`, if the log files can't be created or if the daemon can't be
    /// started.
    pub fn start_with(test_env: &'env TestEnv, port: Option<u16>, vars: &[(&str, &str)]) -> Self {
        let name = format!(
            "{test}-{number}",
            test = test_env.name(),
            number = STARTED.fetch_add(1, Ordering::Relaxed)
        );
        let mut command = Command::new(env!("CARGO_BIN_EXE_mosaicod"));
        command.args(["server", "--host", "127.0.0.1"]);
        if let Some(port) = port {
            command.args(["--port", &port.to_string()]);
        }
        command
            .env_clear()
            .envs(daemon_environment(std::env::vars_os(), test_env, vars))
            // The daemon loads a `.env` file from its working directory or from a parent of
            // it: this directory holds an empty one, so the developer's files are not loaded.
            .current_dir(test_env.working_dir());

        Self::spawn(&name, &mut command)
    }

    /// Runs `command` as the daemon `name`: without a standard input, and with its standard
    /// output and standard error captured in the log files of that name.
    ///
    /// # Panics
    ///
    /// Panics if the log files can't be created or the command can't be started.
    fn spawn(name: &str, command: &mut Command) -> Self {
        let (stdout, out) = Capture::create(name, "out");
        let (stderr, err) = Capture::create(name, "err");
        let child = command
            .stdin(Stdio::null())
            .stdout(out)
            .stderr(err)
            .spawn()
            .unwrap_or_else(|e| {
                panic!(
                    "failed to start {program}: {e}",
                    program = command.get_program().display()
                )
            });

        Self {
            child,
            stdout,
            stderr,
            test_env: PhantomData,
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

    /// The identifier of the daemon's process.
    fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Waits until the daemon reports the address it listens on, on its standard output, and
    /// returns it.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the daemon exits or the timeout expires first.
    pub async fn listening_addr(&mut self) -> SocketAddr {
        self.listening_addr_by(Instant::now() + TIMEOUT).await
    }

    /// Like [`Daemon::listening_addr`], waiting until `deadline` instead of for the timeout.
    async fn listening_addr_by(&mut self, deadline: Instant) -> SocketAddr {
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
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    /// Connects a Flight client to the daemon, once it listens, and checks that it answers the
    /// `info` action. One timeout covers the whole wait.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the daemon exits before listening, the connection
    /// fails, or the daemon doesn't answer `info` before the timeout expires.
    pub async fn connect(&mut self) -> Client {
        let deadline = Instant::now() + TIMEOUT;
        let addr = self.listening_addr_by(deadline).await;
        self.connect_by(addr, deadline).await
    }

    /// Like [`Daemon::connect`], for a daemon that already reported `addr` as the address it
    /// listens on.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the connection fails or the daemon doesn't answer
    /// `info` before the timeout expires.
    pub async fn connect_to(&self, addr: SocketAddr) -> Client {
        self.connect_by(addr, Instant::now() + TIMEOUT).await
    }

    /// Connects a Flight client to `addr`, or panics with the daemon's output if the daemon
    /// doesn't answer `info` there by `deadline`.
    async fn connect_by(&self, addr: SocketAddr, deadline: Instant) -> Client {
        match probe(addr, deadline).await {
            Ok(client) => client,
            Err(e) => panic!(
                "mosaicod did not answer `info` on {addr}: {e}\n{log}",
                log = self.log()
            ),
        }
    }

    /// Asks the daemon to stop with `SIGTERM`, sent by the `kill` command. The daemon must not
    /// have been seen to exit: its process identifier would no longer be its own.
    ///
    /// Returns whether the command ended by `deadline`: one that did not is killed, and
    /// waited for, so that it doesn't go on after this call.
    ///
    /// # Panics
    ///
    /// Panics if the command can't be started or fails.
    async fn terminate(&self, deadline: Instant) -> bool {
        let mut kill = Command::new("kill")
            .args(["-TERM", &self.pid().to_string()])
            .spawn()
            .expect("failed to run kill");
        let Some(status) = exit_by(&mut kill, deadline).await else {
            // The command may already have exited: errors are irrelevant here.
            kill.kill().ok();
            kill.wait().ok();
            return false;
        };
        assert!(status.success(), "kill -TERM failed with {status}");

        true
    }

    /// Waits for the daemon to exit and returns its exit status.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the timeout expires first.
    pub async fn wait(&mut self) -> ExitStatus {
        self.wait_by(Instant::now() + TIMEOUT).await
    }

    /// Like [`Daemon::wait`], waiting until `deadline` instead of for the timeout.
    async fn wait_by(&mut self, deadline: Instant) -> ExitStatus {
        match exit_by(&mut self.child, deadline).await {
            Some(status) => status,
            None => panic!("mosaicod did not exit in time:\n{log}", log = self.log()),
        }
    }

    /// Stops the daemon gracefully: asks it to stop with `SIGTERM` and waits until it exits
    /// with the exit code `0`.
    ///
    /// # Panics
    ///
    /// Panics, with the daemon's output, if the daemon had already exited, if it is not seen
    /// to exit before the timeout expires, so a daemon that only a forced kill would end
    /// fails the test, or if it exits in any other way than with the exit code `0`.
    pub async fn stop(&mut self) {
        self.stop_by(Instant::now() + TIMEOUT).await;
    }

    /// Like [`Daemon::stop`], waiting until `deadline` instead of for the timeout.
    async fn stop_by(&mut self, deadline: Instant) {
        if let Err(e) = self.try_stop_by(deadline).await {
            panic!(
                "mosaicod did not stop gracefully on SIGTERM: {e}\n{log}",
                log = self.log()
            );
        }
    }

    /// Like [`Daemon::stop_by`], returning the reason of a failure instead of panicking. A
    /// daemon that is still running at `deadline` is left running, and one that had already
    /// exited is sent no signal.
    async fn try_stop_by(&mut self, deadline: Instant) -> Result<(), StopError> {
        if let Some(status) = self.child.try_wait().expect("failed to poll mosaicod") {
            return Err(StopError::AlreadyExited(status));
        }
        if !self.terminate(deadline).await {
            return Err(StopError::NotSignaledInTime);
        }
        match exit_by(&mut self.child, deadline).await {
            None => Err(StopError::NotExitedInTime),
            Some(status) if status.code() == Some(0) => Ok(()),
            Some(status) => Err(StopError::Exited(status)),
        }
    }
}

impl Drop for Daemon<'_> {
    fn drop(&mut self) {
        // The process may already have exited: errors are irrelevant here.
        self.child.kill().ok();
        self.child.wait().ok();
    }
}

/// The daemon's whole environment: the settings that change what the tests observe, then
/// `vars`, which take precedence over them, and the database and store of `test_env`.
///
/// Of `parent`, the variables of the test process, the daemon inherits only the database
/// password, or the path of the file that holds it, made absolute because the daemon runs
/// in another directory: the developer's other settings, and their configuration file, are
/// left out.
///
/// # Panics
///
/// Panics if `vars` holds a variable that selects the database or the store: the daemon of
/// a test must not use, and migrate, a database that is not the one of the test.
fn daemon_environment(
    parent: impl IntoIterator<Item = (OsString, OsString)>,
    test_env: &TestEnv,
    vars: &[(&str, &str)],
) -> Vec<(OsString, OsString)> {
    let defaults = [
        ("RUST_LOG", "mosaico=info"),
        ("MOSAICOD_LOG_FORMAT", "plain"),
        ("MOSAICOD_TLS_ENABLED", "false"),
        ("MOSAICOD_API_KEY_ENABLED", "false"),
        ("MOSAICOD_CONFIG_FILE", EMPTY_CONFIG_FILE),
    ];
    for (name, _) in vars {
        assert!(
            !TestEnv::owns(name),
            "{name} can't be set: the database and the store of a daemon are the ones of its \
             test environment"
        );
    }

    parent
        .into_iter()
        .filter_map(|(name, value)| {
            if name == PASSWORD_VAR {
                Some((name, value))
            } else if name == PASSWORD_FILE_VAR {
                Some((name, env::absolute(value).into()))
            } else {
                None
            }
        })
        .chain(defaults.map(|(name, value)| (name.into(), value.into())))
        .chain(
            vars.iter()
                .map(|&(name, value)| (name.into(), value.into())),
        )
        .chain(
            test_env
                .daemon_vars()
                .iter()
                .map(|(name, value)| (name.into(), value.into())),
        )
        .collect()
}

/// Waits for `child` to exit and returns its exit status, or `None` if the process is not
/// seen to exit by `deadline`: an exit that is seen later doesn't count.
///
/// The process is looked at every [`POLL_INTERVAL`] and the wait ends at `deadline`, so the
/// deadline is on when the exit is seen: an exit in the last interval before it may be missed.
async fn exit_by(child: &mut Child, deadline: Instant) -> Option<ExitStatus> {
    loop {
        let status = child.try_wait().expect("failed to poll the process");
        // The time is read after the poll, so what the poll saw was true by the deadline.
        let left = deadline.checked_duration_since(Instant::now())?;
        if status.is_some() {
            return status;
        }
        tokio::time::sleep(POLL_INTERVAL.min(left)).await;
    }
}

/// Connects a Flight client to `addr` and checks that the daemon answers the `info` action
/// there. Fails with the reason if the connection fails, the answer is not the expected one,
/// or the exchange is not over by `deadline`.
async fn probe(addr: SocketAddr, deadline: Instant) -> Result<Client, String> {
    let timeout = || "the timeout expired".to_owned();

    // `ClientBuilder::build` panics when it can't connect. In a task of its own, the panic
    // comes back as an error.
    let connection = tokio::spawn(ClientBuilder::new(addr.ip(), addr.port()).build());
    let mut client = join_by(connection, deadline)
        .await
        .ok_or_else(timeout)?
        .map_err(|e| format!("the connection failed: {e}"))?;
    tokio::time::timeout_at(deadline.into(), actions::server_info(&mut client))
        .await
        .map_err(|_| timeout())?
        .map_err(|e| e.to_string())?;

    Ok(client)
}

/// Waits for `task` and returns its outcome, or `None` if it is not over by `deadline`: the
/// task is then stopped, and waited for, so that it doesn't go on after this call.
async fn join_by<T>(mut task: JoinHandle<T>, deadline: Instant) -> Option<Result<T, JoinError>> {
    if let Ok(joined) = tokio::time::timeout_at(deadline.into(), &mut task).await {
        return Some(joined);
    }
    task.abort();
    task.await.ok();

    None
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

/// Finds the address the daemon listens on in its standard output `log`: in the
/// `grpc server listening on <addr>` log line, in the row of the startup banner that shows
/// it, which is printed at every log level, or in the JSON record that reports it when the
/// output format is JSON. A last line that the daemon is still writing is not read.
fn parse_listening_addr(log: &str) -> Option<SocketAddr> {
    log.split_inclusive('\n').find_map(|line| {
        let line = line.strip_suffix('\n')?;
        let addr = if let Some(fields) = listening_fields(line) {
            json_str(fields, "address")?
        } else if let Some((_, rest)) = line.split_once(LOG_MARKER) {
            rest.split_whitespace().next()?
        } else {
            let mut words = line.split_whitespace();
            if !BANNER_ROW
                .into_iter()
                .all(|word| words.next() == Some(word))
            {
                return None;
            }
            words.next()?
        };
        addr.parse().ok()
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::ffi::OsStr;
    use std::net::TcpListener;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::path::Path;

    use sqlx::postgres::PgConnectOptions;
    use tokio::net::TcpSocket;
    use tokio::runtime::Handle;

    use super::*;

    /// A test environment that doesn't depend on the variables of the test process.
    fn test_env() -> TestEnv {
        TestEnv::on_server(
            "postgresql://db.example/shared",
            |_| None,
            PgConnectOptions::new().database("db"),
        )
    }

    #[test]
    fn capture_removes_its_log_file_when_dropped() {
        let name = format!(
            "capture-{random}",
            random = mosaicod_core::random::alphabetic(10)
        );
        let (capture, out) = Capture::create(&name, "out");
        let path = capture.path.clone();
        assert!(path.exists());

        drop(out);
        drop(capture);

        assert!(!path.exists());
    }

    #[test]
    fn daemon_environment_takes_only_the_password_from_the_parent() {
        let test_env = test_env();
        let parent = [
            ("HOME", "/home/developer"),
            ("MOSAICOD_DB_PASSWORD", "password"),
            ("MOSAICOD_CONFIG_FILE", "/missing/config.toml"),
            ("MOSAICOD_DB_URL", "postgresql://shared.example/shared"),
            ("MOSAICOD_MAX_CONCURRENT_WRITES", "1"),
        ]
        .map(|(name, value)| (name.into(), value.into()));

        let environment: HashMap<_, _> =
            daemon_environment(parent, &test_env, &[("RUST_LOG", "mosaico=warn")])
                .into_iter()
                .map(|(name, value)| (name.into_string().unwrap(), value.into_string().unwrap()))
                .collect();

        assert_eq!(environment["MOSAICOD_DB_PASSWORD"], "password");
        assert_eq!(environment["MOSAICOD_CONFIG_FILE"], EMPTY_CONFIG_FILE);
        assert_eq!(
            environment["MOSAICOD_DB_URL"], "postgresql://db.example/db",
            "the database should be the one of the test"
        );
        assert_eq!(
            environment["RUST_LOG"], "mosaico=warn",
            "the variables of the test should win over the default ones"
        );
        assert!(!environment.contains_key("HOME"), "{environment:?}");
        assert!(
            !environment.contains_key("MOSAICOD_MAX_CONCURRENT_WRITES"),
            "{environment:?}"
        );
    }

    /// The daemon runs in another directory than the test: the path of the password file is
    /// made absolute. The file is not read, so the password stays out of the database URL.
    #[test]
    fn daemon_environment_takes_the_password_file_from_the_parent() {
        let test_env = test_env();
        let current_dir = std::env::current_dir().unwrap();
        let cases = [
            (
                "secrets/db-password",
                current_dir.join("secrets/db-password"),
            ),
            (
                "/run/secrets/db-password",
                "/run/secrets/db-password".into(),
            ),
            ("", "".into()),
        ];

        for (path, expected) in cases {
            let parent = [(PASSWORD_FILE_VAR.into(), path.into())];

            let environment: HashMap<_, _> = daemon_environment(parent, &test_env, &[])
                .into_iter()
                .collect();

            assert_eq!(
                Path::new(&environment[OsStr::new(PASSWORD_FILE_VAR)]),
                expected,
                "for the path {path:?}"
            );
            assert!(!environment.contains_key(OsStr::new(PASSWORD_VAR)));
            assert_eq!(
                environment[OsStr::new("MOSAICOD_DB_URL")],
                "postgresql://db.example/db"
            );
        }
    }

    /// A test can't point its daemon to a database or a store that is not its own.
    #[test]
    fn daemon_environment_refuses_another_database_or_store() {
        let test_env = test_env();
        let redirections = [
            ("MOSAICOD_DB_URL", "postgresql://shared.example/shared"),
            ("MOSAICOD_DB_USER", "admin"),
            ("MOSAICOD_STORE_ENDPOINT", "file:///shared"),
            ("MOSAICOD_STORE_BUCKET", "shared"),
            ("PGHOST", "shared.example"),
        ];

        for redirection in redirections {
            let (name, _) = redirection;

            let result = catch_unwind(AssertUnwindSafe(|| {
                daemon_environment([], &test_env, &[redirection])
            }));

            let Err(panic) = result else {
                panic!("{name} should be refused");
            };
            let message = panic.downcast_ref::<String>().map(String::as_str);
            assert!(
                message.is_some_and(|message| message.starts_with(&format!("{name} can't be set"))),
                "{name} should be refused by name, not with: {message:?}"
            );
        }
    }

    /// A server that accepts the connection and never answers must not block the test.
    #[tokio::test]
    async fn probe_fails_when_the_timeout_expires() {
        let silent = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = silent.local_addr().unwrap();

        let result = probe(addr, Instant::now() + Duration::from_millis(200)).await;

        assert_eq!(result.err().as_deref(), Some("the timeout expired"));
    }

    #[tokio::test]
    async fn join_by_stops_a_task_that_is_not_over_by_the_deadline() {
        let finished = tokio::spawn(async { 7 });
        let pending = tokio::spawn(std::future::pending::<()>());
        let deadline = Instant::now() + Duration::from_millis(200);

        assert_eq!(
            join_by(finished, deadline).await.map(Result::ok),
            Some(Some(7))
        );
        assert!(join_by(pending, deadline).await.is_none());
        assert_eq!(
            Handle::current().metrics().num_alive_tasks(),
            0,
            "the pending task should be over"
        );
    }

    #[tokio::test]
    async fn probe_reports_a_failed_connection() {
        // A socket that is bound but doesn't listen keeps its port for the whole test and
        // refuses every connection.
        let bound = TcpSocket::new_v4().unwrap();
        bound.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = bound.local_addr().unwrap();

        let error = probe(addr, Instant::now() + TIMEOUT).await.err().unwrap();

        assert!(
            error.starts_with("the connection failed"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn parse_listening_addr_reads_the_log_line_the_banner_and_the_json_record() {
        let logs = [
            "2026-12-02T06:10:08Z  INFO grpc server listening on 127.0.0.1:42527\n",
            // The startup banner, as printed with the plain output format.
            concat!(
                "\n  mosaicod   0.9.0 ready in 12 ms\n |\n",
                " = Local      127.0.0.1:42527\n",
                " = Network    use --host to expose\n",
            ),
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
            // Lines that the daemon is still writing.
            "2026-12-02T06:10:08Z  INFO grpc server listening on 127.0.0.1:4252",
            " = Local      127.0.0.1:4252",
            // The rows of the startup banner that show no bound address.
            " = Network    use --host to expose\n = Store      file:///tmp/store\n",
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
