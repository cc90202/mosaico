use std::net::{IpAddr, SocketAddr};

use mosaicod_config::default;
use mosaicod_core::{Error, error::PublicResult as Result, types::auth::Permissions};
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_grpc_common as grpc_common;
use mosaicod_grpc_flight as grpc_flight;
use mosaicod_hook as hook;
use mosaicod_instance_registry::instance_heartbeat_loop;
use mosaicod_store as store;
use tonic::transport::{Server as TonicServer, server::TcpIncoming};
use tracing::{debug, error, info, warn};

/// Mosaico server.
/// Handles incoming requests and manages the database and store.
pub struct Server {
    /// Shutdown notifier used to signal server shutdown.
    pub shutdown: grpc_common::ShutdownNotifier,

    pub options: Options,

    /// Store engine.
    store: store::StoreRef,

    /// Database handler.
    db: db::Database,
}

#[derive(Clone)]
pub struct TlsConfig {
    pub certificate_file: std::path::PathBuf,
    pub private_key_file: std::path::PathBuf,
}

#[derive(Clone)]
pub struct Options {
    pub host: IpAddr,

    /// Port to listen on. `0` lets the operating system pick a free port.
    pub port: u16,

    /// If this option is `Some` the server will try to enable TLS.
    tls: Option<TlsConfig>,

    /// If this option is true the server will require API keys for every operation.
    enable_api_key_management: bool,

    /// Enable gzip encoding in gRPC.
    gzip: bool,
}

impl Options {
    pub fn new(host: IpAddr, port: u16) -> Self {
        Self {
            host,
            port,
            tls: None,
            enable_api_key_management: false,
            gzip: false,
        }
    }

    /// Enable TLS.
    pub fn tls(&mut self, tls: TlsConfig) {
        self.tls = Some(tls);
    }

    /// Enables gzip compression for both incoming and outgoing gRPC messages.
    pub fn gzip(&mut self, enable: bool) {
        self.gzip = enable;
    }

    /// Enable API key management.
    pub fn enable_api_key_management(&mut self) {
        self.enable_api_key_management = true;
    }
}

impl Server {
    /// Creates a new server.
    pub fn new(host: IpAddr, port: u16, store: store::StoreRef, db: db::Database) -> Self {
        Self {
            options: Options::new(host, port),
            store,
            db,
            shutdown: grpc_common::ShutdownNotifier::default(),
        }
    }

    /// Start the server and wait for it to finish.
    ///
    /// The listening socket is bound first, so a port that is already in use fails the start
    /// before anything else happens. The `on_start` callback is called once the socket is
    /// bound and the gRPC server is ready to serve on it, and receives the address that was
    /// actually bound (with port `0` the operating system picks the port). It is not called
    /// if the server fails before that point. If it returns an error, the server is stopped
    /// and that error is returned.
    ///
    /// If the gRPC server fails, the error is returned after all the background tasks have
    /// stopped, so the process exits with an error instead of reporting success. A panic of
    /// the gRPC server is handled the same way only in builds that unwind on panic: a build
    /// that aborts on panic ends the process at the panic instead.
    ///
    /// `instance_id` is this process's entry in the instance registry (see `mosaicod ps`).
    /// The caller registers it before calling this and deregisters it once this returns. In
    /// between, a background task sends its heartbeats until the server shuts down, so that
    /// the entry isn't purged as expired.
    pub fn start_and_wait<F>(
        &mut self,
        rt: &tokio::runtime::Runtime,
        instance_id: i32,
        on_start: F,
    ) -> Result<()>
    where
        F: FnOnce(SocketAddr) -> Result<()>,
    {
        let shutdown = self.shutdown.clone();

        let opts = self.options.clone();

        let res: Result<()> = rt.block_on(async {
            let addr = SocketAddr::new(opts.host, opts.port);
            let incoming = bind(addr).map_err(|e| {
                Error::invalid_configuration(
                    "host and port".to_owned(),
                    format!("cannot listen on {addr}: {e}"),
                )
            })?;
            let local_addr = incoming.local_addr().map_err(|e| {
                Error::internal(Some(format!("cannot read the bound address: {e}")))
            })?;

            let server_store = self.store.clone();
            let server_db = self.db.clone();
            let hooks = hook::Dispatcher::spawn(server_db.clone(), shutdown.token())?;

            let handle_heartbeat = rt.spawn(instance_heartbeat_loop(
                server_db.clone(),
                instance_id,
                shutdown.token(),
            ));

            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
            let flight_shutdown = shutdown.clone();

            // Create a thread in tokio runtime to handle flight requests
            let handle_flight = rt.spawn(async move {
                debug!("grpc server starting");
                serve_on(
                    incoming,
                    server_store,
                    server_db,
                    hooks,
                    opts,
                    Some(flight_shutdown),
                    move || {
                        // The receiver is only gone if `start_and_wait` itself is.
                        ready_tx.send(()).ok();
                    },
                )
                .await
                .map_err(Error::from)
            });

            // The sender is dropped without a message if the server fails before it is ready.
            let mut reported = Ok(());
            if ready_rx.await.is_ok() {
                info!("grpc server listening on {local_addr}");
                reported = on_start(local_addr);
                if reported.is_err() {
                    shutdown.shutdown();
                }
            }

            let served = task_result(handle_flight.await);
            // Stop the background tasks however the server ended: a return, an error or a panic.
            shutdown.shutdown();
            let _ = handle_heartbeat.await;

            run_result(reported, served)
        });

        res?;

        debug!("grpc server stopped");

        Ok(())
    }
}

/// Binds the listening socket for the gRPC server.
///
/// `TCP_NODELAY` is enabled on accepted connections, as tonic does when it binds the socket
/// itself.
fn bind(addr: SocketAddr) -> std::io::Result<TcpIncoming> {
    Ok(TcpIncoming::bind(addr)?.with_nodelay(Some(true)))
}

/// The result of the gRPC server task, or an error if the task panicked.
fn task_result(
    joined: std::result::Result<std::result::Result<(), Error>, tokio::task::JoinError>,
) -> std::result::Result<(), Error> {
    joined.unwrap_or_else(|e| {
        Err(Error::internal(Some(format!(
            "grpc server task failed: {e}"
        ))))
    })
}

/// The result of a server run, given the one of the startup callback and the one of the gRPC
/// server.
///
/// The error of the startup callback comes first. When both failed, the error of the gRPC
/// server is logged, so that it is not lost.
fn run_result(reported: Result<()>, served: std::result::Result<(), Error>) -> Result<()> {
    if let (Err(_), Err(e)) = (&reported, &served) {
        error!("grpc server failed while stopping: {e}");
    }

    reported?;
    served?;

    Ok(())
}

/// Why [`serve_on`] failed.
#[derive(Debug)]
enum ServeError {
    /// The TLS certificate or the private key can't be read or parsed.
    Tls(String),
    /// The services can't be configured, or serving failed.
    Serve(String),
}

impl From<ServeError> for Error {
    fn from(err: ServeError) -> Self {
        match err {
            ServeError::Tls(why) => {
                Self::invalid_configuration("TLS certificate and private key".to_owned(), why)
            }
            ServeError::Serve(why) => Self::internal(Some(why)),
        }
    }
}

/// Creates the gRPC server builder, with TLS enabled when `tls` is set.
///
/// Fails, with the cause, if the certificate or the private key can't be read or parsed.
fn server_builder(tls: Option<&TlsConfig>) -> std::result::Result<TonicServer, String> {
    let builder = TonicServer::builder();
    let Some(tls) = tls else {
        return Ok(builder);
    };
    let config = ext::tonic::load_tls_config(&tls.certificate_file, &tls.private_key_file)?;
    builder.tls_config(config).map_err(|e| error_chain(&e))
}

/// Formats `err` followed by its chain of sources.
///
/// Some errors, tonic's transport error among them, only display their kind and keep the
/// actual cause in `source()`.
fn error_chain(err: &dyn std::error::Error) -> String {
    let mut msg = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        msg.push_str(": ");
        msg.push_str(&cause.to_string());
        source = cause.source();
    }
    msg
}

/// Configures all gRPC services and serves requests.
/// Resolves when a shutdown signal is received, if configured.
pub async fn serve(
    store: store::StoreRef,
    db: db::Database,
    hooks: hook::Dispatcher,
    opts: Options,
    shutdown: Option<grpc_common::ShutdownNotifier>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let incoming = bind(SocketAddr::new(opts.host, opts.port))?;
    serve_on(incoming, store, db, hooks, opts, shutdown, || {})
        .await
        .map_err(|e| match e {
            ServeError::Tls(why) | ServeError::Serve(why) => why.into(),
        })
}

/// Configures all gRPC services and serves requests on an already bound socket.
/// Resolves when a shutdown signal is received, if configured.
///
/// `ready` is called once the services are configured, right before serving starts: past
/// that point only the serving itself can fail.
async fn serve_on(
    incoming: TcpIncoming,
    store: store::StoreRef,
    db: db::Database,
    hooks: hook::Dispatcher,
    opts: Options,
    shutdown: Option<grpc_common::ShutdownNotifier>,
    ready: impl FnOnce(),
) -> std::result::Result<(), ServeError> {
    let mut grpc_flight_svc =
        grpc_flight::Service::try_new(store, db.clone(), hooks).map_err(ServeError::Serve)?;

    if opts.enable_api_key_management {
        grpc_flight_svc.enable_api_key_manegement();
    }

    let mut auth_layer = grpc_common::middleware::AuthLayer::new(grpc_flight_svc.context());

    let mut flight_svc =
        arrow_flight::flight_service_server::FlightServiceServer::new(grpc_flight_svc);

    if !opts.enable_api_key_management {
        auth_layer = auth_layer.with_permission_passthrough(Permissions::all());
    }
    let layer = tower::ServiceBuilder::new().layer(auth_layer).into_inner();

    let builder = server_builder(opts.tls.as_ref()).map_err(ServeError::Tls)?;

    let tls_enabled = opts.tls.is_some();

    if !tls_enabled {
        warn!("TLS is currently disabled. Traffic is being sent unencrypted.");
    }

    // If API key management is disabled define a custom permission with all permissions
    // and enable permissions passthrough in the auth middleware
    if !opts.enable_api_key_management {
        warn!("API key management is currently disabled.");
    } else if !tls_enabled {
        warn!(
            "API key management is currently enabled but TLS is disabled. Sensitive credential are sent unencrypted and could be intercepted."
        );
    }

    // Decoding is bounded by the user-tunable `grpc_max_decode_message_size`. Encoding is
    // pinned to the fixed absolute ceiling instead of that tunable: since it governs
    // outgoing (retrieval) messages, tying it to a value that can be lowered later
    // would risk making previously-accepted, already-stored data unretrievable.
    flight_svc = flight_svc
        .max_decoding_message_size(default::params().grpc_max_decode_message_size.value)
        .max_encoding_message_size(default::GRPC_MSG_MAX_SIZE_BYTES);

    if opts.gzip {
        flight_svc = flight_svc
            .send_compressed(tonic::codec::CompressionEncoding::Gzip)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip);
        info!("gzip compression for gRPC requests is enabled");
    }

    let server = builder.layer(layer).add_service(flight_svc);

    ready();

    let served = if let Some(shutdown_notifier) = shutdown {
        server
            .serve_with_incoming_shutdown(incoming, async {
                shutdown_notifier.wait_for_shutdown().await;
                debug!("received shutdown notification");
            })
            .await
    } else {
        server.serve_with_incoming(incoming).await
    };

    serve_result(served)
}

/// The result of serving the requests, with the cause of the failure if it failed.
fn serve_result(
    served: std::result::Result<(), tonic::transport::Error>,
) -> std::result::Result<(), ServeError> {
    served.map_err(|e| ServeError::Serve(error_chain(&e)))
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration as StdDuration;

    use mosaicod_core::types::InstanceKind;

    use super::*;

    /// How long a test waits for the server thread before failing.
    const TIMEOUT: StdDuration = StdDuration::from_secs(60);

    /// A server running `start_and_wait` on its own thread and Tokio runtime.
    struct SpawnedServer {
        shutdown: grpc_common::ShutdownNotifier,
        result: mpsc::Receiver<std::result::Result<(), String>>,
        thread: thread::JoinHandle<()>,
    }

    impl SpawnedServer {
        /// Waits for `start_and_wait` to return and gives back its result.
        fn join(self) -> std::result::Result<(), String> {
            let result = self.result.recv_timeout(TIMEOUT).expect(
                "start_and_wait() did not return within the timeout: a background task \
                 likely never stopped",
            );
            self.thread.join().expect("start_and_wait thread panicked");
            result
        }
    }

    /// Starts a server with `options` on a dedicated thread.
    ///
    /// `start_and_wait` needs a runtime of its own, and `rt.block_on` can't be called from
    /// within the ambient `#[sqlx::test]` runtime, hence the thread. `pool`'s connections are
    /// tied to the ambient runtime's reactor, so a fresh pool is opened from within the new
    /// runtime with the same connect options.
    fn spawn_server(
        pool: &sqlx::Pool<db::DatabaseType>,
        options: Options,
        on_start: impl FnOnce(SocketAddr) -> Result<()> + Send + 'static,
    ) -> SpawnedServer {
        // `start_and_wait` reads `default::params()` internally, so it must be initialized first.
        mosaicod_config::testing::load();

        let test_store =
            store::testing::Store::new_random_on_tmp().expect("failed to create test store");

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");

        let connect_options = pool.connect_options();
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel();

        let thread = thread::spawn(move || {
            let test_db = rt.block_on(async {
                let fresh_pool = sqlx::postgres::PgPoolOptions::new()
                    .connect_with((*connect_options).clone())
                    .await
                    .expect("failed to open a fresh pool on `rt`");
                db::testing::Database::new(fresh_pool)
            });

            let instance_id = rt
                .block_on(db::instance_registry_create(
                    &mut test_db.connection(),
                    InstanceKind::Server,
                    "test-host",
                    1,
                    0,
                    false,
                ))
                .expect("failed to register the instance")
                .instance_id;

            let mut server = Server {
                shutdown: grpc_common::ShutdownNotifier::default(),
                options,
                store: (*test_store).clone(),
                db: (*test_db).clone(),
            };

            shutdown_tx
                .send(server.shutdown.clone())
                .expect("the test stopped waiting for the server");

            let result = server
                .start_and_wait(&rt, instance_id, on_start)
                .map_err(|e| e.to_string());
            // The receiver may already be gone if the test failed on a timeout.
            result_tx.send(result).ok();
        });

        let shutdown = shutdown_rx
            .recv_timeout(TIMEOUT)
            .expect("the server thread did not create the server");

        SpawnedServer {
            shutdown,
            result: result_rx,
            thread,
        }
    }

    fn localhost() -> IpAddr {
        IpAddr::from([127, 0, 0, 1])
    }

    /// A port that is already in use fails the start with an error that names the address,
    /// and the startup callback never runs.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_fails_when_the_port_is_in_use(pool: sqlx::Pool<db::DatabaseType>) {
        let busy = TcpListener::bind((localhost(), 0)).expect("failed to occupy a port");
        let busy_addr = busy.local_addr().unwrap();

        let (started_tx, started_rx) = mpsc::channel();
        let options = Options::new(busy_addr.ip(), busy_addr.port());

        let result = spawn_server(&pool, options, move |addr| {
            started_tx.send(addr).ok();
            Ok(())
        })
        .join();

        let err = result.expect_err("start_and_wait() should fail on a port in use");
        assert!(
            err.contains(&format!("cannot listen on {busy_addr}")),
            "the error should name the address, got: {err}"
        );
        assert!(
            started_rx.try_recv().is_err(),
            "on_start must not run when the port could not be bound"
        );
    }

    /// With port `0` the operating system picks the port: `on_start` receives the bound
    /// address, the server is listening on it, and a shutdown ends the server with success.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_reports_the_bound_port(pool: sqlx::Pool<db::DatabaseType>) {
        let (started_tx, started_rx) = mpsc::channel();

        let server = spawn_server(&pool, Options::new(localhost(), 0), move |addr| {
            started_tx.send(addr).ok();
            Ok(())
        });

        let addr = started_rx
            .recv_timeout(TIMEOUT)
            .expect("on_start was not called");
        assert_eq!(addr.ip(), localhost());
        assert_ne!(
            addr.port(),
            0,
            "on_start should receive the port actually bound"
        );

        std::net::TcpStream::connect(addr)
            .expect("the server should be listening on the reported address");

        server.shutdown.shutdown();
        assert_eq!(server.join(), Ok(()));
    }

    /// If the TLS identity can't be read, which is found out after the socket was bound,
    /// `start_and_wait` stops the background tasks and returns the error, so the process
    /// doesn't exit with success. A TLS identity that can't be loaded is reported as a
    /// configuration error. The startup callback never runs, since the server was never
    /// ready to serve.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_returns_the_error_when_the_tls_identity_cannot_be_read(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        let mut options = Options::new(localhost(), 0);
        options.tls(TlsConfig {
            certificate_file: "/nonexistent/cert.pem".into(),
            private_key_file: "/nonexistent/key.pem".into(),
        });

        let (started_tx, started_rx) = mpsc::channel();

        let result = spawn_server(&pool, options, move |addr| {
            started_tx.send(addr).ok();
            Ok(())
        })
        .join();

        let err =
            result.expect_err("start_and_wait() should fail when the TLS identity can't be read");
        assert!(
            err.starts_with("Invalid configuration: ")
                && err.contains("Unable to read certificate"),
            "the error should say which setting is wrong and why, got: {err}"
        );
        assert!(
            started_rx.try_recv().is_err(),
            "on_start must not run when the server never got ready to serve"
        );
    }

    /// A TLS identity that can be read but not parsed fails the start with its cause, and not
    /// only with the kind of error that tonic displays.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_reports_the_cause_of_an_invalid_tls_identity(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        // A file that can be read and holds no PEM section.
        let not_pem = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");

        let mut options = Options::new(localhost(), 0);
        options.tls(TlsConfig {
            certificate_file: not_pem.into(),
            private_key_file: not_pem.into(),
        });

        let result = spawn_server(&pool, options, |_| Ok(())).join();

        let err = result.expect_err("start_and_wait() should fail on an invalid TLS identity");
        assert!(
            err.contains("transport error: Error parsing TLS private key"),
            "the error should say that the private key can't be parsed, got: {err}"
        );
    }

    /// If the startup callback fails, `start_and_wait` stops the server and returns the
    /// callback's error.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_stops_when_the_startup_callback_fails(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        let result = spawn_server(&pool, Options::new(localhost(), 0), |_| {
            Err(Error::internal(Some("cannot report the address".to_owned())).into())
        })
        .join();

        let err = result.expect_err("start_and_wait() should return the callback's error");
        assert!(
            err.contains("cannot report the address"),
            "the error should be the one of the callback, got: {err}"
        );
    }

    /// An error of the gRPC server is the result of the run when the startup callback
    /// succeeded.
    #[test]
    fn test_run_result_returns_the_error_of_the_grpc_server() {
        let served = Err(Error::internal(Some("serving failed".to_owned())));

        let err = run_result(Ok(()), served).expect_err("a failed server should be an error");

        assert!(
            err.to_string().contains("serving failed"),
            "the error should be the one of the gRPC server, got: {err}"
        );
    }

    /// When both the startup callback and the gRPC server failed, the error of the callback
    /// is the result of the run.
    #[test]
    fn test_run_result_returns_the_error_of_the_startup_callback_first() {
        let reported = Err(Error::internal(Some("cannot report the address".to_owned())).into());
        let served = Err(Error::internal(Some("serving failed".to_owned())));

        let err = run_result(reported, served).expect_err("a failed callback should be an error");

        assert!(
            err.to_string().contains("cannot report the address"),
            "the error should be the one of the callback, got: {err}"
        );
    }

    /// A failure of the serving, which tonic only displays the kind of, becomes an internal
    /// error that holds its cause.
    #[test]
    fn test_serve_result_reports_the_cause_of_a_transport_error() {
        // A file that can be read and holds no PEM section makes a transport error.
        let not_pem = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
        let config =
            ext::tonic::load_tls_config(not_pem, not_pem).expect("the file should be readable");
        let transport_err = TonicServer::builder()
            .tls_config(config)
            .expect_err("an invalid TLS identity should be a transport error");

        let err = serve_result(Err(transport_err)).expect_err("a failed serving is an error");

        let err = Error::from(err).to_string();
        assert!(
            err.starts_with("Internal error: transport error: "),
            "the error should be internal and hold the cause, got: {err}"
        );
        assert!(serve_result(Ok(())).is_ok());
    }

    /// A panic of the gRPC server task is turned into an error.
    #[test]
    fn test_task_result_reports_a_panicked_task() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("failed to build tokio runtime");

        let joined = rt.block_on(rt.spawn(async { panic!("the task panics") }));

        let err = task_result(joined).expect_err("a panicked task should be an error");
        assert!(
            err.to_string().contains("grpc server task failed"),
            "the error should say that the task failed, got: {err}"
        );
    }

    /// An error that only displays its kind is reported with its chain of sources, so the
    /// cause is not lost.
    #[test]
    fn test_error_chain_includes_the_sources() {
        #[derive(Debug)]
        struct Outer(std::io::Error);

        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "transport error")
            }
        }

        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        let err = Outer(std::io::Error::other("invalid private key"));

        assert_eq!(error_chain(&err), "transport error: invalid private key");
    }
}
