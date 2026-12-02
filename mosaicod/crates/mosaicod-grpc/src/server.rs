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
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration as StdDuration;

    use mosaicod_core::types::InstanceKind;

    use super::*;

    /// If the flight service fails on its very first attempt to start (e.g. because of an
    /// invalid bind address), `start_and_wait` must still join both the flight and the cleanup
    /// background tasks instead of hanging forever waiting on a shutdown signal that never
    /// comes.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_joins_all_tasks_on_first_failure(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        // `start_and_wait` reads `default::params()` internally, so it must be initialized first.
        mosaicod_config::testing::load();

        let test_store =
            store::testing::Store::new_random_on_tmp().expect("failed to create test store");

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");

        // The instance registration below runs on `rt`, and so do `start_and_wait`'s queries.
        // `pool`, however, was established under the ambient `#[sqlx::test]` runtime: a
        // `sqlx::Pool`'s already-open connections are tied to the reactor of whichever runtime
        // was driving them when they were opened, and can't be safely reused from a different
        // runtime. So a fresh pool, opened from within `rt` itself (from the dedicated thread
        // below, since `rt.block_on` can't be called from within the ambient test runtime), is
        // required here.
        let connect_options = pool.connect_options();

        let (tx, rx) = mpsc::channel();

        let handle = thread::spawn(move || {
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

            // "123.123.123.123" is a valid IP address, but no interface has this IP associated.
            // So binding the listening socket fails immediately.
            let mut server = Server::new(
                "123.123.123.123".parse().unwrap(),
                0,
                (*test_store).clone(),
                (*test_db).clone(),
            );

            let result = server.start_and_wait(&rt, instance_id, |_| Ok(()));
            // The receiver may already be gone if the test failed on the timeout below.
            let _ = tx.send(result.is_err());
        });

        let completed = rx.recv_timeout(StdDuration::from_secs(60));

        assert!(
            completed.is_ok(),
            "start_and_wait() did not return within the timeout: the cleanup background task \
             likely never joined after the flight server failed on its first attempt to start"
        );
        assert!(
            completed.unwrap(),
            "start_and_wait() should return an error when the flight server fails to start"
        );

        handle.join().expect("start_and_wait thread panicked");
    }
}
