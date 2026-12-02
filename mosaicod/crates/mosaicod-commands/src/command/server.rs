use std::net::IpAddr;
use std::thread;

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result, types};
use mosaicod_db as db;
use mosaicod_grpc as grpc;
use mosaicod_os::local_hostname;
use signal_hook::{consts::SIGINT, consts::SIGTERM, iterator::Signals};
use tracing::{debug, info, warn};

use crate::{Context, Execute, common, print};

/// What `mosaicod server` writes on its standard output once it listens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StartupReport {
    /// The startup banner.
    Banner,
    /// A JSON record with the address the server listens on.
    ListeningRecord,
    /// Nothing.
    Nothing,
}

impl StartupReport {
    /// The report of a server that was asked to listen on `requested_port`.
    ///
    /// With the JSON output format there is no banner, and the address is reported only when
    /// the operating system picked the port (`requested_port` is `0`): it can't be known
    /// otherwise.
    fn of(json_format: bool, requested_port: u16) -> Self {
        match (json_format, requested_port) {
            (false, _) => Self::Banner,
            (true, 0) => Self::ListeningRecord,
            (true, _) => Self::Nothing,
        }
    }
}

/// Start the mosaicod server.
#[derive(Args, Debug)]
pub struct Server {
    /// Specify a host address. Defaults to MOSAICOD_HOST, then the loopback address
    /// `127.0.0.1`.
    #[arg(long)]
    pub host: Option<IpAddr>,

    /// Defines the port to listen on. Defaults to MOSAICOD_PORT, then `6726`. Use `0` to let
    /// the operating system pick a free port; the address actually bound is printed at startup.
    /// `0` is accepted by this option only, not by MOSAICOD_PORT or the configuration file.
    #[arg(long)]
    pub port: Option<u16>,
}

fn tls_config() -> grpc::TlsConfig {
    grpc::TlsConfig {
        certificate_file: default::params().tls_certificate_file.value.clone().into(),
        private_key_file: default::params().tls_private_key_file.value.clone().into(),
    }
}

impl Execute for Server {
    fn execute(self, ctx: &Context) -> Result<()> {
        server(self, ctx.is_json_output)
    }
}

/// Start mosaicod server.
///
/// If `json_format` is enabled logs are formatted in JSON format and the startup info is not
/// printed. With port `0`, a JSON record with the address the server listens on is printed
/// instead.
fn server(args: Server, json_format: bool) -> Result<()> {
    info!("startup multi-threaded runtime");
    let rt = common::init_runtime()?;

    info!("startup store");
    let store = common::init_store()?;
    common::check_store_connectivity(&rt, &store)?;
    let store_display_name = print::store_display_name(&store);

    let params = default::params();

    let db_config = db::Config {
        db_url: params.db_url.value.parse().map_err(|_| {
            core::Error::invalid_configuration(
                params.db_url.env.clone(),
                "unable to parse".to_owned(),
            )
        })?,
        user: params.db_user.value.clone(),
        password: params.db_password.value.clone(),
        max_connections: params.max_db_connections.value.get(),
    };

    info!("startup database connection");
    let db = common::init_db(&rt, &db_config)?;

    let host = args.host.unwrap_or(params.host.value);
    let port = args.port.unwrap_or_else(|| params.port.value.get());

    let mut server = grpc::Server::new(host, port, store, db.clone());

    if params.api_key_enabled.value {
        server.options.enable_api_key_management();
    }

    if params.tls_enabled.value {
        server.options.tls(tls_config());
    }

    if params.gzip_enabled.value {
        server.options.gzip(true);
    }

    // (cabba) NOTE: maybe we need to return a more specific error ?
    let mut signals = Signals::new([SIGINT, SIGTERM]).map_err(|_| {
        core::Error::internal(Some("unable to create termination signal".to_owned()))
    })?;

    let shutdown = server.shutdown.clone();
    thread::spawn(move || {
        for sig in signals.forever() {
            debug!("received signal {:?}", sig);
            shutdown.shutdown();
        }
    });

    // Registered before usage reporting starts, since every report carries the instance ID.
    let instance_id = rt
        .block_on(db::instance_registry_create(
            &mut db.connection(),
            types::InstanceKind::Server,
            &local_hostname(),
            std::process::id() as i32,
            chrono::Utc::now().timestamp(),
            // The server has no one-shot mode: it always runs until shut down.
            false,
        ))?
        .instance_id;

    // Held until the function returns. Dropping it waits for a task on `rt` to send what is
    // still queued, so it must drop before `rt`: locals drop in reverse order, and it is
    // declared after `rt`.
    let _usage = common::init_usage_reporting(&rt, &db, instance_id);

    let report = StartupReport::of(json_format, port);

    let result = server.start_and_wait(&rt, instance_id, |addr| {
        let mut out = std::io::stdout().lock();
        match report {
            StartupReport::Banner => print::startup_info(
                &mut out,
                addr,
                &store_display_name,
                &db_config,
                &default::version(),
                common::startup_time(),
            ),
            StartupReport::ListeningRecord => print::startup_json(&mut out, addr),
            StartupReport::Nothing => Ok(()),
        }
        .map_err(|e| {
            core::Error::internal(Some(format!("cannot report the listening address: {e}"))).into()
        })
    });

    // Deregistered even when the server failed, so that its row doesn't linger as stale
    // until it expires.
    if let Err(e) = rt.block_on(db::instance_registry_delete(
        &mut db.connection(),
        instance_id,
    )) {
        warn!("failed to deregister instance {instance_id}: {e}");
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_report_is_the_banner_unless_the_format_is_json() {
        assert_eq!(StartupReport::of(false, 6726), StartupReport::Banner);
        assert_eq!(StartupReport::of(false, 0), StartupReport::Banner);
    }

    #[test]
    fn startup_report_in_json_is_the_listening_record_only_for_port_zero() {
        assert_eq!(StartupReport::of(true, 0), StartupReport::ListeningRecord);
        assert_eq!(StartupReport::of(true, 6726), StartupReport::Nothing);
    }
}
