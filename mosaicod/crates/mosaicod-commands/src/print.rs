use std::{
    io::Write,
    net::{IpAddr, SocketAddr},
    time::Instant,
};

use colored::Colorize;
use mosaicod_core::{error::PublicError, types};
use mosaicod_db as db;
use mosaicod_store as store;
use tracing::error;

/// Where an address of the startup banner can be reached from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AddrKind {
    /// A loopback address, reachable from this machine only.
    Local,
    /// An address reachable from the network.
    Network,
}

impl AddrKind {
    fn of(ip: IpAddr) -> Self {
        if ip.is_loopback() {
            Self::Local
        } else {
            Self::Network
        }
    }
}

fn format_addr(out: &mut impl Write, kind: AddrKind, msg: &str) -> std::io::Result<()> {
    writeln!(
        out,
        " {} {:10} {}",
        "=".bold().purple(),
        match kind {
            AddrKind::Local => "Local",
            AddrKind::Network => "Network",
        },
        msg,
    )
}

/// Enable or disable colors based on the log format.
pub fn set_colors(format: types::LogFormat) {
    if matches!(format, types::LogFormat::Plain) {
        colored::control::set_override(false);
    }
}

/// The addresses the startup banner shows for a server bound to `addr`, each with where it
/// can be reached from.
///
/// The bound address always comes first. When the server listens on every interface, the
/// addresses of `interfaces` that belong to the address family of the bound address follow,
/// with the bound port. The other family is left out because the socket may not accept it,
/// and so are the IPv6 link-local addresses, which can't be reached without a zone.
fn banner_addrs(
    addr: SocketAddr,
    interfaces: impl IntoIterator<Item = IpAddr>,
) -> Vec<(AddrKind, String)> {
    let mut addrs = vec![(AddrKind::of(addr.ip()), addr.to_string())];

    if addr.ip().is_unspecified() {
        let port = addr.port();
        addrs.extend(
            interfaces
                .into_iter()
                .filter(|ip| match ip {
                    IpAddr::V4(_) => addr.is_ipv4(),
                    IpAddr::V6(ip) => addr.is_ipv6() && !ip.is_unicast_link_local(),
                })
                .map(|ip| (AddrKind::of(ip), SocketAddr::new(ip, port).to_string())),
        );
    }

    addrs
}

/// Writes the address the server listens on to `out`, as a JSON record with the same keys
/// as the JSON log records.
///
/// With the JSON output format, where the startup banner is not printed, it is how the
/// port picked by the operating system is reported. It does not depend on the log level.
///
/// # Errors
///
/// Returns the error of `out` if the record can't be written.
pub(crate) fn startup_json(out: &mut impl Write, addr: SocketAddr) -> std::io::Result<()> {
    let timestamp = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    writeln!(out, "{}", startup_json_record(&timestamp, addr))?;
    out.flush()
}

fn startup_json_record(timestamp: &str, addr: SocketAddr) -> String {
    // None of the values has a character that JSON requires to escape.
    format!(
        r#"{{"timestamp":"{timestamp}","level":"INFO","fields":{{"message":"listening","address":"{addr}"}},"target":"{target}"}}"#,
        target = module_path!(),
    )
}

/// Writes the startup banner of a server that listens on `addr` to `out`.
///
/// # Errors
///
/// Returns the error of `out` if the banner can't be written.
pub(crate) fn startup_info(
    out: &mut impl Write,
    addr: SocketAddr,
    store: &str,
    db_config: &db::Config,
    version: &str,
    startup_time: &Instant,
) -> std::io::Result<()> {
    writeln!(
        out,
        "\n{:^12} {} {} {} {}\n {}",
        "mosaicod".on_purple().black().bold(),
        version.purple(),
        "ready in".dimmed(),
        startup_time.elapsed().as_millis().to_string().bold(),
        "ms".dimmed(),
        "|".bold().purple()
    )?;

    // The machine's network interfaces are only shown when the server listens on all of them.
    let interfaces = if addr.ip().is_unspecified() {
        if_addrs::get_if_addrs().unwrap_or_default()
    } else {
        Vec::new()
    };
    for (kind, shown) in banner_addrs(addr, interfaces.iter().map(if_addrs::Interface::ip)) {
        format_addr(out, kind, &shown.cyan().to_string())?;
    }
    if addr.ip().is_loopback() {
        format_addr(
            out,
            AddrKind::Network,
            &"use --host to expose".dimmed().to_string(),
        )?;
    }

    writeln!(out, " {}", "|".bold().purple())?;
    writeln!(out, " {} {:10} {}", "=".bold().purple(), "Store", store)?;
    writeln!(
        out,
        " {} {:10} {}",
        "=".bold().purple(),
        "Database",
        db_config.db_url.to_string().yellow()
    )?;
    writeln!(out)?;
    writeln!(out, "{}", "Press Ctrl+C to stop.".dimmed())?;
    writeln!(out)?;
    out.flush()
}

pub fn error(err: impl AsRef<dyn PublicError + Send + Sync>) {
    eprintln!("{} {msg}.", "error:".red(), msg = err.as_ref().error());
    error!("{:?}", err.as_ref());
    if let Some(link) = err.as_ref().documentation_link() {
        eprintln!(
            "\nFor more information visit {doc}",
            doc = link.to_string().cyan()
        );
    }
}

/// Returns the name to display on the console for the current in use store.
pub fn store_display_name(store: &store::StoreRef) -> String {
    match store.target() {
        store::Target::Filesystem(path) => {
            format!(
                "{} {}{}{}",
                path.to_string_lossy().yellow(),
                "[".dimmed(),
                "local".cyan(),
                "]".dimmed()
            )
        }
        store::Target::S3Compatible(bucket) => {
            format!(
                "{}{} {}{}{}",
                "s3://".yellow(),
                bucket.to_string().yellow(),
                "[".dimmed(),
                "remote".cyan(),
                "]".dimmed(),
            )
        }
    }
}

fn format_duration_short(delta: chrono::TimeDelta) -> Option<String> {
    let total_secs = delta.num_seconds().max(0);

    let days = delta.num_days();
    let hours = (total_secs % 86400) / 3600;
    let mins = (total_secs % 3600) / 60;
    let secs = total_secs % 60;

    match (days, hours, mins, secs) {
        (d, h, m, _) if d > 0 => Some(format!("{d}d {h}h {m}m")),
        (_, h, m, _) if h > 0 => Some(format!("{h}h {m}m")),
        (_, _, m, s) if m > 0 => Some(format!("{m}m {s}s")),
        (_, _, _, s) if s > 0 => Some(format!("{s}s")),
        _ => None,
    }
}

fn format_uptime(delta: chrono::TimeDelta) -> String {
    format_duration_short(delta).unwrap_or_else(|| "-".to_owned())
}

/// Formats a duration elapsed since a past event, e.g. "3m 20s ago", "14h 12m ago".
fn format_elapsed_since(delta: chrono::TimeDelta) -> String {
    match format_duration_short(delta) {
        Some(s) => format!("{s} ago"),
        None => "just now".to_owned(),
    }
}

/// Prints the table of registered `mosaicod` instances (see `mosaicod ps`). Instances with a
/// "dead" status are hidden unless `show_dead` is set. The STARTED column is hidden unless
/// `verbose` is set. The LAST HEARTBEAT column is always shown, as an exact timestamp when
/// `verbose` is set, or otherwise as an elapsed time (e.g. "3m 20s ago"), except for dead
/// instances, which show "-".
pub fn print_instance_list(
    instances: &[db::InstanceRegistryRecord],
    show_dead: bool,
    verbose: bool,
) {
    const W_PROCESS: usize = 16;
    const W_MODE: usize = 11;
    const W_ID: usize = 5;
    const W_HOST: usize = 15;
    const W_PID: usize = 8;
    const W_STARTED: usize = 22;
    const W_UPTIME: usize = 11;
    const W_HEARTBEAT: usize = 22;

    let mut header = vec![
        format!("{:<W_PROCESS$}", "PROCESS").bold().to_string(),
        format!("{:<W_MODE$}", "MODE").bold().to_string(),
        format!("{:<W_ID$}", "ID").bold().to_string(),
        format!("{:<W_HOST$}", "HOST").bold().to_string(),
        format!("{:<W_PID$}", "PID").bold().to_string(),
    ];
    if verbose {
        header.push(
            format!("{:<W_STARTED$}", "STARTED (UTC)")
                .bold()
                .to_string(),
        );
    }
    header.push(format!("{:<W_UPTIME$}", "UPTIME").bold().to_string());
    let heartbeat_header = if verbose {
        "LAST HEARTBEAT (UTC)"
    } else {
        "LAST HEARTBEAT"
    };
    header.push(
        format!("{:<W_HEARTBEAT$}", heartbeat_header)
            .bold()
            .to_string(),
    );
    header.push("STATUS".bold().to_string());

    println!("{}", header.join(" "));

    let instances: Vec<&db::InstanceRegistryRecord> = instances
        .iter()
        .filter(|i| show_dead || !matches!(i.status(), types::InstanceStatus::Dead))
        .collect();

    if instances.is_empty() {
        if show_dead {
            println!("{}", "No instances.".dimmed());
        } else {
            println!("{}", "No instances. Try with --all to see more.".dimmed());
        }

        return;
    }

    for instance in instances {
        let start_datetime = instance.started_datetime();
        let last_heartbeat_datetime = instance.last_heartbeat_datetime();

        let status = instance.status();

        let kind = instance
            .kind()
            .map(|k| k.to_string())
            .unwrap_or_else(|| "unknown".to_owned());

        let mode = if instance.one_shot {
            "one-shot"
        } else {
            "continuous"
        };

        let uptime = match status {
            types::InstanceStatus::Alive | types::InstanceStatus::Stale => {
                chrono::Utc::now() - start_datetime
            }
            types::InstanceStatus::Dead => chrono::Duration::seconds(0),
        };

        let status_str = match status {
            types::InstanceStatus::Alive => "alive".green(),
            types::InstanceStatus::Stale => "stale".yellow(),
            types::InstanceStatus::Dead => "dead".red(),
        };

        let mut row = vec![
            format!("{:<W_PROCESS$}", kind),
            format!("{:<W_MODE$}", mode),
            format!("{:<W_ID$}", instance.instance_id),
            format!("{:<W_HOST$}", instance.hostname),
            format!("{:<W_PID$}", instance.pid),
        ];
        if verbose {
            row.push(format!(
                "{:<W_STARTED$}",
                start_datetime.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
            ));
        }
        row.push(format!("{:<W_UPTIME$}", format_uptime(uptime)));
        let heartbeat_str = if verbose {
            last_heartbeat_datetime.to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
        } else if matches!(status, types::InstanceStatus::Dead) {
            "-".to_owned()
        } else {
            format_elapsed_since(chrono::Utc::now() - last_heartbeat_datetime)
        };
        row.push(format!("{:<W_HEARTBEAT$}", heartbeat_str));
        row.push(status_str.to_string());

        println!("{}", row.join(" "));
    }
}

/// Prints a one-line summary of the cleanup routine's current status (idle, running,
/// interrupted, or never run), and, when known, which instance last ran (or is currently
/// running) it (see `mosaicod ps`).
pub fn print_cleanup_status(
    latest: Option<&db::CleanupLogRecord>,
    instances: &[db::InstanceRegistryRecord],
) {
    print!("{} ", "Cleanup:".bold());

    let Some(log) = latest else {
        println!("{}", "no run recorded yet".dimmed());
        return;
    };

    let owning_instance = log
        .instance_id
        .and_then(|id| instances.iter().find(|i| i.instance_id == id));

    let by_instance = owning_instance
        .map(|i| format!(" by instance {} ({})", i.instance_id, i.hostname))
        .unwrap_or_default();

    match log.end_datetime() {
        None => {
            // An open log row (no end timestamp) normally just means the run is still in
            // progress, but if the owning instance died mid-run the row is left open forever.
            // In this case it is reported as INTERRUPTED.

            let interrupted = log.instance_id.is_some_and(|_| {
                owning_instance.is_none_or(|i| matches!(i.status(), types::InstanceStatus::Dead))
            });

            if interrupted {
                println!(
                    "{} — started {}{}, run never completed (instance no longer alive)",
                    "INTERRUPTED".red(),
                    log.start_datetime()
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    by_instance,
                );
            } else {
                println!(
                    "{} — started {}{}",
                    "RUNNING".yellow(),
                    log.start_datetime()
                        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    by_instance,
                );
            }
        }
        Some(end) => {
            println!(
                "{} — last run {} .. {}{}",
                "IDLE".green(),
                log.start_datetime()
                    .to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                end.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                by_instance,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An output that can't be written to.
    struct Full;

    impl Write for Full {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::StorageFull.into())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn interfaces() -> Vec<IpAddr> {
        vec![
            "127.0.0.1".parse().unwrap(),
            "::1".parse().unwrap(),
            "192.168.1.7".parse().unwrap(),
            "fe80::1".parse().unwrap(),
            "2001:db8::7".parse().unwrap(),
        ]
    }

    fn db_config() -> db::Config {
        db::Config {
            db_url: "postgresql://127.0.0.1:5432/mosaico".parse().unwrap(),
            user: "user".to_owned(),
            password: "password".to_owned(),
            max_connections: 1,
        }
    }

    #[test]
    fn banner_addrs_shows_an_ipv6_loopback_address_as_a_socket_address() {
        let addr: SocketAddr = "[::1]:42527".parse().unwrap();

        let shown = banner_addrs(addr, interfaces());

        assert_eq!(shown, [(AddrKind::Local, "[::1]:42527".to_owned())]);
        assert_eq!(shown[0].1.parse(), Ok(addr));
    }

    #[test]
    fn banner_addrs_shows_only_the_bound_address_for_a_specific_host() {
        let addr: SocketAddr = "192.168.1.7:6726".parse().unwrap();

        assert_eq!(
            banner_addrs(addr, interfaces()),
            [(AddrKind::Network, "192.168.1.7:6726".to_owned())]
        );
    }

    #[test]
    fn banner_addrs_shows_the_wildcard_address_before_the_interfaces() {
        let addr: SocketAddr = "0.0.0.0:6726".parse().unwrap();

        assert_eq!(
            banner_addrs(addr, interfaces()),
            [
                (AddrKind::Network, "0.0.0.0:6726".to_owned()),
                (AddrKind::Local, "127.0.0.1:6726".to_owned()),
                (AddrKind::Network, "192.168.1.7:6726".to_owned()),
            ]
        );
    }

    #[test]
    fn banner_addrs_shows_the_ipv6_interfaces_for_the_ipv6_wildcard_address() {
        let addr: SocketAddr = "[::]:6726".parse().unwrap();

        let shown = banner_addrs(addr, interfaces());

        assert_eq!(
            shown,
            [
                (AddrKind::Network, "[::]:6726".to_owned()),
                (AddrKind::Local, "[::1]:6726".to_owned()),
                (AddrKind::Network, "[2001:db8::7]:6726".to_owned()),
            ]
        );
        for (_, shown_addr) in shown {
            assert!(
                shown_addr.parse::<SocketAddr>().is_ok(),
                "{shown_addr} should be a socket address"
            );
        }
    }

    #[test]
    fn startup_info_writes_the_banner_with_the_bound_address() {
        let addr: SocketAddr = "127.0.0.1:42527".parse().unwrap();
        let mut out = Vec::new();

        startup_info(
            &mut out,
            addr,
            "store",
            &db_config(),
            "1.2.3",
            &Instant::now(),
        )
        .unwrap();

        let banner = String::from_utf8(out).unwrap();
        assert!(
            banner
                .lines()
                .any(|line| line.contains("Local") && line.contains("127.0.0.1:42527")),
            "the banner should show the bound address, got: {banner}"
        );
        assert!(
            banner.contains("Press Ctrl+C to stop."),
            "the banner should be complete, got: {banner}"
        );
    }

    #[test]
    fn startup_info_returns_the_error_of_a_failed_write() {
        let addr: SocketAddr = "127.0.0.1:42527".parse().unwrap();

        let err = startup_info(
            &mut Full,
            addr,
            "store",
            &db_config(),
            "1.2.3",
            &Instant::now(),
        )
        .unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::StorageFull);
    }

    #[test]
    fn startup_json_writes_one_record_with_the_keys_of_a_log_record() {
        let addr: SocketAddr = "127.0.0.1:42527".parse().unwrap();
        let mut out = Vec::new();

        startup_json(&mut out, addr).unwrap();

        let out = String::from_utf8(out).unwrap();
        let record = out.strip_suffix('\n').unwrap();
        assert!(
            record.starts_with('{') && record.ends_with('}') && !record.contains('\n'),
            "the output should be one JSON record on one line, got: {out}"
        );
        let (_, rest) = record.split_once(r#""timestamp":""#).unwrap();
        let timestamp = rest.split('"').next().unwrap();
        assert!(
            chrono::DateTime::parse_from_rfc3339(timestamp).is_ok(),
            "the timestamp should be an RFC 3339 date, got: {timestamp}"
        );
        assert_eq!(
            record,
            format!(
                r#"{{"timestamp":"{timestamp}","level":"INFO","fields":{{"message":"listening","address":"127.0.0.1:42527"}},"target":"mosaicod_commands::print"}}"#
            )
        );
    }

    #[test]
    fn startup_json_returns_the_error_of_a_failed_write() {
        let addr: SocketAddr = "127.0.0.1:42527".parse().unwrap();

        let err = startup_json(&mut Full, addr).unwrap_err();

        assert_eq!(err.kind(), std::io::ErrorKind::StorageFull);
    }
}
