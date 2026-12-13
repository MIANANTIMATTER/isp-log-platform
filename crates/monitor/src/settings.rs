//! Monitor settings from `platform.yaml`. The targets come from the services' own `metrics_listen`
//! settings, so there is one place to change a port.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use crate::MonitorError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct Doc {
    forward: Option<Listen>,
    worker: Option<Listen>,
    writer_service: Option<Listen>,
    quarantine_store: Option<Listen>,
    search: Option<Listen>,
    api: Option<Listen>,
    segments: Segments,
    monitor: Option<MonitorDoc>,
    kafka: Option<Kafka>,
    monitoring: Option<Monitoring>,
    catalog: Option<CatalogDoc>,
}

#[derive(Deserialize)]
struct CatalogDoc {
    host: String,
    port: u16,
    database: String,
    sslmode: String,
}

#[derive(Deserialize)]
struct HistoryDoc {
    user: String,
    password_file: PathBuf,
    sample_keep_hours: Option<u32>,
    max_sample_series: Option<usize>,
    summary_keep_days: Option<u32>,
    max_summary_series: Option<usize>,
}

#[derive(Deserialize)]
struct Kafka {
    partitions: u32,
}

#[derive(Deserialize)]
struct Monitoring {
    notify_groups: BTreeMap<String, Vec<String>>,
}

#[derive(Deserialize)]
struct EmailDoc {
    smtp: String,
    from: String,
    timeout_ms: u64,
    timezone: String,
    #[serde(default)]
    start_notify: Vec<String>,
}

#[derive(Deserialize)]
struct Listen {
    metrics_listen: String,
}

#[derive(Deserialize)]
struct Segments {
    writer_shards: u32,
}

#[derive(Deserialize)]
struct MonitorDoc {
    listen: String,
    poll_seconds: u64,
    scrape_timeout_ms: u64,
    max_scrape_bytes: usize,
    max_series: usize,
    disk_paths: Vec<PathBuf>,
    history: Option<HistoryDoc>,
    email: Option<EmailDoc>,
    control_socket: Option<PathBuf>,
}

/// Alert email (ADR 0022 decision 10). Plain SMTP to a relay on loopback only, until the owner's SMTP details
/// (D-26) and TLS arrive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmailSettings {
    /// The relay, on loopback.
    pub smtp: SocketAddr,
    /// Sender address.
    pub from: String,
    /// Longest wait for one SMTP step.
    pub timeout: Duration,
    /// Local time zone for message times, besides UTC.
    pub timezone: String,
    /// Receiver groups told each time the monitor starts.
    pub start_notify: Vec<String>,
}

/// Where alert history is kept: the catalog database, with the monitor's own login (ADR 0022 decision 6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistorySettings {
    /// Database host, loopback only.
    pub host: String,
    /// Database port.
    pub port: u16,
    /// Database name.
    pub database: String,
    /// Login role, a member of `monitor_writer`.
    pub user: String,
    /// File holding the password.
    pub password_file: PathBuf,
    /// Raw samples older than this are removed.
    pub sample_keep_hours: u32,
    /// Most series sampled per poll. 0 stores no samples.
    pub max_sample_series: usize,
    /// One-minute summaries older than this are removed.
    pub summary_keep_days: u32,
    /// Most series summarized per minute. 0 stores no summaries.
    pub max_summary_series: usize,
}

/// One service to poll.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// Service name, used as the `target` label.
    pub name: String,
    /// Its loopback metrics address.
    pub address: SocketAddr,
    /// Kafka partitions it reads: every partition for the worker, its own share for a writer shard.
    pub partitions: u32,
}

/// Validated monitor settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MonitorSettings {
    /// The monitor's own loopback endpoint.
    pub listen: SocketAddr,
    /// Time between polls.
    pub poll: Duration,
    /// Longest wait for one request step.
    pub timeout: Duration,
    /// Largest answer read from one service.
    pub max_scrape_bytes: usize,
    /// Most series held in total.
    pub max_series: usize,
    /// Filesystems whose space is read.
    pub disk_paths: Vec<PathBuf>,
    /// Receiver groups in `monitoring.notify_groups`.
    pub notify_groups: BTreeSet<String>,
    /// Alert history, if `monitor.history` is set.
    pub history: Option<HistorySettings>,
    /// Alert email, if `monitor.email` is set.
    pub email: Option<EmailSettings>,
    /// Addresses of each receiver group.
    pub recipients: BTreeMap<String, Vec<String>>,
    /// The Unix socket for operator commands, if set.
    pub control_socket: Option<PathBuf>,
    /// Services to poll.
    pub targets: Vec<Target>,
}

/// An address with no characters that could change an SMTP command or a mail header.
fn address_is_plain(address: &str) -> bool {
    let mut parts = address.split('@');
    let (Some(local), Some(domain), None) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let allowed = |c: char| c.is_ascii_alphanumeric() || "._+-".contains(c);
    address.len() <= 254
        && !local.is_empty()
        && !domain.is_empty()
        && local.chars().all(allowed)
        && domain.chars().all(allowed)
}

fn loopback(text: &str, what: &str) -> Result<SocketAddr, MonitorError> {
    let address: SocketAddr = text
        .parse()
        .map_err(|e| MonitorError::Config(format!("invalid {what}: {e}")))?;
    if !address.ip().is_loopback() {
        return Err(MonitorError::Config(format!("{what} must be loopback")));
    }
    Ok(address)
}

impl MonitorSettings {
    /// Builds the settings from the text of `platform.yaml`.
    ///
    /// # Errors
    /// Fails on a missing `monitor` section, a non-loopback address or an unusable limit.
    pub fn parse(text: &str) -> Result<Self, MonitorError> {
        let doc: Doc = serde_yaml_ng::from_str(text)
            .map_err(|e| MonitorError::Config(format!("invalid platform config: {e}")))?;
        let m = doc.monitor.ok_or_else(|| {
            MonitorError::Config("the platform config has no monitor section".to_owned())
        })?;
        if !(1..=3600).contains(&m.poll_seconds) {
            return Err(MonitorError::Config(
                "monitor.poll_seconds must be 1 to 3600".to_owned(),
            ));
        }
        let poll = Duration::from_secs(m.poll_seconds);
        let timeout = Duration::from_millis(m.scrape_timeout_ms);
        if timeout.is_zero() || timeout >= poll {
            return Err(MonitorError::Config(
                "monitor.scrape_timeout_ms must be positive and below the poll interval".to_owned(),
            ));
        }
        if m.max_scrape_bytes < 1024 || m.max_series == 0 {
            return Err(MonitorError::Config(
                "monitor.max_scrape_bytes and max_series are too small".to_owned(),
            ));
        }
        let partitions = doc.kafka.map_or(0, |k| k.partitions);
        let shards = doc.segments.writer_shards;
        let mut targets = Vec::new();
        if let Some(forward) = doc.forward {
            targets.push(Target {
                name: "isp-forward".to_owned(),
                address: loopback(&forward.metrics_listen, "forward.metrics_listen")?,
                partitions: 0,
            });
        }
        if let Some(worker) = doc.worker {
            targets.push(Target {
                name: "isp-ingest-worker".to_owned(),
                address: loopback(&worker.metrics_listen, "worker.metrics_listen")?,
                partitions,
            });
        }
        if let Some(writer) = doc.writer_service {
            let base = loopback(&writer.metrics_listen, "writer_service.metrics_listen")?;
            for shard in 0..shards {
                let port = u16::try_from(u32::from(base.port()) + shard).map_err(|_| {
                    MonitorError::Config("writer metrics port is out of range".to_owned())
                })?;
                let mut address = base;
                address.set_port(port);
                targets.push(Target {
                    name: format!("isp-segment-writer@{shard}"),
                    address,
                    // A shard owns the partitions p with p mod writer_shards == shard.
                    partitions: (0..partitions).filter(|p| p % shards == shard).count() as u32,
                });
            }
        }
        if let Some(store) = doc.quarantine_store {
            targets.push(Target {
                name: "isp-quarantine-store".to_owned(),
                address: loopback(&store.metrics_listen, "quarantine_store.metrics_listen")?,
                // It reads every partition of quarantine.events, which ends each in a commit marker.
                partitions,
            });
        }
        if let Some(search) = doc.search {
            targets.push(Target {
                name: "isp-search".to_owned(),
                address: loopback(&search.metrics_listen, "search.metrics_listen")?,
                partitions: 0,
            });
        }
        if let Some(api) = doc.api {
            targets.push(Target {
                name: "isp-api".to_owned(),
                address: loopback(&api.metrics_listen, "api.metrics_listen")?,
                partitions: 0,
            });
        }
        if targets.is_empty() {
            return Err(MonitorError::Config(
                "no service to monitor: configure forward, worker or writer_service".to_owned(),
            ));
        }
        let history = match (m.history, doc.catalog) {
            (None, _) => None,
            (Some(_), None) => {
                return Err(MonitorError::Config(
                    "monitor.history needs the catalog section".to_owned(),
                ));
            }
            (Some(h), Some(c)) => {
                let local = c.host == "localhost"
                    || c.host
                        .parse::<std::net::IpAddr>()
                        .is_ok_and(|ip| ip.is_loopback());
                if !local || c.sslmode != "disable" {
                    return Err(MonitorError::Config(
                        "monitor.history needs a loopback catalog with sslmode disable; TLS is not built yet"
                            .to_owned(),
                    ));
                }
                Some(HistorySettings {
                    host: c.host,
                    port: c.port,
                    database: c.database,
                    user: h.user,
                    password_file: h.password_file,
                    sample_keep_hours: h.sample_keep_hours.unwrap_or(48),
                    max_sample_series: h.max_sample_series.unwrap_or(5000),
                    summary_keep_days: h.summary_keep_days.unwrap_or(30),
                    max_summary_series: h.max_summary_series.unwrap_or(2000),
                })
            }
        };
        let email = match m.email {
            None => None,
            Some(e) => {
                if !address_is_plain(&e.from) {
                    return Err(MonitorError::Config(
                        "monitor.email.from is not a plain address".to_owned(),
                    ));
                }
                if jiff::tz::TimeZone::get(&e.timezone).is_err() {
                    return Err(MonitorError::Config(format!(
                        "monitor.email.timezone {} is unknown",
                        e.timezone
                    )));
                }
                let timeout = Duration::from_millis(e.timeout_ms);
                if timeout.is_zero() || timeout > Duration::from_secs(60) {
                    return Err(MonitorError::Config(
                        "monitor.email.timeout_ms must be 1 to 60000".to_owned(),
                    ));
                }
                let groups: BTreeSet<&String> = doc
                    .monitoring
                    .as_ref()
                    .map(|m| m.notify_groups.keys().collect())
                    .unwrap_or_default();
                if let Some(bad) = e.start_notify.iter().find(|g| !groups.contains(g)) {
                    return Err(MonitorError::Config(format!(
                        "monitor.email.start_notify names {bad}, which is not in monitoring.notify_groups"
                    )));
                }
                Some(EmailSettings {
                    smtp: loopback(&e.smtp, "monitor.email.smtp")?,
                    from: e.from,
                    timeout,
                    timezone: e.timezone,
                    start_notify: e.start_notify,
                })
            }
        };
        let recipients: BTreeMap<String, Vec<String>> = doc
            .monitoring
            .as_ref()
            .map(|m| m.notify_groups.clone())
            .unwrap_or_default();
        if let Some(bad) = recipients.values().flatten().find(|a| !address_is_plain(a)) {
            return Err(MonitorError::Config(format!(
                "monitoring.notify_groups holds an address that is not plain: {bad}"
            )));
        }
        Ok(Self {
            control_socket: m.control_socket,
            email,
            recipients,
            history,
            listen: loopback(&m.listen, "monitor.listen")?,
            poll,
            timeout,
            max_scrape_bytes: m.max_scrape_bytes,
            max_series: m.max_series,
            disk_paths: m.disk_paths,
            notify_groups: doc
                .monitoring
                .as_ref()
                .map(|m| m.notify_groups.keys().cloned().collect())
                .unwrap_or_default(),
            targets,
        })
    }

    /// Loads `platform.yaml`.
    ///
    /// # Errors
    /// Fails if the file is unreadable or invalid.
    pub fn load(path: &Path) -> Result<Self, MonitorError> {
        let unreadable = |e: std::io::Error| {
            MonitorError::Config(format!("cannot read {}: {e}", path.display()))
        };
        if std::fs::metadata(path).map_err(unreadable)?.len() > MAX_CONFIG_BYTES {
            return Err(MonitorError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        // The whole file must pass its JSON Schema, like every other service's config.
        inventory::PlatformSettings::load(path).map_err(|e| MonitorError::Config(e.to_string()))?;
        Self::parse(&std::fs::read_to_string(path).map_err(unreadable)?)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    const BASE: &str = "
forward: {metrics_listen: '127.0.0.1:9598'}
worker: {metrics_listen: '127.0.0.1:9599'}
writer_service: {metrics_listen: '127.0.0.1:9610'}
segments: {writer_shards: 3}
kafka: {partitions: 8}
monitoring: {notify_groups: {noc: [noc@isp.example]}}
";

    fn with_monitor(extra: &str) -> String {
        format!(
            "{BASE}monitor: {{listen: '127.0.0.1:9620', poll_seconds: 15, scrape_timeout_ms: 2000, \
             max_scrape_bytes: 4194304, max_series: 50000, disk_paths: ['/', '/data/parquet']{extra}}}\n"
        )
    }

    #[test]
    fn targets_come_from_the_services_own_settings() {
        let settings = MonitorSettings::parse(&with_monitor("")).expect("settings");
        let names: Vec<(&str, u16, u32)> = settings
            .targets
            .iter()
            .map(|t| (t.name.as_str(), t.address.port(), t.partitions))
            .collect();
        assert_eq!(
            names,
            [
                ("isp-forward", 9598, 0),
                ("isp-ingest-worker", 9599, 8),
                ("isp-segment-writer@0", 9610, 3),
                ("isp-segment-writer@1", 9611, 3),
                ("isp-segment-writer@2", 9612, 2)
            ]
        );
        assert_eq!(settings.notify_groups, BTreeSet::from(["noc".to_owned()]));
        assert_eq!(settings.history, None);
        // Part 2.3b3: isp-search from its own search.metrics_listen, loopback only.
        let search = with_monitor("") + "search: {metrics_listen: '127.0.0.1:9640'}\n";
        let settings_with_search = MonitorSettings::parse(&search).expect("search");
        let last = settings_with_search.targets.last().expect("a target");
        assert_eq!(
            (last.name.as_str(), last.address.port()),
            ("isp-search", 9640)
        );
        assert!(
            MonitorSettings::parse(&search.replace("127.0.0.1:9640", "192.0.2.1:9640")).is_err()
        );
        // Part 2.4a2a: isp-api from its own api.metrics_listen (its monitoring listener, never its API one).
        let api = search.clone()
            + "api: {listen: '127.0.0.1:9660', metrics_listen: '127.0.0.1:9650', log_level: info}\n";
        let settings_with_api = MonitorSettings::parse(&api).expect("api");
        let last = settings_with_api.targets.last().expect("a target");
        assert_eq!((last.name.as_str(), last.address.port()), ("isp-api", 9650));
        assert!(
            MonitorSettings::parse(&api.replace("127.0.0.1:9650", "[2001:db8::1]:9650")).is_err()
        );
        let catalog =
            "catalog: {host: 127.0.0.1, port: 5432, database: isp_log_catalog, sslmode: disable}\n";
        let history = ", history: {user: isp_log_monitor, password_file: /run/monitor-password}";
        let with_history = format!("{}{catalog}", with_monitor(history));
        let settings = MonitorSettings::parse(&with_history).expect("history");
        let h = settings.history.expect("history settings");
        assert_eq!((h.user.as_str(), h.port), ("isp_log_monitor", 5432));
        assert_eq!((h.sample_keep_hours, h.max_sample_series), (48, 5000));
        assert_eq!((h.summary_keep_days, h.max_summary_series), (30, 2000));
        let email = ", email: {smtp: '127.0.0.1:2525', from: monitor@isp.example, timeout_ms: 5000, \
                     timezone: Asia/Karachi}";
        let settings = MonitorSettings::parse(&with_monitor(email)).expect("email");
        assert_eq!(settings.email.expect("email").smtp.port(), 2525);
        assert_eq!(settings.recipients["noc"], ["noc@isp.example"]);
        for bad in [
            email.replace("127.0.0.1:2525", "192.0.2.1:25"),
            email.replace("monitor@isp.example", "a>b@isp.example"),
            email.replace("Asia/Karachi", "Mars/Olympus"),
            email.replace("5000", "0"),
            email.replace(
                "timezone: Asia/Karachi",
                "timezone: Asia/Karachi, start_notify: [nobody]",
            ),
        ] {
            assert!(
                MonitorSettings::parse(&with_monitor(&bad)).is_err(),
                "{bad}"
            );
        }
        let injected = with_monitor(email).replace("[noc@isp.example]", "['noc@isp.example>,x@y']");
        assert!(MonitorSettings::parse(&injected).is_err());
        // No catalog section, or a remote one without TLS: refused.
        assert!(MonitorSettings::parse(&with_monitor(history)).is_err());
        assert!(
            MonitorSettings::parse(&with_history.replace("127.0.0.1, port", "db.invalid, port"))
                .is_err()
        );
        assert_eq!(settings.poll, Duration::from_secs(15));
    }

    #[test]
    fn unsafe_or_unusable_settings_are_refused() {
        for bad in [
            with_monitor("").replace("127.0.0.1:9620", "0.0.0.0:9620"),
            with_monitor("").replace("scrape_timeout_ms: 2000", "scrape_timeout_ms: 20000"),
            with_monitor("").replace("poll_seconds: 15", "poll_seconds: 0"),
            with_monitor("").replace("max_series: 50000", "max_series: 0"),
            BASE.to_owned(),
        ] {
            assert!(MonitorSettings::parse(&bad).is_err(), "{bad}");
        }
    }
}
