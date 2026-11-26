//! One poll: every service's `/metrics` and `/ready`, and the space on every configured filesystem.
//! The results feed the store, the monitor's own metrics and the rules (`checks`).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::Instant;

use crate::parse::{Limits, parse};
use crate::scrape::get;
use crate::settings::MonitorSettings;
use crate::store::Store;

/// The state of one service after the last poll.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TargetState {
    /// `/metrics` answered 200 and was read.
    pub up: bool,
    /// `/ready` answered 200.
    pub ready: bool,
    /// What `/ready` said when it was not 200, or why the request failed.
    pub ready_reason: String,
    /// Successful scrapes.
    pub scrapes_ok: u64,
    /// Failed scrapes.
    pub scrapes_failed: u64,
    /// Lines that broke the format.
    pub malformed: u64,
    /// Series in the last scrape.
    pub series: u64,
    /// When `/metrics` last answered, in milliseconds since the epoch. 0 means never.
    pub last_ok_ms: i64,
    /// Kafka partitions this service reads, from the settings.
    pub partitions: u32,
}

/// Space on one filesystem.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct DiskState {
    /// Percent used, as `df` shows it.
    pub used_percent: f64,
    /// Bytes available to ordinary users.
    pub free_bytes: u64,
    /// Percent of inodes used.
    pub inodes_used_percent: f64,
}

/// The collector and everything it has read.
pub struct Collector {
    settings: MonitorSettings,
    limits: Limits,
    store: Store,
    targets: BTreeMap<String, TargetState>,
    disks: BTreeMap<PathBuf, Option<DiskState>>,
    disk_errors: BTreeMap<PathBuf, u64>,
    polls: u64,
    refused: u64,
    restarts: u64,
    last_poll_ms: u64,
}

/// Space on the filesystem holding `path`.
fn disk_state(path: &Path) -> Option<DiskState> {
    let stats = rustix::fs::statvfs(path).ok()?;
    let used = stats.f_blocks.saturating_sub(stats.f_bfree);
    let visible = used.saturating_add(stats.f_bavail);
    let percent = |part: u64, whole: u64| {
        if whole == 0 {
            0.0
        } else {
            // Precision loss is irrelevant for a percentage.
            #[allow(clippy::cast_precision_loss)]
            let value = part as f64 * 100.0 / whole as f64;
            (value * 10.0).round() / 10.0
        }
    };
    Some(DiskState {
        used_percent: percent(used, visible),
        free_bytes: stats.f_bavail.saturating_mul(stats.f_frsize),
        inodes_used_percent: percent(stats.f_files.saturating_sub(stats.f_ffree), stats.f_files),
    })
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

impl Collector {
    /// A collector for the configured targets.
    #[must_use]
    pub fn new(settings: MonitorSettings) -> Self {
        let targets = settings
            .targets
            .iter()
            .map(|t| {
                let state = TargetState {
                    partitions: t.partitions,
                    ..TargetState::default()
                };
                (t.name.clone(), state)
            })
            .collect();
        let disks = settings
            .disk_paths
            .iter()
            .map(|p| (p.clone(), None))
            .collect();
        Self {
            store: Store::new(settings.max_series),
            limits: Limits {
                max_series: settings.max_series,
                ..Limits::default()
            },
            settings,
            targets,
            disks,
            disk_errors: BTreeMap::new(),
            polls: 0,
            refused: 0,
            restarts: 0,
            last_poll_ms: 0,
        }
    }

    /// Polls every target and filesystem once. `now_ms` stamps the readings.
    pub fn poll(&mut self, now_ms: i64) {
        let started = Instant::now();
        let (timeout, max_bytes) = (self.settings.timeout, self.settings.max_scrape_bytes);
        for target in self.settings.targets.clone() {
            let state = self.targets.entry(target.name.clone()).or_default();
            match get(target.address, "/metrics", timeout, max_bytes) {
                Ok(response) if response.status == 200 => {
                    let parsed = parse(&response.body, &self.limits);
                    state.up = true;
                    state.last_ok_ms = now_ms;
                    state.scrapes_ok += 1;
                    state.malformed += parsed.malformed;
                    state.series = parsed.samples.len() as u64;
                    self.refused += parsed.refused;
                    let counts = self.store.update(&target.name, parsed.samples, now_ms);
                    self.refused += counts.refused;
                    self.restarts += counts.restarts;
                }
                Ok(_) | Err(_) => {
                    state.up = false;
                    state.scrapes_failed += 1;
                }
            }
            match get(target.address, "/ready", timeout, 4096) {
                Ok(response) => {
                    state.ready = response.status == 200;
                    state.ready_reason = if state.ready {
                        String::new()
                    } else {
                        response.body.trim().chars().take(200).collect()
                    };
                }
                Err(error) => {
                    state.ready = false;
                    state.ready_reason = error.to_string();
                }
            }
        }
        for path in self.settings.disk_paths.clone() {
            let state = disk_state(&path);
            if state.is_none() {
                *self.disk_errors.entry(path.clone()).or_default() += 1;
            }
            self.disks.insert(path, state);
        }
        self.polls += 1;
        self.last_poll_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    }

    /// The state of one service.
    #[must_use]
    pub fn target(&self, name: &str) -> Option<&TargetState> {
        self.targets.get(name)
    }

    /// Every service's state.
    #[must_use]
    pub fn targets(&self) -> &BTreeMap<String, TargetState> {
        &self.targets
    }

    /// Every configured disk path, and its space if it could be read.
    #[must_use]
    pub fn disks(&self) -> &BTreeMap<PathBuf, Option<DiskState>> {
        &self.disks
    }

    /// Everything read so far.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.store
    }

    /// The monitor's own metrics, in the same plain-text format as every other service.
    #[must_use]
    pub fn render(&self, ready: bool) -> String {
        let mut out = String::with_capacity(4096);
        let mut line = |text: String| {
            out.push_str(&text);
            out.push('\n');
        };
        line(format!("isp_monitor_polls_total {}", self.polls));
        line(format!("isp_monitor_series {}", self.store.len()));
        line(format!("isp_monitor_series_refused_total {}", self.refused));
        line(format!(
            "isp_monitor_counter_restarts_total {}",
            self.restarts
        ));
        line(format!(
            "isp_monitor_last_poll_milliseconds {}",
            self.last_poll_ms
        ));
        line(format!("isp_monitor_ready {}", u8::from(ready)));
        line(format!(
            "isp_monitor_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        ));
        for (name, t) in &self.targets {
            let target = escape(name);
            line(format!(
                "isp_monitor_target_up{{target=\"{target}\"}} {}",
                u8::from(t.up)
            ));
            line(format!(
                "isp_monitor_target_ready{{target=\"{target}\"}} {}",
                u8::from(t.ready)
            ));
            line(format!(
                "isp_monitor_target_series{{target=\"{target}\"}} {}",
                t.series
            ));
            line(format!(
                "isp_monitor_scrapes_total{{target=\"{target}\",result=\"ok\"}} {}",
                t.scrapes_ok
            ));
            line(format!(
                "isp_monitor_scrapes_total{{target=\"{target}\",result=\"failed\"}} {}",
                t.scrapes_failed
            ));
            line(format!(
                "isp_monitor_malformed_lines_total{{target=\"{target}\"}} {}",
                t.malformed
            ));
        }
        for (path, state) in &self.disks {
            let mount = escape(&path.display().to_string());
            if let Some(d) = state {
                line(format!(
                    "isp_monitor_disk_used_percent{{mount=\"{mount}\"}} {}",
                    d.used_percent
                ));
                line(format!(
                    "isp_monitor_disk_free_bytes{{mount=\"{mount}\"}} {}",
                    d.free_bytes
                ));
                line(format!(
                    "isp_monitor_inodes_used_percent{{mount=\"{mount}\"}} {}",
                    d.inodes_used_percent
                ));
            }
            line(format!(
                "isp_monitor_disk_errors_total{{mount=\"{mount}\"}} {}",
                self.disk_errors.get(path).copied().unwrap_or(0)
            ));
        }
        out
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::Duration;

    use super::*;
    use crate::parse::Limits;
    use crate::settings::Target;

    /// A fake service: `/metrics` answers `body`, and `/ready` answers `ready`.
    fn fake(body: &'static str, ready: u16) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut stream = stream;
                let mut head = [0u8; 512];
                let read = stream.read(&mut head).unwrap_or(0);
                let request =
                    String::from_utf8_lossy(head.get(..read).unwrap_or_default()).to_string();
                let (status, text) = if request.starts_with("GET /ready") {
                    (
                        ready,
                        if ready == 200 {
                            "ready\n"
                        } else {
                            "catalog unreachable\n"
                        },
                    )
                } else {
                    (200, body)
                };
                let _ = stream.write_all(
                    format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\n\r\n{text}",
                        text.len()
                    )
                    .as_bytes(),
                );
            }
        });
        address
    }

    fn settings(targets: Vec<Target>) -> MonitorSettings {
        MonitorSettings {
            listen: "127.0.0.1:9620".parse().expect("listen"),
            poll: Duration::from_secs(15),
            timeout: Duration::from_secs(2),
            max_scrape_bytes: 1 << 20,
            max_series: 1000,
            disk_paths: vec![PathBuf::from("/"), PathBuf::from("/no/such/mount")],
            notify_groups: std::collections::BTreeSet::new(),
            email: None,
            recipients: BTreeMap::new(),
            control_socket: None,
            history: None,
            targets,
        }
    }

    #[test]
    fn a_poll_reads_metrics_readiness_and_disks() {
        let worker = fake("isp_worker_records_total 10\nbroken line\n", 200);
        let writer = fake("isp_writer_rows_committed_total 4\n", 503);
        let mut collector = Collector::new(settings(vec![
            Target {
                name: "isp-ingest-worker".to_owned(),
                address: worker,
                partitions: 0,
            },
            Target {
                name: "isp-segment-writer@0".to_owned(),
                address: writer,
                partitions: 0,
            },
            Target {
                name: "isp-forward".to_owned(),
                address: TcpListener::bind("127.0.0.1:0")
                    .expect("bind")
                    .local_addr()
                    .expect("closed port"),
                partitions: 0,
            },
        ]));
        collector.poll(1);
        let worker_state = collector.target("isp-ingest-worker").expect("worker");
        assert!(worker_state.up && worker_state.ready && worker_state.last_ok_ms == 1);
        assert_eq!((worker_state.series, worker_state.malformed), (1, 1));
        let writer_state = collector.target("isp-segment-writer@0").expect("writer");
        assert!(writer_state.up && !writer_state.ready);
        assert_eq!(writer_state.ready_reason, "catalog unreachable");
        let forward = collector.target("isp-forward").expect("forward");
        assert!(!forward.up && !forward.ready && forward.scrapes_failed == 1);

        let text = collector.render(true);
        for want in [
            "isp_monitor_target_up{target=\"isp-ingest-worker\"} 1",
            "isp_monitor_target_ready{target=\"isp-segment-writer@0\"} 0",
            "isp_monitor_target_up{target=\"isp-forward\"} 0",
            "isp_monitor_disk_errors_total{mount=\"/no/such/mount\"} 1",
            "isp_monitor_disk_used_percent{mount=\"/\"}",
            "isp_monitor_series 2",
        ] {
            assert!(text.contains(want), "missing {want} in\n{text}");
        }
        // The monitor's own output must read back with its own parser.
        assert_eq!(parse(&text, &Limits::default()).malformed, 0);
    }
}
