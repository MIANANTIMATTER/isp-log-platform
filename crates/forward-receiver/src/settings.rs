//! The `forward:` and `ingest.collector_id` settings from `platform.yaml`.

use std::fs;
use std::net::SocketAddr;
use std::path::Path;

use common::validation::is_ident;
use serde::Deserialize;

use crate::ForwardError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

#[derive(Deserialize)]
struct RawFile {
    ingest: RawIngest,
    forward: RawForward,
}

#[derive(Deserialize)]
struct RawIngest {
    collector_id: String,
}

#[derive(Deserialize)]
struct RawForward {
    listen: String,
    metrics_listen: String,
    max_connections: usize,
    max_body_bytes: usize,
    max_batch_lines: usize,
    recent_ids: usize,
    inventory_reload_seconds: u64,
}

/// Validated receiver settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardSettings {
    /// This collector's id.
    pub collector_id: String,
    /// Loopback address for rsyslog.
    pub listen: SocketAddr,
    /// Loopback address for metrics.
    pub metrics_listen: SocketAddr,
    /// Connections served at once.
    pub max_connections: usize,
    /// Largest request body.
    pub max_body_bytes: usize,
    /// Most lines in one request.
    pub max_batch_lines: usize,
    /// Delivered ingest ids remembered.
    pub recent_ids: usize,
    /// How often the inventory file is checked.
    pub inventory_reload_seconds: u64,
}

impl ForwardSettings {
    /// The most lines that can be unacknowledged when the receiver stops. On start, this many
    /// records are read back from the end of each partition to recognize retries.
    #[must_use]
    pub fn recovery_lines_per_partition(&self) -> usize {
        self.max_connections.saturating_mul(self.max_batch_lines)
    }
}

fn loopback(text: &str, name: &str) -> Result<SocketAddr, ForwardError> {
    let address: SocketAddr = text
        .parse()
        .map_err(|_| ForwardError::Config(format!("forward.{name} is not an address")))?;
    if !address.ip().is_loopback() {
        return Err(ForwardError::Config(format!(
            "forward.{name} must be a loopback address"
        )));
    }
    Ok(address)
}

fn parse(text: &str) -> Result<ForwardSettings, ForwardError> {
    let raw: RawFile = serde_yaml_ng::from_str(text)
        .map_err(|e| ForwardError::Config(format!("platform config: {e}")))?;
    let f = raw.forward;
    if !is_ident(&raw.ingest.collector_id) {
        return Err(ForwardError::Config(
            "ingest.collector_id is invalid".to_owned(),
        ));
    }
    for (name, value, low, high) in [
        ("max_connections", f.max_connections, 1, 256),
        ("max_body_bytes", f.max_body_bytes, 4096, 256 * 1024 * 1024),
        ("max_batch_lines", f.max_batch_lines, 1, 1_000_000),
        ("recent_ids", f.recent_ids, 1024, 100_000_000),
    ] {
        if !(low..=high).contains(&value) {
            return Err(ForwardError::Config(format!(
                "forward.{name} must be {low} to {high}"
            )));
        }
    }
    if !(1..=86_400).contains(&f.inventory_reload_seconds) {
        return Err(ForwardError::Config(
            "forward.inventory_reload_seconds must be 1 to 86400".to_owned(),
        ));
    }
    let settings = ForwardSettings {
        collector_id: raw.ingest.collector_id,
        listen: loopback(&f.listen, "listen")?,
        metrics_listen: loopback(&f.metrics_listen, "metrics_listen")?,
        max_connections: f.max_connections,
        max_body_bytes: f.max_body_bytes,
        max_batch_lines: f.max_batch_lines,
        recent_ids: f.recent_ids,
        inventory_reload_seconds: f.inventory_reload_seconds,
    };
    if settings.listen == settings.metrics_listen {
        return Err(ForwardError::Config(
            "forward.listen and forward.metrics_listen must differ".to_owned(),
        ));
    }
    Ok(settings)
}

/// Loads the receiver settings.
///
/// # Errors
/// Fails if the file is unreadable or a value is out of range.
pub fn load(path: &Path) -> Result<ForwardSettings, ForwardError> {
    let failed = |e: std::io::Error| ForwardError::Config(format!("{}: {e}", path.display()));
    if fs::metadata(path).map_err(failed)?.len() > MAX_CONFIG_BYTES {
        return Err(ForwardError::Config(format!(
            "{} is too large",
            path.display()
        )));
    }
    parse(&fs::read_to_string(path).map_err(failed)?)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn text(listen: &str, connections: usize) -> String {
        format!(
            "ingest: {{ collector_id: collector-a }}\nforward:\n  listen: {listen}\n  metrics_listen: 127.0.0.1:9598\n  max_connections: {connections}\n  max_body_bytes: 16777216\n  max_batch_lines: 8192\n  recent_ids: 2000000\n  inventory_reload_seconds: 30\n"
        )
    }

    #[test]
    fn the_example_values_load() {
        let s = parse(&text("127.0.0.1:5514", 8)).expect("settings");
        assert_eq!(s.collector_id, "collector-a");
        assert_eq!(s.recovery_lines_per_partition(), 8 * 8192);
    }

    #[test]
    fn the_committed_example_loads() {
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/platform.example.yaml");
        let s = load(&path).expect("example");
        assert!(s.listen.ip().is_loopback());
    }

    #[test]
    fn a_non_loopback_listener_is_refused() {
        assert!(parse(&text("0.0.0.0:5514", 8)).is_err());
        assert!(parse(&text("192.0.2.1:5514", 8)).is_err());
    }

    #[test]
    fn unbounded_values_are_refused() {
        assert!(parse(&text("127.0.0.1:5514", 0)).is_err());
        assert!(parse(&text("127.0.0.1:5514", 100_000)).is_err());
        assert!(parse(&text("127.0.0.1:9598", 8)).is_err());
    }
}
