//! `isp-search`'s settings: the `search` section of `platform.yaml`, after the file has passed its JSON Schema, with
//! the catalog's host and database and the data root from their own sections.

use std::fs::File;
use std::io::Read;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use catalog::CatalogConfig;
use search_core::{CacheLimits, ScrubLimits, SearchLimits};
use serde::Deserialize;

use crate::ServiceError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
/// Longest socket path a `sockaddr_un` holds, without its terminating zero.
const MAX_SOCKET_PATH_BYTES: usize = 107;

#[derive(Deserialize)]
struct Doc {
    search: Option<SearchDoc>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchDoc {
    socket_path: PathBuf,
    allowed_uids: Vec<u32>,
    user: String,
    password_file: PathBuf,
    max_concurrent_searches: usize,
    queue_wait_ms: u64,
    max_connections: usize,
    max_request_bytes: usize,
    default_tolerance_seconds: u32,
    max_tolerance_seconds: u32,
    max_rows: u32,
    max_read_mib: u64,
    timeout_seconds: u64,
    max_segments: u32,
    max_session_hours: u32,
    page_index_cache_mib: u64,
    metrics_listen: SocketAddr,
    scrub: ScrubDoc,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScrubDoc {
    pause_seconds: u64,
    mib_per_second: u64,
    max_pass_gib: u64,
}

/// Validated settings of `isp-search`.
#[derive(Debug, Clone)]
pub struct SearchSettings {
    /// The Unix socket `isp-api` connects to.
    pub socket_path: PathBuf,
    /// Callers allowed by uid, checked with `SO_PEERCRED`. Only `isp-api`'s account in production.
    pub allowed_uids: Vec<u32>,
    /// The catalog, as `search.user` (a member of `search_reader`, migration 16), and the data root.
    pub catalog: CatalogConfig,
    /// Searches running at once; each holds one catalog connection.
    pub max_concurrent_searches: usize,
    /// How long a search waits for a free slot before the answer is `busy`.
    pub queue_wait: Duration,
    /// Open connections at once; more are answered `busy` at once.
    pub max_connections: usize,
    /// Largest request body.
    pub max_request_bytes: usize,
    /// Limits of every search.
    pub limits: SearchLimits,
    /// The page-index cache.
    pub cache: CacheLimits,
    /// `/metrics`, `/health` and `/ready` for `isp-monitor`, on loopback only (part 2.3b3).
    pub metrics_listen: SocketAddr,
    /// The scrub's pause between one pass's end and the next one's start; the first starts at once.
    pub scrub_pause: Duration,
    /// The scrub's rate and bytes per pass.
    pub scrub: ScrubLimits,
}

impl SearchSettings {
    /// Loads and checks the settings.
    ///
    /// # Errors
    /// An unreadable or invalid file, a missing `search` section or a value out of range.
    pub fn load(path: &Path) -> Result<Self, ServiceError> {
        let mut catalog =
            CatalogConfig::load(path).map_err(|e| ServiceError::Config(e.to_string()))?;
        let unreadable = |e: std::io::Error| {
            ServiceError::Config(format!("cannot read {}: {e}", path.display()))
        };
        let mut text = String::new();
        File::open(path)
            .map_err(unreadable)?
            .take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut text)
            .map_err(unreadable)?;
        if text.len() as u64 > MAX_CONFIG_BYTES {
            return Err(ServiceError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        let doc: Doc = serde_yaml_ng::from_str(&text)
            .map_err(|e| ServiceError::Config(format!("invalid {}: {e}", path.display())))?;
        let s = doc.search.ok_or_else(|| {
            ServiceError::Config(format!("{} has no search section", path.display()))
        })?;
        catalog.user = s.user;
        catalog.password_file = s.password_file;
        let settings = Self {
            socket_path: s.socket_path,
            allowed_uids: s.allowed_uids,
            catalog,
            max_concurrent_searches: s.max_concurrent_searches,
            queue_wait: Duration::from_millis(s.queue_wait_ms),
            max_connections: s.max_connections,
            max_request_bytes: s.max_request_bytes,
            limits: SearchLimits {
                default_tolerance_seconds: s.default_tolerance_seconds,
                max_tolerance_seconds: s.max_tolerance_seconds,
                max_rows: s.max_rows,
                max_read_bytes: s.max_read_mib.saturating_mul(MIB),
                timeout: Duration::from_secs(s.timeout_seconds),
                max_segments: s.max_segments,
                max_session_seconds: s.max_session_hours.saturating_mul(3600),
            },
            cache: CacheLimits {
                max_bytes: s.page_index_cache_mib.saturating_mul(MIB),
                ..CacheLimits::default()
            },
            metrics_listen: s.metrics_listen,
            scrub_pause: Duration::from_secs(s.scrub.pause_seconds),
            scrub: ScrubLimits {
                bytes_per_second: s.scrub.mib_per_second.saturating_mul(MIB),
                max_bytes: s.scrub.max_pass_gib.saturating_mul(GIB),
                ..ScrubLimits::default()
            },
        };
        settings.validate()?;
        Ok(settings)
    }

    /// Checks what the JSON Schema cannot, and repeats its bounds for settings built in code.
    ///
    /// # Errors
    /// The first value out of range.
    pub fn validate(&self) -> Result<(), ServiceError> {
        let bad = |why: &str| Err(ServiceError::Config(format!("search: {why}")));
        let path = self.socket_path.as_os_str().len();
        if !self.socket_path.is_absolute() || path == 0 || path > MAX_SOCKET_PATH_BYTES {
            return bad("socket_path must be absolute and at most 107 bytes");
        }
        if self.allowed_uids.is_empty() || self.allowed_uids.len() > 16 {
            return bad("allowed_uids must list 1 to 16 uids");
        }
        if self.allowed_uids.contains(&0) {
            return bad("allowed_uids must not contain root (0)");
        }
        if !(1..=64).contains(&self.max_concurrent_searches) {
            return bad("max_concurrent_searches must be from 1 to 64");
        }
        if self.queue_wait > Duration::from_secs(30) {
            return bad("queue_wait_ms must be at most 30000");
        }
        if self.max_connections < self.max_concurrent_searches || self.max_connections > 1024 {
            return bad("max_connections must be from max_concurrent_searches to 1024");
        }
        if !(1024..=1024 * 1024).contains(&self.max_request_bytes) {
            return bad("max_request_bytes must be from 1024 to 1048576");
        }
        self.limits
            .validate()
            .map_err(|why| ServiceError::Config(format!("search: {why}")))?;
        if self.cache.max_bytes == 0 {
            return bad("page_index_cache_mib must be above 0");
        }
        if !self.metrics_listen.ip().is_loopback() || self.metrics_listen.port() == 0 {
            return bad("metrics_listen must be a loopback address with a port");
        }
        if !(Duration::from_secs(1)..=Duration::from_secs(7 * 86_400)).contains(&self.scrub_pause) {
            return bad("scrub.pause_seconds must be from 1 to 604800");
        }
        // 0 would mean no limit to the library; the service always keeps to a rate (ADR 0030 item 6).
        if !(MIB..=4096 * MIB).contains(&self.scrub.bytes_per_second) {
            return bad("scrub.mib_per_second must be from 1 to 4096");
        }
        if !(GIB..=65_536 * GIB).contains(&self.scrub.max_bytes) {
            return bad("scrub.max_pass_gib must be from 1 to 65536");
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn example() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs/platform.example.yaml")
    }

    #[test]
    fn the_example_loads_with_its_own_login_role() {
        let s = SearchSettings::load(&example()).expect("example");
        assert_eq!(s.socket_path, Path::new("/run/isp-search/search.sock"));
        assert_eq!(s.catalog.user, "isp_search");
        assert_ne!(
            s.catalog.password_file,
            Path::new("/etc/isp-log-platform/secrets/catalog-password")
        );
        assert_eq!(s.catalog.data_root, Path::new("/data/parquet"));
        assert_eq!(s.limits, SearchLimits::default());
        assert_eq!(s.cache, CacheLimits::default());
        assert_eq!(
            (s.max_concurrent_searches, s.queue_wait),
            (4, Duration::from_secs(2))
        );
        assert_eq!(s.metrics_listen.to_string(), "127.0.0.1:9640");
        assert_eq!(s.scrub_pause, Duration::from_secs(600));
        assert_eq!(
            (s.scrub.bytes_per_second, s.scrub.max_bytes),
            (32 * MIB, 64 * GIB),
            "the scrub's defaults of part 2.2b3"
        );
    }

    type Change = Box<dyn Fn(&mut SearchSettings)>;

    #[test]
    fn values_out_of_range_are_refused() {
        let good = SearchSettings::load(&example()).expect("example");
        let cases: Vec<(&str, Change)> = vec![
            (
                "relative socket",
                Box::new(|s| s.socket_path = PathBuf::from("search.sock")),
            ),
            (
                "long socket",
                Box::new(|s| s.socket_path = PathBuf::from(format!("/{}", "s".repeat(107)))),
            ),
            ("no uids", Box::new(|s| s.allowed_uids.clear())),
            ("root", Box::new(|s| s.allowed_uids.push(0))),
            ("no slots", Box::new(|s| s.max_concurrent_searches = 0)),
            (
                "long wait",
                Box::new(|s| s.queue_wait = Duration::from_secs(31)),
            ),
            ("few connections", Box::new(|s| s.max_connections = 3)),
            ("tiny body", Box::new(|s| s.max_request_bytes = 10)),
            (
                "tolerance",
                Box::new(|s| s.limits.max_tolerance_seconds = 3601),
            ),
            (
                "timeout",
                Box::new(|s| s.limits.timeout = Duration::from_secs(121)),
            ),
            ("no cache", Box::new(|s| s.cache.max_bytes = 0)),
            (
                "metrics off loopback",
                Box::new(|s| s.metrics_listen = "0.0.0.0:9640".parse().expect("address")),
            ),
            (
                "metrics without a port",
                Box::new(|s| s.metrics_listen = "127.0.0.1:0".parse().expect("address")),
            ),
            ("no pause", Box::new(|s| s.scrub_pause = Duration::ZERO)),
            ("unpaced scrub", Box::new(|s| s.scrub.bytes_per_second = 0)),
            ("empty pass", Box::new(|s| s.scrub.max_bytes = MIB)),
            (
                "session",
                Box::new(|s| s.limits.max_session_seconds = 7 * 86_400 + 1),
            ),
        ];
        for (name, change) in cases {
            let mut s = good.clone();
            change(&mut s);
            assert!(s.validate().is_err(), "{name}");
        }
        assert!(good.validate().is_ok());
    }
}
