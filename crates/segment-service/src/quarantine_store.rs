//! The durable quarantine store (Step 1.10c2, ADR 0023): `quarantine.events` into quarantine files under
//! `storage.quarantine_root` and rows in the catalog, beyond Kafka's 168-hour retention.
//!
//! - **Exactly once.** Each checkpoint writes one file and then, in one PostgreSQL transaction, registers
//!   it with its records and moves the consumer offsets. A crash before the commit leaves the file
//!   unregistered; the next session moves it to `.superseded/` and reads its records again.
//! - **Never twice.** `quarantine_id` is unique. Records already stored (a second worker group, or a read
//!   after a lost commit answer) are counted as repeats and not written again.
//! - **Never lost.** A Kafka record that is not a valid `QuarantineRecord` is stored too, with its bytes,
//!   under the reason `UNSPECIFIED`. Offsets only move with the commit.
//! - **Disk.** Below `storage.min_free_space_percent` the store stops reading and waits. Kafka keeps the
//!   records for its retention, which the disk alert (ADR 0022) watches.
//! - **Never deletes** a file or a row.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fmt::Write as _;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use catalog::CatalogConfig;
use catalog::checkpoint::{CommitOutcome, load_progress, try_lock_shard};
use common::canonical::v1::{IngestRef, QuarantineRecord};
use kafka_io::KafkaSettings;
use kafka_io::metadata::topic_ids;
use kafka_io::metrics_http::{self, Endpoints, Status, sum_lag};
use postgres::Client;
use prost::Message as _;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::statistics::Statistics;
use rdkafka::{ClientConfig, ClientContext, Message, Offset, TopicPartitionList};
use segment_writer::manifest::{INPROGRESS_DIR, SUPERSEDED_DIR};
use segment_writer::quarantine::{StoredRecord, write_file};
use serde::Deserialize;

use crate::ServiceError;

const POLL: Duration = Duration::from_millis(100);
const SESSION_BACKOFF: Duration = Duration::from_secs(2);
const DISK_WAIT: Duration = Duration::from_secs(1);
const READY_LIMIT: Duration = Duration::from_secs(60);
const HEALTH_LIMIT: Duration = Duration::from_secs(600);
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
/// The store's name: file names start with it, and the catalog records it as the writer.
pub const STORE_WRITER: &str = "qs";

#[derive(Deserialize)]
struct Doc {
    storage: StorageDoc,
    quarantine_store: Option<StoreDoc>,
}

#[derive(Deserialize)]
struct StorageDoc {
    quarantine_root: PathBuf,
    min_free_space_percent: u64,
}

#[derive(Deserialize)]
struct StoreDoc {
    consumer_group: String,
    metrics_listen: String,
    checkpoint_seconds: u64,
    max_batch_records: usize,
    max_batch_bytes: usize,
}

/// Validated store settings.
#[derive(Debug, Clone)]
pub struct StoreSettings {
    /// Kafka connection and topics.
    pub kafka: KafkaSettings,
    /// Consumer group, the checkpoint owner.
    pub group: String,
    /// Metrics address.
    pub metrics_listen: SocketAddr,
    /// Most time between checkpoints.
    pub checkpoint: Duration,
    /// Most records in one file.
    pub max_batch_records: usize,
    /// Most payload bytes in one file.
    pub max_batch_bytes: usize,
    /// Quarantine files.
    pub root: PathBuf,
    /// Below this free percentage the store stops reading.
    pub min_free_space_percent: u64,
}

impl StoreSettings {
    /// Loads the `quarantine_store` and `storage` sections.
    ///
    /// # Errors
    /// Fails on an invalid file or a missing section.
    pub fn load(path: &Path) -> Result<Self, ServiceError> {
        let kafka = KafkaSettings::load(path)?;
        let unreadable = |e: std::io::Error| {
            ServiceError::Config(format!("cannot read {}: {e}", path.display()))
        };
        if fs::metadata(path).map_err(unreadable)?.len() > MAX_CONFIG_BYTES {
            return Err(ServiceError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        let doc: Doc = serde_yaml_ng::from_str(&fs::read_to_string(path).map_err(unreadable)?)
            .map_err(|e| ServiceError::Config(format!("invalid {}: {e}", path.display())))?;
        let s = doc.quarantine_store.ok_or_else(|| {
            ServiceError::Config(format!(
                "{} has no quarantine_store section",
                path.display()
            ))
        })?;
        let metrics_listen: SocketAddr = s.metrics_listen.parse().map_err(|e| {
            ServiceError::Config(format!("invalid quarantine_store.metrics_listen: {e}"))
        })?;
        if !metrics_listen.ip().is_loopback() {
            return Err(ServiceError::Config(
                "quarantine_store.metrics_listen must be loopback".to_owned(),
            ));
        }
        if s.checkpoint_seconds == 0 || s.max_batch_records == 0 || s.max_batch_bytes == 0 {
            return Err(ServiceError::Config(
                "quarantine_store checkpoint and batch limits must be positive".to_owned(),
            ));
        }
        Ok(Self {
            kafka,
            group: s.consumer_group,
            metrics_listen,
            checkpoint: Duration::from_secs(s.checkpoint_seconds),
            max_batch_records: s.max_batch_records,
            max_batch_bytes: s.max_batch_bytes,
            root: doc.storage.quarantine_root,
            min_free_space_percent: doc.storage.min_free_space_percent,
        })
    }
}

/// The store's counters.
#[derive(Debug, Default)]
pub struct StoreMetrics {
    received: AtomicU64,
    stored: AtomicU64,
    repeats: AtomicU64,
    undecodable: AtomicU64,
    files: AtomicU64,
    checkpoints: AtomicU64,
    disk_pause_seconds: AtomicU64,
    session_failures: AtomicU64,
    superseded_files: AtomicU64,
}

impl StoreMetrics {
    fn render(&self, lag: i64, ready: bool, root: &Path) -> String {
        let mut out = String::new();
        for (name, help, value) in [
            (
                "records_received",
                "Records read from quarantine.events",
                &self.received,
            ),
            (
                "records_stored",
                "Records written to quarantine files and the catalog",
                &self.stored,
            ),
            (
                "repeats",
                "Records already stored, not written again",
                &self.repeats,
            ),
            (
                "undecodable",
                "Kafka records that were not quarantine records, stored as UNSPECIFIED",
                &self.undecodable,
            ),
            (
                "files_committed",
                "Quarantine files registered",
                &self.files,
            ),
            ("checkpoints", "Committed checkpoints", &self.checkpoints),
            (
                "disk_pause_seconds",
                "Seconds spent waiting for free disk space",
                &self.disk_pause_seconds,
            ),
            (
                "session_failures",
                "Sessions that failed and resumed from the last checkpoint",
                &self.session_failures,
            ),
            (
                "superseded_files",
                "Unregistered files moved to .superseded after a crash",
                &self.superseded_files,
            ),
        ] {
            let _ = writeln!(
                out,
                "# HELP isp_quarantine_store_{name}_total {help}\n# TYPE isp_quarantine_store_{name}_total counter\n\
                 isp_quarantine_store_{name}_total {}",
                value.load(Ordering::Relaxed)
            );
        }
        let free = free_percent(root).unwrap_or(0);
        let _ = writeln!(
            out,
            "isp_quarantine_store_consumer_lag_records {lag}\nisp_quarantine_store_ready {}\n\
             isp_quarantine_store_disk_free_percent {free}\nisp_quarantine_store_build_info{{version=\"{}\"}} 1",
            u8::from(ready),
            env!("CARGO_PKG_VERSION")
        );
        out
    }
}

struct StoreContext {
    lag: Arc<AtomicI64>,
}

impl ClientContext for StoreContext {
    fn stats(&self, statistics: Statistics) {
        let lags = statistics
            .topics
            .values()
            .flat_map(|topic| topic.partitions.values().map(|p| p.consumer_lag));
        self.lag.store(sum_lag(lags), Ordering::Relaxed);
    }
}

impl ConsumerContext for StoreContext {}

fn free_percent(path: &Path) -> Result<u64, ServiceError> {
    let stats = rustix::fs::statvfs(path)
        .map_err(|e| ServiceError::Io(format!("cannot read free space: {e}")))?;
    if stats.f_blocks == 0 {
        return Ok(100);
    }
    Ok(u64::try_from(u128::from(stats.f_bavail) * 100 / u128::from(stats.f_blocks)).unwrap_or(100))
}

/// `YYYY/MM/DD` of a time in milliseconds since the epoch, in UTC.
fn day(ms: u128) -> String {
    let days = i64::try_from(ms / 86_400_000).unwrap_or(0);
    // Civil date from days since 1970-01-01 (H. Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}/{m:02}/{d:02}")
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}

/// One Kafka record as a stored record. Bytes that are not a quarantine record are kept as they are.
fn stored(
    payload: &[u8],
    topic: &str,
    topic_key: &str,
    partition: i32,
    offset: i64,
) -> (StoredRecord, bool) {
    let fallback_id = format!("kafka:{topic_key}/{partition}@{offset}");
    match QuarantineRecord::decode(payload) {
        Ok(mut record) => {
            if record.quarantine_id.is_empty() {
                record.quarantine_id = fallback_id;
            }
            let record = StoredRecord {
                record,
                topic: topic.to_owned(),
                partition,
                offset,
            };
            (record, false)
        }
        Err(error) => {
            let record = QuarantineRecord {
                quarantine_id: fallback_id,
                reason_detail: format!("not a valid quarantine record: {error}")
                    .chars()
                    .take(200)
                    .collect(),
                raw_payload: payload.to_vec(),
                raw_length: payload.len() as u64,
                ingest_ref: Some(IngestRef {
                    stream: format!("kafka:{topic_key}/{partition}"),
                    position: u64::try_from(offset).unwrap_or(0),
                }),
                ..QuarantineRecord::default()
            };
            let record = StoredRecord {
                record,
                topic: topic.to_owned(),
                partition,
                offset,
            };
            (record, true)
        }
    }
}

/// Moves this store's published but unregistered files, and its unfinished temporary files, to
/// `.superseded/<run>/`. Never deletes. Returns how many were moved.
fn sweep(root: &Path, registered: &BTreeSet<String>, run: &str) -> Result<u64, ServiceError> {
    let prefix = format!("{STORE_WRITER}-");
    let target = root.join(SUPERSEDED_DIR).join(run);
    let mut moved = 0;
    let mut move_one = |from: &Path, relative: &str| -> Result<(), ServiceError> {
        let to = target.join(relative);
        if let Some(parent) = to.parent() {
            fs::create_dir_all(parent).map_err(|e| {
                ServiceError::Io(format!("cannot create {}: {e}", parent.display()))
            })?;
        }
        fs::rename(from, &to)
            .map_err(|e| ServiceError::Io(format!("cannot move {}: {e}", from.display())))?;
        moved += 1;
        Ok(())
    };
    let list = |dir: &Path| -> Vec<PathBuf> {
        fs::read_dir(dir)
            .map(|entries| entries.flatten().map(|e| e.path()).collect())
            .unwrap_or_default()
    };
    let named = |path: &Path| {
        path.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with(&prefix))
    };
    for file in list(&root.join(INPROGRESS_DIR))
        .into_iter()
        .filter(|p| named(p))
    {
        let name = file
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("x")
            .to_owned();
        move_one(&file, &format!("{INPROGRESS_DIR}/{name}"))?;
    }
    let digits = |p: &Path, len: usize| {
        p.file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.len() == len && n.bytes().all(|b| b.is_ascii_digit()))
    };
    for year in list(root).into_iter().filter(|p| digits(p, 4)) {
        for month in list(&year).into_iter().filter(|p| digits(p, 2)) {
            for day_dir in list(&month).into_iter().filter(|p| digits(p, 2)) {
                for file in list(&day_dir).into_iter().filter(|p| named(p)) {
                    let relative = file
                        .strip_prefix(root)
                        .ok()
                        .and_then(|r| r.to_str())
                        .unwrap_or_default()
                        .to_owned();
                    if !registered.contains(&relative) {
                        move_one(&file, &relative)?;
                    }
                }
            }
        }
    }
    Ok(moved)
}

struct Session<'a> {
    settings: &'a StoreSettings,
    metrics: &'a StoreMetrics,
    status: &'a Status,
    client: Client,
    consumer: BaseConsumer<StoreContext>,
    topic_key: String,
    run: String,
    sequence: u64,
    batch: Vec<StoredRecord>,
    batch_bytes: usize,
    committed: BTreeMap<i32, i64>,
    next: BTreeMap<i32, i64>,
    last_checkpoint: Instant,
}

impl Session<'_> {
    fn due(&self) -> bool {
        self.batch.len() >= self.settings.max_batch_records
            || self.batch_bytes >= self.settings.max_batch_bytes
            || self.last_checkpoint.elapsed() >= self.settings.checkpoint
    }

    /// Writes and commits what was read. Returns false if the disk is too full to write now.
    fn checkpoint(&mut self) -> Result<bool, ServiceError> {
        self.last_checkpoint = Instant::now();
        // Commit the consumer's position, which is past the transaction commit markers it has read over, so a
        // caught-up store's offset stays valid after retention removes them (D-40).
        if let Ok(positions) = self.consumer.position() {
            for element in positions.elements() {
                if let (Offset::Offset(position), Some(next)) =
                    (element.offset(), self.next.get_mut(&element.partition()))
                    && position > *next
                {
                    *next = position;
                }
            }
        }
        if self.next == self.committed {
            return Ok(true);
        }
        if free_percent(&self.settings.root)? < self.settings.min_free_space_percent {
            self.status
                .set_not_ready("quarantine disk below min_free_space_percent; waiting");
            std::thread::sleep(DISK_WAIT);
            self.metrics
                .disk_pause_seconds
                .fetch_add(1, Ordering::Relaxed);
            return Ok(false);
        }
        let ids: Vec<String> = self
            .batch
            .iter()
            .map(|r| r.record.quarantine_id.clone())
            .collect();
        let known = catalog::quarantine::known_ids(&mut self.client, &ids)?;
        let mut seen = HashSet::new();
        let total = self.batch.len();
        let new: Vec<StoredRecord> = std::mem::take(&mut self.batch)
            .into_iter()
            .filter(|r| {
                !known.contains(&r.record.quarantine_id)
                    && seen.insert(r.record.quarantine_id.clone())
            })
            .collect();
        let repeats = (total - new.len()) as u64;
        let file = if new.is_empty() {
            None
        } else {
            self.sequence += 1;
            let name = format!("{STORE_WRITER}-{}-{:06}", self.run, self.sequence);
            Some(write_file(
                &self.settings.root,
                &day(now_ms()),
                &name,
                STORE_WRITER,
                &new,
            )?)
        };
        let advanced: BTreeMap<i32, i64> = self
            .next
            .iter()
            .filter(|(p, next)| self.committed.get(p) != Some(next))
            .map(|(p, next)| (*p, *next))
            .collect();
        let before: BTreeMap<i32, i64> = advanced
            .keys()
            .map(|p| (*p, self.committed.get(p).copied().unwrap_or(0)))
            .collect();
        let outcome = catalog::quarantine::commit(
            &mut self.client,
            &self.settings.group,
            &self.topic_key,
            file.as_ref(),
            STORE_WRITER,
            &before,
            &advanced,
        )?;
        if outcome == CommitOutcome::Committed {
            self.metrics
                .stored
                .fetch_add(new.len() as u64, Ordering::Relaxed);
            self.metrics
                .files
                .fetch_add(u64::from(file.is_some()), Ordering::Relaxed);
        }
        self.metrics.repeats.fetch_add(repeats, Ordering::Relaxed);
        self.metrics.checkpoints.fetch_add(1, Ordering::Relaxed);
        self.committed.clone_from(&self.next);
        self.batch_bytes = 0;
        self.status.set_ready();
        Ok(true)
    }

    fn pump(&mut self, stop: &AtomicBool) -> Result<(), ServiceError> {
        let topic = self.settings.kafka.quarantine_topic.clone();
        loop {
            self.status.beat();
            if stop.load(Ordering::Relaxed) {
                // A last checkpoint, unless the disk is full: then Kafka keeps the records.
                self.checkpoint()?;
                return Ok(());
            }
            if self.due() && !self.checkpoint()? {
                // Disk too full: do not read more until it can be written.
                continue;
            }
            let Some(result) = self.consumer.poll(POLL) else {
                continue;
            };
            let message = result?;
            let (partition, offset) = (message.partition(), message.offset());
            let payload = message.payload().unwrap_or_default();
            let (record, undecodable) = stored(payload, &topic, &self.topic_key, partition, offset);
            self.metrics.received.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .undecodable
                .fetch_add(u64::from(undecodable), Ordering::Relaxed);
            self.batch_bytes += record.record.raw_payload.len();
            self.batch.push(record);
            self.next.insert(partition, offset + 1);
        }
    }
}

fn session(
    settings: &StoreSettings,
    catalog_config: &CatalogConfig,
    metrics: &StoreMetrics,
    status: &Status,
    lag: &Arc<AtomicI64>,
    stop: &AtomicBool,
) -> Result<(), ServiceError> {
    let topic = &settings.kafka.quarantine_topic;
    let ids = topic_ids(&settings.kafka.bootstrap, std::slice::from_ref(topic))?;
    let topic_id = ids
        .get(topic)
        .ok_or_else(|| ServiceError::Config(format!("topic {topic} does not exist")))?;
    let topic_key = format!("{topic}:{topic_id}");
    let mut client = catalog_config.connect()?;
    if !try_lock_shard(&mut client, &settings.group, &topic_key, 0)? {
        return Err(ServiceError::Io(
            "another quarantine store is running".to_owned(),
        ));
    }
    let partitions: Vec<i32> = (0..settings.kafka.partitions).collect();
    let progress = load_progress(&mut client, &settings.group, &topic_key, &partitions)?;
    fs::create_dir_all(&settings.root)
        .map_err(|e| ServiceError::Io(format!("cannot create {}: {e}", settings.root.display())))?;
    let registered = catalog::quarantine::registered_paths(&mut client, STORE_WRITER)?;
    let run = now_ms().to_string();
    let moved = sweep(&settings.root, &registered, &run)?;
    metrics.superseded_files.fetch_add(moved, Ordering::Relaxed);
    if moved > 0 {
        eprintln!(
            "isp-quarantine-store: moved {moved} unregistered file(s) to {SUPERSEDED_DIR}/{run}; their records are read again"
        );
    }
    let consumer: BaseConsumer<StoreContext> = ClientConfig::new()
        .set("bootstrap.servers", &settings.kafka.bootstrap)
        .set("group.id", &settings.group)
        .set("client.id", "isp-quarantine-store")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        // Never skip silently: an offset past retention stops the store and is reported.
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed")
        .set("statistics.interval.ms", "5000")
        .create_with_context(StoreContext { lag: lag.clone() })?;
    let mut assignment = TopicPartitionList::new();
    let mut committed = BTreeMap::new();
    for partition in &partitions {
        let next = progress.get(partition).map_or(0, |p| p.next_offset);
        committed.insert(*partition, next);
        let offset = if next == 0 {
            Offset::Beginning
        } else {
            Offset::Offset(next)
        };
        assignment.add_partition_offset(topic, *partition, offset)?;
    }
    consumer.assign(&assignment)?;
    status.set_ready();
    let mut state = Session {
        settings,
        metrics,
        status,
        client,
        consumer,
        topic_key,
        run,
        sequence: 0,
        batch: Vec::new(),
        batch_bytes: 0,
        next: committed.clone(),
        committed,
        last_checkpoint: Instant::now(),
    };
    state.pump(stop)
}

/// Runs the store until `stop` is set. A failed session resumes from the last committed checkpoint.
///
/// # Errors
/// Fails on invalid configuration.
pub fn run(config: &Path, stop: &Arc<AtomicBool>) -> Result<(), ServiceError> {
    let settings = StoreSettings::load(config)?;
    let catalog_config = CatalogConfig::load(config)?;
    let metrics = Arc::new(StoreMetrics::default());
    let status = Arc::new(Status::default());
    let lag = Arc::new(AtomicI64::new(0));
    let (m, s, l, root) = (
        metrics.clone(),
        status.clone(),
        lag.clone(),
        settings.root.clone(),
    );
    let (health, ready) = (status.clone(), status.clone());
    metrics_http::serve(
        settings.metrics_listen,
        Endpoints {
            metrics: Box::new(move || m.render(l.load(Ordering::Relaxed), s.is_ready(), &root)),
            health: Box::new(move || health.health(HEALTH_LIMIT)),
            ready: Box::new(move || ready.readiness(READY_LIMIT)),
            json: Vec::new(),
        },
    )?;
    while !stop.load(Ordering::Relaxed) {
        status.beat();
        match session(&settings, &catalog_config, &metrics, &status, &lag, stop) {
            Ok(()) => status.set_not_ready("stopping"),
            Err(ServiceError::Config(message)) => return Err(ServiceError::Config(message)),
            Err(error) => {
                status.set_not_ready("session failed; resuming from the last checkpoint");
                metrics.session_failures.fetch_add(1, Ordering::Relaxed);
                eprintln!("isp-quarantine-store: resuming from the last checkpoint after: {error}");
                std::thread::sleep(SESSION_BACKOFF);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn days_are_utc_calendar_dates() {
        assert_eq!(day(0), "1970/01/01");
        assert_eq!(day(1_800_000_000_000), "2027/01/15");
        assert_eq!(day(951_782_400_000), "2000/02/29");
        assert_eq!(day(1_709_164_800_000), "2024/02/29");
    }

    #[test]
    fn bytes_that_are_not_a_quarantine_record_are_kept_not_lost() {
        let (record, undecodable) = stored(
            b"\xff\xff not protobuf",
            "quarantine.events",
            "quarantine.events:id",
            2,
            7,
        );
        assert!(undecodable);
        assert_eq!(
            record.record.quarantine_id,
            "kafka:quarantine.events:id/2@7"
        );
        assert_eq!(record.record.raw_payload, b"\xff\xff not protobuf");
        assert_eq!(record.record.reason, 0);
        let good = QuarantineRecord {
            quarantine_id: "kafka:raw.syslog:id/0@5".to_owned(),
            reason: 21,
            ..QuarantineRecord::default()
        };
        let (record, undecodable) = stored(&good.encode_to_vec(), "quarantine.events", "q", 0, 1);
        assert!(!undecodable);
        assert_eq!(record.record, good);
    }

    #[test]
    fn a_sweep_moves_only_this_stores_unregistered_files_and_deletes_nothing() {
        let root = std::env::temp_dir().join(format!("isp-qstore-sweep-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let day_dir = root.join("2027/01/15");
        fs::create_dir_all(&day_dir).expect("day");
        fs::create_dir_all(root.join(INPROGRESS_DIR)).expect("inprogress");
        for name in [
            "qs-1-000001.parquet",
            "qs-1-000002.parquet",
            "other-1.parquet",
        ] {
            fs::write(day_dir.join(name), "x").expect("file");
        }
        fs::write(root.join(INPROGRESS_DIR).join("qs-1-000003.parquet"), "x").expect("temp");
        let registered: BTreeSet<String> = ["2027/01/15/qs-1-000001.parquet".to_owned()].into();
        assert_eq!(sweep(&root, &registered, "run9").expect("sweep"), 2);
        assert!(day_dir.join("qs-1-000001.parquet").exists());
        assert!(day_dir.join("other-1.parquet").exists());
        assert!(
            root.join(SUPERSEDED_DIR)
                .join("run9/2027/01/15/qs-1-000002.parquet")
                .exists()
        );
        assert!(
            root.join(SUPERSEDED_DIR)
                .join("run9")
                .join(INPROGRESS_DIR)
                .join("qs-1-000003.parquet")
                .exists()
        );
        fs::remove_dir_all(&root).expect("clean");
    }
}
