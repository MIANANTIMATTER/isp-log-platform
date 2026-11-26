//! The segment writer service loop.
//!
//! Order of a checkpoint: publish every open window, confirm any writer quarantine records, then
//! register the segments and advance the offsets in one PostgreSQL transaction. Kafka's own group
//! offset is updated afterwards for lag monitoring only. After any failure the session is rebuilt
//! from the catalog, so uncommitted work is replayed.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use catalog::checkpoint::{CommitOutcome, PartitionProgress, try_lock_shard};
use catalog::{CatalogConfig, Published, commit_checkpoint, load_progress};
use common::canonical::v1::CanonicalEvent;
use kafka_io::metadata::topic_ids;
use kafka_io::metrics_http::{Endpoints, Status, sum_lag};
use kafka_io::{DurableProducer, metrics_http, stream_id};
use parser_core::{IngestContext, ParseOutcome, ParserLimits, quarantine_invalid_envelope};
use pbjson_types::Timestamp;
use postgres::Client;
use prost::Message as _;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::statistics::Statistics;
use rdkafka::{ClientConfig, ClientContext, Message, Offset, TopicPartitionList};
use segment_writer::{Manifest, PublishSink, SegmentError, SegmentWriter};

use crate::ServiceError;
use crate::settings::ServiceSettings;
use crate::sweep::sweep;

const POLL: Duration = Duration::from_millis(100);
const SESSION_BACKOFF: Duration = Duration::from_secs(2);
const DISK_WAIT: Duration = Duration::from_secs(1);
const DISK_CHECK_EVERY: Duration = Duration::from_secs(1);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(60);
const SEND_WAIT: Duration = Duration::from_secs(30);
const MAX_PENDING_SEGMENTS: usize = 128;
const MAX_FETCH_BYTES: &str = "2097152";
const QUEUED_KBYTES: &str = "16384";
/// How often librdkafka reports statistics, which carry the consumer lag.
const STATS_INTERVAL_MS: &str = "5000";
/// `/ready` fails when the loop has made no progress for this long.
const READY_LIMIT: Duration = Duration::from_secs(60);
/// `/health` fails after this long, which is above the longest checkpoint or retry.
const HEALTH_LIMIT: Duration = Duration::from_secs(600);

/// Service counters. Row and segment totals advance only after the catalog commit.
#[derive(Default)]
pub struct Metrics {
    /// Rows accepted into open files, replays after a failed checkpoint included.
    pub rows_received: AtomicU64,
    /// Bytes of the records read from `normalized.events`.
    pub bytes_consumed: AtomicU64,
    /// Segments published to disk. A segment counts as committed only after the catalog commit.
    pub segments_published: AtomicU64,
    /// Rows in committed segments.
    pub rows_committed: AtomicU64,
    /// Committed segments.
    pub segments_committed: AtomicU64,
    /// Parquet bytes in committed segments.
    pub bytes_committed: AtomicU64,
    /// Committed checkpoints.
    pub checkpoints: AtomicU64,
    /// Rows skipped because their ingest position is already in a committed segment.
    pub replay_overlap_rows: AtomicU64,
    /// Records sent to quarantine because they are not valid events.
    pub invalid_records: AtomicU64,
    /// Sessions that ended in an error and resumed from the last checkpoint.
    pub session_failures: AtomicU64,
    /// Segments moved aside because their checkpoint never committed.
    pub superseded_segments: AtomicU64,
    /// Unfinished temp files moved aside after a kill.
    pub superseded_temp_files: AtomicU64,
    /// Seconds spent paused for low disk space.
    pub disk_pause_seconds: AtomicU64,
    /// Time spent in checkpoints.
    pub checkpoint_micros: AtomicU64,
}

impl Metrics {
    /// Prometheus text format. `lag`, `ready` and `disk` (free bytes and percent) come from the session.
    #[must_use]
    pub fn render(&self, lag: i64, ready: bool, disk: Option<(u64, u64)>) -> String {
        let mut out = String::with_capacity(2048);
        for (name, help, counter) in [
            (
                "rows_received",
                "Rows accepted into open files, replays after a failed checkpoint included",
                &self.rows_received,
            ),
            (
                "bytes_consumed",
                "Bytes of the records read from normalized.events",
                &self.bytes_consumed,
            ),
            (
                "segments_published",
                "Segments published to disk",
                &self.segments_published,
            ),
            (
                "rows_committed",
                "Rows in committed segments",
                &self.rows_committed,
            ),
            (
                "segments_committed",
                "Committed segments",
                &self.segments_committed,
            ),
            (
                "bytes_committed",
                "Parquet bytes in committed segments",
                &self.bytes_committed,
            ),
            ("checkpoints", "Committed checkpoints", &self.checkpoints),
            (
                "replay_overlap_rows",
                "Rows skipped because they are already in a committed segment",
                &self.replay_overlap_rows,
            ),
            (
                "invalid_records",
                "Records sent to quarantine because they are not valid events",
                &self.invalid_records,
            ),
            (
                "session_failures",
                "Sessions that resumed from the last checkpoint",
                &self.session_failures,
            ),
            (
                "superseded_segments",
                "Segments moved aside because their checkpoint never committed",
                &self.superseded_segments,
            ),
            (
                "superseded_temp_files",
                "Unfinished temp files moved aside after a kill",
                &self.superseded_temp_files,
            ),
            (
                "disk_pause_seconds",
                "Seconds paused for low disk space",
                &self.disk_pause_seconds,
            ),
            (
                "checkpoint_micros",
                "Time spent in checkpoints",
                &self.checkpoint_micros,
            ),
        ] {
            let _ = writeln!(out, "# HELP isp_writer_{name}_total {help}");
            let _ = writeln!(out, "# TYPE isp_writer_{name}_total counter");
            let _ = writeln!(
                out,
                "isp_writer_{name}_total {}",
                counter.load(Ordering::Relaxed)
            );
        }
        let mut gauge = |name: &str, help: &str, value: String| {
            let _ = writeln!(
                out,
                "# HELP isp_writer_{name} {help}\n# TYPE isp_writer_{name} gauge\nisp_writer_{name} {value}"
            );
        };
        gauge(
            "consumer_lag_records",
            "Records in this shard's partitions not yet read",
            lag.to_string(),
        );
        gauge(
            "ready",
            "1 while the writer can write and commit segments",
            u8::from(ready).to_string(),
        );
        if let Some((bytes, percent)) = disk {
            gauge(
                "disk_free_bytes",
                "Free bytes on the segment filesystem",
                bytes.to_string(),
            );
            gauge(
                "disk_free_percent",
                "Free percent of the segment filesystem",
                percent.to_string(),
            );
        }
        let _ = writeln!(
            out,
            "# TYPE isp_writer_build_info gauge\nisp_writer_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );
        out
    }
}

struct WriterContext {
    lag: Arc<AtomicI64>,
}

impl ClientContext for WriterContext {
    fn stats(&self, statistics: Statistics) {
        let lags = statistics
            .topics
            .values()
            .flat_map(|topic| topic.partitions.values().map(|p| p.consumer_lag));
        self.lag.store(sum_lag(lags), Ordering::Relaxed);
    }
}

impl ConsumerContext for WriterContext {}

type Reader = BaseConsumer<WriterContext>;

/// Free bytes and free percent of the filesystem, for the metrics.
fn disk_free(path: &Path) -> Option<(u64, u64)> {
    let stats = rustix::fs::statvfs(path).ok()?;
    let bytes = stats.f_bavail.saturating_mul(stats.f_frsize);
    let percent = if stats.f_blocks == 0 {
        100
    } else {
        u64::try_from(u128::from(stats.f_bavail) * 100 / u128::from(stats.f_blocks)).unwrap_or(100)
    };
    Some((bytes, percent))
}

type Collected = Arc<Mutex<Vec<(PathBuf, Manifest)>>>;

struct CollectSink(Collected);

impl PublishSink for CollectSink {
    fn published(&mut self, manifest_path: &Path, manifest: &Manifest) -> Result<(), SegmentError> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((manifest_path.to_owned(), manifest.clone()));
        Ok(())
    }
}

/// Percent of the filesystem still available to this user.
fn free_percent(path: &Path) -> Result<u64, ServiceError> {
    let stats = rustix::fs::statvfs(path)
        .map_err(|e| ServiceError::Io(format!("cannot read free space: {e}")))?;
    if stats.f_blocks == 0 {
        return Ok(100);
    }
    Ok(u64::try_from(u128::from(stats.f_bavail) * 100 / u128::from(stats.f_blocks)).unwrap_or(100))
}

struct Session<'a> {
    settings: &'a ServiceSettings,
    metrics: &'a Metrics,
    client: Client,
    consumer: Reader,
    status: &'a Status,
    writer: Option<SegmentWriter>,
    collected: Collected,
    producer: DurableProducer,
    topic_key: String,
    normalized_id: String,
    committed: BTreeMap<i32, i64>,
    progress: BTreeMap<i32, PartitionProgress>,
    dirty: bool,
    pending_overlap: u64,
    pending_invalid: u64,
    last_checkpoint: Instant,
}

impl Session<'_> {
    fn quarantine(
        &mut self,
        partition: i32,
        offset: i64,
        payload: &[u8],
        broker_ms: Option<i64>,
    ) -> Result<(), ServiceError> {
        let stream = stream_id(
            &self.settings.kafka.normalized_topic,
            &self.normalized_id,
            partition,
        );
        let ms = broker_ms.unwrap_or(0);
        let ingest = IngestContext {
            stream: &stream,
            position: u64::try_from(offset).unwrap_or(0),
            receive_time_utc: Timestamp {
                seconds: ms.div_euclid(1000),
                nanos: i32::try_from(ms.rem_euclid(1000) * 1_000_000).unwrap_or(0),
            },
            source_address: "",
            collector_id: "",
        };
        let limits = ParserLimits {
            quarantine_payload_limit_bytes: self.settings.quarantine_payload_limit_bytes,
            ..ParserLimits::default()
        };
        let outcome = quarantine_invalid_envelope(
            payload,
            payload.len() as u64,
            &ingest,
            &limits,
            "not a valid canonical event",
        );
        if let ParseOutcome::Quarantine(record) = outcome {
            self.producer.send(
                &self.settings.kafka.quarantine_topic,
                "segment-writer",
                &record.encode_to_vec(),
                SEND_WAIT,
            )?;
            self.pending_invalid += 1;
        }
        Ok(())
    }

    fn handle(
        &mut self,
        partition: i32,
        offset: i64,
        payload: &[u8],
        broker_ms: Option<i64>,
    ) -> Result<(), ServiceError> {
        let event = CanonicalEvent::decode(payload).ok();
        let reference = event
            .as_ref()
            .and_then(|e| e.ingest_ref.as_ref())
            .map(|r| (r.stream.clone(), r.position));
        match (event, reference) {
            (Some(event), Some((stream, position))) => {
                let entry = self.progress.entry(partition).or_default();
                if entry.streams.get(&stream).is_some_and(|m| position <= *m) {
                    // Positions rise within a partition, so this row is already committed.
                    self.pending_overlap += 1;
                } else {
                    let writer = self
                        .writer
                        .as_mut()
                        .ok_or_else(|| ServiceError::Io("the writer is closed".to_owned()))?;
                    match writer.push(event) {
                        Ok(()) => {
                            entry.streams.insert(stream, position);
                            self.metrics.rows_received.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(SegmentError::InvalidEvent(_)) => {
                            self.quarantine(partition, offset, payload, broker_ms)?;
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            _ => self.quarantine(partition, offset, payload, broker_ms)?,
        }
        self.progress.entry(partition).or_default().next_offset = offset + 1;
        self.dirty = true;
        Ok(())
    }

    fn checkpoint(&mut self) -> Result<(), ServiceError> {
        // A transactional topic ends each transaction in a commit marker that is never delivered. Once read past
        // it, the consumer's position is beyond the last record. Committing that position, not the last record
        // + 1, keeps a caught-up writer's offset valid after retention removes the marker; otherwise a restart
        // would find its offset gone and stop (D-40).
        if let Ok(positions) = self.consumer.position() {
            for element in positions.elements() {
                if let (Offset::Offset(position), Some(entry)) = (
                    element.offset(),
                    self.progress.get_mut(&element.partition()),
                ) && position > entry.next_offset
                {
                    entry.next_offset = position;
                    self.dirty = true;
                }
            }
        }
        if !self.dirty {
            self.last_checkpoint = Instant::now();
            return Ok(());
        }
        let started = Instant::now();
        self.writer
            .as_mut()
            .ok_or_else(|| ServiceError::Io("the writer is closed".to_owned()))?
            .checkpoint()?;
        if self.pending_invalid > 0 {
            self.producer.flush(FLUSH_TIMEOUT)?;
        }
        let published: Vec<(PathBuf, Manifest)> = self
            .collected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        self.metrics
            .segments_published
            .fetch_add(published.len() as u64, Ordering::Relaxed);
        let mut items = Vec::with_capacity(published.len());
        for (path, manifest) in &published {
            items.push(Published::load(&self.settings.data_root, path, manifest)?);
        }
        let changed: BTreeMap<i32, PartitionProgress> = self
            .progress
            .iter()
            .filter(|(p, v)| self.committed.get(p).copied().unwrap_or(0) != v.next_offset)
            .map(|(p, v)| (*p, v.clone()))
            .collect();
        let outcome = commit_checkpoint(
            &mut self.client,
            &self.settings.group,
            &self.topic_key,
            &items,
            &self.committed,
            &changed,
        )?;
        self.collected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();

        let mut offsets = TopicPartitionList::new();
        for (partition, progress) in &changed {
            self.committed.insert(*partition, progress.next_offset);
            offsets.add_partition_offset(
                &self.settings.kafka.normalized_topic,
                *partition,
                Offset::Offset(progress.next_offset),
            )?;
        }
        // Only for lag monitoring: the catalog holds the real position.
        if offsets.count() > 0
            && let Err(error) = self.consumer.commit(&offsets, CommitMode::Async)
        {
            eprintln!("isp-segment-writer: lag offset not updated: {error}");
        }

        let m = self.metrics;
        if outcome == CommitOutcome::Committed {
            let rows: u64 = published.iter().map(|(_, s)| s.row_count).sum();
            let bytes: u64 = published.iter().map(|(_, s)| s.size_bytes).sum();
            m.rows_committed.fetch_add(rows, Ordering::Relaxed);
            m.bytes_committed.fetch_add(bytes, Ordering::Relaxed);
            m.segments_committed
                .fetch_add(published.len() as u64, Ordering::Relaxed);
        }
        m.replay_overlap_rows
            .fetch_add(self.pending_overlap, Ordering::Relaxed);
        m.invalid_records
            .fetch_add(self.pending_invalid, Ordering::Relaxed);
        m.checkpoints.fetch_add(1, Ordering::Relaxed);
        m.checkpoint_micros.fetch_add(
            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.pending_overlap = 0;
        self.pending_invalid = 0;
        self.dirty = false;
        self.last_checkpoint = Instant::now();
        Ok(())
    }

    fn pending_segments(&self) -> usize {
        self.collected
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    fn pump(&mut self, stop: &AtomicBool) -> Result<(), ServiceError> {
        let every = Duration::from_secs(self.settings.checkpoint_seconds);
        let mut last_disk_check = Instant::now();
        let mut paused = false;
        while !stop.load(Ordering::Relaxed) {
            self.status.beat();
            if last_disk_check.elapsed() >= DISK_CHECK_EVERY {
                last_disk_check = Instant::now();
                if free_percent(&self.settings.data_root)? < self.settings.min_free_space_percent {
                    // Kafka keeps the input. Reading stops until space returns.
                    if !paused {
                        self.status
                            .set_not_ready("paused: free disk space is below the limit");
                        paused = true;
                    }
                    self.metrics
                        .disk_pause_seconds
                        .fetch_add(DISK_WAIT.as_secs(), Ordering::Relaxed);
                    std::thread::sleep(DISK_WAIT);
                    continue;
                }
                if paused {
                    self.status.set_ready();
                    paused = false;
                }
            }
            if let Some(result) = self.consumer.poll(POLL) {
                let message = result?;
                let (partition, offset) = (message.partition(), message.offset());
                let ms = message.timestamp().to_millis();
                let payload = message.payload().unwrap_or_default().to_vec();
                drop(message);
                self.metrics
                    .bytes_consumed
                    .fetch_add(payload.len() as u64, Ordering::Relaxed);
                self.handle(partition, offset, &payload, ms)?;
            }
            if self.last_checkpoint.elapsed() >= every
                || self.pending_segments() >= MAX_PENDING_SEGMENTS
            {
                self.checkpoint()?;
            }
        }
        self.checkpoint()
    }
}

fn create_consumer(
    settings: &ServiceSettings,
    lag: Arc<AtomicI64>,
) -> Result<Reader, ServiceError> {
    Ok(ClientConfig::new()
        .set("bootstrap.servers", &settings.kafka.bootstrap)
        .set("group.id", &settings.group)
        .set("client.id", format!("isp-writer-{}", settings.shard))
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        // Never skip data silently: an offset past retention stops the writer and is reported.
        .set("auto.offset.reset", "error")
        .set("isolation.level", "read_committed")
        .set("fetch.message.max.bytes", MAX_FETCH_BYTES)
        .set("queued.max.messages.kbytes", QUEUED_KBYTES)
        .set("statistics.interval.ms", STATS_INTERVAL_MS)
        .create_with_context(WriterContext { lag })?)
}

fn run_id() -> String {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
        .to_string()
}

fn session(
    settings: &ServiceSettings,
    catalog: &CatalogConfig,
    metrics: &Metrics,
    status: &Status,
    lag: &Arc<AtomicI64>,
    stop: &AtomicBool,
) -> Result<(), ServiceError> {
    let topic = &settings.kafka.normalized_topic;
    let ids = topic_ids(&settings.kafka.bootstrap, std::slice::from_ref(topic))?;
    let normalized_id = ids
        .get(topic)
        .ok_or_else(|| ServiceError::Config(format!("topic {topic} does not exist")))?
        .clone();
    let topic_key = format!("{topic}:{normalized_id}");

    let mut client = catalog.connect()?;
    if !try_lock_shard(&mut client, &settings.group, &topic_key, settings.shard)? {
        return Err(ServiceError::Io(format!(
            "another writer holds shard {}",
            settings.shard
        )));
    }
    let partitions = settings.partitions();
    let progress = load_progress(&mut client, &settings.group, &topic_key, &partitions)?;

    // The lock is held, so nothing else can be publishing for this writer id.
    let registered =
        catalog::checkpoint::registered_paths(&mut client, &settings.segments.writer_id)?;
    std::fs::create_dir_all(&settings.data_root)
        .map_err(|e| ServiceError::Io(format!("cannot create data root: {e}")))?;
    let moved = sweep(
        &settings.data_root,
        &settings.segments.writer_id,
        &registered,
        &run_id(),
    )?;
    metrics
        .superseded_segments
        .fetch_add(moved.segments, Ordering::Relaxed);
    metrics
        .superseded_temp_files
        .fetch_add(moved.temp_files, Ordering::Relaxed);

    let consumer = create_consumer(settings, lag.clone())?;
    let mut assignment = TopicPartitionList::new();
    for partition in &partitions {
        let next = progress.get(partition).map_or(0, |p| p.next_offset);
        let offset = if next == 0 {
            Offset::Beginning
        } else {
            Offset::Offset(next)
        };
        assignment.add_partition_offset(topic, *partition, offset)?;
    }
    consumer.assign(&assignment)?;
    status.set_ready();

    let collected: Collected = Arc::new(Mutex::new(Vec::new()));
    let writer = SegmentWriter::new(settings.segments.clone())?
        .with_sink(Box::new(CollectSink(collected.clone())));
    let committed = progress.iter().map(|(p, v)| (*p, v.next_offset)).collect();
    let mut state = Session {
        settings,
        metrics,
        client,
        consumer,
        status,
        writer: Some(writer),
        collected,
        producer: DurableProducer::new(&settings.kafka)?,
        topic_key,
        normalized_id,
        committed,
        progress,
        dirty: false,
        pending_overlap: 0,
        pending_invalid: 0,
        last_checkpoint: Instant::now(),
    };
    let result = state.pump(stop);
    if let Some(writer) = state.writer.take() {
        // Removes this process's unfinished temp files. Their rows are replayed.
        writer.abort();
    }
    result
}

/// Runs until `stop` is set. Failures resume from the last committed checkpoint.
///
/// # Errors
/// Fails on invalid configuration.
pub fn run(config: &Path, shard: u32, stop: &Arc<AtomicBool>) -> Result<(), ServiceError> {
    let settings = ServiceSettings::load(config, shard)?;
    let catalog = CatalogConfig::load(config)?;
    let metrics = Arc::new(Metrics::default());
    let status = Arc::new(Status::default());
    let lag = Arc::new(AtomicI64::new(0));
    let (m, s, l, root) = (
        metrics.clone(),
        status.clone(),
        lag.clone(),
        settings.data_root.clone(),
    );
    let (health, ready) = (status.clone(), status.clone());
    metrics_http::serve(
        settings.metrics_listen,
        Endpoints {
            metrics: Box::new(move || {
                m.render(l.load(Ordering::Relaxed), s.is_ready(), disk_free(&root))
            }),
            health: Box::new(move || health.health(HEALTH_LIMIT)),
            ready: Box::new(move || ready.readiness(READY_LIMIT)),
            json: Vec::new(),
        },
    )?;
    while !stop.load(Ordering::Relaxed) {
        status.beat();
        match session(&settings, &catalog, &metrics, &status, &lag, stop) {
            Ok(()) => status.set_not_ready("stopping"),
            Err(ServiceError::Config(message)) => return Err(ServiceError::Config(message)),
            Err(error) => {
                status.set_not_ready("session failed; resuming from the last checkpoint");
                metrics.session_failures.fetch_add(1, Ordering::Relaxed);
                eprintln!("isp-segment-writer: resuming from the last checkpoint after: {error}");
                std::thread::sleep(SESSION_BACKOFF);
            }
        }
    }
    Ok(())
}
