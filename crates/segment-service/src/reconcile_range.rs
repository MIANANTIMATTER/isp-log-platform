//! Range reconciliation from durable stores (Step 1.10e2, ADR 0024).
//!
//! For the archive minute files of a range, every line must have exactly one output:
//! `archive lines = parsed + quarantined + still queued + missing`, and the missing lines must be covered by
//! rsyslog's counted discards (and its queue, for the newest minutes). Only 0 unexplained and 0 extra outputs
//! pass.
//!
//! - **Durable:** lines come from the archive, outputs from the published segments, the quarantine store and
//!   the replay claims. Kafka is read only for what is still queued, so a range keeps reconciling after
//!   retention has removed it.
//! - **By count, never by content:** a line and an output match when the output's archive reference names the
//!   line's hash in the same minute file or the next or previous one (rsyslog picks the file when it writes).
//!   Identical lines are matched by count. A line longer than the Kafka message limit, and an output without an
//!   archive reference (a truncated record), are matched by count within the same minutes.
//! - **Bounded:** one minute at a time, with its two neighbours. At most [`MAX_MINUTE_ENTRIES`] lines and as
//!   many outputs per minute, and [`MAX_QUEUED`] queued records for the whole range.

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::{Path, PathBuf};

use arrow_array::{Array, StringArray, TimestampNanosecondArray};
use catalog::{CatalogConfig, load_progress};
use common::canonical::v1::{CanonicalEvent, IngestEnvelope, QuarantineRecord};
use jiff::Timestamp;
use jiff::civil::DateTime;
use jiff::tz::TimeZone;
use kafka_io::KafkaSettings;
use kafka_io::archive_ref;
use kafka_io::audit::{StatsSample, read_rsyslog_samples};
use kafka_io::consumer::read_ranges;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prost::Message;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::ServiceError;
use crate::quarantine_store::StoreSettings;
use crate::settings::ServiceSettings;

/// Most lines in one minute file, and most outputs for one minute. 4 GB/min is about 14.6 million.
pub const MAX_MINUTE_ENTRIES: u64 = 20_000_000;
/// Most records still queued in Kafka for the whole range.
pub const MAX_QUEUED: u64 = 20_000_000;
/// Longest range: 31 days.
pub const MAX_RANGE_MINUTES: i64 = 31 * 24 * 60;
/// Longest archive line read; longer lines are counted as long lines.
const MAX_LINE_BYTES: usize = 1024 * 1024;
const KAFKA_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
/// The key of a line or output that is matched by count only.
const BY_COUNT: u128 = 0;

const SEGMENT: usize = 0;
const STORE: usize = 1;
const QUEUED: usize = 2;

/// What to reconcile.
#[derive(Debug, Clone)]
pub struct RangeOptions {
    /// First minute, `YYYY-MM-DDTHH:MM` in the archive's timezone.
    pub from: String,
    /// End minute, exclusive.
    pub to: String,
    /// The archive root, which holds `YYYY/MM/DD/HH/MM.log`.
    pub archive_root: PathBuf,
    /// rsyslog's impstats file, for the counted discards.
    pub rsyslog_stats: Option<PathBuf>,
}

/// The accounting of one range. Counts only, never log content.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct RangeReport {
    /// First minute.
    pub from: String,
    /// End minute, exclusive.
    pub to: String,
    /// Minutes in the range.
    pub minutes: i64,
    /// Minute files found, and not found.
    pub archive_files: u64,
    /// Minute files of the range that do not exist.
    pub archive_files_missing: u64,
    /// Lines in the range's files.
    pub archive_lines: u64,
    /// Of those, lines above the Kafka message limit, matched by count.
    pub long_lines: u64,
    /// Lines matched to a segment row.
    pub parsed: u64,
    /// Lines matched to a stored quarantine record.
    pub quarantined: u64,
    /// Lines matched to a record still in Kafka, not yet durable.
    pub still_queued: u64,
    /// Lines with no output.
    pub missing_lines: u64,
    /// Outputs of the range's minutes that match no line: a line written twice, or an output with no line.
    pub extra_outputs: u64,
    /// Outputs without an archive reference (truncated records), matched by count.
    pub outputs_without_reference: u64,
    /// Stored originals replaced by their replay. Their replay's output counts instead.
    pub replayed_originals: u64,
    /// Replay claims not yet marked sent: run `quarantine-replay` again before trusting the range.
    pub unsent_replay_claims: u64,
    /// Segments read, and of those without receive-time bounds (registered before migration 10).
    pub segments_read: u64,
    /// Segments read because they have no bounds.
    pub segments_without_bounds: u64,
    /// rsyslog's forward discards over the range. `None` when the statistics file does not cover it.
    pub counted_discards: Option<u64>,
    /// Discards in the statistics intervals that straddle the range's edges, which may belong outside it.
    pub discards_at_edges: Option<u64>,
    /// Lines in rsyslog's forward queue at its latest sample; they explain missing lines only in a range that
    /// reaches that sample's minute.
    pub forward_queue_lines: Option<u64>,
    /// Whether the forward queue was counted for this range.
    pub forward_queue_counted: bool,
    /// `missing_lines - counted_discards - forward queue`. `None` when lines are missing and the discards are
    /// unknown: never assumed to be 0.
    pub archive_unexplained: Option<i64>,
    /// True only with 0 unexplained and 0 extra outputs.
    pub reconciled: bool,
}

/// Remaining unmatched lines or outputs of one minute, by key.
type Lines = HashMap<u128, u32>;
type Outputs = HashMap<u128, [u32; 3]>;

#[derive(Debug, Default)]
struct Minute {
    lines: Lines,
    outputs: Outputs,
    /// Lines of this minute matched, by the class of their output.
    matched: [u64; 3],
    archive_lines: u64,
    long_lines: u64,
    without_reference: u64,
    file_found: bool,
}

/// Matches `outputs` against `lines`, crediting the lines' minute. Segment rows are taken first, then stored
/// records, then queued records.
fn take(outputs: &mut Outputs, lines: &mut Lines, matched: &mut [u64; 3]) {
    for (key, classes) in outputs.iter_mut() {
        let Some(available) = lines.get_mut(key) else {
            continue;
        };
        for (class, count) in classes.iter_mut().enumerate() {
            let n = (*count).min(*available);
            *count -= n;
            *available -= n;
            matched[class] += u64::from(n);
            if *available == 0 {
                break;
            }
        }
        if *available == 0 {
            lines.remove(key);
        }
    }
    outputs.retain(|_, classes| classes.iter().any(|c| *c > 0));
}

/// Same-minute matching.
fn settle_own(minute: &mut Minute) {
    let Minute {
        lines,
        outputs,
        matched,
        ..
    } = minute;
    take(outputs, lines, matched);
}

/// One-minute tolerance: each minute's remaining outputs against the other's remaining lines.
fn settle_pair(older: &mut Minute, newer: &mut Minute) {
    take(&mut older.outputs, &mut newer.lines, &mut newer.matched);
    take(&mut newer.outputs, &mut older.lines, &mut older.matched);
}

/// Adds a final minute of the range to the report.
fn finalize(minute: &Minute, report: &mut RangeReport) {
    report.archive_files += u64::from(minute.file_found);
    report.archive_files_missing += u64::from(!minute.file_found);
    report.archive_lines += minute.archive_lines;
    report.long_lines += minute.long_lines;
    report.parsed += minute.matched[SEGMENT];
    report.quarantined += minute.matched[STORE];
    report.still_queued += minute.matched[QUEUED];
    report.missing_lines += minute.lines.values().map(|n| u64::from(*n)).sum::<u64>();
    report.extra_outputs += minute
        .outputs
        .values()
        .flat_map(|c| c.iter())
        .map(|n| u64::from(*n))
        .sum::<u64>();
    report.outputs_without_reference += minute.without_reference;
}

/// The first 128 bits of a line's SHA-256.
fn line_key(line: &[u8]) -> u128 {
    let digest = Sha256::digest(line);
    let mut head = [0u8; 16];
    head.copy_from_slice(&digest[..16]);
    u128::from_be_bytes(head).max(1)
}

/// The key of an output: its reference's hash, or [`BY_COUNT`] without an archive reference.
fn reference_key(reference: &str) -> Option<u128> {
    let parsed = archive_ref::parse(reference)?;
    u128::from_str_radix(parsed.sha256.get(..32)?, 16)
        .ok()
        .map(|k| k.max(1))
}

/// Minute index (minutes since the epoch) of a timestamp.
fn minute_of(seconds: i64) -> i64 {
    seconds.div_euclid(60)
}

/// The archive file of a minute index, as the worker names it.
fn file_of(index: i64, zone: &TimeZone) -> Result<String, ServiceError> {
    let time = Timestamp::from_second(index * 60)
        .map_err(|e| ServiceError::Config(format!("minute out of range: {e}")))?;
    let d = zone.to_datetime(time);
    Ok(format!(
        "{:04}/{:02}/{:02}/{:02}/{:02}.log",
        d.year(),
        d.month(),
        d.day(),
        d.hour(),
        d.minute()
    ))
}

/// A `YYYY-MM-DDTHH:MM` minute in the archive zone, as a minute index.
fn parse_minute(text: &str, zone: &TimeZone) -> Result<i64, ServiceError> {
    let bad = || ServiceError::Config(format!("{text} is not a minute like 2026-11-19T00:20"));
    let civil = DateTime::strptime("%Y-%m-%dT%H:%M", text).map_err(|_| bad())?;
    let time = zone
        .to_ambiguous_timestamp(civil)
        .unambiguous()
        .map_err(|_| {
            ServiceError::Config(format!(
                "{text} is ambiguous or skipped in the archive's timezone"
            ))
        })?;
    Ok(minute_of(time.as_second()))
}

/// Reads one minute file into `minute`.
fn read_lines(path: &Path, max_message: usize, minute: &mut Minute) -> Result<(), ServiceError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            return Err(ServiceError::Io(format!(
                "cannot open {}: {e}",
                path.display()
            )));
        }
    };
    minute.file_found = true;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut line = Vec::with_capacity(16 * 1024);
    loop {
        line.clear();
        let mut any = false;
        let mut long = false;
        loop {
            let chunk = reader
                .fill_buf()
                .map_err(|e| ServiceError::Io(format!("cannot read {}: {e}", path.display())))?;
            if chunk.is_empty() {
                break;
            }
            any = true;
            let (take, done) = match chunk.iter().position(|b| *b == b'\n') {
                Some(index) => (index, true),
                None => (chunk.len(), false),
            };
            let room = MAX_LINE_BYTES.saturating_sub(line.len()).min(take);
            line.extend_from_slice(chunk.get(..room).unwrap_or_default());
            long |= room < take;
            reader.consume(take + usize::from(done));
            if done {
                break;
            }
        }
        if !any {
            break;
        }
        minute.archive_lines += 1;
        if minute.archive_lines > MAX_MINUTE_ENTRIES {
            return Err(ServiceError::Io(format!(
                "{} has more than {MAX_MINUTE_ENTRIES} lines",
                path.display()
            )));
        }
        let key = if long || line.len() > max_message {
            minute.long_lines += 1;
            BY_COUNT
        } else {
            line_key(&line)
        };
        *minute.lines.entry(key).or_insert(0) += 1;
    }
    Ok(())
}

fn add_output(minute: &mut Minute, key: Option<u128>, class: usize) -> Result<(), ServiceError> {
    let key = key.unwrap_or_else(|| {
        minute.without_reference += 1;
        BY_COUNT
    });
    let entry = minute.outputs.entry(key).or_insert([0; 3]);
    entry[class] += 1;
    let total: u64 = minute
        .outputs
        .values()
        .flat_map(|c| c.iter())
        .map(|n| u64::from(*n))
        .sum();
    if total > MAX_MINUTE_ENTRIES {
        return Err(ServiceError::Io(format!(
            "more than {MAX_MINUTE_ENTRIES} outputs in one minute"
        )));
    }
    Ok(())
}

struct Sources<'a> {
    client: postgres::Client,
    catalog: &'a CatalogConfig,
    /// Queued records by minute, read once from Kafka.
    queued: HashMap<i64, Vec<Option<u128>>>,
}

impl Sources<'_> {
    fn segments(
        &mut self,
        index: i64,
        minute: &mut Minute,
        report: &mut RangeReport,
    ) -> Result<(), ServiceError> {
        let low = index * 60 * 1_000_000_000;
        let high = low + 60 * 1_000_000_000;
        let db = |e: postgres::Error| ServiceError::Io(format!("catalog: {e}"));
        let rows = self
            .client
            .query(
                "SELECT relative_path, receive_time_min_ns IS NULL FROM isp_catalog.segments
                 WHERE status = 'published'
                   AND (receive_time_min_ns IS NULL
                        OR (receive_time_min_ns < $2 AND receive_time_max_ns >= $1))
                 ORDER BY relative_path",
                &[&low, &high],
            )
            .map_err(db)?;
        for row in rows {
            let relative: String = row.try_get(0).map_err(db)?;
            let unbounded: bool = row.try_get(1).map_err(db)?;
            report.segments_read += 1;
            report.segments_without_bounds += u64::from(unbounded);
            let path = self.catalog.data_root.join(&relative);
            let bad = |e: &dyn std::fmt::Display| {
                ServiceError::Io(format!("cannot read segment {relative}: {e}"))
            };
            let file = File::open(&path).map_err(|e| bad(&e))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| bad(&e))?;
            let mask = ProjectionMask::columns(
                builder.parquet_schema(),
                ["raw_archive_ref", "receive_time_utc"],
            );
            let reader = builder.with_projection(mask).build().map_err(|e| bad(&e))?;
            for batch in reader {
                let batch = batch.map_err(|e| bad(&e))?;
                let refs = batch
                    .column_by_name("raw_archive_ref")
                    .and_then(|c| c.as_any().downcast_ref::<StringArray>());
                let times = batch
                    .column_by_name("receive_time_utc")
                    .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>());
                let (Some(refs), Some(times)) = (refs, times) else {
                    return Err(bad(&"raw_archive_ref or receive_time_utc is missing"));
                };
                for i in 0..batch.num_rows() {
                    let time = times.value(i);
                    if times.is_null(i) || time < low || time >= high {
                        continue;
                    }
                    let key = (!refs.is_null(i))
                        .then(|| reference_key(refs.value(i)))
                        .flatten();
                    add_output(minute, key, SEGMENT)?;
                }
            }
        }
        Ok(())
    }

    fn store(
        &mut self,
        index: i64,
        minute: &mut Minute,
        report: &mut RangeReport,
    ) -> Result<(), ServiceError> {
        let low = index * 60;
        let high = low + 60;
        let db = |e: postgres::Error| ServiceError::Io(format!("catalog: {e}"));
        let rows = self
            .client
            .query(
                "SELECT q.raw_archive_ref, r.quarantine_id IS NOT NULL, r.sent_at IS NOT NULL
                 FROM isp_catalog.quarantined_records q
                 LEFT JOIN isp_catalog.quarantine_replays r ON r.quarantine_id = q.quarantine_id
                 WHERE q.receive_time >= to_timestamp($1::bigint)
                   AND q.receive_time < to_timestamp($2::bigint)",
                &[&low, &high],
            )
            .map_err(db)?;
        for row in rows {
            let reference: String = row.try_get(0).map_err(db)?;
            let claimed: bool = row.try_get(1).map_err(db)?;
            let sent: bool = row.try_get(2).map_err(db)?;
            if sent {
                // Replaced by its replay, whose own output carries the same reference.
                report.replayed_originals += 1;
                continue;
            }
            report.unsent_replay_claims += u64::from(claimed);
            add_output(minute, reference_key(&reference), STORE)?;
        }
        Ok(())
    }

    fn load(
        &mut self,
        index: i64,
        zone: &TimeZone,
        root: &Path,
        max_message: usize,
        report: &mut RangeReport,
    ) -> Result<Minute, ServiceError> {
        let mut minute = Minute::default();
        read_lines(&root.join(file_of(index, zone)?), max_message, &mut minute)?;
        self.segments(index, &mut minute, report)?;
        self.store(index, &mut minute, report)?;
        for key in self.queued.remove(&index).unwrap_or_default() {
            add_output(&mut minute, key, QUEUED)?;
        }
        Ok(minute)
    }
}

/// A consumer that reads committed offsets of `group` and watermarks, and never joins the group.
fn offsets_consumer(settings: &KafkaSettings, group: &str) -> Result<BaseConsumer, ServiceError> {
    ClientConfig::new()
        .set("bootstrap.servers", &settings.bootstrap)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .map_err(|e| ServiceError::Io(format!("Kafka: {e}")))
}

/// From each partition's committed position, or its start, to its end.
fn pending_ranges(
    consumer: &BaseConsumer,
    topic: &str,
    partitions: i32,
    next: &BTreeMap<i32, i64>,
) -> Result<Vec<(i32, i64, i64)>, ServiceError> {
    let kafka = |e: rdkafka::error::KafkaError| ServiceError::Io(format!("Kafka: {e}"));
    let mut out = Vec::new();
    for partition in 0..partitions {
        let (low, high) = consumer
            .fetch_watermarks(topic, partition, KAFKA_TIMEOUT)
            .map_err(kafka)?;
        let start = next.get(&partition).copied().unwrap_or(0).max(low);
        if start < high {
            out.push((partition, start, high));
        }
    }
    Ok(out)
}

/// Records not yet durable, by minute, for the minutes in `window`.
fn read_queued(
    config: &Path,
    settings: &KafkaSettings,
    client: &mut postgres::Client,
    window: (i64, i64),
) -> Result<HashMap<i64, Vec<Option<u128>>>, ServiceError> {
    let worker_group = worker_group(config)?;
    let writer_group = ServiceSettings::load(config, 0)?.group;
    let store_group = StoreSettings::load(config)?.group;
    let topics = [
        settings.raw_topic.clone(),
        settings.normalized_topic.clone(),
        settings.quarantine_topic.clone(),
    ];
    let ids = kafka_io::metadata::topic_ids(&settings.bootstrap, &topics)?;
    let partitions: Vec<i32> = (0..settings.partitions).collect();
    let mut queued: HashMap<i64, Vec<Option<u128>>> = HashMap::new();
    let mut total = 0u64;
    let mut add = |seconds: i64, key: Option<u128>| -> Result<(), kafka_io::KafkaIoError> {
        total += 1;
        if total > MAX_QUEUED {
            return Err(kafka_io::KafkaIoError::Usage(format!(
                "more than {MAX_QUEUED} records are still queued; reconcile once the pipeline has caught up"
            )));
        }
        let index = minute_of(seconds);
        if (window.0..=window.1).contains(&index) {
            queued.entry(index).or_default().push(key);
        }
        Ok(())
    };

    // Raw records after the worker's committed offsets.
    let consumer = offsets_consumer(settings, &worker_group)?;
    let mut list = TopicPartitionList::new();
    for p in &partitions {
        list.add_partition(&settings.raw_topic, *p);
    }
    let committed = consumer
        .committed_offsets(list, KAFKA_TIMEOUT)
        .map_err(|e| ServiceError::Io(format!("Kafka: {e}")))?;
    let next: BTreeMap<i32, i64> = committed
        .elements()
        .iter()
        .filter_map(|e| match e.offset() {
            Offset::Offset(o) => Some((e.partition(), o)),
            _ => None,
        })
        .collect();
    let ranges = pending_ranges(&consumer, &settings.raw_topic, settings.partitions, &next)?;
    read_ranges(settings, &settings.raw_topic, &ranges, |_, _, payload| {
        let Ok(envelope) = IngestEnvelope::decode(payload) else {
            return Ok(());
        };
        let Some(time) = envelope.receive_time_utc else {
            return Ok(());
        };
        let complete = envelope.raw_length == envelope.raw_payload.len() as u64;
        let key = complete.then(|| line_key(&envelope.raw_payload));
        add(time.seconds, key)
    })?;

    // Events after the writers' checkpoints, and quarantine records after the store's.
    for (topic, group, is_event) in [
        (&settings.normalized_topic, &writer_group, true),
        (&settings.quarantine_topic, &store_group, false),
    ] {
        let id = ids
            .get(topic)
            .ok_or_else(|| ServiceError::Config(format!("topic {topic} does not exist")))?;
        let progress = load_progress(client, group, &format!("{topic}:{id}"), &partitions)?;
        let next: BTreeMap<i32, i64> = progress.iter().map(|(p, v)| (*p, v.next_offset)).collect();
        let ranges = pending_ranges(&consumer, topic, settings.partitions, &next)?;
        read_ranges(settings, topic, &ranges, |_, _, payload| {
            let (reference, time) = if is_event {
                match CanonicalEvent::decode(payload) {
                    Ok(e) => (e.raw_archive_ref, e.receive_time_utc),
                    Err(_) => return Ok(()),
                }
            } else {
                match QuarantineRecord::decode(payload) {
                    Ok(r) => (r.raw_archive_ref, r.receive_time_utc),
                    Err(_) => return Ok(()),
                }
            };
            match time {
                Some(t) => add(t.seconds, reference_key(&reference)),
                None => Ok(()),
            }
        })?;
    }
    Ok(queued)
}

#[derive(serde::Deserialize)]
struct Doc {
    worker: Option<WorkerDoc>,
    kafka: Option<KafkaDoc>,
}
#[derive(serde::Deserialize)]
struct WorkerDoc {
    archive_timezone: String,
}
#[derive(serde::Deserialize)]
struct KafkaDoc {
    consumer: ConsumerDoc,
}
#[derive(serde::Deserialize)]
struct ConsumerDoc {
    group_id: String,
}

fn read_doc(config: &Path) -> Result<Doc, ServiceError> {
    let unreadable =
        |e: std::io::Error| ServiceError::Config(format!("cannot read {}: {e}", config.display()));
    if std::fs::metadata(config).map_err(unreadable)?.len() > MAX_CONFIG_BYTES {
        return Err(ServiceError::Config(format!(
            "{} is too large",
            config.display()
        )));
    }
    serde_yaml_ng::from_str(&std::fs::read_to_string(config).map_err(unreadable)?)
        .map_err(|e| ServiceError::Config(format!("invalid {}: {e}", config.display())))
}

fn archive_zone(config: &Path) -> Result<TimeZone, ServiceError> {
    let name = read_doc(config)?
        .worker
        .ok_or_else(|| ServiceError::Config("the config has no worker section".to_owned()))?
        .archive_timezone;
    TimeZone::get(&name)
        .map_err(|e| ServiceError::Config(format!("invalid worker.archive_timezone: {e}")))
}

fn worker_group(config: &Path) -> Result<String, ServiceError> {
    Ok(read_doc(config)?
        .kafka
        .ok_or_else(|| ServiceError::Config("the config has no kafka section".to_owned()))?
        .consumer
        .group_id)
}

/// Discards over `[low, high)` seconds: from the last sample at or before `low` to the first at or after
/// `high`, and the part of that in the two samples that straddle the edges.
fn discards(samples: &[StatsSample], low: i64, high: i64) -> Option<(u64, u64)> {
    let before = |t: i64| samples.iter().rev().find(|s| s.at.as_second() <= t);
    let after = |t: i64| samples.iter().find(|s| s.at.as_second() >= t);
    let (start, end) = (before(low)?, after(high)?);
    let start_after = after(low)?;
    let end_before = before(high)?;
    let total = end.discarded.saturating_sub(start.discarded);
    let edges = start_after.discarded.saturating_sub(start.discarded)
        + end.discarded.saturating_sub(end_before.discarded);
    Some((total, edges.min(total)))
}

/// Completes the report from the counted lines and rsyslog's samples.
fn conclude(report: &mut RangeReport, samples: Option<&[StatsSample]>, low: i64, high: i64) {
    let mut explained: Option<u64> = None;
    if let Some(samples) = samples {
        if let Some((total, edges)) = discards(samples, low, high) {
            report.counted_discards = Some(total);
            report.discards_at_edges = Some(edges);
            explained = Some(total);
        }
        if let Some(latest) = samples.last() {
            report.forward_queue_lines = Some(latest.queued);
            report.forward_queue_counted = high > minute_of(latest.at.as_second()) * 60;
            if report.forward_queue_counted {
                explained = explained.map(|e| e + latest.queued);
            }
        }
    }
    report.archive_unexplained = match explained {
        Some(e) => Some(
            i64::try_from(i128::from(report.missing_lines) - i128::from(e)).unwrap_or(i64::MAX),
        ),
        None if report.missing_lines == 0 => Some(0),
        None => None,
    };
    report.reconciled = report.archive_unexplained == Some(0) && report.extra_outputs == 0;
}

/// Reconciles the archive minute files of a range.
///
/// # Errors
/// Fails on an invalid range, a database, broker or file error, or a bound exceeded.
pub fn reconcile_range(config: &Path, options: &RangeOptions) -> Result<RangeReport, ServiceError> {
    let zone = archive_zone(config)?;
    let first = parse_minute(&options.from, &zone)?;
    let end = parse_minute(&options.to, &zone)?;
    let minutes = end - first;
    if !(1..=MAX_RANGE_MINUTES).contains(&minutes) {
        return Err(ServiceError::Config(format!(
            "--to must be 1 to {MAX_RANGE_MINUTES} minutes after --from"
        )));
    }
    if zone.to_offset(
        Timestamp::from_second(first * 60).map_err(|e| ServiceError::Config(e.to_string()))?,
    ) != zone.to_offset(
        Timestamp::from_second(end * 60).map_err(|e| ServiceError::Config(e.to_string()))?,
    ) {
        return Err(ServiceError::Config(
            "the range crosses a change of the archive timezone's offset; split it there"
                .to_owned(),
        ));
    }
    let settings = KafkaSettings::load(config)?;
    let catalog = CatalogConfig::load(config)?;
    let samples = options
        .rsyslog_stats
        .as_deref()
        .map(|path| read_rsyslog_samples(path, &zone))
        .transpose()?;
    let mut client = catalog.connect()?;
    let queued = read_queued(config, &settings, &mut client, (first - 1, end))?;
    let mut sources = Sources {
        client,
        catalog: &catalog,
        queued,
    };
    let mut report = RangeReport {
        from: options.from.clone(),
        to: options.to.clone(),
        minutes,
        ..RangeReport::default()
    };
    // The minutes before and after the range are read only to absorb one-minute shifts at its edges.
    let mut previous: Option<(i64, Minute)> = None;
    for index in (first - 1)..=end {
        let mut minute = sources.load(
            index,
            &zone,
            &options.archive_root,
            settings.max_message_bytes,
            &mut report,
        )?;
        settle_own(&mut minute);
        if let Some((before, mut older)) = previous.take() {
            settle_pair(&mut older, &mut minute);
            if (first..end).contains(&before) {
                finalize(&older, &mut report);
            }
        }
        previous = Some((index, minute));
    }
    conclude(&mut report, samples.as_deref(), first * 60, end * 60);
    Ok(report)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn minute(lines: &[(u128, u32)], outputs: &[(u128, [u32; 3])]) -> Minute {
        Minute {
            lines: lines.iter().copied().collect(),
            outputs: outputs.iter().copied().collect(),
            archive_lines: lines.iter().map(|(_, n)| u64::from(*n)).sum(),
            file_found: true,
            ..Minute::default()
        }
    }

    fn run(minutes: Vec<Minute>) -> RangeReport {
        // The first and last are the neighbour minutes, as in reconcile_range.
        let last = minutes.len() - 1;
        let mut report = RangeReport::default();
        let mut previous: Option<(usize, Minute)> = None;
        for (index, mut m) in minutes.into_iter().enumerate() {
            settle_own(&mut m);
            if let Some((before, mut older)) = previous.take() {
                settle_pair(&mut older, &mut m);
                if before >= 1 && before < last {
                    finalize(&older, &mut report);
                }
            }
            previous = Some((index, m));
        }
        conclude(&mut report, None, 0, 60);
        report
    }

    #[test]
    fn every_line_with_one_output_reconciles_by_class() {
        let report = run(vec![
            minute(&[], &[]),
            minute(
                &[(5, 2), (6, 1), (7, 1)],
                &[(5, [1, 1, 0]), (6, [0, 0, 1]), (7, [1, 0, 0])],
            ),
            minute(&[], &[]),
        ]);
        assert_eq!(report.archive_lines, 4);
        assert_eq!(
            (report.parsed, report.quarantined, report.still_queued),
            (2, 1, 1)
        );
        assert_eq!((report.missing_lines, report.extra_outputs), (0, 0));
        assert!(report.reconciled);
    }

    #[test]
    fn a_line_written_one_minute_off_still_matches() {
        // The output names minute 1; rsyslog wrote the line into minute 2, and the reverse.
        let report = run(vec![
            minute(&[], &[]),
            minute(&[(9, 1)], &[(8, [1, 0, 0])]),
            minute(&[(8, 1)], &[(9, [1, 0, 0])]),
            minute(&[], &[]),
        ]);
        assert_eq!(report.parsed, 2);
        assert!(report.reconciled, "{report:?}");
    }

    #[test]
    fn a_shift_across_the_range_edge_is_absorbed_by_the_neighbour() {
        // The range's line has its output in the minute before the range.
        let report = run(vec![
            minute(&[], &[(4, [1, 0, 0])]),
            minute(&[(4, 1)], &[]),
            minute(&[], &[]),
        ]);
        assert_eq!((report.parsed, report.missing_lines), (1, 0));
        assert!(report.reconciled);
    }

    #[test]
    fn a_missing_output_and_a_double_output_are_reported() {
        let report = run(vec![
            minute(&[], &[]),
            minute(&[(1, 1), (2, 1)], &[(2, [1, 1, 0])]),
            minute(&[], &[]),
        ]);
        assert_eq!((report.missing_lines, report.extra_outputs), (1, 1));
        // No statistics file: the missing line is not assumed to be a discard.
        assert_eq!(report.archive_unexplained, None);
        assert!(!report.reconciled);
    }

    #[test]
    fn identical_lines_need_as_many_outputs() {
        let report = run(vec![
            minute(&[], &[]),
            minute(&[(3, 3)], &[(3, [2, 0, 0])]),
            minute(&[], &[]),
        ]);
        assert_eq!((report.parsed, report.missing_lines), (2, 1));
    }

    #[test]
    fn long_lines_and_truncated_outputs_match_by_count() {
        let mut m = minute(&[(BY_COUNT, 2)], &[]);
        add_output(&mut m, None, STORE).expect("add");
        add_output(&mut m, None, STORE).expect("add");
        let report = run(vec![minute(&[], &[]), m, minute(&[], &[])]);
        assert_eq!(
            (report.quarantined, report.outputs_without_reference),
            (2, 2)
        );
        assert!(report.reconciled);
    }

    #[test]
    fn discards_cover_the_range_and_the_edges_are_shown() {
        let at = |s: i64| Timestamp::from_second(s).expect("time");
        let samples = [
            StatsSample {
                at: at(0),
                discarded: 0,
                queued: 0,
            },
            StatsSample {
                at: at(50),
                discarded: 1,
                queued: 0,
            },
            StatsSample {
                at: at(70),
                discarded: 3,
                queued: 0,
            },
            StatsSample {
                at: at(130),
                discarded: 3,
                queued: 0,
            },
        ];
        assert_eq!(discards(&samples, 60, 120), Some((2, 2)));
        // Not covered by the file: unknown, never 0.
        assert_eq!(discards(&samples, 100, 200), None);
        let mut report = RangeReport {
            missing_lines: 2,
            ..RangeReport::default()
        };
        conclude(&mut report, Some(&samples), 60, 120);
        assert_eq!(report.archive_unexplained, Some(0));
        assert!(!report.forward_queue_counted);
    }

    #[test]
    fn minutes_and_files_follow_the_archive_zone() {
        let zone = TimeZone::get("Asia/Karachi").expect("zone");
        let index = parse_minute("2026-11-19T00:20", &zone).expect("minute");
        assert_eq!(file_of(index, &zone).expect("file"), "2026/11/19/00/20.log");
        assert_eq!(
            file_of(index - 21, &zone).expect("file"),
            "2026/11/18/23/59.log"
        );
        assert!(parse_minute("2026-11-19 00:20", &zone).is_err());
        // The key of a reference equals the key of its line.
        let line = b"<134>Nov 19 00:20:01 fictional line";
        let reference = format!(
            "rsyslog-archive:v1:2026/11/19/00/20.log:sha256:{}",
            archive_ref::line_hash(line)
        );
        assert_eq!(reference_key(&reference), Some(line_key(line)));
        assert_eq!(reference_key("kafka:raw.syslog:id/0@1"), None);
    }
}
