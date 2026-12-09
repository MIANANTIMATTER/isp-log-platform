//! Classifies everything in `raw.syslog` and reconciles it against the archive and rsyslog's
//! counters, so every line is accounted for.
//!
//! This reads only. A record whose ingest id was already seen is a transport retry: it is counted
//! and left out of the comparison. Content is never used to decide that two records are the same.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use common::envelope::{decode_envelope, parse_ingest_id};
use inventory::{PlatformSettings, Snapshot, load_inventory};
use parser_core::ReportedNames;
use parser_core::admission::AdmissionLimits;
use parser_core::envelope::parse_header;
use sha2::{Digest, Sha256};

use crate::KafkaIoError;
use crate::consumer::read_topic;
use crate::replay::{Fingerprint, visit_lines};
use crate::settings::KafkaSettings;

/// Distinct source addresses reported one by one. The rest are counted together.
pub const MAX_REPORTED_SOURCES: usize = 4096;
/// Most lines or ingest ids an audit will hold, to bound its memory.
pub const MAX_COMPARE_LINES: u64 = 10_000_000;
/// Largest rsyslog statistics file read.
pub const MAX_STATS_BYTES: u64 = 256 * 1024 * 1024;
/// Longest missing runs reported.
const REPORTED_RUNS: usize = 12;
const REPEAT_MARKER: &[u8] = b"message repeated ";
const REPEAT_TAIL: &[u8] = b" times: [";
/// Longest repeat count accepted, in digits.
const MAX_REPEAT_DIGITS: usize = 9;
/// Queues that belong to the forward.
const FORWARD_QUEUE_PREFIX: &str = "isp_forward";

/// A run of consecutive archive lines missing from Kafka, for backfill. Line numbers start at 1.
/// It holds positions only, never log content.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingRange {
    /// Archive file.
    pub file: String,
    /// First missing line.
    pub first_line: u64,
    /// Last missing line.
    pub last_line: u64,
}

impl MissingRange {
    /// Lines in this range.
    #[must_use]
    pub fn lines(&self) -> u64 {
        self.last_line - self.first_line + 1
    }

    /// The range as JSON.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "file": self.file,
            "first_line": self.first_line,
            "last_line": self.last_line,
            "lines": self.lines(),
        })
    }
}

/// What rsyslog reports about the forward's queues.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RsyslogCounts {
    /// Lines the forward discarded, across restarts.
    pub discarded: u64,
    /// Lines still queued.
    pub queued: u64,
}

/// What the topic holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditReport {
    /// All records, retried copies included.
    pub records: u64,
    /// Records that are not valid envelopes (`INVALID_ENVELOPE`).
    pub invalid_envelope: u64,
    /// Valid records with no ingest id.
    pub records_without_id: u64,
    /// Records whose ingest id was already seen: transport retries.
    pub retry_copies: u64,
    /// Replays of stored quarantine records (ADR 0023). Not archive lines, so not compared.
    pub replays: u64,
    /// Unique valid records from an address in the inventory.
    pub known_sender: u64,
    /// Unique valid records from an address outside the inventory (`UNKNOWN_DEVICE`).
    pub unknown_sender: u64,
    /// Known sender whose envelope claims a different device.
    pub envelope_identity_mismatch: u64,
    /// Known sender whose line names a different inventory router.
    pub reported_name_mismatch: u64,
    /// Lines of the form `message repeated N times`.
    pub repeat_lines: u64,
    /// The sum of N over those lines.
    pub repeat_events: u64,
    /// Events the unique lines stand for: one for an ordinary line, N for a repeat line.
    pub expanded_events: u64,
    /// Fingerprint of the unique records' raw lines.
    pub fingerprint: Fingerprint,
    /// Unique valid records per source address.
    pub per_source: BTreeMap<String, u64>,
    /// Unique valid records from sources beyond the reporting limit.
    pub other_sources: u64,
    /// Lines in the compared files.
    pub compared_file_lines: u64,
    /// Lines in the files that are not in the topic. Identical lines are counted one by one.
    pub missing_lines: u64,
    /// Unique records that are not in the files, or are there more times.
    pub extra_lines: u64,
    /// Separate runs of consecutive missing lines, in file order.
    pub missing_runs: u64,
    /// The longest runs. Positions only, never log content.
    pub missing_ranges: Vec<MissingRange>,
    /// rsyslog's counters, if a statistics file was given.
    pub rsyslog: Option<RsyslogCounts>,
}

impl AuditReport {
    /// Missing lines that neither a discard counter nor a queue explains. Negative means rsyslog
    /// counted more discards than lines are missing. Zero is the only reconciled value.
    #[must_use]
    pub fn unexplained_lines(&self) -> Option<i128> {
        self.rsyslog.map(|counts| {
            i128::from(self.missing_lines)
                - i128::from(counts.discarded)
                - i128::from(counts.queued)
        })
    }

    /// True if every archived line is in Kafka, counted as discarded, or still queued.
    #[must_use]
    pub fn is_reconciled(&self) -> bool {
        self.unexplained_lines() == Some(0) && self.extra_lines == 0
    }

    /// The report as one JSON object.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        let unexplained = self
            .unexplained_lines()
            .map(|v| i64::try_from(v).unwrap_or(i64::MAX));
        serde_json::json!({
            "records": self.records,
            "invalid_envelope": self.invalid_envelope,
            "records_without_id": self.records_without_id,
            "retry_copies": self.retry_copies,
            "replays": self.replays,
            "unique_lines": self.fingerprint.lines,
            "known_sender": self.known_sender,
            "unknown_sender": self.unknown_sender,
            "envelope_identity_mismatch": self.envelope_identity_mismatch,
            "reported_name_mismatch": self.reported_name_mismatch,
            "repeat_lines": self.repeat_lines,
            "repeat_events": self.repeat_events,
            "expanded_events": self.expanded_events,
            "valid_bytes": self.fingerprint.bytes,
            "fingerprint": format!("{:032x}", self.fingerprint.sum),
            "per_source": self.per_source,
            "other_sources": self.other_sources,
            "compared_file_lines": self.compared_file_lines,
            "missing_lines": self.missing_lines,
            "extra_lines": self.extra_lines,
            "missing_runs": self.missing_runs,
            "missing_ranges": self.missing_ranges.iter().map(MissingRange::to_json).collect::<Vec<_>>(),
            "rsyslog_discarded": self.rsyslog.map(|c| c.discarded),
            "rsyslog_queued": self.rsyslog.map(|c| c.queued),
            "unexplained_lines": unexplained,
            "reconciled": self.is_reconciled(),
        })
    }
}

/// The N of a `message repeated N times: [` line, if this is one.
#[must_use]
pub fn repeat_count(line: &[u8]) -> Option<u64> {
    let start = line
        .windows(REPEAT_MARKER.len())
        .position(|w| w == REPEAT_MARKER)?
        + REPEAT_MARKER.len();
    let rest = line.get(start..)?;
    let digits = rest.iter().take_while(|b| b.is_ascii_digit()).count();
    if digits == 0 || digits > MAX_REPEAT_DIGITS || !rest.get(digits..)?.starts_with(REPEAT_TAIL) {
        return None;
    }
    std::str::from_utf8(rest.get(..digits)?)
        .ok()?
        .parse()
        .ok()
        .filter(|n| *n > 0)
}

fn line_hash(line: &[u8]) -> u128 {
    let digest = Sha256::digest(line);
    let mut head = [0u8; 16];
    head.copy_from_slice(&digest[..16]);
    u128::from_le_bytes(head)
}

/// The tag and hostname a line reports, read from its valid UTF-8 start.
fn header_names(line: &[u8]) -> Option<ReportedNames<'_>> {
    let text = match std::str::from_utf8(line) {
        Ok(text) => text,
        Err(e) => std::str::from_utf8(line.get(..e.valid_up_to())?).ok()?,
    };
    parse_header(text).map(|h| ReportedNames::from_header(&h))
}

#[derive(Default)]
struct QueueTotal {
    last_discarded: u64,
    carried: u64,
    size: u64,
}

/// Adds one impstats line. A counter that goes down means rsyslog restarted, so the previous total
/// is carried forward and no discard is forgotten.
fn add_stats_line(line: &str, queues: &mut HashMap<String, QueueTotal>) {
    let Some(at) = line.find('{') else {
        return;
    };
    let Ok(item) = serde_json::from_str::<serde_json::Value>(&line[at..]) else {
        return;
    };
    let Some(name) = item.get("name").and_then(serde_json::Value::as_str) else {
        return;
    };
    if item.get("origin").and_then(serde_json::Value::as_str) != Some("core.queue")
        || !name.starts_with(FORWARD_QUEUE_PREFIX)
    {
        return;
    }
    let number = |key: &str| {
        item.get(key)
            .and_then(serde_json::Value::as_u64)
            .unwrap_or(0)
    };
    let discarded = number("discarded.full") + number("discarded.nf");
    let queue = queues.entry(name.to_owned()).or_default();
    if discarded < queue.last_discarded {
        queue.carried += queue.last_discarded;
    }
    queue.last_discarded = discarded;
    queue.size = number("size");
}

/// Reads the forward's discards and queue sizes from an impstats file.
///
/// # Errors
/// Fails if the file is unreadable or above the size limit.
pub fn read_rsyslog_counts(path: &Path) -> Result<RsyslogCounts, KafkaIoError> {
    let failed = |e: std::io::Error| KafkaIoError::Io(format!("{}: {e}", path.display()));
    let file = File::open(path).map_err(failed)?;
    if file.metadata().map_err(failed)?.len() > MAX_STATS_BYTES {
        return Err(KafkaIoError::Usage(format!(
            "{} is above the {MAX_STATS_BYTES} byte limit",
            path.display()
        )));
    }
    let mut queues: HashMap<String, QueueTotal> = HashMap::new();
    for line in BufReader::new(file).lines() {
        add_stats_line(&line.map_err(failed)?, &mut queues);
    }
    Ok(queues
        .values()
        .fold(RsyslogCounts::default(), |total, queue| RsyslogCounts {
            discarded: total.discarded + queue.carried + queue.last_discarded,
            queued: total.queued + queue.size,
        }))
}

/// rsyslog's forward counters at one statistics sample (Step 1.10e2, ADR 0024).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatsSample {
    /// When rsyslog wrote the sample.
    pub at: jiff::Timestamp,
    /// Lines the forward discarded up to this sample, across restarts.
    pub discarded: u64,
    /// Lines in the forward's queues at this sample.
    pub queued: u64,
}

/// The time an impstats line starts with, such as `Sat Nov 28 13:13:02 2026`, in rsyslog's local time.
fn stats_time(line: &str, zone: &jiff::tz::TimeZone) -> Option<jiff::Timestamp> {
    let (head, _) = line.split_once(": {")?;
    let words: Vec<&str> = head.split_whitespace().collect();
    let text = words.join(" ");
    let civil = jiff::civil::DateTime::strptime("%a %b %d %H:%M:%S %Y", &text).ok()?;
    zone.to_ambiguous_timestamp(civil).compatible().ok()
}

/// Reads the forward's counters per statistics sample, in time order. Lines without a readable time are
/// skipped. rsyslog writes the time in its local zone, `zone`, which on the single server is the archive's.
///
/// # Errors
/// Fails if the file is unreadable or above the size limit.
pub fn read_rsyslog_samples(
    path: &Path,
    zone: &jiff::tz::TimeZone,
) -> Result<Vec<StatsSample>, KafkaIoError> {
    let failed = |e: std::io::Error| KafkaIoError::Io(format!("{}: {e}", path.display()));
    let file = File::open(path).map_err(failed)?;
    if file.metadata().map_err(failed)?.len() > MAX_STATS_BYTES {
        return Err(KafkaIoError::Usage(format!(
            "{} is above the {MAX_STATS_BYTES} byte limit",
            path.display()
        )));
    }
    let mut queues: HashMap<String, QueueTotal> = HashMap::new();
    let mut samples: Vec<StatsSample> = Vec::new();
    let total = |queues: &HashMap<String, QueueTotal>, at| {
        queues.values().fold(
            StatsSample {
                at,
                discarded: 0,
                queued: 0,
            },
            |sum, q| StatsSample {
                at,
                discarded: sum.discarded + q.carried + q.last_discarded,
                queued: sum.queued + q.size,
            },
        )
    };
    let mut current: Option<jiff::Timestamp> = None;
    for line in BufReader::new(file).lines() {
        let line = line.map_err(failed)?;
        let Some(at) = stats_time(&line, zone) else {
            continue;
        };
        if current.is_some_and(|c| c != at)
            && let Some(previous) = current
        {
            samples.push(total(&queues, previous));
        }
        current = Some(at);
        add_stats_line(&line, &mut queues);
    }
    if let Some(at) = current {
        samples.push(total(&queues, at));
    }
    samples.sort_by_key(|s| s.at);
    Ok(samples)
}

/// Reads the whole raw topic and classifies each record. With `inputs`, also finds exactly which
/// lines differ from those files, counting identical lines one by one. With `rsyslog_stats`, also
/// reconciles the difference against rsyslog's counters. With `missing_out`, writes every missing
/// range to a new file, one JSON object per line, for backfill.
///
/// # Errors
/// Fails if a file or the topic cannot be read, or the data exceeds the audit's memory limit.
pub fn audit(
    settings: &KafkaSettings,
    inventory_path: &Path,
    inputs: &[PathBuf],
    rsyslog_stats: Option<&Path>,
    missing_out: Option<&Path>,
) -> Result<AuditReport, KafkaIoError> {
    let writer = missing_out
        .map(|path| {
            File::create_new(path)
                .map(BufWriter::new)
                .map_err(|e| KafkaIoError::Io(format!("cannot create {}: {e}", path.display())))
        })
        .transpose()?;
    let inventory = load_inventory(
        inventory_path,
        &PlatformSettings::offline(AdmissionLimits::default()),
    )
    .map_err(|e| KafkaIoError::Config(e.to_string()))?;
    let mut by_source: HashMap<String, Vec<String>> = HashMap::new();
    for device in &inventory.devices {
        for address in &device.source_addresses {
            by_source
                .entry(address.clone())
                .or_default()
                .push(device.context.device_id.clone());
        }
    }
    let snapshot = Snapshot::new(inventory);
    let mut report = AuditReport::default();
    if let Some(path) = rsyslog_stats {
        report.rsyslog = Some(read_rsyslog_counts(path)?);
    }
    let mut balance: HashMap<u128, i64> = HashMap::new();
    if !inputs.is_empty() {
        visit_lines(inputs, settings.max_message_bytes, |_, line, _| {
            report.compared_file_lines += 1;
            if report.compared_file_lines > MAX_COMPARE_LINES {
                return Err(KafkaIoError::Usage(format!(
                    "audit compares at most {MAX_COMPARE_LINES} lines"
                )));
            }
            *balance.entry(line_hash(line)).or_insert(0) += 1;
            Ok(())
        })?;
    }
    let mut seen_ids: HashSet<u128> = HashSet::new();
    read_topic(settings, &settings.raw_topic, |_, _, payload| {
        report.records += 1;
        let Ok(envelope) = decode_envelope(payload, settings.max_message_bytes) else {
            report.invalid_envelope += 1;
            return Ok(());
        };
        if envelope.replay_generation > 0 {
            report.replays += 1;
            return Ok(());
        }
        match parse_ingest_id(&envelope.ingest_id) {
            Some(id) => {
                if !seen_ids.insert(id) {
                    report.retry_copies += 1;
                    return Ok(());
                }
                if seen_ids.len() as u64 > MAX_COMPARE_LINES {
                    return Err(KafkaIoError::Usage(format!(
                        "audit holds at most {MAX_COMPARE_LINES} ingest ids"
                    )));
                }
            }
            None => report.records_without_id += 1,
        }
        let line = &envelope.raw_payload;
        report.fingerprint.add(line);
        if !inputs.is_empty() {
            *balance.entry(line_hash(line)).or_insert(0) -= 1;
        }
        report.expanded_events += 1;
        if let Some(count) = repeat_count(line) {
            report.repeat_lines += 1;
            report.repeat_events += count;
            report.expanded_events += count - 1;
        }
        if report.per_source.len() < MAX_REPORTED_SOURCES
            || report.per_source.contains_key(&envelope.source_address)
        {
            *report
                .per_source
                .entry(envelope.source_address.clone())
                .or_insert(0) += 1;
        } else {
            report.other_sources += 1;
        }
        match by_source.get(&envelope.source_address) {
            None => report.unknown_sender += 1,
            Some(devices) => {
                report.known_sender += 1;
                if !envelope.device_id.is_empty() && !devices.contains(&envelope.device_id) {
                    report.envelope_identity_mismatch += 1;
                }
                let named = header_names(line).and_then(|names| snapshot.device_by_names(names));
                if named.is_some_and(|d| !devices.contains(&d.context.device_id)) {
                    report.reported_name_mismatch += 1;
                }
            }
        }
        Ok(())
    })?;
    for difference in balance.values() {
        if *difference > 0 {
            report.missing_lines += difference.unsigned_abs();
        } else {
            report.extra_lines += difference.unsigned_abs();
        }
    }
    if report.missing_lines > 0 {
        locate_missing(settings, inputs, &balance, writer, &mut report)?;
    }
    Ok(report)
}

/// Follows the lines of the files in order and closes a range at each gap or file change.
#[derive(Default)]
struct RangeTracker {
    file: Option<PathBuf>,
    line: u64,
    start: Option<u64>,
}

impl RangeTracker {
    fn close(&mut self, last_line: u64) -> Option<MissingRange> {
        let first_line = self.start.take()?;
        let file = self.file.as_ref()?.display().to_string();
        Some(MissingRange {
            file,
            first_line,
            last_line,
        })
    }

    /// Records the next line and returns a range if this line ended one.
    fn observe(&mut self, file: &Path, missing: bool) -> Option<MissingRange> {
        let mut closed = None;
        if self.file.as_deref() != Some(file) {
            closed = self.close(self.line);
            self.file = Some(file.to_path_buf());
            self.line = 0;
        }
        self.line += 1;
        if missing {
            self.start.get_or_insert(self.line);
        } else if closed.is_none() {
            closed = self.close(self.line - 1);
        }
        closed
    }

    fn finish(&mut self) -> Option<MissingRange> {
        self.close(self.line)
    }
}

/// Keeps the largest ranges for the report and writes every range to the optional file.
struct RangeSink {
    writer: Option<BufWriter<File>>,
    largest: Vec<MissingRange>,
    count: u64,
}

impl RangeSink {
    fn add(&mut self, range: MissingRange) -> Result<(), KafkaIoError> {
        self.count += 1;
        if let Some(writer) = &mut self.writer {
            writeln!(writer, "{}", range.to_json())
                .map_err(|e| KafkaIoError::Io(format!("cannot write missing ranges: {e}")))?;
        }
        self.largest.push(range);
        if self.largest.len() > REPORTED_RUNS * 8 {
            self.largest.sort_by_key(|r| std::cmp::Reverse(r.lines()));
            self.largest.truncate(REPORTED_RUNS);
        }
        Ok(())
    }
}

/// Walks the files in order and records where the missing lines are. For identical lines, the
/// last copies are the ones reported missing.
fn locate_missing(
    settings: &KafkaSettings,
    inputs: &[PathBuf],
    balance: &HashMap<u128, i64>,
    writer: Option<BufWriter<File>>,
    report: &mut AuditReport,
) -> Result<(), KafkaIoError> {
    let mut remaining: HashMap<u128, i64> = balance
        .iter()
        .filter(|(_, difference)| **difference > 0)
        .map(|(hash, difference)| (*hash, *difference))
        .collect();
    let mut copies: HashMap<u128, i64> = HashMap::with_capacity(remaining.len());
    visit_lines(inputs, settings.max_message_bytes, |_, line, _| {
        let hash = line_hash(line);
        if remaining.contains_key(&hash) {
            *copies.entry(hash).or_insert(0) += 1;
        }
        Ok(())
    })?;
    let mut seen: HashMap<u128, i64> = HashMap::with_capacity(remaining.len());
    let mut tracker = RangeTracker::default();
    let mut sink = RangeSink {
        writer,
        largest: Vec::new(),
        count: 0,
    };
    visit_lines(inputs, settings.max_message_bytes, |path, line, _| {
        let hash = line_hash(line);
        let mut missing = false;
        if let (Some(left), Some(total)) = (remaining.get_mut(&hash), copies.get(&hash)) {
            let position = seen.entry(hash).or_insert(0);
            *position += 1;
            if *left > 0 && *position > total - *left {
                *left -= 1;
                missing = true;
            }
        }
        if let Some(range) = tracker.observe(path, missing) {
            sink.add(range)?;
        }
        Ok(())
    })?;
    if let Some(range) = tracker.finish() {
        sink.add(range)?;
    }
    if let Some(writer) = &mut sink.writer {
        writer
            .flush()
            .map_err(|e| KafkaIoError::Io(format!("cannot write missing ranges: {e}")))?;
    }
    sink.largest.sort_by_key(|r| std::cmp::Reverse(r.lines()));
    sink.largest.truncate(REPORTED_RUNS);
    report.missing_runs = sink.count;
    report.missing_ranges = sink.largest;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn repeat_counts() {
        let cases: [(&[u8], Option<u64>); 7] = [
            (b"h t: message repeated 4 times: [ x]", Some(4)),
            (
                b"h firewall,info message repeated 12 times: [ t: x]",
                Some(12),
            ),
            (b"h t: message repeated 0 times: [ x]", None),
            (b"h t: message repeated x times: [ x]", None),
            (b"h t: message repeated 3 times", None),
            (b"h t: message repeated 9999999999 times: [ x]", None),
            (b"h t: an ordinary line", None),
        ];
        for (line, expected) in cases {
            assert_eq!(
                repeat_count(line),
                expected,
                "{}",
                String::from_utf8_lossy(line)
            );
        }
    }

    #[test]
    fn a_bad_byte_after_the_header_keeps_the_tag() {
        assert_eq!(
            header_names(b"Nov  1 00:00:00 relay EXAMPLE-R1: text \xff tail").map(|n| n.tag),
            Some("EXAMPLE-R1")
        );
    }

    fn stats(lines: &[&str]) -> RsyslogCounts {
        let mut queues = HashMap::new();
        for line in lines {
            add_stats_line(line, &mut queues);
        }
        queues
            .values()
            .fold(RsyslogCounts::default(), |t, q| RsyslogCounts {
                discarded: t.discarded + q.carried + q.last_discarded,
                queued: t.queued + q.size,
            })
    }

    #[test]
    fn stats_use_the_latest_value_of_forward_queues_only() {
        let counts = stats(&[
            r#"2026-11-23 x: {"name":"isp_forward queue","origin":"core.queue","size":5,"discarded.full":2,"discarded.nf":1}"#,
            r#"2026-11-23 x: {"name":"isp_forward queue","origin":"core.queue","size":3,"discarded.full":7,"discarded.nf":1}"#,
            r#"2026-11-23 x: {"name":"isp_forward queue[DA]","origin":"core.queue","size":4,"discarded.full":1,"discarded.nf":0}"#,
            r#"2026-11-23 x: {"name":"main Q","origin":"core.queue","size":99,"discarded.full":99,"discarded.nf":0}"#,
            r#"2026-11-23 x: {"name":"isp_forward","origin":"core.action","processed":9}"#,
            "not json",
        ]);
        assert_eq!(
            counts,
            RsyslogCounts {
                discarded: 9,
                queued: 7
            }
        );
    }

    #[test]
    fn a_restart_does_not_forget_discards() {
        let counts = stats(&[
            r#"{"name":"isp_forward queue","origin":"core.queue","size":0,"discarded.full":10,"discarded.nf":0}"#,
            r#"{"name":"isp_forward queue","origin":"core.queue","size":0,"discarded.full":2,"discarded.nf":0}"#,
            r#"{"name":"isp_forward queue","origin":"core.queue","size":1,"discarded.full":3,"discarded.nf":0}"#,
        ]);
        assert_eq!(
            counts,
            RsyslogCounts {
                discarded: 13,
                queued: 1
            }
        );
    }

    #[test]
    fn samples_carry_rsyslogs_time_and_survive_a_restart() {
        // ADR 0024: impstats lines start with rsyslog's local time, with a space-padded day.
        let zone = jiff::tz::TimeZone::get("Asia/Karachi").expect("zone");
        let queue = |full: u64, size: u64| {
            format!(
                r#"{{"name":"isp_forward queue","origin":"core.queue","size":{size},"discarded.full":{full},"discarded.nf":0}}"#
            )
        };
        let text = [
            format!("Sat Nov  7 10:00:00 2026: {}", queue(4, 0)),
            r#"Sat Nov  7 10:00:00 2026: { "name": "global", "origin": "dynstats" }"#.to_owned(),
            format!("Sat Nov  7 10:00:10 2026: {}", queue(6, 2)),
            format!("Sat Nov  7 10:00:20 2026: {}", queue(1, 0)),
            queue(9, 9),
        ]
        .join("\n");
        let dir = std::env::temp_dir().join(format!("isp-stats-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("stats.log");
        std::fs::write(&path, text).expect("write");
        let samples = read_rsyslog_samples(&path, &zone).expect("samples");
        std::fs::remove_dir_all(&dir).expect("clean");
        let start = jiff::civil::date(2026, 11, 7)
            .at(10, 0, 0, 0)
            .to_zoned(zone)
            .expect("zoned")
            .timestamp();
        assert_eq!(samples.len(), 3, "the line without a time is skipped");
        assert_eq!(samples[0].at, start);
        assert_eq!(
            (
                samples[0].discarded,
                samples[1].discarded,
                samples[1].queued
            ),
            (4, 6, 2)
        );
        // rsyslog restarted: its counter fell to 1, and the 6 before are kept.
        assert_eq!(samples[2].discarded, 7);
    }

    #[test]
    fn missing_ranges_are_per_file_and_one_based() {
        let (a, b) = (Path::new("/archive/00.log"), Path::new("/archive/01.log"));
        let mut tracker = RangeTracker::default();
        let mut ranges = Vec::new();
        for (file, missing) in [
            (a, false),
            (a, true),
            (a, true),
            (a, false),
            (a, true),
            (b, true),
            (b, true),
            (b, false),
            (b, true),
        ] {
            ranges.extend(tracker.observe(file, missing));
        }
        ranges.extend(tracker.finish());
        let got: Vec<(&str, u64, u64)> = ranges
            .iter()
            .map(|r| (r.file.as_str(), r.first_line, r.last_line))
            .collect();
        assert_eq!(
            got,
            [
                ("/archive/00.log", 2, 3),
                ("/archive/00.log", 5, 5),
                ("/archive/01.log", 1, 2),
                ("/archive/01.log", 4, 4),
            ]
        );
        assert_eq!(ranges.iter().map(MissingRange::lines).sum::<u64>(), 6);
    }

    #[test]
    fn reconciliation_is_exact() {
        let mut report = AuditReport {
            missing_lines: 10,
            rsyslog: Some(RsyslogCounts {
                discarded: 7,
                queued: 3,
            }),
            ..AuditReport::default()
        };
        assert_eq!(report.unexplained_lines(), Some(0));
        assert!(report.is_reconciled());
        report.missing_lines = 11;
        assert_eq!(report.unexplained_lines(), Some(1));
        assert!(!report.is_reconciled());
        report.missing_lines = 9;
        assert_eq!(report.unexplained_lines(), Some(-1));
        assert!(!report.is_reconciled());
        report.missing_lines = 10;
        report.extra_lines = 1;
        assert!(!report.is_reconciled());
        report.extra_lines = 0;
        report.rsyslog = None;
        assert!(!report.is_reconciled());
    }
}
