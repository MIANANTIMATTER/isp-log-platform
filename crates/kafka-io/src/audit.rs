//! Classifies everything in `raw.syslog`, so an end-to-end test can account for every record.
//!
//! This reads only. It reports the outcome the worker (Step 1.9) must reach for each record, using
//! the inventory rather than the identity in the envelope, which is routing only (ADR 0019).

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use common::envelope::decode_envelope;
use inventory::{PlatformSettings, Snapshot, load_inventory};
use parser_core::admission::AdmissionLimits;
use parser_core::envelope::parse_header;
use sha2::{Digest, Sha256};

use crate::KafkaIoError;
use crate::consumer::read_topic;
use crate::replay::{Fingerprint, visit_lines};
use crate::settings::KafkaSettings;

/// Distinct source addresses reported one by one. The rest are counted together.
pub const MAX_REPORTED_SOURCES: usize = 4096;
/// Most lines an audit will compare, to bound its memory.
pub const MAX_COMPARE_LINES: u64 = 10_000_000;
/// Longest missing runs reported.
const REPORTED_RUNS: usize = 12;
const REPEAT_MARKER: &[u8] = b"message repeated ";
const REPEAT_TAIL: &[u8] = b" times: [";
/// Longest repeat count accepted, in digits.
const MAX_REPEAT_DIGITS: usize = 9;

/// What the topic holds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditReport {
    /// All records.
    pub records: u64,
    /// Records that are not valid envelopes (`INVALID_ENVELOPE`).
    pub invalid_envelope: u64,
    /// Valid records from an address in the inventory.
    pub known_sender: u64,
    /// Valid records from an address outside the inventory (`UNKNOWN_DEVICE`).
    pub unknown_sender: u64,
    /// Known sender whose envelope claims a different device.
    pub envelope_identity_mismatch: u64,
    /// Known sender whose line names a different inventory router.
    pub reported_name_mismatch: u64,
    /// Lines of the form `message repeated N times`.
    pub repeat_lines: u64,
    /// The sum of N over those lines.
    pub repeat_events: u64,
    /// Events the valid lines stand for: one for an ordinary line, N for a repeat line.
    pub expanded_events: u64,
    /// Fingerprint of the valid records' raw lines.
    pub fingerprint: Fingerprint,
    /// Valid records per source address.
    pub per_source: BTreeMap<String, u64>,
    /// Valid records from sources beyond the reporting limit.
    pub other_sources: u64,
    /// Lines in the compared files.
    pub compared_file_lines: u64,
    /// Lines in the files that are not in the topic. Identical lines are counted one by one.
    pub missing_lines: u64,
    /// Lines in the topic that are not in the files, or are there more times.
    pub extra_lines: u64,
    /// Separate runs of consecutive missing lines, in file order.
    pub missing_runs: u64,
    /// The longest runs as `[first line index, length]`. Positions only, never log content.
    pub largest_missing_runs: Vec<(u64, u64)>,
}

impl AuditReport {
    /// The report as one JSON object.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "records": self.records,
            "invalid_envelope": self.invalid_envelope,
            "known_sender": self.known_sender,
            "unknown_sender": self.unknown_sender,
            "envelope_identity_mismatch": self.envelope_identity_mismatch,
            "reported_name_mismatch": self.reported_name_mismatch,
            "repeat_lines": self.repeat_lines,
            "repeat_events": self.repeat_events,
            "expanded_events": self.expanded_events,
            "valid_lines": self.fingerprint.lines,
            "valid_bytes": self.fingerprint.bytes,
            "fingerprint": format!("{:032x}", self.fingerprint.sum),
            "per_source": self.per_source,
            "other_sources": self.other_sources,
            "compared_file_lines": self.compared_file_lines,
            "missing_lines": self.missing_lines,
            "extra_lines": self.extra_lines,
            "missing_runs": self.missing_runs,
            "largest_missing_runs": self.largest_missing_runs,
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

fn header_tag(line: &[u8]) -> Option<&str> {
    let text = match std::str::from_utf8(line) {
        Ok(text) => text,
        Err(e) => std::str::from_utf8(line.get(..e.valid_up_to())?).ok()?,
    };
    parse_header(text).map(|h| h.tag)
}

/// Reads the whole raw topic and classifies each record. With `inputs`, also finds exactly which
/// lines differ from those files, counting identical lines one by one.
///
/// # Errors
/// Fails if the inventory, files or topic cannot be read, or the files exceed the compare limit.
pub fn audit(
    settings: &KafkaSettings,
    inventory_path: &Path,
    inputs: &[PathBuf],
) -> Result<AuditReport, KafkaIoError> {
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
                .push(device.context.device_id.to_string());
        }
    }
    let snapshot = Snapshot::new(inventory);
    let mut report = AuditReport::default();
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
    read_topic(settings, &settings.raw_topic, |_, _, payload| {
        report.records += 1;
        let Ok(envelope) = decode_envelope(payload, settings.max_message_bytes) else {
            report.invalid_envelope += 1;
            return Ok(());
        };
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
                let named = header_tag(line).and_then(|tag| snapshot.device_by_name(tag));
                if named.is_some_and(|d| !devices.contains(&d.context.device_id.to_string())) {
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
        locate_missing(settings, inputs, &mut balance, &mut report)?;
    }
    Ok(report)
}

/// Walks the files in order and records where the missing lines are. For identical lines, the
/// last copies are the ones reported missing.
fn locate_missing(
    settings: &KafkaSettings,
    inputs: &[PathBuf],
    balance: &mut HashMap<u128, i64>,
    report: &mut AuditReport,
) -> Result<(), KafkaIoError> {
    let total = report.compared_file_lines;
    let mut seen: HashMap<u128, i64> = HashMap::new();
    let (mut index, mut run_start, mut run_length) = (0u64, 0u64, 0u64);
    let mut runs: Vec<(u64, u64)> = Vec::new();
    let mut finish = |start: u64, length: u64, count: &mut u64| {
        *count += 1;
        runs.push((start, length));
        if runs.len() > REPORTED_RUNS * 8 {
            runs.sort_by_key(|run| std::cmp::Reverse(run.1));
            runs.truncate(REPORTED_RUNS);
        }
    };
    let mut remaining: HashMap<u128, i64> = balance
        .iter()
        .filter(|(_, difference)| **difference > 0)
        .map(|(hash, difference)| (*hash, *difference))
        .collect();
    let mut occurrences: HashMap<u128, i64> = HashMap::with_capacity(remaining.len());
    visit_lines(inputs, settings.max_message_bytes, |_, line, _| {
        let hash = line_hash(line);
        if remaining.contains_key(&hash) {
            *occurrences.entry(hash).or_insert(0) += 1;
        }
        Ok(())
    })?;
    visit_lines(inputs, settings.max_message_bytes, |_, line, _| {
        let hash = line_hash(line);
        let mut missing = false;
        if let (Some(left), Some(total_copies)) = (remaining.get_mut(&hash), occurrences.get(&hash))
        {
            let position = seen.entry(hash).or_insert(0);
            *position += 1;
            if *left > 0 && *position > total_copies - *left {
                *left -= 1;
                missing = true;
            }
        }
        if missing {
            if run_length == 0 {
                run_start = index;
            }
            run_length += 1;
        } else if run_length > 0 {
            finish(run_start, run_length, &mut report.missing_runs);
            run_length = 0;
        }
        index += 1;
        Ok(())
    })?;
    if run_length > 0 {
        finish(run_start, run_length, &mut report.missing_runs);
    }
    runs.sort_by_key(|run| std::cmp::Reverse(run.1));
    runs.truncate(REPORTED_RUNS);
    report.largest_missing_runs = runs;
    debug_assert_eq!(index, total);
    Ok(())
}

#[cfg(test)]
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
            header_tag(b"Nov  1 00:00:00 relay EXAMPLE-R1: text \xff tail"),
            Some("EXAMPLE-R1")
        );
    }
}
