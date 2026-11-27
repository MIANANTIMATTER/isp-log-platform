//! Pipeline reconciliation: every record is accounted for, by position and never by content.
//!
//! `archive lines = parsed + quarantined + counted discards + still queued`, and only 0 unexplained
//! passes. Each logical record (one ingest id, or one raw record without an id) must have exactly
//! one output, and each parsed record must be in exactly one searchable segment.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};

use arrow_array::{Array, StringArray, UInt64Array};
use catalog::CatalogConfig;
use common::canonical::v1::{CanonicalEvent, IngestEnvelope, QuarantineReason, QuarantineRecord};
use common::envelope::receipt_key;
use kafka_io::KafkaSettings;
use kafka_io::audit::audit;
use kafka_io::consumer::read_topic;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prost::Message;
use serde::Serialize;

use crate::ServiceError;

/// Most raw records one run can hold. Continuous production reconciliation is Step 1.10.
pub const MAX_RECORDS: u64 = 20_000_000;
const NONE: u32 = u32::MAX;
const OUTPUT_EVENT: u8 = 1;
const OUTPUT_QUARANTINE: u8 = 2;

/// The accounting of one run. Counts only, never log content.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct PipelineReport {
    /// Records in `raw.syslog`, retried copies included.
    pub raw_records: u64,
    /// Records that repeat an ingest id. Dropped by the worker.
    pub repeated_id_copies: u64,
    /// Raw records with no valid ingest id. Each is its own logical record.
    pub records_without_id: u64,
    /// Distinct records: `raw_records - repeated_id_copies`.
    pub logical_records: u64,
    /// Records in `normalized.events`.
    pub parsed: u64,
    /// Worker records in `quarantine.events`.
    pub quarantined: u64,
    /// Quarantined records by reason.
    pub quarantine_by_reason: BTreeMap<String, u64>,
    /// Records the segment writer refused and quarantined.
    pub writer_quarantined: u64,
    /// Quarantined records of these topics in the durable store (ADR 0023).
    pub quarantine_stored: u64,
    /// Stored records whose Kafka copy has expired. They count as quarantined.
    pub quarantine_only_in_store: u64,
    /// Records in `quarantine.events` the store has not written yet. 0 once it has caught up.
    pub quarantine_not_stored: u64,
    /// Distinct replays of stored quarantine records in `raw.syslog` (ADR 0023). Each one replaces its
    /// original's quarantine record in the archive equation.
    pub replayed: u64,
    /// Logical records with no output yet.
    pub without_output: u64,
    /// Logical records with more than one output.
    pub with_multiple_outputs: u64,
    /// Outputs that point at no raw record.
    pub unknown_outputs: u64,
    /// Rows in searchable segments.
    pub segment_rows: u64,
    /// Searchable segments.
    pub segments: u64,
    /// Parsed records in no searchable segment.
    pub parsed_not_in_segment: u64,
    /// Parsed records in more than one row.
    pub parsed_in_multiple_rows: u64,
    /// Segment rows that match no parsed record.
    pub unknown_segment_rows: u64,
    /// Archive lines, if archive files were given.
    pub archive_lines: Option<u64>,
    /// Lines rsyslog discarded and counted.
    pub counted_discards: Option<u64>,
    /// Lines rsyslog still holds.
    pub still_queued: Option<u64>,
    /// `archive_lines - parsed - quarantined - counted_discards - still_queued`.
    pub archive_unexplained: Option<i64>,
    /// Unique Kafka records that are not in the archive files.
    pub extra_lines: Option<u64>,
    /// Sum of every internal mismatch above. Must be 0.
    pub unexplained: u64,
    /// True if everything is accounted for.
    pub reconciled: bool,
}

#[derive(Default)]
struct Ledger {
    /// Per partition: first offset, and the logical index of each offset from there.
    partitions: BTreeMap<i32, (i64, Vec<u32>)>,
    ids: HashMap<u128, u32>,
    outputs: Vec<u8>,
    kinds: Vec<u8>,
    rows: Vec<u8>,
}

impl Ledger {
    fn add_logical(&mut self) -> Result<u32, ServiceError> {
        let index = u32::try_from(self.outputs.len())
            .ok()
            .filter(|i| *i != NONE)
            .ok_or_else(|| ServiceError::Io("too many records".to_owned()))?;
        self.outputs.push(0);
        self.kinds.push(0);
        self.rows.push(0);
        Ok(index)
    }

    fn set(&mut self, partition: i32, offset: i64, logical: u32) -> Result<(), ServiceError> {
        let (base, slots) = self
            .partitions
            .entry(partition)
            .or_insert_with(|| (offset, Vec::new()));
        let index = usize::try_from(offset - *base)
            .map_err(|_| ServiceError::Io("records arrived out of order".to_owned()))?;
        if slots.len() <= index {
            slots.resize(index + 1, NONE);
        }
        if let Some(slot) = slots.get_mut(index) {
            *slot = logical;
        }
        Ok(())
    }

    fn find(&self, partition: i32, offset: u64) -> Option<usize> {
        let (base, slots) = self.partitions.get(&partition)?;
        let index = usize::try_from(i64::try_from(offset).ok()? - *base).ok()?;
        slots
            .get(index)
            .filter(|v| **v != NONE)
            .map(|v| *v as usize)
    }
}

/// The raw partition of an ingest stream, if the stream belongs to `prefix`.
fn raw_partition(stream: &str, prefix: &str) -> Option<i32> {
    stream.strip_prefix(prefix)?.parse().ok()
}

fn read_raw(settings: &KafkaSettings, report: &mut PipelineReport) -> Result<Ledger, ServiceError> {
    let mut ledger = Ledger::default();
    let (mut raw, mut repeated, mut without, mut replays) = (0u64, 0u64, 0u64, 0u64);
    read_topic(
        settings,
        &settings.raw_topic,
        |partition, offset, payload| {
            raw += 1;
            if raw > MAX_RECORDS {
                return Err(kafka_io::KafkaIoError::Io(format!(
                    "more than {MAX_RECORDS} raw records; continuous reconciliation is Step 1.10"
                )));
            }
            // A replay has its own receipt key, so it is a record of its own, never a repeat of its original.
            let (id, replay) = IngestEnvelope::decode(payload)
                .ok()
                .map_or((None, false), |e| {
                    (
                        receipt_key(&e.ingest_id, e.replay_generation),
                        e.replay_generation > 0,
                    )
                });
            let map = |e: ServiceError| kafka_io::KafkaIoError::Io(e.to_string());
            let logical = match id {
                Some(id) => {
                    if let Some(existing) = ledger.ids.get(&id) {
                        repeated += 1;
                        *existing
                    } else {
                        let index = ledger.add_logical().map_err(map)?;
                        ledger.ids.insert(id, index);
                        replays += u64::from(replay);
                        index
                    }
                }
                None => {
                    without += 1;
                    ledger.add_logical().map_err(map)?
                }
            };
            ledger.set(partition, offset, logical).map_err(map)
        },
    )?;
    report.raw_records = raw;
    report.replayed = replays;
    report.repeated_id_copies = repeated;
    report.records_without_id = without;
    report.logical_records = ledger.outputs.len() as u64;
    Ok(ledger)
}

fn read_outputs(
    settings: &KafkaSettings,
    prefix: &str,
    ledger: &mut Ledger,
    report: &mut PipelineReport,
) -> Result<HashSet<String>, ServiceError> {
    let (mut parsed, mut unknown) = (0u64, 0u64);
    let mut ledger_topic_ids: HashSet<String> = HashSet::new();
    read_topic(settings, &settings.normalized_topic, |_, _, payload| {
        parsed += 1;
        let found = CanonicalEvent::decode(payload).ok().and_then(|e| {
            let r = e.ingest_ref?;
            ledger.find(raw_partition(&r.stream, prefix)?, r.position)
        });
        match found {
            Some(index) => {
                if let Some(count) = ledger.outputs.get_mut(index) {
                    *count = count.saturating_add(1);
                }
                if let Some(kind) = ledger.kinds.get_mut(index) {
                    *kind = OUTPUT_EVENT;
                }
            }
            None => unknown += 1,
        }
        Ok(())
    })?;
    let (mut quarantined, mut from_writer) = (0u64, 0u64);
    let mut reasons: BTreeMap<String, u64> = BTreeMap::new();
    let in_topic = &mut ledger_topic_ids;
    read_topic(settings, &settings.quarantine_topic, |_, _, payload| {
        let Ok(record) = QuarantineRecord::decode(payload) else {
            unknown += 1;
            return Ok(());
        };
        in_topic.insert(record.quarantine_id.clone());
        let reference = record.ingest_ref.as_ref();
        if reference.is_some_and(|r| r.stream.contains(settings.normalized_topic.as_str())) {
            from_writer += 1;
            return Ok(());
        }
        quarantined += 1;
        let name = QuarantineReason::try_from(record.reason).map_or_else(
            |_| "OTHER".to_owned(),
            |r| {
                r.as_str_name()
                    .trim_start_matches("QUARANTINE_REASON_")
                    .to_owned()
            },
        );
        *reasons.entry(name).or_default() += 1;
        match reference.and_then(|r| ledger.find(raw_partition(&r.stream, prefix)?, r.position)) {
            Some(index) => {
                if let Some(count) = ledger.outputs.get_mut(index) {
                    *count = count.saturating_add(1);
                }
                if let Some(kind) = ledger.kinds.get_mut(index) {
                    *kind = OUTPUT_QUARANTINE;
                }
            }
            None => unknown += 1,
        }
        Ok(())
    })?;
    report.parsed = parsed;
    report.quarantined = quarantined;
    report.writer_quarantined = from_writer;
    report.quarantine_by_reason = reasons;
    report.unknown_outputs = unknown;
    Ok(ledger_topic_ids)
}

/// Adds the durable quarantine store (ADR 0023): a stored record whose Kafka copy has expired is still a
/// quarantined record, so `archive lines = parsed + quarantined + discards + queued` keeps holding.
fn read_store(
    catalog: &CatalogConfig,
    settings: &KafkaSettings,
    prefix: &str,
    in_topic: &HashSet<String>,
    ledger: &mut Ledger,
    report: &mut PipelineReport,
) -> Result<(), ServiceError> {
    let mut client = catalog.connect()?;
    let writer_prefix = format!("kafka:{}:", settings.normalized_topic);
    let limit = i64::try_from(MAX_RECORDS).unwrap_or(i64::MAX);
    let rows = client
        .query(
            "SELECT quarantine_id, reason FROM isp_catalog.quarantined_records
             WHERE left(quarantine_id, length($1)) = $1 OR left(quarantine_id, length($2)) = $2
             LIMIT $3::bigint + 1",
            &[&prefix, &writer_prefix, &limit],
        )
        .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
    if rows.len() as u64 > MAX_RECORDS {
        return Err(ServiceError::Io(format!(
            "more than {MAX_RECORDS} stored quarantine records; continuous reconciliation is Step 1.10e"
        )));
    }
    let mut stored_ids = HashSet::with_capacity(rows.len());
    for row in &rows {
        let id: String = row.get(0);
        report.quarantine_stored += 1;
        stored_ids.insert(id.clone());
        if in_topic.contains(&id) {
            continue;
        }
        report.quarantine_only_in_store += 1;
        if id.starts_with(&writer_prefix) {
            report.writer_quarantined += 1;
            continue;
        }
        report.quarantined += 1;
        *report.quarantine_by_reason.entry(row.get(1)).or_default() += 1;
        // `<stream>@<position>`: the raw record, if Kafka still has it, now has its output.
        let found = id.rsplit_once('@').and_then(|(stream, position)| {
            ledger.find(raw_partition(stream, prefix)?, position.parse().ok()?)
        });
        if let Some(index) = found {
            if let Some(count) = ledger.outputs.get_mut(index) {
                *count = count.saturating_add(1);
            }
            if let Some(kind) = ledger.kinds.get_mut(index) {
                *kind = OUTPUT_QUARANTINE;
            }
        }
    }
    report.quarantine_not_stored = in_topic
        .iter()
        .filter(|id| !stored_ids.contains(*id))
        .count() as u64;
    Ok(())
}

fn read_segments(
    catalog: &CatalogConfig,
    prefix: &str,
    ledger: &mut Ledger,
    report: &mut PipelineReport,
) -> Result<(), ServiceError> {
    let mut client = catalog.connect()?;
    let rows = client
        .query(
            "SELECT relative_path FROM isp_catalog.segments WHERE status = 'published'
             ORDER BY relative_path",
            &[],
        )
        .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
    let mut unknown = 0u64;
    for row in rows {
        let relative: String = row
            .try_get(0)
            .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
        let path = catalog.data_root.join(&relative);
        let bad = |e: &dyn std::fmt::Display| {
            ServiceError::Io(format!("cannot read segment {relative}: {e}"))
        };
        let file = File::open(&path).map_err(|e| bad(&e))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| bad(&e))?;
        let mask = ProjectionMask::columns(
            builder.parquet_schema(),
            ["ingest_stream", "ingest_position"],
        );
        let reader = builder.with_projection(mask).build().map_err(|e| bad(&e))?;
        report.segments += 1;
        for batch in reader {
            let batch = batch.map_err(|e| bad(&e))?;
            let streams = batch
                .column_by_name("ingest_stream")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());
            let positions = batch
                .column_by_name("ingest_position")
                .and_then(|c| c.as_any().downcast_ref::<UInt64Array>());
            let (Some(streams), Some(positions)) = (streams, positions) else {
                return Err(bad(&"ingest columns are missing"));
            };
            for i in 0..batch.num_rows() {
                report.segment_rows += 1;
                let found = (!streams.is_null(i))
                    .then(|| raw_partition(streams.value(i), prefix))
                    .flatten()
                    .and_then(|p| ledger.find(p, positions.value(i)))
                    .filter(|index| ledger.kinds.get(*index) == Some(&OUTPUT_EVENT));
                match found.and_then(|index| ledger.rows.get_mut(index)) {
                    Some(count) => *count = count.saturating_add(1),
                    None => unknown += 1,
                }
            }
        }
    }
    report.unknown_segment_rows = unknown;
    Ok(())
}

fn settle(ledger: &Ledger, report: &mut PipelineReport) {
    for (index, outputs) in ledger.outputs.iter().enumerate() {
        match *outputs {
            0 => report.without_output += 1,
            1 => {}
            _ => report.with_multiple_outputs += 1,
        }
        if ledger.kinds.get(index) == Some(&OUTPUT_EVENT) {
            match ledger.rows.get(index).copied().unwrap_or(0) {
                0 => report.parsed_not_in_segment += 1,
                1 => {}
                _ => report.parsed_in_multiple_rows += 1,
            }
        }
    }
    report.unexplained = report.without_output
        + report.with_multiple_outputs
        + report.unknown_outputs
        + report.parsed_not_in_segment
        + report.parsed_in_multiple_rows
        + report.unknown_segment_rows
        + report.writer_quarantined;
}

/// Runs the reconciliation.
///
/// # Errors
/// Fails on a broker, database or file error.
pub fn reconcile(
    config: &Path,
    inventory: Option<&Path>,
    inputs: &[PathBuf],
    rsyslog_stats: Option<&Path>,
) -> Result<PipelineReport, ServiceError> {
    let settings = KafkaSettings::load(config)?;
    let catalog = CatalogConfig::load(config)?;
    let ids = kafka_io::metadata::topic_ids(
        &settings.bootstrap,
        std::slice::from_ref(&settings.raw_topic),
    )?;
    let raw_id = ids
        .get(&settings.raw_topic)
        .ok_or_else(|| ServiceError::Config("the raw topic does not exist".to_owned()))?;
    let prefix = format!("kafka:{}:{raw_id}/", settings.raw_topic);

    let mut report = PipelineReport::default();
    let mut ledger = read_raw(&settings, &mut report)?;
    let in_topic = read_outputs(&settings, &prefix, &mut ledger, &mut report)?;
    read_store(
        &catalog,
        &settings,
        &prefix,
        &in_topic,
        &mut ledger,
        &mut report,
    )?;
    read_segments(&catalog, &prefix, &mut ledger, &mut report)?;
    settle(&ledger, &mut report);

    let mut archive_ok = true;
    if !inputs.is_empty() {
        let inventory = inventory.ok_or_else(|| {
            ServiceError::Config("--inventory is required with --input".to_owned())
        })?;
        let audited = audit(&settings, inventory, inputs, rsyslog_stats, None)?;
        let counts = audited.rsyslog.unwrap_or_default();
        // Each replay gave its line a new output; its original quarantine record no longer counts.
        let unexplained = i128::from(audited.compared_file_lines)
            - i128::from(report.parsed)
            - i128::from(report.quarantined)
            + i128::from(report.replayed)
            - i128::from(counts.discarded)
            - i128::from(counts.queued);
        let unexplained = i64::try_from(unexplained).unwrap_or(i64::MAX);
        report.archive_lines = Some(audited.compared_file_lines);
        report.counted_discards = Some(counts.discarded);
        report.still_queued = Some(counts.queued);
        report.archive_unexplained = Some(unexplained);
        report.extra_lines = Some(audited.extra_lines);
        archive_ok = unexplained == 0 && audited.extra_lines == 0;
    }
    report.reconciled = report.unexplained == 0 && archive_ok;
    Ok(report)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn a_stream_maps_to_its_partition_only_under_its_own_topic() {
        let prefix = "kafka:raw.syslog:abc/";
        assert_eq!(raw_partition("kafka:raw.syslog:abc/7", prefix), Some(7));
        assert_eq!(raw_partition("kafka:raw.syslog:def/7", prefix), None);
        assert_eq!(raw_partition("kafka:raw.syslog:abc/x", prefix), None);
    }

    #[test]
    fn a_missing_output_and_a_double_row_are_unexplained() {
        let mut ledger = Ledger::default();
        for offset in 0..3 {
            let index = ledger.add_logical().expect("logical");
            ledger.set(0, offset, index).expect("set");
        }
        ledger.outputs = vec![1, 0, 1];
        ledger.kinds = vec![OUTPUT_EVENT, 0, OUTPUT_EVENT];
        ledger.rows = vec![1, 0, 2];
        let mut report = PipelineReport::default();
        settle(&ledger, &mut report);
        assert_eq!(report.without_output, 1);
        assert_eq!(report.parsed_in_multiple_rows, 1);
        assert_eq!(report.unexplained, 2);
    }

    #[test]
    fn a_clean_ledger_has_nothing_unexplained() {
        let mut ledger = Ledger::default();
        let index = ledger.add_logical().expect("logical");
        ledger.set(3, 10, index).expect("set");
        ledger.outputs = vec![1];
        ledger.kinds = vec![OUTPUT_QUARANTINE];
        let mut report = PipelineReport::default();
        settle(&ledger, &mut report);
        assert_eq!(report.unexplained, 0);
        assert_eq!(ledger.find(3, 10), Some(0));
        assert_eq!(ledger.find(3, 11), None);
    }
}
