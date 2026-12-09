//! Replays archive files into `raw.syslog` and proves the broker holds the same bytes.
//!
//! This is how real logs act as the live stream until live routers are connected. Input files are
//! only read. Identical lines stay separate records: nothing is deduplicated.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use common::canonical::v1::IngestEnvelope;
use common::envelope::{
    ENVELOPE_VERSION, decode_envelope, encode_envelope, format_ingest_id, parse_ingest_id,
};
use inventory::{PlatformSettings, Snapshot, load_inventory};
use isp_parse::input::{
    LineInfo, LineReader, archive_path, collect_files, minute_receive_time, open_read_only,
};
use isp_parse::inventory::ARCHIVE_SOURCE;
use jiff::tz::TimeZone;
use parser_core::ReportedNames;
use parser_core::admission::AdmissionLimits;
use parser_core::envelope::parse_header;
use pbjson_types::Timestamp;
use sha2::{Digest, Sha256};

use crate::KafkaIoError;
use crate::consumer::read_topic;
use crate::key::partition_key;
use crate::producer::{DeliveryCounts, DurableProducer};
use crate::settings::KafkaSettings;

const SEND_WAIT: Duration = Duration::from_secs(120);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(300);
const COLLECTOR_ID: &str = "isp-kafka-replay";

/// An order-independent fingerprint of a set of lines. Identical lines all count.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Fingerprint {
    /// Number of lines.
    pub lines: u64,
    /// Total line bytes.
    pub bytes: u64,
    /// Wrapping sum of a 128-bit hash per line.
    pub sum: u128,
}

impl Fingerprint {
    /// Adds one line.
    pub fn add(&mut self, line: &[u8]) {
        let digest = Sha256::digest(line);
        let mut head = [0u8; 16];
        head.copy_from_slice(&digest[..16]);
        self.lines += 1;
        self.bytes += line.len() as u64;
        self.sum = self.sum.wrapping_add(u128::from_le_bytes(head));
    }
}

/// What a replay did.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ReplayReport {
    /// Fingerprint of everything read from the files.
    pub fingerprint: Fingerprint,
    /// Lines attributed to an inventory device.
    pub resolved: u64,
    /// Lines from an unknown sender.
    pub unresolved: u64,
    /// Producer counters.
    pub delivery: DeliveryCounts,
    /// Run time.
    pub seconds: f64,
}

fn io(context: &str, path: &Path, e: impl std::fmt::Display) -> KafkaIoError {
    KafkaIoError::Io(format!("{context} {}: {e}", path.display()))
}

fn receive_time(path: &Path, zone: &TimeZone) -> Result<Timestamp, KafkaIoError> {
    let archive = archive_path(path).ok_or_else(|| {
        KafkaIoError::Usage(format!(
            "{} is not in the YYYY/MM/DD/HH/MM.log layout",
            path.display()
        ))
    })?;
    let time = minute_receive_time(archive.minute, zone)
        .map_err(|e| KafkaIoError::Usage(e.to_string()))?;
    Ok(Timestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    })
}

pub(crate) fn visit_lines(
    inputs: &[PathBuf],
    keep: usize,
    mut visit: impl FnMut(&Path, &[u8], LineInfo) -> Result<(), KafkaIoError>,
) -> Result<(), KafkaIoError> {
    let files = collect_files(inputs).map_err(|e| KafkaIoError::Io(e.to_string()))?;
    for path in &files {
        let file = open_read_only(path).map_err(|e| io("cannot open", path, e))?;
        let length = file
            .metadata()
            .map_err(|e| io("cannot read", path, e))?
            .len();
        let mut reader = LineReader::new(&file, length, keep);
        while let Some(info) = reader.next_line().map_err(|e| io("cannot read", path, e))? {
            visit(path, reader.line(), info)?;
        }
    }
    Ok(())
}

/// The ingest id of an archive line. It depends only on the line's position, so replaying the same
/// file again produces the same ids, and identical lines at different positions stay distinct.
#[must_use]
pub fn archive_ingest_id(minute_seconds: i64, offset: u64) -> String {
    let digest = Sha256::digest(format!("archive:{minute_seconds}:{offset}"));
    let mut head = [0u8; 16];
    head.copy_from_slice(&digest[..16]);
    format_ingest_id(u128::from_be_bytes(head))
}

/// Sends every line of `inputs` to the raw topic and waits for all acknowledgements.
///
/// # Errors
/// Fails on invalid input, back-pressure that does not clear, or an unconfirmed delivery.
pub fn replay(
    settings: &KafkaSettings,
    inventory_path: &Path,
    tenant: &str,
    inputs: &[PathBuf],
    archive_timezone: &str,
) -> Result<ReplayReport, KafkaIoError> {
    let zone = TimeZone::get(archive_timezone)
        .map_err(|_| KafkaIoError::Usage(format!("unknown timezone {archive_timezone}")))?;
    let inventory = load_inventory(
        inventory_path,
        &PlatformSettings::offline(AdmissionLimits::default()),
    )
    .map_err(|e| KafkaIoError::Config(e.to_string()))?;
    if !inventory.tenants.iter().any(|t| t.tenant_id == tenant) {
        return Err(KafkaIoError::Config(format!(
            "tenant {tenant} is not in the inventory"
        )));
    }
    let snapshot = Snapshot::new(inventory);
    let producer = DurableProducer::new(settings)?;
    let started = Instant::now();
    let (mut fingerprint, mut resolved, mut unresolved, mut sequence) =
        (Fingerprint::default(), 0u64, 0u64, 0u64);
    let mut current: Option<(PathBuf, Timestamp)> = None;
    let limit = settings.max_message_bytes;
    visit_lines(inputs, limit, |path, line, info| {
        if current.as_ref().is_none_or(|(p, _)| p != path) {
            current = Some((path.to_owned(), receive_time(path, &zone)?));
        }
        let receive = current.as_ref().map(|(_, t)| *t);
        let device = std::str::from_utf8(line)
            .ok()
            .and_then(parse_header)
            .and_then(|h| snapshot.device_by_names(ReportedNames::from_header(&h)))
            .filter(|d| d.context.tenant_id == tenant);
        let (device_id, tenant_id, source, buckets) =
            device.map_or(("", "", ARCHIVE_SOURCE, 1), |d| {
                (
                    d.context.device_id.as_str(),
                    d.context.tenant_id.as_str(),
                    d.source_addresses
                        .first()
                        .map_or(ARCHIVE_SOURCE, String::as_str),
                    d.key_buckets,
                )
            });
        if device.is_some() {
            resolved += 1;
        } else {
            unresolved += 1;
        }
        let envelope = IngestEnvelope {
            envelope_version: ENVELOPE_VERSION,
            receive_time_utc: receive,
            collector_id: COLLECTOR_ID.to_owned(),
            source_address: source.to_owned(),
            device_id: device_id.to_owned(),
            tenant_id: tenant_id.to_owned(),
            raw_payload: line.to_vec(),
            raw_length: info.total_len,
            ingest_id: archive_ingest_id(receive.map_or(0, |t| t.seconds), info.offset),
            replay_generation: 0,
            replay_of: String::new(),
        };
        let payload =
            encode_envelope(&envelope, limit).map_err(|e| KafkaIoError::Delivery(e.to_string()))?;
        // A replayed line keeps its id, so it must also keep its partition.
        let bucket = parse_ingest_id(&envelope.ingest_id).map_or(sequence, |id| id as u64);
        let key = partition_key(device_id, buckets, bucket);
        sequence += 1;
        producer.send(&settings.raw_topic, &key, &payload, SEND_WAIT)?;
        fingerprint.add(line);
        Ok(())
    })?;
    let delivery = producer.flush(FLUSH_TIMEOUT)?;
    if delivery.acknowledged != fingerprint.lines {
        return Err(KafkaIoError::Delivery(format!(
            "read {} lines but the broker acknowledged {}",
            fingerprint.lines, delivery.acknowledged
        )));
    }
    Ok(ReplayReport {
        fingerprint,
        resolved,
        unresolved,
        delivery,
        seconds: started.elapsed().as_secs_f64(),
    })
}

/// What verification found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifyReport {
    /// Fingerprint of the files.
    pub files: Fingerprint,
    /// Fingerprint of the topic.
    pub topic: Fingerprint,
    /// Records that are not valid envelopes.
    pub invalid: u64,
}

impl VerifyReport {
    /// True if the broker holds exactly the same lines.
    #[must_use]
    pub fn matches(&self) -> bool {
        self.invalid == 0 && self.files == self.topic
    }
}

/// Compares the lines in `inputs` with every record in the raw topic.
///
/// # Errors
/// Fails if the files or topic cannot be read.
pub fn verify(settings: &KafkaSettings, inputs: &[PathBuf]) -> Result<VerifyReport, KafkaIoError> {
    let mut files = Fingerprint::default();
    visit_lines(inputs, settings.max_message_bytes, |_, line, _| {
        files.add(line);
        Ok(())
    })?;
    let (mut topic, mut invalid) = (Fingerprint::default(), 0u64);
    read_topic(settings, &settings.raw_topic, |_, _, payload| {
        match decode_envelope(payload, settings.max_message_bytes) {
            Ok(envelope) => topic.add(&envelope.raw_payload),
            Err(_) => invalid += 1,
        }
        Ok(())
    })?;
    Ok(VerifyReport {
        files,
        topic,
        invalid,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_ids_depend_only_on_position() {
        let id = archive_ingest_id(1_795_029_600, 0);
        assert!(common::envelope::parse_ingest_id(&id).is_some());
        assert_eq!(id, archive_ingest_id(1_795_029_600, 0));
        assert_ne!(id, archive_ingest_id(1_795_029_600, 1));
        assert_ne!(id, archive_ingest_id(1_795_029_660, 0));
    }

    #[test]
    fn the_fingerprint_ignores_order_and_counts_duplicates() {
        let (mut a, mut b, mut c) = (
            Fingerprint::default(),
            Fingerprint::default(),
            Fingerprint::default(),
        );
        for line in [&b"x"[..], b"y", b"x"] {
            a.add(line);
        }
        for line in [&b"y"[..], b"x", b"x"] {
            b.add(line);
        }
        for line in [&b"x"[..], b"y"] {
            c.add(line);
        }
        assert_eq!(a, b);
        assert_ne!(a, c, "a lost duplicate must be detected");
    }
}
