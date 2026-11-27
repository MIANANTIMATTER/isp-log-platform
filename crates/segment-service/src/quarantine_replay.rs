//! Replay of stored quarantine records (Step 1.10c4, ADR 0023 addendum).
//!
//! After a parser or inventory fix, the original bytes of the replayable reasons go back through the worker's
//! normal path: they are written to `raw.syslog` with the original receive time, source and ingest id, plus a
//! replay generation. Each line then ends in exactly one output: a Parquet row if it now parses, or a new
//! quarantine record with its current reason.
//!
//! - **Exactly once:** a batch is claimed in the catalog and committed first, then written to Kafka; it is
//!   marked sent only after Kafka acknowledged it. A run that stops in between leaves unsent claims, which the
//!   next run sends first, with the same generation, so the worker keeps one copy.
//! - **Bounded:** `--limit` per run, in batches of `BATCH`. Each quarantine file is verified before it is read.
//! - **Counted:** the run prints claimed, sent again, sent and skipped records. Never content.
//! - **Never deletes** an original: it stays in the store, marked replayed.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use catalog::CatalogConfig;
use catalog::quarantine::{
    Claim, REPLAYABLE, claim, mark_sent, root_from_config, unreplayable, unsent_claims,
};
use common::canonical::v1::IngestEnvelope;
use common::envelope::{ENVELOPE_VERSION, encode_envelope};
use kafka_io::{DurableProducer, KafkaSettings, partition_key};
use serde::Serialize;

use crate::ServiceError;

/// Most records one run replays.
pub const MAX_LIMIT: i64 = 100_000;
const BATCH: i64 = 1000;
const SEND_WAIT: Duration = Duration::from_secs(120);
const FLUSH_TIMEOUT: Duration = Duration::from_secs(300);

/// What to replay.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplayOptions {
    /// A replayable reason, for example `NO_PARSER`.
    pub reason: String,
    /// Only this device.
    pub device: Option<String>,
    /// Most records this run.
    pub limit: i64,
    /// Who asked, for the audit trail.
    pub actor: String,
    /// Test only: stop after the first batch is in Kafka and before it is marked sent, as a crash would.
    pub test_crash_after_send: bool,
}

/// What a run did. Counts only.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct ReplayReport {
    /// This run's id.
    pub run_id: String,
    /// Claims left unsent by an earlier run, sent again now.
    pub resent: u64,
    /// New originals claimed by this run.
    pub claimed: u64,
    /// Lines Kafka acknowledged.
    pub sent: u64,
    /// Originals of this reason skipped because only their first bytes are stored (until D-08).
    pub skipped_truncated: i64,
    /// Originals skipped because they have no ingest id.
    pub skipped_without_ingest_id: i64,
}

/// One claimed original as a `raw.syslog` record.
fn envelope(claim: &Claim, record: &common::canonical::v1::QuarantineRecord) -> IngestEnvelope {
    IngestEnvelope {
        envelope_version: ENVELOPE_VERSION,
        receive_time_utc: record.receive_time_utc,
        collector_id: record.collector_id.clone(),
        source_address: record.source_address.clone(),
        // Routing only: the worker resolves identity again from its current inventory.
        device_id: record.device_id.clone(),
        tenant_id: record.tenant_id.clone(),
        raw_payload: record.raw_payload.clone(),
        raw_length: record.raw_length,
        ingest_id: claim.ingest_id.clone(),
        replay_generation: claim.generation,
        replay_of: claim.quarantine_id.clone(),
    }
}

/// Writes one batch of claims to Kafka and waits until Kafka has acknowledged every one. Returns the ids sent.
fn send(
    settings: &KafkaSettings,
    producer: &DurableProducer,
    root: &Path,
    claims: &[Claim],
) -> Result<Vec<String>, ServiceError> {
    let mut by_file: BTreeMap<&str, Vec<&Claim>> = BTreeMap::new();
    for c in claims {
        by_file
            .entry(c.file.relative_path.as_str())
            .or_default()
            .push(c);
    }
    let before = producer.counts().acknowledged;
    let mut ids = Vec::with_capacity(claims.len());
    for group in by_file.values() {
        let file = &group[0].file;
        segment_writer::quarantine::verify_file(root, file)?;
        let records = segment_writer::quarantine::read_file(&root.join(&file.relative_path))?;
        for c in group {
            let stored = records.get(c.row_number as usize).ok_or_else(|| {
                ServiceError::Io(format!(
                    "{} has no row {}",
                    file.relative_path, c.row_number
                ))
            })?;
            if stored.record.quarantine_id != c.quarantine_id {
                return Err(ServiceError::Io(format!(
                    "{} row {} is not {}",
                    file.relative_path, c.row_number, c.quarantine_id
                )));
            }
            let payload = encode_envelope(&envelope(c, &stored.record), settings.max_message_bytes)
                .map_err(|e| ServiceError::Io(format!("{}: {e}", c.quarantine_id)))?;
            let key = partition_key(&stored.record.device_id, 1, 0);
            producer.send(&settings.raw_topic, &key, &payload, SEND_WAIT)?;
            ids.push(c.quarantine_id.clone());
        }
    }
    let counts = producer.flush(FLUSH_TIMEOUT)?;
    let acknowledged = counts.acknowledged - before;
    if acknowledged != ids.len() as u64 {
        return Err(ServiceError::Io(format!(
            "Kafka acknowledged {acknowledged} of {} replayed lines",
            ids.len()
        )));
    }
    Ok(ids)
}

/// Replays stored originals of one reason.
///
/// # Errors
/// Fails on a reason that is not replayable, a limit out of range, a file that fails verification, or a
/// broker or database error. Whatever was claimed and not marked sent is sent again by the next run.
pub fn replay(config: &Path, options: &ReplayOptions) -> Result<ReplayReport, ServiceError> {
    if !REPLAYABLE.contains(&options.reason.as_str()) {
        return Err(ServiceError::Config(format!(
            "{} is not replayable; the replayable reasons are {}",
            options.reason,
            REPLAYABLE.join(", ")
        )));
    }
    if !(1..=MAX_LIMIT).contains(&options.limit) {
        return Err(ServiceError::Config(format!(
            "--limit must be 1 to {MAX_LIMIT}"
        )));
    }
    if options.actor.is_empty() || options.actor.len() > 128 {
        return Err(ServiceError::Config(
            "--actor needs a name of 1 to 128 characters".to_owned(),
        ));
    }
    let settings = KafkaSettings::load(config)?;
    let root = root_from_config(config)?;
    let mut client = CatalogConfig::load(config)?.connect()?;
    let producer = DurableProducer::new(&settings)?;
    let run_id = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
        .to_string();
    let mut report = ReplayReport {
        run_id: run_id.clone(),
        ..ReplayReport::default()
    };
    // First what an earlier run claimed and never marked sent.
    loop {
        let unsent = unsent_claims(&mut client, BATCH)?;
        if unsent.is_empty() {
            break;
        }
        let ids = send(&settings, &producer, &root, &unsent)?;
        report.resent += mark_sent(&mut client, &ids)?;
        report.sent += ids.len() as u64;
    }
    // Then new claims, in batches, until the limit.
    let mut remaining = options.limit;
    while remaining > 0 {
        let claims = claim(
            &mut client,
            &options.reason,
            options.device.as_deref(),
            &run_id,
            &options.actor,
            remaining.min(BATCH),
        )?;
        if claims.is_empty() {
            break;
        }
        report.claimed += claims.len() as u64;
        remaining -= claims.len() as i64;
        let ids = send(&settings, &producer, &root, &claims)?;
        if options.test_crash_after_send {
            return Err(ServiceError::Io(format!(
                "test crash: {} lines are in Kafka and not marked sent",
                ids.len()
            )));
        }
        mark_sent(&mut client, &ids)?;
        report.sent += ids.len() as u64;
    }
    let (truncated, without_id) =
        unreplayable(&mut client, &options.reason, options.device.as_deref())?;
    report.skipped_truncated = truncated;
    report.skipped_without_ingest_id = without_id;
    Ok(report)
}
