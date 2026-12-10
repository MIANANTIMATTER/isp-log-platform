//! One raw record in, one output record out. No Kafka here, so every path is unit tested.
//!
//! The envelope's device and tenant are a routing hint and are never used: identity comes from
//! the current inventory and the sender address. Nothing is dropped here. Whatever cannot become
//! an event becomes a quarantine record holding the original bytes and a reason.

use common::canonical::v1::IngestEnvelope;
use common::envelope::{decode_envelope, receipt_key};
use inventory::{Observation, Snapshot};
use jiff::tz::TimeZone;
use kafka_io::archive_ref;
use parser_core::admission::AdmissionLimits;
use parser_core::{
    IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_admitted, process_oversized,
    quarantine_invalid_envelope,
};
use pbjson_types::Timestamp;
use prost::Message;

/// What the worker needs to process a record.
pub struct Engine<'a> {
    /// The inventory version for this batch.
    pub directory: &'a Snapshot,
    /// Available parsers.
    pub registry: &'a ParserRegistry,
    /// Size and time limits.
    pub limits: ParserLimits,
    /// Admission mode and late window.
    pub admission: AdmissionLimits,
    /// Timezone of the archive's directory names.
    pub archive_zone: &'a TimeZone,
}

/// A record read from `raw.syslog`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawRecord {
    /// Source partition.
    pub partition: i32,
    /// Source offset.
    pub offset: i64,
    /// The encoded envelope.
    pub payload: Vec<u8>,
    /// Broker timestamp, used only when the envelope has no usable receive time.
    pub broker_time_ms: Option<i64>,
}

/// The encoded output of one record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Output {
    /// A `CanonicalEvent` for `normalized.events`.
    Event(Vec<u8>),
    /// A `QuarantineRecord` for `quarantine.events`, with its reason number.
    Quarantine(Vec<u8>, i32),
}

/// One processed record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Processed {
    /// Source partition.
    pub partition: i32,
    /// Source offset.
    pub offset: i64,
    /// The record's ingest id, if it has a valid one.
    pub ingest_id: Option<u128>,
    /// What to write.
    pub output: Output,
    /// What the line adds to the per-device counters, once its transaction commits.
    pub observation: Observation,
    /// The record's vendor number (`Vendor`), for the per-vendor counters; unspecified when no device matched.
    pub vendor: i32,
}

fn vendor_of(outcome: &ParseOutcome) -> i32 {
    match outcome {
        ParseOutcome::Event(e) => e.vendor,
        ParseOutcome::Quarantine(q) => q.vendor,
    }
}

fn broker_time(ms: Option<i64>) -> Timestamp {
    let ms = ms.unwrap_or(0);
    Timestamp {
        seconds: ms.div_euclid(1000),
        nanos: i32::try_from(ms.rem_euclid(1000) * 1_000_000).unwrap_or(0),
    }
}

fn encode(outcome: ParseOutcome, reference: Option<String>, ingest_id: &str) -> Output {
    match outcome {
        ParseOutcome::Event(mut event) => {
            if let Some(reference) = reference {
                event.raw_archive_ref = reference;
            }
            Output::Event(event.encode_to_vec())
        }
        ParseOutcome::Quarantine(mut record) => {
            if record.raw_archive_ref.is_empty()
                && let Some(reference) = reference
            {
                record.raw_archive_ref = reference;
            }
            ingest_id.clone_into(&mut record.ingest_id);
            let reason = record.reason;
            Output::Quarantine(record.encode_to_vec(), reason)
        }
    }
}

fn invalid_envelope(
    engine: &Engine<'_>,
    stream: &str,
    record: &RawRecord,
    detail: &str,
) -> Processed {
    // Keep the original line if the envelope still decodes, otherwise the record's own bytes.
    let inner = (record.payload.len()
        <= engine
            .limits
            .max_message_bytes
            .saturating_add(common::envelope::ENVELOPE_OVERHEAD_BYTES))
    .then(|| IngestEnvelope::decode(record.payload.as_slice()).ok())
    .flatten();
    let (raw, raw_length, source, receive, collector, ingest_id) = match &inner {
        Some(e) => (
            e.raw_payload.as_slice(),
            e.raw_length.max(e.raw_payload.len() as u64),
            e.source_address.as_str(),
            e.receive_time_utc
                .unwrap_or_else(|| broker_time(record.broker_time_ms)),
            e.collector_id.as_str(),
            receipt_key(&e.ingest_id, e.replay_generation),
        ),
        None => (
            record.payload.as_slice(),
            record.payload.len() as u64,
            "",
            broker_time(record.broker_time_ms),
            "",
            None,
        ),
    };
    let ingest = IngestContext {
        stream,
        position: u64::try_from(record.offset).unwrap_or(0),
        receive_time_utc: receive,
        source_address: source,
        collector_id: collector,
    };
    let outcome = quarantine_invalid_envelope(raw, raw_length, &ingest, &engine.limits, detail);
    let observation = Observation::new(&outcome, &ingest);
    let vendor = vendor_of(&outcome);
    Processed {
        partition: record.partition,
        offset: record.offset,
        ingest_id,
        output: encode(
            outcome,
            None,
            inner.as_ref().map_or("", |e| e.ingest_id.as_str()),
        ),
        observation,
        vendor,
    }
}

/// Processes one record. It never fails and never panics on input data.
#[must_use]
pub fn process(engine: &Engine<'_>, stream: &str, record: &RawRecord) -> Processed {
    let envelope = match decode_envelope(&record.payload, engine.limits.max_message_bytes) {
        Ok(envelope) => envelope,
        Err(error) => return invalid_envelope(engine, stream, record, &error.to_string()),
    };
    let receive = envelope.receive_time_utc.unwrap_or_default();
    let ingest = IngestContext {
        stream,
        position: u64::try_from(record.offset).unwrap_or(0),
        receive_time_utc: receive,
        source_address: &envelope.source_address,
        collector_id: &envelope.collector_id,
    };
    let raw = envelope.raw_payload.as_slice();
    let complete = envelope.raw_length == raw.len() as u64;
    let outcome = if !complete || envelope.raw_length > engine.limits.max_message_bytes as u64 {
        process_oversized(
            raw,
            envelope.raw_length,
            &ingest,
            engine.directory,
            &engine.limits,
        )
    } else {
        process_admitted(
            raw,
            &ingest,
            engine.directory,
            engine.registry,
            &engine.limits,
            &engine.admission,
        )
    };
    // A truncated record has no hash of its full line, so it keeps its stream reference.
    let reference = complete
        .then(|| archive_ref::build(&receive, engine.archive_zone, raw))
        .flatten();
    let observation = Observation::new(&outcome, &ingest);
    let vendor = vendor_of(&outcome);
    Processed {
        partition: record.partition,
        offset: record.offset,
        ingest_id: receipt_key(&envelope.ingest_id, envelope.replay_generation),
        output: encode(outcome, reference, &envelope.ingest_id),
        observation,
        vendor,
    }
}
