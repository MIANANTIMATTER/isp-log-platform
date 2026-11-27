//! Turns one request body into Kafka records and waits for every acknowledgement.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use common::canonical::v1::IngestEnvelope;
use common::envelope::{ENVELOPE_VERSION, format_ingest_id};
use inventory::{InventoryHandle, Snapshot};
use jiff::Timestamp as JiffTimestamp;
use kafka_io::key::partition_key;
use pbjson_types::Timestamp;
use prost::Message;

use crate::ForwardError;
use crate::ack::{BatchAck, BatchProducer};
use crate::frame::{self, Frame};
use crate::metrics::{Metrics, SourceBatch};
use crate::recent::RecentIds;

/// What a batch needs from the running receiver.
pub struct Context {
    /// This collector's id.
    pub collector_id: String,
    /// The raw topic.
    pub topic: String,
    /// `ingest.max_message_bytes`.
    pub max_message_bytes: usize,
    /// Most lines in one request.
    pub max_batch_lines: usize,
    /// The live inventory.
    pub inventory: InventoryHandle,
    /// The producer.
    pub producer: BatchProducer,
    /// Delivered and in-flight ids.
    pub recent: RecentIds,
    /// Metrics.
    pub metrics: Metrics,
    /// Sequence for partition keys.
    pub sequence: AtomicU64,
}

/// How a batch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Every record is in Kafka. Answer 200.
    Delivered,
    /// The batch is too large. Answer 413.
    TooLarge,
    /// Kafka did not take every record. Answer 503, and rsyslog retries.
    Failed,
}

#[derive(Clone)]
struct Route {
    device_id: String,
    tenant_id: String,
    key_buckets: u32,
}

fn route(snapshot: &Snapshot, source: &str) -> Route {
    // Identity here is for routing only. The worker resolves it again (ADR 0019).
    match snapshot.sole_device_for_source(source) {
        Some(device) => Route {
            device_id: device.context.device_id.clone(),
            tenant_id: device.context.tenant_id.clone(),
            key_buckets: device.key_buckets,
        },
        None => Route {
            device_id: String::new(),
            tenant_id: String::new(),
            key_buckets: 1,
        },
    }
}

fn now() -> Timestamp {
    let time = JiffTimestamp::now();
    Timestamp {
        seconds: time.as_second(),
        nanos: time.subsec_nanosecond(),
    }
}

fn lines(body: &[u8]) -> impl Iterator<Item = &[u8]> {
    let body = body.strip_suffix(b"\n").unwrap_or(body);
    body.split(|b| *b == b'\n')
        .filter(move |_| !body.is_empty())
}

/// Builds the envelope. A frame that is not valid keeps its bytes and has no sender, so the worker
/// quarantines it as `INVALID_ENVELOPE`. An oversized line is cut and keeps its true length.
fn envelope(
    context: &Context,
    raw: &[u8],
    parsed: Option<&Frame<'_>>,
    route: &Route,
) -> IngestEnvelope {
    let payload = parsed.map_or(raw, |f| f.payload);
    let kept = payload.get(..context.max_message_bytes).unwrap_or(payload);
    IngestEnvelope {
        envelope_version: ENVELOPE_VERSION,
        receive_time_utc: Some(parsed.map_or_else(now, |f| f.receive_time)),
        collector_id: context.collector_id.clone(),
        source_address: parsed.map_or_else(String::new, |f| f.source_address.clone()),
        device_id: route.device_id.clone(),
        tenant_id: route.tenant_id.clone(),
        raw_payload: kept.to_vec(),
        raw_length: payload.len() as u64,
        ingest_id: parsed.map_or_else(String::new, |f| format_ingest_id(f.ingest_id)),
        replay_generation: 0,
        replay_of: String::new(),
    }
}

fn send_all(
    context: &Context,
    snapshot: &Snapshot,
    frames: &[(&[u8], Option<Frame<'_>>)],
    send: &[usize],
    ack: &Arc<BatchAck>,
) -> Result<BTreeMap<String, SourceBatch>, (usize, ForwardError)> {
    let unrouted = Route {
        device_id: String::new(),
        tenant_id: String::new(),
        key_buckets: 1,
    };
    let mut routes: HashMap<&str, Route> = HashMap::new();
    let mut per_source: BTreeMap<String, SourceBatch> = BTreeMap::new();
    let mut buffer = Vec::with_capacity(context.max_message_bytes / 4);
    for (position, index) in send.iter().enumerate() {
        let Some((raw, parsed)) = frames.get(*index) else {
            continue;
        };
        let selected = match parsed {
            Some(f) => {
                if !routes.contains_key(f.source_address.as_str()) {
                    routes.insert(&f.source_address, route(snapshot, &f.source_address));
                }
                routes.get(f.source_address.as_str()).unwrap_or(&unrouted)
            }
            None => &unrouted,
        };
        let record = envelope(context, raw, parsed.as_ref(), selected);
        if record.raw_length > context.max_message_bytes as u64 {
            context
                .metrics
                .oversized_lines
                .fetch_add(1, Ordering::Relaxed);
        }
        if let Some(f) = parsed {
            let entry = per_source.entry(f.source_address.clone()).or_default();
            entry.device_id.clone_from(&selected.device_id);
            entry.lines += 1;
        }
        buffer.clear();
        record
            .encode(&mut buffer)
            .map_err(|e| (position, ForwardError::Io(format!("encode: {e}"))))?;
        context
            .metrics
            .bytes_produced
            .fetch_add(buffer.len() as u64, Ordering::Relaxed);
        // A retry must reach the same partition as its first attempt, so the id picks the bucket.
        let sequence = parsed.as_ref().map_or_else(
            || context.sequence.fetch_add(1, Ordering::Relaxed),
            |f| f.ingest_id as u64,
        );
        let key = partition_key(&selected.device_id, selected.key_buckets, sequence);
        context
            .producer
            .send(&context.topic, &key, &buffer, ack)
            .map_err(|e| (position, e))?;
    }
    Ok(per_source)
}

/// Processes one request body and returns only when its outcome is known.
pub fn process(context: &Context, body: &[u8]) -> Outcome {
    let started = Instant::now();
    let frames: Vec<(&[u8], Option<Frame<'_>>)> =
        lines(body).map(|raw| (raw, frame::parse(raw))).collect();
    if frames.len() > context.max_batch_lines {
        return Outcome::TooLarge;
    }
    let metrics = &context.metrics;
    metrics
        .bytes_received
        .fetch_add(body.len() as u64, Ordering::Relaxed);
    metrics
        .lines_received
        .fetch_add(frames.len() as u64, Ordering::Relaxed);
    let invalid = frames.iter().filter(|(_, f)| f.is_none()).count() as u64;
    let ids: Vec<Option<u128>> = frames
        .iter()
        .map(|(_, f)| f.as_ref().map(|f| f.ingest_id))
        .collect();

    let Ok(claim) = context.recent.claim(&ids) else {
        // The first attempt has no outcome yet. rsyslog keeps the batch and retries it.
        metrics.retries_in_flight.fetch_add(1, Ordering::Relaxed);
        return Outcome::Failed;
    };
    metrics
        .retries_suppressed
        .fetch_add(claim.suppressed, Ordering::Relaxed);
    let provisional = Arc::new(BatchAck::new(claim.send.len() as u64));
    metrics
        .lines_in_flight
        .fetch_add(claim.send.len() as u64, Ordering::Relaxed);

    let snapshot = context.inventory.snapshot();
    let sent = send_all(context, &snapshot, &frames, &claim.send, &provisional);
    let (per_source, refused) = match sent {
        Ok(per_source) => (per_source, None),
        Err((position, error)) => {
            // Records from `position` on never reached the client, so nothing will report them.
            for _ in position..claim.send.len() {
                provisional.complete(false);
            }
            (BTreeMap::new(), Some(error))
        }
    };
    let queued = Instant::now();
    let failed = provisional.wait();
    metrics
        .lines_in_flight
        .fetch_sub(claim.send.len() as u64, Ordering::Relaxed);
    let micros =
        |from: Instant, to: Instant| u64::try_from((to - from).as_micros()).unwrap_or(u64::MAX);
    metrics
        .batch_prepare_micros
        .fetch_add(micros(started, queued), Ordering::Relaxed);
    metrics
        .batch_ack_wait_micros
        .fetch_add(micros(queued, Instant::now()), Ordering::Relaxed);
    let delivered = failed == 0 && refused.is_none();
    context.recent.finish(&ids, &claim, delivered);
    if !delivered {
        metrics.batches_failed.fetch_add(1, Ordering::Relaxed);
        if let Some(error) = refused {
            eprintln!("isp-forward: {error}");
        }
        if let Some(fatal) = context.producer.fatal_error() {
            // Retried batches are recognized after the restart.
            eprintln!("isp-forward: fatal producer error, exiting: {fatal}");
            std::process::exit(1);
        }
        return Outcome::Failed;
    }
    metrics.invalid_frames.fetch_add(invalid, Ordering::Relaxed);
    metrics.record_sources(&per_source, JiffTimestamp::now().as_second());
    metrics.batches_ok.fetch_add(1, Ordering::Relaxed);
    Outcome::Delivered
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn body_lines() {
        let split = |b: &'static [u8]| lines(b).collect::<Vec<_>>();
        assert_eq!(split(b"a\nb\n"), [&b"a"[..], b"b"]);
        assert_eq!(split(b"a\nb"), [&b"a"[..], b"b"]);
        assert_eq!(split(b"a\n\nb"), [&b"a"[..], b"", b"b"]);
        assert!(split(b"").is_empty());
        assert!(split(b"\n").is_empty());
    }
}
