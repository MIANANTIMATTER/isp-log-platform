//! Per-source counters and last-seen times for the silence alert, plus receiver counters.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use crate::ack::ProducerCounters;

/// Distinct senders tracked one by one. A flood of forged addresses cannot grow memory further.
pub const MAX_TRACKED_SOURCES: usize = 4096;

/// Lines in one batch from one sender.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceBatch {
    /// Device id, or empty.
    pub device_id: String,
    /// Lines.
    pub lines: u64,
}

#[derive(Debug, Clone, Default)]
struct SourceTotal {
    device_id: String,
    lines: u64,
    last_seen: i64,
}

/// All receiver metrics.
#[derive(Debug, Default)]
pub struct Metrics {
    sources: Mutex<HashMap<String, SourceTotal>>,
    /// Lines from senders beyond the tracking limit.
    pub untracked_source_lines: AtomicU64,
    /// Batches answered 200.
    pub batches_ok: AtomicU64,
    /// Batches answered with an error.
    pub batches_failed: AtomicU64,
    /// Lines received, retries included.
    pub lines_received: AtomicU64,
    /// Request body bytes received from rsyslog.
    pub bytes_received: AtomicU64,
    /// Envelope bytes handed to the Kafka producer.
    pub bytes_produced: AtomicU64,
    /// Retried lines not written again, because this ingest id is already delivered.
    pub retries_suppressed: AtomicU64,
    /// Batches refused because an earlier attempt with the same ids was still in flight.
    pub retries_in_flight: AtomicU64,
    /// Frames with an invalid prefix, kept for quarantine.
    pub invalid_frames: AtomicU64,
    /// Lines longer than the message limit, kept cut for quarantine.
    pub oversized_lines: AtomicU64,
    /// Ids restored from Kafka when the receiver started.
    pub ids_recovered: AtomicU64,
    /// Connections refused at the connection limit.
    pub connections_refused: AtomicU64,
    /// Lines handed to Kafka and not yet acknowledged.
    pub lines_in_flight: AtomicU64,
    /// Time spent parsing and queueing batches.
    pub batch_prepare_micros: AtomicU64,
    /// Time spent waiting for Kafka to acknowledge batches.
    pub batch_ack_wait_micros: AtomicU64,
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

impl Metrics {
    /// Adds one batch's per-source counts.
    pub fn record_sources(&self, batch: &BTreeMap<String, SourceBatch>, now: i64) {
        let mut sources = self.sources.lock().unwrap_or_else(PoisonError::into_inner);
        for (address, counts) in batch {
            // The deployment self-test is kept out of the per-source counts (owner, 3 Dec 2026).
            if counts.device_id == inventory::SELFTEST_ID {
                continue;
            }
            if !sources.contains_key(address) && sources.len() >= MAX_TRACKED_SOURCES {
                self.untracked_source_lines
                    .fetch_add(counts.lines, Ordering::Relaxed);
                continue;
            }
            let total = sources.entry(address.clone()).or_default();
            total.device_id.clone_from(&counts.device_id);
            total.lines += counts.lines;
            total.last_seen = now;
        }
    }

    /// The metrics in Prometheus text format.
    #[must_use]
    pub fn render(&self, producer: &ProducerCounters) -> String {
        let mut out = String::with_capacity(4096);
        let counters = [
            ("isp_forward_batches_ok_total", &self.batches_ok),
            ("isp_forward_batches_failed_total", &self.batches_failed),
            ("isp_forward_lines_received_total", &self.lines_received),
            ("isp_forward_bytes_received_total", &self.bytes_received),
            ("isp_forward_bytes_produced_total", &self.bytes_produced),
            (
                "isp_forward_retries_suppressed_total",
                &self.retries_suppressed,
            ),
            (
                "isp_forward_retries_in_flight_total",
                &self.retries_in_flight,
            ),
            ("isp_forward_invalid_frames_total", &self.invalid_frames),
            ("isp_forward_oversized_lines_total", &self.oversized_lines),
            ("isp_forward_ids_recovered_total", &self.ids_recovered),
            (
                "isp_forward_connections_refused_total",
                &self.connections_refused,
            ),
            (
                "isp_forward_untracked_source_lines_total",
                &self.untracked_source_lines,
            ),
            (
                "isp_forward_batch_prepare_microseconds_total",
                &self.batch_prepare_micros,
            ),
            (
                "isp_forward_batch_ack_wait_microseconds_total",
                &self.batch_ack_wait_micros,
            ),
            (
                "isp_forward_kafka_acknowledged_total",
                &producer.acknowledged,
            ),
            ("isp_forward_kafka_failed_total", &producer.failed),
            (
                "isp_forward_kafka_backpressure_waits_total",
                &producer.backpressure_waits,
            ),
        ];
        for (name, value) in counters {
            let _ = writeln!(
                out,
                "# TYPE {name} counter\n{name} {}",
                value.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "# TYPE isp_forward_lines_in_flight gauge\nisp_forward_lines_in_flight {}",
            self.lines_in_flight.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "# TYPE isp_forward_build_info gauge\nisp_forward_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );
        out.push_str("# TYPE isp_forward_source_lines_total counter\n");
        out.push_str("# TYPE isp_forward_source_last_seen_seconds gauge\n");
        let sources = self.sources.lock().unwrap_or_else(PoisonError::into_inner);
        let mut sorted: Vec<_> = sources.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (address, total) in sorted {
            let device = if total.device_id.is_empty() {
                "unknown"
            } else {
                &total.device_id
            };
            let labels = format!(
                "source_address=\"{}\",device_id=\"{}\"",
                escape(address),
                escape(device)
            );
            let _ = writeln!(
                out,
                "isp_forward_source_lines_total{{{labels}}} {}",
                total.lines
            );
            let _ = writeln!(
                out,
                "isp_forward_source_last_seen_seconds{{{labels}}} {}",
                total.last_seen
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(address: &str, lines: u64) -> BTreeMap<String, SourceBatch> {
        BTreeMap::from([(
            address.to_owned(),
            SourceBatch {
                device_id: "dev-a".to_owned(),
                lines,
            },
        )])
    }

    #[test]
    fn counts_and_last_seen_are_exposed() {
        let metrics = Metrics::default();
        metrics.record_sources(&batch("192.0.2.1", 3), 100);
        metrics.record_sources(&batch("192.0.2.1", 2), 160);
        let text = metrics.render(&ProducerCounters::default());
        assert!(text.contains(
            "isp_forward_source_lines_total{source_address=\"192.0.2.1\",device_id=\"dev-a\"} 5"
        ));
        assert!(text.contains(
            "isp_forward_source_last_seen_seconds{source_address=\"192.0.2.1\",device_id=\"dev-a\"} 160"
        ));
    }

    #[test]
    fn a_flood_of_sources_is_bounded_and_counted() {
        let metrics = Metrics::default();
        for i in 0..MAX_TRACKED_SOURCES + 10 {
            metrics.record_sources(&batch(&format!("source-{i}"), 2), 1);
        }
        assert_eq!(metrics.untracked_source_lines.load(Ordering::Relaxed), 20);
        let text = metrics.render(&ProducerCounters::default());
        assert_eq!(
            text.matches("isp_forward_source_lines_total{").count(),
            MAX_TRACKED_SOURCES
        );
    }
}
