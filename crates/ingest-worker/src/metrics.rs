//! Worker counters. They advance only after the Kafka transaction that covers them commits.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use common::canonical::v1::QuarantineReason;

const REASONS: usize = 32;

/// Counters for every stage.
#[derive(Default)]
pub struct Metrics {
    /// Records read and committed.
    pub records: AtomicU64,
    /// Records written to `normalized.events`.
    pub events: AtomicU64,
    /// Records written to `quarantine.events`.
    pub quarantined: AtomicU64,
    /// Records dropped because their exact ingest id was already accepted.
    pub repeated_ids: AtomicU64,
    /// Records with no valid ingest id.
    pub without_id: AtomicU64,
    /// Committed transactions.
    pub batches: AtomicU64,
    /// Sessions that ended in an error and replayed from the committed offsets.
    pub session_failures: AtomicU64,
    /// Ids restored from Kafka at start or after a rebalance.
    pub seeded_ids: AtomicU64,
    /// Ids dropped from memory to stay within the limit.
    pub forgotten_ids: AtomicU64,
    /// Time spent parsing.
    pub parse_micros: AtomicU64,
    /// Time spent producing and committing.
    pub commit_micros: AtomicU64,
    /// Quarantined records by reason number.
    pub reasons: [AtomicU64; REASONS],
}

impl Metrics {
    /// Counts one quarantined record.
    pub fn add_reason(&self, reason: i32, count: u64) {
        let index = usize::try_from(reason).unwrap_or(0).min(REASONS - 1);
        if let Some(counter) = self.reasons.get(index) {
            counter.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Prometheus text format.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(4096);
        for (name, help, counter) in [
            ("records", "Records read and committed", &self.records),
            (
                "events",
                "Records written to normalized.events",
                &self.events,
            ),
            (
                "quarantined",
                "Records written to quarantine.events",
                &self.quarantined,
            ),
            (
                "repeated_ids",
                "Records dropped because their exact ingest id was already accepted",
                &self.repeated_ids,
            ),
            (
                "without_id",
                "Records with no valid ingest id",
                &self.without_id,
            ),
            ("batches", "Committed transactions", &self.batches),
            (
                "session_failures",
                "Sessions that replayed from the committed offsets",
                &self.session_failures,
            ),
            ("seeded_ids", "Ids restored from Kafka", &self.seeded_ids),
            (
                "forgotten_ids",
                "Ids dropped from memory to stay within the limit",
                &self.forgotten_ids,
            ),
            ("parse_micros", "Time spent parsing", &self.parse_micros),
            (
                "commit_micros",
                "Time spent producing and committing",
                &self.commit_micros,
            ),
        ] {
            let _ = writeln!(out, "# HELP isp_worker_{name}_total {help}");
            let _ = writeln!(out, "# TYPE isp_worker_{name}_total counter");
            let _ = writeln!(
                out,
                "isp_worker_{name}_total {}",
                counter.load(Ordering::Relaxed)
            );
        }
        let _ = writeln!(
            out,
            "# HELP isp_worker_quarantine_reason_total Quarantined records by reason"
        );
        let _ = writeln!(out, "# TYPE isp_worker_quarantine_reason_total counter");
        for (index, counter) in self.reasons.iter().enumerate() {
            let value = counter.load(Ordering::Relaxed);
            if value == 0 {
                continue;
            }
            let name = i32::try_from(index)
                .ok()
                .and_then(|i| QuarantineReason::try_from(i).ok())
                .map_or("OTHER", |r| {
                    r.as_str_name().trim_start_matches("QUARANTINE_REASON_")
                });
            let _ = writeln!(
                out,
                "isp_worker_quarantine_reason_total{{reason=\"{name}\"}} {value}"
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasons_are_named_and_counted() {
        let metrics = Metrics::default();
        metrics.add_reason(QuarantineReason::NoParser as i32, 3);
        let text = metrics.render();
        assert!(text.contains("isp_worker_quarantine_reason_total{reason=\"NO_PARSER\"} 3"));
    }

    #[test]
    fn an_out_of_range_reason_is_still_counted() {
        let metrics = Metrics::default();
        metrics.add_reason(1000, 1);
        assert!(
            metrics
                .render()
                .contains("isp_worker_quarantine_reason_total{reason=\"OTHER\"} 1")
        );
    }
}
