//! Worker counters. They advance only after the Kafka transaction that covers them commits.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};

use common::canonical::v1::{QuarantineReason, Vendor};

const REASONS: usize = 32;
/// Vendor slots: the five numbered vendors and `OTHER`, where any unknown number is counted too.
const VENDORS: usize = 6;
const OTHER_VENDOR: usize = VENDORS - 1;

fn vendor_index(vendor: i32) -> usize {
    match usize::try_from(vendor) {
        Ok(index) if index < OTHER_VENDOR => index,
        _ => OTHER_VENDOR,
    }
}

fn vendor_name(index: usize) -> &'static str {
    let number = if index == OTHER_VENDOR {
        Vendor::Other as i32
    } else {
        i32::try_from(index).unwrap_or(Vendor::Other as i32)
    };
    Vendor::try_from(number).map_or("OTHER", |v| v.as_str_name().trim_start_matches("VENDOR_"))
}

fn reason_name(index: usize) -> &'static str {
    i32::try_from(index)
        .ok()
        .and_then(|i| QuarantineReason::try_from(i).ok())
        .map_or("OTHER", |r| {
            r.as_str_name().trim_start_matches("QUARANTINE_REASON_")
        })
}

/// Counters for every stage.
#[derive(Default)]
pub struct Metrics {
    /// Records read from Kafka, including any that a failed transaction makes the worker read again.
    pub records_received: AtomicU64,
    /// Bytes of those records.
    pub bytes_received: AtomicU64,
    /// Bytes written to the output topics in committed transactions.
    pub bytes_produced: AtomicU64,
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
    /// Time spent producing and committing, on the commit thread.
    pub commit_micros: AtomicU64,
    /// The part of that spent handing records to the producer, before the offsets and the commit.
    pub send_micros: AtomicU64,
    /// Time the main thread waited for the previous transaction (Step 1.10d). With the work overlapped this
    /// is the part of the transaction that parsing did not hide.
    pub wait_micros: AtomicU64,
    /// Quarantined records by reason number.
    pub reasons: [AtomicU64; REASONS],
    /// Events per vendor slot (ADR 0033 decision 6).
    pub vendor_events: [AtomicU64; VENDORS],
    /// Quarantined records per vendor slot and reason number. A record whose device is unknown has no vendor
    /// (`UNSPECIFIED`). Labels hold enum names only, never a value from a line.
    pub vendor_reasons: [[AtomicU64; REASONS]; VENDORS],
    /// Since when, in milliseconds since the epoch, reading the committed offsets has failed without a success
    /// in between; 0 while it works (2 Dec 2026, ADR 0021: a stuck transactional offset commit shows here).
    pub offsets_failing_since_ms: AtomicU64,
}

/// Milliseconds since the epoch.
#[must_use]
pub fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

impl Metrics {
    /// Counts one quarantined record.
    pub fn add_reason(&self, reason: i32, count: u64) {
        let index = usize::try_from(reason).unwrap_or(0).min(REASONS - 1);
        if let Some(counter) = self.reasons.get(index) {
            counter.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Counts events of one vendor.
    pub fn add_vendor_events(&self, vendor: i32, count: u64) {
        if let Some(counter) = self.vendor_events.get(vendor_index(vendor)) {
            counter.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Counts quarantined records of one vendor and reason.
    pub fn add_vendor_reason(&self, vendor: i32, reason: i32, count: u64) {
        let reason = usize::try_from(reason).unwrap_or(0).min(REASONS - 1);
        if let Some(counter) = self
            .vendor_reasons
            .get(vendor_index(vendor))
            .and_then(|reasons| reasons.get(reason))
        {
            counter.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Prometheus text format. `lag` and `ready` come from the running session.
    #[must_use]
    pub fn render(&self, lag: i64, ready: bool) -> String {
        let mut out = String::with_capacity(4096);
        for (name, help, counter) in [
            (
                "records_received",
                "Records read from Kafka, re-reads after a failed transaction included",
                &self.records_received,
            ),
            (
                "bytes_received",
                "Bytes of the records read from Kafka",
                &self.bytes_received,
            ),
            (
                "bytes_produced",
                "Bytes written to the output topics in committed transactions",
                &self.bytes_produced,
            ),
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
                "Time spent producing and committing, on the commit thread",
                &self.commit_micros,
            ),
            (
                "send_micros",
                "Time spent handing records to the producer, part of commit_micros",
                &self.send_micros,
            ),
            (
                "wait_micros",
                "Time the loop waited for the previous transaction",
                &self.wait_micros,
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
            "# HELP isp_worker_consumer_lag_records Records in raw.syslog not yet read by this worker\n\
             # TYPE isp_worker_consumer_lag_records gauge\nisp_worker_consumer_lag_records {lag}"
        );
        let _ = writeln!(
            out,
            "# HELP isp_worker_ready 1 while the worker can process records\n\
             # TYPE isp_worker_ready gauge\nisp_worker_ready {}",
            u8::from(ready)
        );
        let _ = writeln!(
            out,
            "# TYPE isp_worker_build_info gauge\nisp_worker_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        );
        let since = self.offsets_failing_since_ms.load(Ordering::Relaxed);
        let failing = if since == 0 {
            0.0
        } else {
            unix_ms().saturating_sub(since) as f64 / 1000.0
        };
        let _ = writeln!(
            out,
            "# HELP isp_worker_committed_offsets_failing_seconds How long reading the committed offsets has failed \
             without a success; 0 while it works\n\
             # TYPE isp_worker_committed_offsets_failing_seconds gauge\n\
             isp_worker_committed_offsets_failing_seconds {failing:.1}"
        );
        let _ = writeln!(
            out,
            "# HELP isp_worker_call_seconds How long each thread's current Kafka call has run (Step 1.12c)\n\
             # TYPE isp_worker_call_seconds gauge"
        );
        for (thread, call, running) in crate::watch::WATCH.snapshot(std::time::Instant::now()) {
            let _ = writeln!(
                out,
                "isp_worker_call_seconds{{thread=\"{thread}\",call=\"{call}\"}} {:.1}",
                running.as_secs_f64()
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
            let name = reason_name(index);
            let _ = writeln!(
                out,
                "isp_worker_quarantine_reason_total{{reason=\"{name}\"}} {value}"
            );
        }
        self.render_vendors(&mut out);
        out
    }

    /// Per-vendor counts. A vendor's two outcome series appear, zero included, once it has any record, so a
    /// share can be computed from its first record on; reasons appear once they are not zero.
    fn render_vendors(&self, out: &mut String) {
        let _ = writeln!(
            out,
            "# HELP isp_worker_vendor_records_total Records written per vendor and outcome; UNSPECIFIED: no device \
             matched\n# TYPE isp_worker_vendor_records_total counter"
        );
        let mut reasons = String::new();
        for (index, (events, quarantined)) in self
            .vendor_events
            .iter()
            .zip(&self.vendor_reasons)
            .enumerate()
        {
            let events = events.load(Ordering::Relaxed);
            let mut total = 0;
            let vendor = vendor_name(index);
            for (reason, counter) in quarantined.iter().enumerate() {
                let value = counter.load(Ordering::Relaxed);
                if value > 0 {
                    total += value;
                    let _ = writeln!(
                        reasons,
                        "isp_worker_vendor_quarantine_reason_total{{vendor=\"{vendor}\",reason=\"{}\"}} {value}",
                        reason_name(reason)
                    );
                }
            }
            if events + total > 0 {
                let _ = writeln!(
                    out,
                    "isp_worker_vendor_records_total{{vendor=\"{vendor}\",outcome=\"event\"}} {events}\n\
                     isp_worker_vendor_records_total{{vendor=\"{vendor}\",outcome=\"quarantined\"}} {total}"
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP isp_worker_vendor_quarantine_reason_total Quarantined records per vendor and reason\n\
             # TYPE isp_worker_vendor_quarantine_reason_total counter"
        );
        out.push_str(&reasons);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasons_are_named_and_counted() {
        let metrics = Metrics::default();
        metrics.add_reason(QuarantineReason::NoParser as i32, 3);
        let text = metrics.render(0, false);
        assert!(text.contains("isp_worker_quarantine_reason_total{reason=\"NO_PARSER\"} 3"));
    }

    #[test]
    fn vendors_are_counted_per_outcome_and_reason() {
        let metrics = Metrics::default();
        metrics.add_vendor_events(Vendor::Bng as i32, 7);
        metrics.add_vendor_reason(
            Vendor::Bng as i32,
            QuarantineReason::UnsupportedFormat as i32,
            2,
        );
        metrics.add_vendor_reason(
            Vendor::Bng as i32,
            QuarantineReason::InvalidTimestamp as i32,
            1,
        );
        metrics.add_vendor_reason(
            Vendor::Unspecified as i32,
            QuarantineReason::UnknownDevice as i32,
            4,
        );
        let text = metrics.render(0, false);
        for line in [
            "isp_worker_vendor_records_total{vendor=\"BNG\",outcome=\"event\"} 7",
            "isp_worker_vendor_records_total{vendor=\"BNG\",outcome=\"quarantined\"} 3",
            "isp_worker_vendor_records_total{vendor=\"UNSPECIFIED\",outcome=\"event\"} 0",
            "isp_worker_vendor_records_total{vendor=\"UNSPECIFIED\",outcome=\"quarantined\"} 4",
            "isp_worker_vendor_quarantine_reason_total{vendor=\"BNG\",reason=\"UNSUPPORTED_FORMAT\"} 2",
            "isp_worker_vendor_quarantine_reason_total{vendor=\"BNG\",reason=\"INVALID_TIMESTAMP\"} 1",
            "isp_worker_vendor_quarantine_reason_total{vendor=\"UNSPECIFIED\",reason=\"UNKNOWN_DEVICE\"} 4",
        ] {
            assert!(text.contains(line), "missing {line}\n{text}");
        }
        // A vendor with no records has no series.
        assert!(!text.contains("vendor=\"MIKROTIK\""));
    }

    #[test]
    fn unknown_vendor_numbers_count_as_other() {
        let metrics = Metrics::default();
        metrics.add_vendor_events(Vendor::Other as i32, 1);
        metrics.add_vendor_events(57, 1);
        metrics.add_vendor_events(-3, 1);
        assert!(
            metrics
                .render(0, false)
                .contains("isp_worker_vendor_records_total{vendor=\"OTHER\",outcome=\"event\"} 3")
        );
    }

    #[test]
    fn an_out_of_range_reason_is_still_counted() {
        let metrics = Metrics::default();
        metrics.add_reason(1000, 1);
        assert!(
            metrics
                .render(0, false)
                .contains("isp_worker_quarantine_reason_total{reason=\"OTHER\"} 1")
        );
    }
}
