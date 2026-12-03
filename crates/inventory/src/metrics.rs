//! Per-device counters in Prometheus text format (`docs/spec/MONITORING_ALERTING_SPEC.md`).
//!
//! Label values come only from the inventory. Anything else shares one `unknown` series, so a flood
//! of forged senders cannot create unbounded metrics. `isp-ingest-worker` serves them on `/metrics`
//! (Step 1.10a), counting each line only after its Kafka transaction commits.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use common::canonical::v1::{QuarantineReason, ValidationFlag};
use parser_core::admission::WOULD_QUARANTINE_EXTENSION;
use parser_core::{IngestContext, ParseOutcome};

use crate::directory::Snapshot;

const UNKNOWN: &str = "unknown";
/// Larger than the highest quarantine reason number.
const REASON_SLOTS: usize = 64;

struct Counters {
    router: String,
    source_ip: String,
    last_seen: AtomicI64,
    received: AtomicU64,
    parsed: AtomicU64,
    quarantined: AtomicU64,
    reasons: [AtomicU64; REASON_SLOTS],
    would_quarantine: [AtomicU64; REASON_SLOTS],
}

impl Counters {
    fn new(router: &str, source_ip: &str) -> Self {
        Self {
            router: router.to_owned(),
            source_ip: source_ip.to_owned(),
            last_seen: AtomicI64::new(0),
            received: AtomicU64::new(0),
            parsed: AtomicU64::new(0),
            quarantined: AtomicU64::new(0),
            reasons: std::array::from_fn(|_| AtomicU64::new(0)),
            would_quarantine: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

struct State {
    snapshot: Arc<Snapshot>,
    /// Keyed by (device id, source address).
    series: BTreeMap<(String, String), Arc<Counters>>,
    unknown: Arc<Counters>,
}

/// How one line ended, for the per-device counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observed {
    /// Became an event. `would_quarantine` is the reason index in monitor mode, if it failed admission.
    Parsed {
        /// Reason index of a monitor-mode admission failure.
        would_quarantine: Option<usize>,
    },
    /// Was quarantined with this reason number.
    Quarantined {
        /// Quarantine reason number.
        reason: i32,
    },
}

/// What one processed line adds to the per-device counters. It owns its values, so it can be kept until
/// the output that contains the line is committed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Observation {
    /// Device the line was attributed to, or empty.
    pub device_id: String,
    /// Sender address.
    pub source_address: String,
    /// Receive time, in seconds.
    pub receive_seconds: i64,
    /// Outcome.
    pub kind: Observed,
}

impl Observation {
    /// Describes one outcome.
    #[must_use]
    pub fn new(outcome: &ParseOutcome, ingest: &IngestContext<'_>) -> Self {
        let (device_id, kind) = match outcome {
            ParseOutcome::Event(e) => {
                let would_quarantine = e
                    .validation_flags
                    .contains(&(ValidationFlag::AdmissionWouldQuarantine as i32))
                    .then(|| e.extensions.get(WOULD_QUARANTINE_EXTENSION))
                    .flatten()
                    .and_then(|name| reason_index(name));
                (e.device_id.clone(), Observed::Parsed { would_quarantine })
            }
            ParseOutcome::Quarantine(q) => (
                q.device_id.clone(),
                Observed::Quarantined { reason: q.reason },
            ),
        };
        Self {
            device_id,
            source_address: ingest.source_address.to_owned(),
            receive_seconds: ingest.receive_time_utc.seconds,
            kind,
        }
    }
}

/// Thread-safe per-device metrics. Counters survive an inventory reload.
pub struct DeviceMetrics {
    state: RwLock<State>,
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn reason_label(index: usize) -> Option<String> {
    let reason = QuarantineReason::try_from(i32::try_from(index).ok()?).ok()?;
    Some(
        reason
            .as_str_name()
            .trim_start_matches("QUARANTINE_REASON_")
            .to_ascii_lowercase(),
    )
}

fn reason_index(name: &str) -> Option<usize> {
    let reason = QuarantineReason::from_str_name(&format!("QUARANTINE_REASON_{name}"))?;
    usize::try_from(reason as i32).ok()
}

fn build(snapshot: &Snapshot, old: Option<&State>) -> BTreeMap<(String, String), Arc<Counters>> {
    let mut series = BTreeMap::new();
    // The deployment self-test is kept out of device counts and reports (owner, 3 Dec 2026).
    for device in snapshot
        .inventory()
        .devices
        .iter()
        .filter(|d| !d.is_selftest())
    {
        let id = &device.context.device_id;
        let router = device
            .reported_name
            .as_deref()
            .unwrap_or(&device.context.hostname);
        for address in &device.source_addresses {
            let key = (id.clone(), address.clone());
            let counters = old
                .and_then(|s| s.series.get(&key))
                .filter(|c| c.router == router)
                .cloned()
                .unwrap_or_else(|| Arc::new(Counters::new(router, address)));
            series.insert(key, counters);
        }
    }
    series
}

fn render_reasons(
    out: &mut String,
    name: &str,
    help: &str,
    series: &[(&str, &Counters)],
    slots: fn(&Counters) -> &[AtomicU64; REASON_SLOTS],
) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} counter");
    for (id, counters) in series {
        for (index, slot) in slots(counters).iter().enumerate() {
            let value = slot.load(Ordering::Relaxed);
            if value > 0
                && let Some(reason) = reason_label(index)
            {
                let _ = writeln!(
                    out,
                    "{name}{{device=\"{}\",reason=\"{reason}\"}} {value}",
                    escape(id)
                );
            }
        }
    }
}

/// `isp_inventory_info`: which inventory a service loaded (owner, 3 Dec 2026). Its only labels are the operator
/// file's SHA-256 and whether the deployment self-test is loaded; it must never gain others (no names, addresses or
/// tenants).
#[must_use]
pub fn inventory_info(inventory: &crate::Inventory) -> String {
    format!(
        "# HELP isp_inventory_info The inventory this service loaded\n# TYPE isp_inventory_info gauge\n\
         isp_inventory_info{{sha256=\"{}\",selftest=\"{}\"}} 1\n",
        inventory.sha256,
        inventory.selftest_sha256.is_some()
    )
}

impl DeviceMetrics {
    /// Creates metrics for a snapshot.
    #[must_use]
    pub fn new(snapshot: Arc<Snapshot>) -> Self {
        let series = build(&snapshot, None);
        Self {
            state: RwLock::new(State {
                snapshot,
                series,
                unknown: Arc::new(Counters::new(UNKNOWN, UNKNOWN)),
            }),
        }
    }

    /// Switches to a new inventory version and keeps the counters of unchanged devices.
    pub fn apply_snapshot(&self, snapshot: Arc<Snapshot>) {
        let mut state = self
            .state
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.series = build(&snapshot, Some(&state));
        state.snapshot = snapshot;
    }

    fn counters(state: &State, device_id: &str, source: &str) -> Arc<Counters> {
        if device_id.is_empty() {
            return state.unknown.clone();
        }
        if let Some(c) = state.series.get(&(device_id.to_owned(), source.to_owned())) {
            return c.clone();
        }
        state
            .series
            .range((device_id.to_owned(), String::new())..)
            .next()
            .filter(|((id, _), _)| id == device_id)
            .map_or_else(|| state.unknown.clone(), |(_, c)| c.clone())
    }

    /// Records one processed line.
    pub fn observe(&self, outcome: &ParseOutcome, ingest: &IngestContext<'_>) {
        self.record(&Observation::new(outcome, ingest));
    }

    /// Records one line from its [`Observation`], for callers that count only after a commit.
    pub fn record(&self, observation: &Observation) {
        // Not counted at all, so it can never look like an unknown sender either.
        if observation.device_id == crate::SELFTEST_ID {
            return;
        }
        let state = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let counters = Self::counters(&state, &observation.device_id, &observation.source_address);
        counters.received.fetch_add(1, Ordering::Relaxed);
        counters
            .last_seen
            .fetch_max(observation.receive_seconds, Ordering::Relaxed);
        match observation.kind {
            Observed::Parsed { would_quarantine } => {
                counters.parsed.fetch_add(1, Ordering::Relaxed);
                if let Some(slot) = would_quarantine.and_then(|i| counters.would_quarantine.get(i))
                {
                    slot.fetch_add(1, Ordering::Relaxed);
                }
            }
            Observed::Quarantined { reason } => {
                counters.quarantined.fetch_add(1, Ordering::Relaxed);
                if let Some(slot) = usize::try_from(reason)
                    .ok()
                    .and_then(|index| counters.reasons.get(index))
                {
                    slot.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    /// Renders all series. `now` decides whether a mute is still active.
    #[must_use]
    pub fn render(&self, now: jiff::Timestamp) -> String {
        let state = self
            .state
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut series: Vec<(&str, &Counters)> = state
            .series
            .iter()
            .map(|((id, _), c)| (id.as_str(), c.as_ref()))
            .collect();
        series.push((UNKNOWN, state.unknown.as_ref()));

        let mut out = String::new();
        out.push_str("# HELP isp_device_last_seen_timestamp_seconds Receive time of the last line from this device. 0 means never.\n");
        out.push_str("# TYPE isp_device_last_seen_timestamp_seconds gauge\n");
        for (id, c) in &series {
            let _ = writeln!(
                out,
                "isp_device_last_seen_timestamp_seconds{{device_id=\"{}\",router=\"{}\",source_ip=\"{}\"}} {}",
                escape(id),
                escape(&c.router),
                escape(&c.source_ip),
                c.last_seen.load(Ordering::Relaxed)
            );
        }
        out.push_str("# HELP isp_device_lines_total Lines per device and pipeline stage.\n");
        out.push_str("# TYPE isp_device_lines_total counter\n");
        for (id, c) in &series {
            for (stage, value) in [
                ("received", &c.received),
                ("parsed", &c.parsed),
                ("quarantined", &c.quarantined),
            ] {
                let _ = writeln!(
                    out,
                    "isp_device_lines_total{{device_id=\"{}\",router=\"{}\",source_ip=\"{}\",stage=\"{stage}\"}} {}",
                    escape(id),
                    escape(&c.router),
                    escape(&c.source_ip),
                    value.load(Ordering::Relaxed)
                );
            }
        }
        out.push_str("# HELP admission_accepted_total Lines accepted per device.\n");
        out.push_str("# TYPE admission_accepted_total counter\n");
        for (id, c) in &series {
            let _ = writeln!(
                out,
                "admission_accepted_total{{device=\"{}\"}} {}",
                escape(id),
                c.parsed.load(Ordering::Relaxed)
            );
        }
        render_reasons(
            &mut out,
            "admission_quarantined_total",
            "Lines quarantined, per reason and device.",
            &series,
            |c| &c.reasons,
        );
        render_reasons(
            &mut out,
            "admission_would_quarantine_total",
            "Lines kept in monitor mode that enforce mode would quarantine.",
            &series,
            |c| &c.would_quarantine,
        );
        out.push_str("# HELP isp_device_silence_threshold_seconds Silence alert threshold.\n");
        out.push_str("# TYPE isp_device_silence_threshold_seconds gauge\n");
        for device in state
            .snapshot
            .inventory()
            .devices
            .iter()
            .filter(|d| !d.is_selftest())
        {
            let _ = writeln!(
                out,
                "isp_device_silence_threshold_seconds{{device_id=\"{}\"}} {}",
                escape(&device.context.device_id),
                u64::from(device.monitoring.silence_alert_minutes) * 60
            );
        }
        out.push_str("# HELP isp_device_alerting_enabled 0 while a device is disabled or muted.\n");
        out.push_str("# TYPE isp_device_alerting_enabled gauge\n");
        for device in state
            .snapshot
            .inventory()
            .devices
            .iter()
            .filter(|d| !d.is_selftest())
        {
            let muted = device
                .monitoring
                .muted_until
                .is_some_and(|until| until > now);
            let _ = writeln!(
                out,
                "isp_device_alerting_enabled{{device_id=\"{}\"}} {}",
                escape(&device.context.device_id),
                u8::from(device.enabled && !muted)
            );
        }
        out.push_str(&inventory_info(state.snapshot.inventory()));
        out
    }
}
