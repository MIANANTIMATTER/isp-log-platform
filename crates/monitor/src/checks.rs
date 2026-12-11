//! The eight built-in checks (ADR 0022 decision 8). After each poll, every rule's check looks at the newest
//! readings and reports which subjects match its condition now: a device, a service, a disk path or a sender.
//! Turning a match into an alert (`for_seconds`, resolve, inhibition, grouping, repeat) is the lifecycle,
//! Step 1.10b2b.
//!
//! - A check reads only series from a service's latest successful answer. If the service it needs did not
//!   answer, the rule reports its data as missing, rather than matching nothing or everything.
//! - Counters are read as increases. A restart gives no increase, so it is never read as silence or a flood.
//! - Event checks sum increases over a window of at most `BUCKETS` buckets, so memory does not grow with
//!   the poll rate. Subjects come only from stored series, which `monitor.max_series` caps.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt::Write as _;
use std::path::PathBuf;

use crate::collector::{DiskState, TargetState};
use crate::rules::{Check, Rule, RulesFile, Severity, any_wildcard, service_matches};
use crate::store::{Reading, SeriesKey, Store};

/// The forward receiver's target name.
pub const FORWARD: &str = "isp-forward";
/// The ingest worker's target name.
pub const WORKER: &str = "isp-ingest-worker";
const WRITER: &str = "isp-segment-writer";
/// The search service's target name (part 2.3b3).
pub const SEARCH: &str = "isp-search";
const UNKNOWN: &str = "unknown";
const NAT_POOL_MISMATCH: &str = "nat_pool_mismatch";
/// Most buckets in one window.
const BUCKETS: i64 = 60;

/// The lag gauge and the reading counter of each Kafka reader.
const READERS: [(&str, &str, &str); 3] = [
    (
        WORKER,
        "isp_worker_consumer_lag_records",
        "isp_worker_records_received_total",
    ),
    (
        WRITER,
        "isp_writer_consumer_lag_records",
        "isp_writer_rows_received_total",
    ),
    (
        "isp-quarantine-store",
        "isp_quarantine_store_consumer_lag_records",
        "isp_quarantine_store_records_received_total",
    ),
];

/// The severity of one finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    /// Wake someone up.
    Critical,
    /// Look at it today.
    Warning,
}

impl Level {
    /// `critical` or `warning`.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Critical => "critical",
            Self::Warning => "warning",
        }
    }
}

/// One device, as the monitor's own copy of the inventory describes it.
#[derive(Debug, Clone, PartialEq)]
pub struct DeviceInfo {
    /// Device id.
    pub device_id: String,
    /// Router name in the log tag, or the display name.
    pub router: String,
    /// Sender addresses.
    pub source_ips: Vec<String>,
    /// `silence_alert_minutes` in seconds, with the platform default applied.
    pub silence_seconds: u64,
    /// `monitoring.severity`.
    pub level: Level,
    /// `monitoring.notify`.
    pub notify: Vec<String>,
    /// `monitoring.muted_until`, in milliseconds since the epoch.
    pub muted_until_ms: Option<i64>,
    /// True if the device and its tenant are enabled.
    pub enabled: bool,
}

impl DeviceInfo {
    /// The monitoring view of one inventory device.
    #[must_use]
    pub fn from_inventory(device: &inventory::Device) -> Self {
        Self {
            device_id: device.context.device_id.clone(),
            router: device
                .reported_name
                .clone()
                .unwrap_or_else(|| device.display_name.clone()),
            source_ips: device.source_addresses.clone(),
            silence_seconds: u64::from(device.monitoring.silence_alert_minutes) * 60,
            level: if device.monitoring.severity == "warning" {
                Level::Warning
            } else {
                Level::Critical
            },
            notify: device.monitoring.notify.clone(),
            muted_until_ms: device
                .monitoring
                .muted_until
                .map(|until| until.as_millisecond()),
            enabled: device.enabled,
        }
    }

    /// True if alerts are wanted now: enabled, and not muted.
    #[must_use]
    pub fn alerting(&self, now_ms: i64) -> bool {
        self.enabled && self.muted_until_ms.is_none_or(|until| until <= now_ms)
    }

    fn name(&self) -> String {
        if self.source_ips.is_empty() {
            self.router.clone()
        } else {
            format!("{} ({})", self.router, self.source_ips.join(", "))
        }
    }
}

/// The devices the device checks watch: every inventory device except the deployment self-test, which never
/// raises a silence alert and is kept out of device counts (owner, 3 Dec 2026).
#[must_use]
pub fn monitored_devices(inventory: &inventory::Inventory) -> Vec<DeviceInfo> {
    inventory
        .devices
        .iter()
        .filter(|d| !d.is_selftest())
        .map(DeviceInfo::from_inventory)
        .collect()
}

/// Everything a check may read after one poll.
pub struct View<'a> {
    /// Time of the poll, in milliseconds since the epoch.
    pub now_ms: i64,
    /// Every stored series.
    pub store: &'a Store,
    /// Each service's state.
    pub targets: &'a BTreeMap<String, TargetState>,
    /// Each configured disk path.
    pub disks: &'a BTreeMap<PathBuf, Option<DiskState>>,
    /// The inventory's devices.
    pub devices: &'a [DeviceInfo],
}

impl View<'_> {
    fn answered(&self, target: &str) -> bool {
        self.targets.get(target).is_some_and(|t| t.up)
    }

    /// Series of `name` from `target`'s latest answer. Empty if that service did not answer this poll.
    fn fresh<'s>(&'s self, target: &'s str, name: &'s str) -> Vec<(&'s SeriesKey, &'s Reading)> {
        let Some(state) = self.targets.get(target).filter(|t| t.up) else {
            return Vec::new();
        };
        self.store
            .find(target, name)
            .filter(|(_, reading)| reading.at_ms == state.last_ok_ms)
            .collect()
    }

    /// The increase of the one unlabelled series `name`, if it is fresh and has one.
    fn increase(&self, target: &str, name: &str) -> Option<f64> {
        self.fresh(target, name)
            .first()
            .and_then(|(_, reading)| reading.increase())
    }
}

fn label<'k>(key: &'k SeriesKey, name: &str) -> Option<&'k str> {
    key.labels
        .iter()
        .find(|(label, _)| label == name)
        .map(|(_, value)| value.as_str())
}

/// One subject that matches a rule's condition now.
#[derive(Debug, Clone, PartialEq)]
pub struct Finding {
    /// A device id, a service, a disk path or a sender.
    pub subject: String,
    /// Its severity.
    pub level: Level,
    /// Receiver groups: the rule's, plus the device's own for device checks.
    pub notify: Vec<String>,
    /// For people. Router names and addresses only, never subscriber data.
    pub summary: String,
    /// The measured value: seconds silent, percent used, records behind, or lines seen.
    pub value: f64,
}

/// The result of one rule after one poll.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    /// Rule id.
    pub rule: String,
    /// Alert name.
    pub alert: String,
    /// Why the check could not decide, if the data it needs is missing.
    pub missing: Option<String>,
    /// Subjects matching the condition.
    pub findings: Vec<Finding>,
}

/// A sum of counter increases over a sliding window.
#[derive(Debug)]
struct Window {
    length_ms: i64,
    since_ms: i64,
    last_ms: i64,
    buckets: VecDeque<(i64, f64)>,
}

impl Window {
    fn new(now_ms: i64, length_ms: i64) -> Self {
        Self {
            length_ms: length_ms.max(1),
            since_ms: now_ms,
            last_ms: now_ms,
            buckets: VecDeque::new(),
        }
    }

    /// Adds one reading's increase. `None`, from a first reading or a restart, adds nothing.
    fn add(&mut self, now_ms: i64, increase: Option<f64>) {
        self.last_ms = now_ms;
        let width = (self.length_ms / BUCKETS).max(1);
        if let Some(value) = increase.filter(|v| *v > 0.0) {
            let start = now_ms - now_ms.rem_euclid(width);
            match self.buckets.back_mut() {
                Some((at, sum)) if *at == start => *sum += value,
                _ => self.buckets.push_back((start, value)),
            }
        }
    }

    fn prune(&mut self, now_ms: i64) {
        let width = (self.length_ms / BUCKETS).max(1);
        while self
            .buckets
            .front()
            .is_some_and(|(at, _)| at + width <= now_ms - self.length_ms)
        {
            self.buckets.pop_front();
        }
    }

    fn sum(&self) -> f64 {
        self.buckets.iter().map(|(_, value)| value).sum()
    }

    /// True once it has watched for its whole length.
    fn full(&self, now_ms: i64) -> bool {
        now_ms - self.since_ms >= self.length_ms
    }

    /// Seconds watched, at most its length.
    fn watched_seconds(&self, now_ms: i64) -> f64 {
        (now_ms - self.since_ms).clamp(0, self.length_ms) as f64 / 1000.0
    }
}

#[derive(Debug, Default)]
struct RuleState {
    windows: HashMap<String, Window>,
    newest_seen: HashMap<String, f64>,
}

impl RuleState {
    fn window(&mut self, key: String, now_ms: i64, length_ms: i64) -> &mut Window {
        let window = self
            .windows
            .entry(key)
            .or_insert_with(|| Window::new(now_ms, length_ms));
        window.length_ms = length_ms.max(1);
        window
    }

    /// Drops old buckets, and windows whose subject has not been read for a whole window.
    fn prune(&mut self, now_ms: i64) {
        self.windows.retain(|_, window| {
            window.prune(now_ms);
            now_ms - window.last_ms <= window.length_ms
        });
    }
}

/// Evaluates every rule after each poll and keeps the little state the event checks need.
pub struct Evaluator {
    rules: Vec<Rule>,
    states: Vec<RuleState>,
}

fn level(rule: &Rule, device: Option<&DeviceInfo>) -> Level {
    match rule.severity {
        Severity::Critical => Level::Critical,
        Severity::Warning => Level::Warning,
        Severity::PerDevice => device.map_or(Level::Critical, |d| d.level),
    }
}

fn notify(rule: &Rule, device: Option<&DeviceInfo>) -> Vec<String> {
    let mut groups = rule.notify.clone();
    for group in device.map(|d| d.notify.as_slice()).unwrap_or_default() {
        if !groups.contains(group) {
            groups.push(group.clone());
        }
    }
    groups
}

fn finding(
    rule: &Rule,
    device: Option<&DeviceInfo>,
    subject: &str,
    summary: String,
    value: f64,
) -> Finding {
    Finding {
        subject: subject.to_owned(),
        level: level(rule, device),
        notify: notify(rule, device),
        summary,
        value,
    }
}

fn not_answering(target: &str) -> String {
    format!("{target} did not answer")
}

fn minutes(window_ms: i64) -> i64 {
    window_ms / 60_000
}

type Checked = Result<Vec<Finding>, String>;

/// `isp_device_last_seen_timestamp_seconds` from the worker, against each device's own threshold. The
/// newest value is remembered, so a worker restart, which reports 0 until the next line, hides nothing.
/// A device never seen since the monitor started is skipped (`DeviceNeverSeen` is a later check).
fn device_silent(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    if !view.answered(WORKER) {
        return Err(not_answering(WORKER));
    }
    for (key, reading) in view.fresh(WORKER, "isp_device_last_seen_timestamp_seconds") {
        if let Some(id) = label(key, "device_id").filter(|id| *id != UNKNOWN) {
            let newest = state.newest_seen.entry(id.to_owned()).or_insert(0.0);
            *newest = newest.max(reading.value);
        }
    }
    let known: HashSet<&str> = view.devices.iter().map(|d| d.device_id.as_str()).collect();
    state
        .newest_seen
        .retain(|id, _| known.contains(id.as_str()));
    let now = view.now_ms as f64 / 1000.0;
    let mut findings = Vec::new();
    for device in view
        .devices
        .iter()
        .filter(|d| any_wildcard(&rule.filter.device, &d.device_id) && d.alerting(view.now_ms))
    {
        let last = state
            .newest_seen
            .get(&device.device_id)
            .copied()
            .unwrap_or(0.0);
        let silent = now - last;
        if last > 0.0 && silent > device.silence_seconds as f64 {
            let summary = format!(
                "{}: no logs for {} min, threshold {} min",
                device.name(),
                (silent / 60.0).floor(),
                device.silence_seconds / 60
            );
            findings.push(finding(
                rule,
                Some(device),
                &device.device_id,
                summary,
                silent,
            ));
        }
    }
    Ok(findings)
}

/// `isp_device_lines_total` from the worker: lines received but none parsed, over the device's own
/// threshold. It fires only after watching the device for that whole time.
fn device_all_quarantined(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    if !view.answered(WORKER) {
        return Err(not_answering(WORKER));
    }
    let mut increases: HashMap<(&str, &str), Option<f64>> = HashMap::new();
    for (key, reading) in view.fresh(WORKER, "isp_device_lines_total") {
        if let (Some(id), Some(stage @ ("received" | "parsed"))) =
            (label(key, "device_id"), label(key, "stage"))
        {
            let slot = increases.entry((id, stage)).or_insert(None);
            if let Some(value) = reading.increase() {
                *slot = Some(slot.unwrap_or(0.0) + value);
            }
        }
    }
    let mut findings = Vec::new();
    for device in view
        .devices
        .iter()
        .filter(|d| any_wildcard(&rule.filter.device, &d.device_id))
    {
        let length = i64::try_from(device.silence_seconds.saturating_mul(1000)).unwrap_or(i64::MAX);
        let mut sums = [0.0; 2];
        let mut full = true;
        for (slot, stage) in ["received", "parsed"].into_iter().enumerate() {
            let key = format!("{}\u{0}{stage}", device.device_id);
            if let Some(increase) = increases.get(&(device.device_id.as_str(), stage)) {
                state
                    .window(key.clone(), view.now_ms, length)
                    .add(view.now_ms, *increase);
            }
            match state.windows.get(&key) {
                Some(window) => {
                    sums[slot] = window.sum();
                    full &= window.full(view.now_ms);
                }
                None => full = false,
            }
        }
        let [received, parsed] = sums;
        if full && received > 0.0 && parsed == 0.0 && device.alerting(view.now_ms) {
            let summary = format!(
                "{}: {received} lines in {} min, none parsed",
                device.name(),
                device.silence_seconds / 60
            );
            findings.push(finding(
                rule,
                Some(device),
                &device.device_id,
                summary,
                received,
            ));
        }
    }
    Ok(findings)
}

/// Each matching service's `/ready`. A service that does not answer is not ready.
fn service_not_ready(rule: &Rule, view: &View<'_>) -> Checked {
    let services: Vec<(&String, &TargetState)> = view
        .targets
        .iter()
        .filter(|(name, _)| service_matches(&rule.filter.service, name))
        .collect();
    if services.is_empty() {
        return Err("no configured service matches where.service".to_owned());
    }
    Ok(services
        .into_iter()
        .filter(|(_, state)| !state.ready)
        .map(|(name, state)| {
            let reason = if state.ready_reason.is_empty() {
                "no answer"
            } else {
                state.ready_reason.as_str()
            };
            finding(
                rule,
                None,
                name,
                format!("{name} is not ready: {reason}"),
                1.0,
            )
        })
        .collect())
}

/// Percent used on each matching path in `monitor.disk_paths`.
fn disk_used_percent(rule: &Rule, view: &View<'_>) -> Checked {
    let above = rule.condition.above.unwrap_or(100.0);
    let disks: Vec<(String, &Option<DiskState>)> = view
        .disks
        .iter()
        .map(|(path, state)| (path.display().to_string(), state))
        .filter(|(path, _)| any_wildcard(&rule.filter.mount, path))
        .collect();
    if disks.is_empty() {
        return Err("no path in monitor.disk_paths matches where.mount".to_owned());
    }
    if disks.iter().all(|(_, state)| state.is_none()) {
        return Err("no matching path could be read".to_owned());
    }
    Ok(disks
        .iter()
        .filter_map(|(path, state)| state.map(|d| (path, d)))
        .filter(|(_, d)| d.used_percent > above)
        .map(|(path, d)| {
            let summary = format!(
                "{path} is {}% used, threshold {above}%, {} GiB free",
                d.used_percent,
                d.free_bytes / (1 << 30)
            );
            finding(rule, None, path, summary, d.used_percent)
        })
        .collect())
}

/// Lag of each matching Kafka reader, less 1 per partition it reads: a transactional topic ends each
/// partition in a commit marker that no reader receives. `above_minutes` divides the rest by the reader's
/// own rate over the window. A reader that read nothing while records wait is above any limit.
fn consumer_lag(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    let length = rule.window_ms();
    let readers: Vec<(&String, &TargetState, &str, &str)> = view
        .targets
        .iter()
        .filter(|(name, _)| service_matches(&rule.filter.service, name))
        .filter_map(|(name, target)| {
            let base = name.split_once('@').map_or(name.as_str(), |(base, _)| base);
            READERS
                .iter()
                .find(|(service, _, _)| *service == base)
                .map(|(_, lag, read)| (name, target, *lag, *read))
        })
        .collect();
    if readers.is_empty() {
        return Err("no configured Kafka reader matches where.service".to_owned());
    }
    let (mut findings, mut silent) = (Vec::new(), Vec::new());
    for (name, target, lag_name, read_name) in readers {
        let Some(lag) = view.fresh(name, lag_name).first().map(|(_, r)| r.value) else {
            silent.push(name.as_str());
            continue;
        };
        let window = state.window(name.clone(), view.now_ms, length);
        window.add(view.now_ms, view.increase(name, read_name));
        let behind = (lag - f64::from(target.partitions)).max(0.0);
        let watched = window.watched_seconds(view.now_ms);
        let rate = (watched > 0.0).then(|| window.sum() / watched);
        let minutes_behind = rate.map(|rate| {
            if rate > 0.0 {
                behind / rate / 60.0
            } else if behind > 0.0 {
                f64::INFINITY
            } else {
                0.0
            }
        });
        let by_records = rule.condition.above.is_some_and(|above| behind > above);
        let by_minutes = rule
            .condition
            .above_minutes
            .zip(minutes_behind)
            .is_some_and(|(above, minutes)| minutes > above);
        if by_records || by_minutes {
            let mut summary = format!("{name} is {behind} records behind");
            match minutes_behind {
                Some(m) if m.is_infinite() => {
                    let _ = write!(summary, ", and read nothing in the last {watched} s");
                }
                Some(m) => {
                    let _ = write!(summary, ", {:.1} min at its recent rate", m);
                }
                None => {}
            }
            findings.push(finding(rule, None, name, summary, behind));
        }
    }
    if findings.is_empty() && !silent.is_empty() {
        return Err(format!("{} did not answer", silent.join(", ")));
    }
    Ok(findings)
}

/// Share of the worker's records quarantined over the window, once the window holds `min_records`.
/// The ingest worker's `isp_worker_committed_offsets_failing_seconds` above `above_minutes`.
fn offsets_unstable(rule: &Rule, view: &View<'_>) -> Checked {
    let above = rule.condition.above_minutes.unwrap_or(f64::INFINITY);
    let workers: Vec<&String> = view
        .targets
        .keys()
        .filter(|name| service_matches(&rule.filter.service, name))
        .filter(|name| name.split_once('@').map_or(name.as_str(), |(base, _)| base) == WORKER)
        .collect();
    if workers.is_empty() {
        return Err("no configured ingest worker matches where.service".to_owned());
    }
    let (mut findings, mut silent) = (Vec::new(), Vec::new());
    for name in workers {
        let Some(seconds) = view
            .fresh(name, "isp_worker_committed_offsets_failing_seconds")
            .first()
            .map(|(_, r)| r.value)
        else {
            silent.push(name.as_str());
            continue;
        };
        let minutes = seconds / 60.0;
        if minutes > above {
            let summary = format!(
                "{name} has not read its committed offsets for {minutes:.0} min, threshold {above} min; \
                 see the runbook before aborting any Kafka transaction"
            );
            findings.push(finding(rule, None, name, summary, minutes));
        }
    }
    if findings.is_empty() && !silent.is_empty() {
        return Err(format!("{} did not answer", silent.join(", ")));
    }
    Ok(findings)
}

/// Segments each matching `isp-search` found changed and no longer reads (ADR 0030, owner decision 5). The gauge
/// stays up until that `isp-search` restarts, so the alert lasts until an operator acts.
fn segments_changed(rule: &Rule, view: &View<'_>) -> Checked {
    let above = rule.condition.above.unwrap_or(0.0);
    let searches: Vec<&String> = view
        .targets
        .keys()
        .filter(|name| service_matches(&rule.filter.service, name))
        .filter(|name| name.as_str() == SEARCH)
        .collect();
    if searches.is_empty() {
        return Err("no configured isp-search matches where.service".to_owned());
    }
    let (mut findings, mut silent) = (Vec::new(), Vec::new());
    for name in searches {
        let Some(count) = view
            .fresh(name, "isp_search_segments_changed")
            .first()
            .map(|(_, r)| r.value)
        else {
            silent.push(name.as_str());
            continue;
        };
        if count > above {
            let summary = format!(
                "{name} found {count:.0} segment(s) whose contents differ from the catalog and no longer reads \
                 them; answers that need them say segment_unavailable. See the search runbook"
            );
            findings.push(finding(rule, None, name, summary, count));
        }
    }
    if findings.is_empty() && !silent.is_empty() {
        return Err(format!("{} did not answer", silent.join(", ")));
    }
    Ok(findings)
}

fn quarantine_spike(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    if !view.answered(WORKER) {
        return Err(not_answering(WORKER));
    }
    let length = rule.window_ms();
    let quarantined = view.increase(WORKER, "isp_worker_quarantined_total");
    let parsed = view.increase(WORKER, "isp_worker_events_total");
    state
        .window("quarantined".to_owned(), view.now_ms, length)
        .add(view.now_ms, quarantined);
    let quarantined = state.windows.get("quarantined").map_or(0.0, Window::sum);
    state
        .window("parsed".to_owned(), view.now_ms, length)
        .add(view.now_ms, parsed);
    let parsed = state.windows.get("parsed").map_or(0.0, Window::sum);
    let total = quarantined + parsed;
    let above = rule.condition.above.unwrap_or(100.0);
    if total < rule.min_records() as f64 || total == 0.0 {
        return Ok(Vec::new());
    }
    let percent = quarantined * 100.0 / total;
    if percent <= above {
        return Ok(Vec::new());
    }
    let summary = format!(
        "{percent:.1}% of {total} records in {} min were quarantined, threshold {above}%",
        minutes(length)
    );
    Ok(vec![finding(rule, None, WORKER, summary, percent)])
}

/// Vendors the share is not computed for: records whose device is unknown have no vendor, and `unknown_sender`
/// reports them.
const NO_VENDOR: &str = "UNSPECIFIED";

/// Each vendor's share of quarantined records over the window (ADR 0033 decision 6), from the worker's
/// `isp_worker_vendor_records_total{vendor, outcome}`. A vendor counts once its window holds `min_records`.
fn vendor_unparsed(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    if !view.answered(WORKER) {
        return Err(not_answering(WORKER));
    }
    let length = rule.window_ms();
    for (key, reading) in view.fresh(WORKER, "isp_worker_vendor_records_total") {
        let (Some(vendor), Some(outcome)) = (label(key, "vendor"), label(key, "outcome")) else {
            continue;
        };
        if vendor == NO_VENDOR || !matches!(outcome, "event" | "quarantined") {
            continue;
        }
        state
            .window(format!("{vendor}\u{0}{outcome}"), view.now_ms, length)
            .add(view.now_ms, reading.increase());
    }
    let mut per_vendor: BTreeMap<&str, [f64; 2]> = BTreeMap::new();
    for (key, window) in &state.windows {
        if let Some((vendor, outcome)) = key.split_once('\u{0}') {
            per_vendor.entry(vendor).or_default()[usize::from(outcome == "quarantined")] +=
                window.sum();
        }
    }
    let above = rule.condition.above.unwrap_or(100.0);
    let least = rule.min_records() as f64;
    Ok(per_vendor
        .into_iter()
        .filter_map(|(vendor, [parsed, quarantined])| {
            let total = parsed + quarantined;
            if total < least || total == 0.0 {
                return None;
            }
            let percent = quarantined * 100.0 / total;
            (percent > above).then(|| {
                let summary = format!(
                    "{vendor}: {percent:.1}% of {total} records in {} min were quarantined, threshold {above}%",
                    minutes(length)
                );
                finding(rule, None, vendor, summary, percent)
            })
        })
        .collect())
}

/// Records with reason `nat_pool_mismatch`, quarantined or flagged in monitor mode, per device.
fn nat_pool_mismatch(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    if !view.answered(WORKER) {
        return Err(not_answering(WORKER));
    }
    let length = rule.window_ms();
    for (metric, kind) in [
        ("admission_quarantined_total", "quarantined"),
        ("admission_would_quarantine_total", "flagged"),
    ] {
        for (key, reading) in view.fresh(WORKER, metric) {
            if label(key, "reason") != Some(NAT_POOL_MISMATCH) {
                continue;
            }
            if let Some(device) =
                label(key, "device").filter(|d| any_wildcard(&rule.filter.device, d))
            {
                state
                    .window(format!("{device}\u{0}{kind}"), view.now_ms, length)
                    .add(view.now_ms, reading.increase());
            }
        }
    }
    let mut per_device: BTreeMap<&str, [f64; 2]> = BTreeMap::new();
    for (key, window) in &state.windows {
        if let Some((device, kind)) = key.split_once('\u{0}') {
            let sums = per_device.entry(device).or_default();
            sums[usize::from(kind == "flagged")] += window.sum();
        }
    }
    let above = rule.condition.above.unwrap_or(0.0);
    let devices: HashMap<&str, &DeviceInfo> = view
        .devices
        .iter()
        .map(|d| (d.device_id.as_str(), d))
        .collect();
    Ok(per_device
        .into_iter()
        .filter(|(_, [quarantined, flagged])| quarantined + flagged > above)
        .map(|(device, [quarantined, flagged])| {
            let info = devices.get(device).copied();
            let name = info.map_or_else(|| device.to_owned(), DeviceInfo::name);
            let summary = format!(
                "{name}: {} records in {} min with a NAT IP outside its pools ({quarantined} quarantined, \
                 {flagged} flagged in monitor mode)",
                quarantined + flagged,
                minutes(length)
            );
            finding(rule, None, device, summary, quarantined + flagged)
        })
        .collect())
}

/// Lines that match no inventory device: per sender address at `isp-forward`, senders beyond its tracking
/// limit, and lines the worker could match to no device (for example a new router behind a known relay).
fn unknown_sender(rule: &Rule, state: &mut RuleState, view: &View<'_>) -> Checked {
    if !view.answered(FORWARD) && !view.answered(WORKER) {
        return Err(format!("{FORWARD} and {WORKER} did not answer"));
    }
    let length = rule.window_ms();
    let mut add = |subject: String, increase: Option<f64>| {
        state
            .window(subject, view.now_ms, length)
            .add(view.now_ms, increase);
    };
    for (key, reading) in view.fresh(FORWARD, "isp_forward_source_lines_total") {
        if label(key, "device_id") == Some(UNKNOWN)
            && let Some(address) = label(key, "source_address")
        {
            add(format!("sender {address}"), reading.increase());
        }
    }
    if view.answered(FORWARD) {
        add(
            "senders beyond the tracking limit".to_owned(),
            view.increase(FORWARD, "isp_forward_untracked_source_lines_total"),
        );
    }
    for (key, reading) in view.fresh(WORKER, "isp_device_lines_total") {
        if label(key, "device_id") == Some(UNKNOWN) && label(key, "stage") == Some("received") {
            add("lines matching no device".to_owned(), reading.increase());
        }
    }
    let above = rule.condition.above.unwrap_or(0.0);
    let mut findings: Vec<Finding> = state
        .windows
        .iter()
        .filter(|(_, window)| window.sum() > above)
        .map(|(subject, window)| {
            let summary = format!(
                "{subject}: {} lines in {} min that match no device in the inventory",
                window.sum(),
                minutes(length)
            );
            finding(rule, None, subject, summary, window.sum())
        })
        .collect();
    findings.sort_by(|a, b| a.subject.cmp(&b.subject));
    Ok(findings)
}

impl Evaluator {
    /// An evaluator for a validated rules file.
    #[must_use]
    pub fn new(file: RulesFile) -> Self {
        let states = file.rules.iter().map(|_| RuleState::default()).collect();
        Self {
            rules: file.rules,
            states,
        }
    }

    /// Switches to a new rules file. A rule that is exactly as before keeps its windows and memory, so a
    /// reload neither forgets nor restarts its counting. Returns how many rules kept their state.
    pub fn replace(&mut self, file: RulesFile) -> usize {
        let mut old: Vec<(Rule, RuleState)> = std::mem::take(&mut self.rules)
            .into_iter()
            .zip(std::mem::take(&mut self.states))
            .collect();
        let mut kept = 0;
        self.states = file
            .rules
            .iter()
            .map(|rule| match old.iter().position(|(r, _)| r == rule) {
                Some(index) => {
                    kept += 1;
                    old.swap_remove(index).1
                }
                None => RuleState::default(),
            })
            .collect();
        self.rules = file.rules;
        kept
    }

    /// The rules, in file order.
    #[must_use]
    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// Runs every rule's check on one poll.
    pub fn evaluate(&mut self, view: &View<'_>) -> Vec<Outcome> {
        self.rules
            .iter()
            .zip(&mut self.states)
            .map(|(rule, state)| {
                // Old buckets go before the check reads its windows.
                state.prune(view.now_ms);
                let checked = match rule.check {
                    Check::DeviceSilent => device_silent(rule, state, view),
                    Check::DeviceAllQuarantined => device_all_quarantined(rule, state, view),
                    Check::ServiceNotReady => service_not_ready(rule, view),
                    Check::DiskUsedPercent => disk_used_percent(rule, view),
                    Check::ConsumerLag => consumer_lag(rule, state, view),
                    Check::QuarantineSpike => quarantine_spike(rule, state, view),
                    Check::NatPoolMismatch => nat_pool_mismatch(rule, state, view),
                    Check::UnknownSender => unknown_sender(rule, state, view),
                    Check::OffsetsUnstable => offsets_unstable(rule, view),
                    Check::VendorUnparsed => vendor_unparsed(rule, state, view),
                    Check::SegmentsChanged => segments_changed(rule, view),
                };
                let (missing, findings) = match checked {
                    Ok(findings) => (None, findings),
                    Err(reason) => (Some(reason), Vec::new()),
                };
                Outcome {
                    rule: rule.id.clone(),
                    alert: rule.alert.clone(),
                    missing,
                    findings,
                }
            })
            .collect()
    }
}

/// The rules' state as metrics: subjects matching each rule now, and whether its data is missing.
#[must_use]
pub fn render(outcomes: &[Outcome]) -> String {
    let mut out = String::new();
    for outcome in outcomes {
        // Rule ids and alert names are limited to [A-Za-z0-9_] by the schema.
        let _ = writeln!(
            out,
            "isp_monitor_rule_matches{{rule=\"{}\",alert=\"{}\"}} {}",
            outcome.rule,
            outcome.alert,
            outcome.findings.len()
        );
        let _ = writeln!(
            out,
            "isp_monitor_rule_data_missing{{rule=\"{}\"}} {}",
            outcome.rule,
            u8::from(outcome.missing.is_some())
        );
    }
    out
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::parse::Sample;

    const MINUTE: i64 = 60_000;
    const START: i64 = 1_800_000_000_000;

    fn sample(name: &str, labels: &[(&str, &str)], value: f64) -> Sample {
        let mut labels: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        labels.sort();
        Sample {
            name: name.to_owned(),
            labels,
            value,
        }
    }

    fn device(id: &str, minutes: u64) -> DeviceInfo {
        DeviceInfo {
            device_id: id.to_owned(),
            router: format!("EXAMPLE-{id}"),
            source_ips: vec!["192.0.2.36".to_owned()],
            silence_seconds: minutes * 60,
            level: Level::Warning,
            notify: vec!["management".to_owned()],
            muted_until_ms: None,
            enabled: true,
        }
    }

    /// Fake services: each poll gives each target's samples, or `None` if it did not answer.
    struct Fake {
        store: Store,
        targets: BTreeMap<String, TargetState>,
        disks: BTreeMap<PathBuf, Option<DiskState>>,
        devices: Vec<DeviceInfo>,
        evaluator: Evaluator,
    }

    impl Fake {
        fn new(rule: &str) -> Self {
            let text = format!("version: 1\nrules:\n{rule}");
            let groups: BTreeSet<String> = ["noc".to_owned(), "management".to_owned()].into();
            let file = RulesFile::parse(&text, &groups).expect("rule");
            let mut targets = BTreeMap::new();
            for (name, partitions) in [(FORWARD, 0), (WORKER, 12), ("isp-segment-writer@0", 6)] {
                targets.insert(
                    name.to_owned(),
                    TargetState {
                        partitions,
                        ..TargetState::default()
                    },
                );
            }
            Self {
                store: Store::new(1000),
                targets,
                disks: BTreeMap::new(),
                devices: vec![device("dev-1", 5), device("dev-2", 5)],
                evaluator: Evaluator::new(file),
            }
        }

        fn answer(&mut self, target: &str, at_ms: i64, samples: Vec<Sample>) {
            let state = self.targets.get_mut(target).expect("target");
            state.up = true;
            state.ready = true;
            state.last_ok_ms = at_ms;
            self.store.update(target, samples, at_ms);
        }

        fn fail(&mut self, target: &str) {
            let state = self.targets.get_mut(target).expect("target");
            state.up = false;
            state.ready = false;
        }

        fn evaluate(&mut self, now_ms: i64) -> Outcome {
            let view = View {
                now_ms,
                store: &self.store,
                targets: &self.targets,
                disks: &self.disks,
                devices: &self.devices,
            };
            self.evaluator.evaluate(&view).remove(0)
        }

        fn subjects(&mut self, now_ms: i64) -> Vec<String> {
            let outcome = self.evaluate(now_ms);
            assert_eq!(outcome.missing, None);
            outcome.findings.into_iter().map(|f| f.subject).collect()
        }
    }

    fn last_seen(id: &str, seconds: f64) -> Sample {
        sample(
            "isp_device_last_seen_timestamp_seconds",
            &[
                ("device_id", id),
                ("router", "r"),
                ("source_ip", "192.0.2.36"),
            ],
            seconds,
        )
    }

    const SILENT: &str =
        "  - {id: device_silent, check: device_silent, severity: per_device, notify: [noc]}\n";

    #[test]
    fn device_silent_uses_each_devices_threshold_and_survives_a_worker_restart() {
        let mut fake = Fake::new(SILENT);
        fake.devices[1].silence_seconds = 600;
        let seen = (START / 1000) as f64;
        fake.answer(
            WORKER,
            START,
            vec![last_seen("dev-1", seen), last_seen("dev-2", seen)],
        );
        assert!(fake.subjects(START).is_empty());
        // Six minutes later: past dev-1's 5 minutes, not dev-2's 10.
        let later = START + 6 * MINUTE;
        fake.answer(
            WORKER,
            later,
            vec![last_seen("dev-1", seen), last_seen("dev-2", seen)],
        );
        let outcome = fake.evaluate(later);
        assert_eq!(outcome.findings.len(), 1);
        let found = &outcome.findings[0];
        assert_eq!(found.subject, "dev-1");
        assert_eq!(
            found.level,
            Level::Warning,
            "per_device uses the device's severity"
        );
        assert_eq!(found.notify, ["noc", "management"]);
        assert!(
            found.summary.contains("no logs for 6 min, threshold 5 min"),
            "{}",
            found.summary
        );
        // The worker restarts and reports 0: the remembered time still shows the silence.
        fake.answer(
            WORKER,
            later + MINUTE,
            vec![last_seen("dev-1", 0.0), last_seen("dev-2", 0.0)],
        );
        assert_eq!(fake.subjects(later + MINUTE), ["dev-1"]);
        // dev-1 sends again.
        let back = later + 2 * MINUTE;
        fake.answer(WORKER, back, vec![last_seen("dev-1", (back / 1000) as f64)]);
        assert!(fake.subjects(back).is_empty());
    }

    #[test]
    fn device_silent_skips_muted_disabled_and_never_seen_devices_and_needs_the_worker() {
        let mut fake = Fake::new(SILENT);
        let later = START + 30 * MINUTE;
        fake.devices[0].muted_until_ms = Some(later + MINUTE);
        fake.devices[1].enabled = false;
        fake.devices.push(device("dev-3", 5));
        let old = (START / 1000) as f64;
        fake.answer(
            WORKER,
            later,
            vec![
                last_seen("dev-1", old),
                last_seen("dev-2", old),
                last_seen("dev-3", 0.0),
            ],
        );
        assert!(fake.subjects(later).is_empty());
        // The mute ends.
        fake.answer(WORKER, later + 2 * MINUTE, vec![last_seen("dev-1", old)]);
        assert_eq!(fake.subjects(later + 2 * MINUTE), ["dev-1"]);
        fake.fail(WORKER);
        let outcome = fake.evaluate(later + 3 * MINUTE);
        assert!(outcome.findings.is_empty());
        assert_eq!(
            outcome.missing.as_deref(),
            Some("isp-ingest-worker did not answer")
        );
    }

    fn lines(id: &str, received: f64, parsed: f64) -> Vec<Sample> {
        let labels = |stage| {
            [
                ("device_id", id),
                ("router", "r"),
                ("source_ip", "s"),
                ("stage", stage),
            ]
        };
        vec![
            sample("isp_device_lines_total", &labels("received"), received),
            sample("isp_device_lines_total", &labels("parsed"), parsed),
            sample(
                "isp_device_lines_total",
                &labels("quarantined"),
                received - parsed,
            ),
        ]
    }

    #[test]
    fn device_all_quarantined_needs_the_whole_threshold_without_a_parsed_line() {
        let rule = "  - {id: device_all_quarantined, check: device_all_quarantined, severity: critical, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        let samples = |fake: &mut Fake, minute: i64, dev1: (f64, f64), dev2: (f64, f64)| {
            let mut all = lines("dev-1", dev1.0, dev1.1);
            all.extend(lines("dev-2", dev2.0, dev2.1));
            fake.answer(WORKER, START + minute * MINUTE, all);
            fake.subjects(START + minute * MINUTE)
        };
        // dev-1 parses nothing from minute 0 on; dev-2 parses some.
        for minute in 0..5 {
            let n = 100.0 * (minute + 1) as f64;
            assert!(
                samples(&mut fake, minute, (n, 50.0), (n, n / 2.0)).is_empty(),
                "minute {minute}"
            );
        }
        assert_eq!(
            samples(&mut fake, 5, (600.0, 50.0), (600.0, 300.0)),
            ["dev-1"]
        );
        // A worker restart (counters drop) is no evidence either way, and the window still holds.
        assert_eq!(samples(&mut fake, 6, (10.0, 0.0), (10.0, 5.0)), ["dev-1"]);
        // dev-1 parses one line: no longer all quarantined.
        assert!(samples(&mut fake, 7, (20.0, 1.0), (20.0, 10.0)).is_empty());
    }

    #[test]
    fn service_not_ready_names_each_service_and_its_reason() {
        let rule = "  - {id: pipeline_down, check: service_not_ready, where: {service: [isp-forward, isp-segment-writer]}, severity: critical, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        fake.answer(FORWARD, START, Vec::new());
        fake.answer("isp-segment-writer@0", START, Vec::new());
        fake.fail(WORKER);
        assert!(
            fake.subjects(START).is_empty(),
            "the worker is not in where.service"
        );
        let writer = fake
            .targets
            .get_mut("isp-segment-writer@0")
            .expect("writer");
        writer.ready = false;
        writer.ready_reason = "catalog unreachable".to_owned();
        fake.fail(FORWARD);
        let outcome = fake.evaluate(START + MINUTE);
        let summaries: Vec<&str> = outcome
            .findings
            .iter()
            .map(|f| f.summary.as_str())
            .collect();
        assert_eq!(
            summaries,
            [
                "isp-forward is not ready: no answer",
                "isp-segment-writer@0 is not ready: catalog unreachable"
            ]
        );
    }

    #[test]
    fn disk_used_percent_matches_paths_by_wildcard() {
        let rule = "  - {id: disk_critical, check: disk_used_percent, where: {mount: \"/data/*\"}, condition: {above: 90}, severity: critical, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        let disk = |used_percent| {
            Some(DiskState {
                used_percent,
                free_bytes: 5 << 30,
                inodes_used_percent: 1.0,
            })
        };
        fake.disks.insert(PathBuf::from("/"), disk(99.0));
        fake.disks
            .insert(PathBuf::from("/data/parquet"), disk(91.0));
        fake.disks
            .insert(PathBuf::from("/data/quarantine"), disk(90.0));
        fake.disks.insert(PathBuf::from("/data/missing"), None);
        let outcome = fake.evaluate(START);
        assert_eq!(outcome.findings.len(), 1);
        assert_eq!(outcome.findings[0].subject, "/data/parquet");
        assert_eq!(
            outcome.findings[0].summary,
            "/data/parquet is 91% used, threshold 90%, 5 GiB free"
        );
        fake.disks
            .retain(|path, _| path == &PathBuf::from("/data/missing"));
        assert!(fake.evaluate(START).missing.is_some());
    }

    fn reader(lag: f64, read: f64) -> Vec<Sample> {
        vec![
            sample("isp_writer_consumer_lag_records", &[], lag),
            sample("isp_writer_rows_received_total", &[], read),
        ]
    }

    #[test]
    fn consumer_lag_tolerates_commit_markers_and_measures_minutes_at_the_reading_rate() {
        let rule = "  - {id: writer_lag, check: consumer_lag, where: {service: isp-segment-writer}, condition: {above_minutes: 5, window_seconds: 300}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        // Caught up: 6 partitions, lag 6, reading 600 records a minute.
        for minute in 0..3 {
            fake.answer(
                "isp-segment-writer@0",
                START + minute * MINUTE,
                reader(6.0, 600.0 * minute as f64),
            );
            assert!(fake.subjects(START + minute * MINUTE).is_empty());
        }
        // 3006 waiting at 600 a minute is 5 minutes: not above 5.
        fake.answer(
            "isp-segment-writer@0",
            START + 3 * MINUTE,
            reader(3006.0, 1800.0),
        );
        assert!(fake.subjects(START + 3 * MINUTE).is_empty());
        // It stops reading while records wait: 1800 records in 240 s is 7.5 a second, so 3000 is 6.7 min.
        fake.answer(
            "isp-segment-writer@0",
            START + 4 * MINUTE,
            reader(3006.0, 1800.0),
        );
        let outcome = fake.evaluate(START + 4 * MINUTE);
        assert_eq!(outcome.findings.len(), 1);
        assert!(
            outcome.findings[0]
                .summary
                .ends_with("3000 records behind, 6.7 min at its recent rate"),
            "{}",
            outcome.findings[0].summary
        );
        for minute in 5..10 {
            fake.answer(
                "isp-segment-writer@0",
                START + minute * MINUTE,
                reader(9006.0, 1800.0),
            );
            fake.evaluate(START + minute * MINUTE);
        }
        fake.answer(
            "isp-segment-writer@0",
            START + 10 * MINUTE,
            reader(9006.0, 1800.0),
        );
        let outcome = fake.evaluate(START + 10 * MINUTE);
        assert_eq!(outcome.findings.len(), 1, "{outcome:?}");
        assert!(
            outcome.findings[0]
                .summary
                .contains("9000 records behind, and read nothing")
        );
        // By records: above 100 beyond the markers.
        let rule = "  - {id: writer_lag, check: consumer_lag, condition: {above: 100}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        fake.answer("isp-segment-writer@0", START, reader(106.0, 0.0));
        fake.answer(
            WORKER,
            START,
            vec![sample("isp_worker_consumer_lag_records", &[], 113.0)],
        );
        assert_eq!(fake.subjects(START), [WORKER]);
    }

    #[test]
    fn offsets_unstable_fires_only_past_its_minutes_and_needs_the_worker() {
        let rule = "  - {id: offsets_unstable, check: offsets_unstable, where: {service: isp-ingest-worker}, condition: {above_minutes: 10}, severity: critical, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        let failing = |seconds| {
            vec![sample(
                "isp_worker_committed_offsets_failing_seconds",
                &[],
                seconds,
            )]
        };
        fake.answer(WORKER, START, failing(0.0));
        assert!(fake.subjects(START).is_empty());
        fake.answer(WORKER, START + MINUTE, failing(600.0));
        assert!(
            fake.subjects(START + MINUTE).is_empty(),
            "10 min is not above 10"
        );
        fake.answer(WORKER, START + 2 * MINUTE, failing(660.0));
        let outcome = fake.evaluate(START + 2 * MINUTE);
        assert_eq!(outcome.findings.len(), 1);
        assert!(
            outcome.findings[0]
                .summary
                .contains("for 11 min, threshold 10 min"),
            "{}",
            outcome.findings[0].summary
        );
        // It reads them again.
        fake.answer(WORKER, START + 3 * MINUTE, failing(0.0));
        assert!(fake.subjects(START + 3 * MINUTE).is_empty());
        fake.fail(WORKER);
        let outcome = fake.evaluate(START + 4 * MINUTE);
        assert_eq!(
            outcome.missing.as_deref(),
            Some("isp-ingest-worker did not answer")
        );
    }

    #[test]
    fn segments_changed_fires_while_isp_search_reports_any_and_needs_isp_search() {
        let rule = "  - {id: segments_changed, check: segments_changed, severity: critical, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        assert_eq!(
            fake.evaluate(START).missing.as_deref(),
            Some("no configured isp-search matches where.service")
        );
        fake.targets
            .insert(SEARCH.to_owned(), TargetState::default());
        let changed = |count| vec![sample("isp_search_segments_changed", &[], count)];
        fake.answer(SEARCH, START, changed(0.0));
        assert!(fake.subjects(START).is_empty());
        fake.answer(SEARCH, START + MINUTE, changed(2.0));
        let outcome = fake.evaluate(START + MINUTE);
        assert_eq!(outcome.findings.len(), 1);
        assert_eq!(outcome.findings[0].subject, SEARCH);
        assert!(
            outcome.findings[0]
                .summary
                .contains("found 2 segment(s) whose contents differ"),
            "{}",
            outcome.findings[0].summary
        );
        // After a restart the gauge is 0 again until the scrub finds the segment.
        fake.answer(SEARCH, START + 2 * MINUTE, changed(0.0));
        assert!(fake.subjects(START + 2 * MINUTE).is_empty());
        fake.fail(SEARCH);
        assert_eq!(
            fake.evaluate(START + 3 * MINUTE).missing.as_deref(),
            Some("isp-search did not answer")
        );
        // Only isp-search is read: where.service may not pick another service.
        let other = "  - {id: segments_changed, check: segments_changed, where: {service: isp-forward}, \
                     severity: critical, notify: [noc]}\n";
        assert!(Fake::new(other).evaluate(START).missing.is_some());
    }

    fn worker_totals(parsed: f64, quarantined: f64) -> Vec<Sample> {
        vec![
            sample("isp_worker_events_total", &[], parsed),
            sample("isp_worker_quarantined_total", &[], quarantined),
        ]
    }

    #[test]
    fn quarantine_spike_needs_min_records_and_ignores_a_restart() {
        let rule = "  - {id: quarantine_spike, check: quarantine_spike, condition: {above: 20, window_seconds: 300, min_records: 1000}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        fake.answer(WORKER, START, worker_totals(1_000_000.0, 50_000.0));
        assert!(
            fake.subjects(START).is_empty(),
            "history before the monitor started"
        );
        // 50% of 400 records: too few to count.
        fake.answer(WORKER, START + MINUTE, worker_totals(1_000_200.0, 50_200.0));
        assert!(fake.subjects(START + MINUTE).is_empty());
        // A restart: counters drop. Never read as a burst.
        fake.answer(WORKER, START + 2 * MINUTE, worker_totals(100.0, 900.0));
        assert!(fake.subjects(START + 2 * MINUTE).is_empty());
        // 600 more quarantined, 100 more parsed: 800 of 1100 in the window, 72.7%.
        fake.answer(WORKER, START + 3 * MINUTE, worker_totals(200.0, 1500.0));
        let outcome = fake.evaluate(START + 3 * MINUTE);
        assert_eq!(outcome.findings.len(), 1);
        assert!(
            outcome.findings[0]
                .summary
                .starts_with("72.7% of 1100 records"),
            "{}",
            outcome.findings[0].summary
        );
        // Five quiet minutes later the window has moved on.
        fake.answer(WORKER, START + 9 * MINUTE, worker_totals(10_000.0, 1500.0));
        assert!(fake.subjects(START + 9 * MINUTE).is_empty());
    }

    fn vendor_totals(rows: &[(&str, f64, f64)]) -> Vec<Sample> {
        rows.iter()
            .flat_map(|(vendor, parsed, quarantined)| {
                [
                    sample(
                        "isp_worker_vendor_records_total",
                        &[("vendor", vendor), ("outcome", "event")],
                        *parsed,
                    ),
                    sample(
                        "isp_worker_vendor_records_total",
                        &[("vendor", vendor), ("outcome", "quarantined")],
                        *quarantined,
                    ),
                ]
            })
            .collect()
    }

    #[test]
    fn vendor_unparsed_finds_one_vendor_while_the_overall_share_is_low() {
        let rule = "  - {id: vendor_unparsed, check: vendor_unparsed, condition: {above: 20, window_seconds: 300, min_records: 100}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        fake.answer(
            WORKER,
            START,
            vendor_totals(&[("MIKROTIK", 1_000_000.0, 100.0), ("BNG", 5_000.0, 10.0)]),
        );
        assert!(
            fake.subjects(START).is_empty(),
            "history before the monitor started"
        );
        // MikroTik: 10,000 more, 10 quarantined. BNG: 60 parsed, 140 quarantined: 70% of 200.
        fake.answer(
            WORKER,
            START + MINUTE,
            vendor_totals(&[("MIKROTIK", 1_009_990.0, 110.0), ("BNG", 5_060.0, 150.0)]),
        );
        let outcome = fake.evaluate(START + MINUTE);
        assert_eq!(outcome.findings.len(), 1, "{:?}", outcome.findings);
        assert_eq!(outcome.findings[0].subject, "BNG");
        assert!(
            outcome.findings[0]
                .summary
                .starts_with("BNG: 70.0% of 200 records in 5 min"),
            "{}",
            outcome.findings[0].summary
        );
        // Five quiet minutes later the window has moved on.
        fake.answer(
            WORKER,
            START + 7 * MINUTE,
            vendor_totals(&[("MIKROTIK", 1_019_990.0, 110.0), ("BNG", 5_560.0, 150.0)]),
        );
        assert!(fake.subjects(START + 7 * MINUTE).is_empty());
    }

    #[test]
    fn vendor_unparsed_needs_min_records_ignores_restarts_and_unknown_devices() {
        let rule = "  - {id: vendor_unparsed, check: vendor_unparsed, condition: {above: 20, window_seconds: 300, min_records: 100}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        fake.answer(
            WORKER,
            START,
            vendor_totals(&[("BNG", 0.0, 0.0), ("UNSPECIFIED", 0.0, 0.0)]),
        );
        // 50 of 60 quarantined: too few records to count. Unknown devices are never a vendor.
        fake.answer(
            WORKER,
            START + MINUTE,
            vendor_totals(&[("BNG", 10.0, 50.0), ("UNSPECIFIED", 0.0, 10_000.0)]),
        );
        assert!(fake.subjects(START + MINUTE).is_empty());
        // A restart: the counters drop. Never read as a burst.
        fake.answer(
            WORKER,
            START + 2 * MINUTE,
            vendor_totals(&[("BNG", 0.0, 5.0), ("UNSPECIFIED", 0.0, 0.0)]),
        );
        assert!(fake.subjects(START + 2 * MINUTE).is_empty());
        // 30 more quarantined: 10 parsed and 80 quarantined, still under 100 records. A vendor whose series first
        // appear after the monitor started counts from them.
        fake.answer(
            WORKER,
            START + 3 * MINUTE,
            vendor_totals(&[
                ("BNG", 0.0, 35.0),
                ("UNSPECIFIED", 0.0, 0.0),
                ("OTHER", 0.0, 0.0),
            ]),
        );
        let outcome = fake.evaluate(START + 3 * MINUTE);
        assert!(outcome.findings.is_empty(), "{:?}", outcome.findings);
        // 30 more: 110 of 120 quarantined, 91.7%. The unknown devices' 50,000 are not a vendor's.
        fake.answer(
            WORKER,
            START + 4 * MINUTE,
            vendor_totals(&[
                ("BNG", 0.0, 65.0),
                ("UNSPECIFIED", 0.0, 50_000.0),
                ("OTHER", 0.0, 0.0),
            ]),
        );
        let outcome = fake.evaluate(START + 4 * MINUTE);
        assert_eq!(outcome.findings.len(), 1, "{:?}", outcome.findings);
        assert!(
            outcome.findings[0]
                .summary
                .starts_with("BNG: 91.7% of 120 records"),
            "{}",
            outcome.findings[0].summary
        );
    }

    #[test]
    fn nat_pool_mismatch_counts_quarantined_and_flagged_records_per_device() {
        let rule = "  - {id: nat_pool_mismatch, check: nat_pool_mismatch, condition: {above: 0, window_seconds: 300}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        let other = sample(
            "admission_quarantined_total",
            &[("device", "dev-2"), ("reason", "late_event")],
            9.0,
        );
        fake.answer(WORKER, START, vec![other.clone()]);
        assert!(fake.subjects(START).is_empty());
        // New series after the first answer count from 0.
        let mismatch = |kind: &str, value| {
            sample(
                kind,
                &[("device", "dev-1"), ("reason", NAT_POOL_MISMATCH)],
                value,
            )
        };
        fake.answer(
            WORKER,
            START + MINUTE,
            vec![
                other.clone(),
                mismatch("admission_quarantined_total", 2.0),
                mismatch("admission_would_quarantine_total", 3.0),
            ],
        );
        let outcome = fake.evaluate(START + MINUTE);
        assert_eq!(outcome.findings.len(), 1);
        assert_eq!(outcome.findings[0].subject, "dev-1");
        assert!(
            outcome.findings[0].summary.contains("5 records in 5 min"),
            "{}",
            outcome.findings[0].summary
        );
        assert!(
            outcome.findings[0]
                .summary
                .contains("(2 quarantined, 3 flagged in monitor mode)")
        );
        // The worker restarts: the series vanish until the next mismatch. The window still ends on time.
        fake.answer(WORKER, START + 2 * MINUTE, Vec::new());
        assert_eq!(fake.subjects(START + 2 * MINUTE), ["dev-1"]);
        fake.answer(WORKER, START + 8 * MINUTE, Vec::new());
        assert!(fake.subjects(START + 8 * MINUTE).is_empty());
    }

    fn source(address: &str, device: &str, value: f64) -> Sample {
        sample(
            "isp_forward_source_lines_total",
            &[("source_address", address), ("device_id", device)],
            value,
        )
    }

    #[test]
    fn unknown_sender_reports_each_address_and_unmatched_lines() {
        let rule = "  - {id: unknown_sender_seen, check: unknown_sender, condition: {above: 0, window_seconds: 300}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        let untracked = |v| sample("isp_forward_untracked_source_lines_total", &[], v);
        fake.answer(
            FORWARD,
            START,
            vec![source("192.0.2.1", "dev-1", 100.0), untracked(0.0)],
        );
        assert!(fake.subjects(START).is_empty());
        fake.answer(
            FORWARD,
            START + MINUTE,
            vec![
                source("192.0.2.1", "dev-1", 200.0),
                source("192.0.2.250", UNKNOWN, 20.0),
                untracked(7.0),
            ],
        );
        let unknown = |v| {
            let labels = [
                ("device_id", UNKNOWN),
                ("router", UNKNOWN),
                ("source_ip", UNKNOWN),
                ("stage", "received"),
            ];
            vec![sample("isp_device_lines_total", &labels, v)]
        };
        fake.answer(WORKER, START, unknown(0.0));
        fake.answer(WORKER, START + MINUTE, unknown(20.0));
        assert_eq!(
            fake.subjects(START + MINUTE),
            [
                "lines matching no device",
                "sender 192.0.2.250",
                "senders beyond the tracking limit"
            ]
        );
        // The forward restarts: its counters drop, which is not a flood.
        fake.answer(
            FORWARD,
            START + 2 * MINUTE,
            vec![source("192.0.2.250", UNKNOWN, 1.0), untracked(0.0)],
        );
        fake.answer(WORKER, START + 2 * MINUTE, unknown(20.0));
        let outcome = fake.evaluate(START + 2 * MINUTE);
        let sender = outcome
            .findings
            .iter()
            .find(|f| f.subject == "sender 192.0.2.250")
            .expect("sender");
        assert_eq!(sender.value, 20.0);
        // Nothing new for five minutes: resolved.
        fake.answer(
            FORWARD,
            START + 8 * MINUTE,
            vec![source("192.0.2.250", UNKNOWN, 1.0), untracked(0.0)],
        );
        fake.answer(WORKER, START + 8 * MINUTE, unknown(20.0));
        assert!(fake.subjects(START + 8 * MINUTE).is_empty());
    }

    #[test]
    fn a_reload_keeps_the_windows_of_unchanged_rules_only() {
        let rule = "  - {id: unknown_sender_seen, check: unknown_sender, condition: {above: 0, window_seconds: 300}, severity: warning, notify: [noc]}\n";
        let mut fake = Fake::new(rule);
        let untracked = |v| sample("isp_forward_untracked_source_lines_total", &[], v);
        fake.answer(FORWARD, START, vec![untracked(0.0)]);
        fake.evaluate(START);
        fake.answer(FORWARD, START + MINUTE, vec![untracked(7.0)]);
        assert_eq!(
            fake.subjects(START + MINUTE),
            ["senders beyond the tracking limit"]
        );
        let groups: BTreeSet<String> = ["noc".to_owned()].into();
        let same = RulesFile::parse(&format!("version: 1\nrules:\n{rule}"), &groups).expect("same");
        assert_eq!(fake.evaluator.replace(same), 1);
        // The window still holds the 7 lines seen before the reload.
        fake.answer(FORWARD, START + 2 * MINUTE, vec![untracked(7.0)]);
        assert_eq!(
            fake.subjects(START + 2 * MINUTE),
            ["senders beyond the tracking limit"]
        );
        let changed = RulesFile::parse(
            &format!(
                "version: 1\nrules:\n{}",
                rule.replace("above: 0", "above: 3")
            ),
            &groups,
        )
        .expect("changed");
        assert_eq!(fake.evaluator.replace(changed), 0);
        fake.answer(FORWARD, START + 3 * MINUTE, vec![untracked(7.0)]);
        assert!(
            fake.subjects(START + 3 * MINUTE).is_empty(),
            "a changed rule counts afresh"
        );
    }

    #[test]
    fn windows_stay_bounded_whatever_the_poll_rate() {
        let mut window = Window::new(0, 300_000);
        for second in 0..10_000 {
            window.add(second * 1000, Some(1.0));
            window.prune(second * 1000);
        }
        assert!(
            window.buckets.len() <= BUCKETS as usize + 1,
            "{}",
            window.buckets.len()
        );
        assert!((window.sum() - 300.0).abs() <= 5.0, "{}", window.sum());
    }

    #[test]
    fn outcomes_render_as_monitor_metrics() {
        let outcomes = [Outcome {
            rule: "pipeline_down".to_owned(),
            alert: "PipelineDown".to_owned(),
            missing: None,
            findings: vec![Finding {
                subject: "isp-forward".to_owned(),
                level: Level::Critical,
                notify: vec!["noc".to_owned()],
                summary: String::new(),
                value: 1.0,
            }],
        }];
        let text = render(&outcomes);
        assert!(
            text.contains(
                "isp_monitor_rule_matches{rule=\"pipeline_down\",alert=\"PipelineDown\"} 1"
            )
        );
        assert!(text.contains("isp_monitor_rule_data_missing{rule=\"pipeline_down\"} 0"));
        assert_eq!(
            crate::parse::parse(&text, &crate::parse::Limits::default()).malformed,
            0
        );
    }
}
