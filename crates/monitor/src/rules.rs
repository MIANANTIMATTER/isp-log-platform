//! The alert rules file (`configs/alert-rules.yaml`, ADR 0022 decision 7). A rule names one built-in check,
//! a filter, a condition, a severity and receiver groups. There is no expression language. A file that
//! breaks its JSON Schema, names an unknown check or misuses a condition is refused with a clear error.

use std::collections::BTreeSet;
use std::path::Path;

use serde::{Deserialize, Deserializer};

use crate::MonitorError;

const SCHEMA: &str = include_str!("../../../configs/schema/alert-rules.schema.json");
const MAX_RULES_BYTES: u64 = 1024 * 1024;
const MAX_ERRORS: usize = 5;
const DEFAULT_WINDOW_SECONDS: u64 = 300;
const DEFAULT_MIN_RECORDS: u64 = 100;

/// The built-in checks. Adding one needs code and a unit test on fake data (spec section 7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Check {
    /// An enabled, unmuted device sent nothing for longer than its own threshold.
    DeviceSilent,
    /// A device sends, but none of its lines parsed, for its own threshold.
    DeviceAllQuarantined,
    /// A service's `/ready` is not 200, or it does not answer.
    ServiceNotReady,
    /// A filesystem is fuller than `above` percent.
    DiskUsedPercent,
    /// A reader of a Kafka topic is too far behind.
    ConsumerLag,
    /// Too large a share of records is quarantined.
    QuarantineSpike,
    /// Records were quarantined, or flagged in monitor mode, because their NAT IP is outside the pools.
    NatPoolMismatch,
    /// Lines arrived that match no device in the inventory.
    UnknownSender,
    /// The ingest worker has failed to read its committed offsets for too long (a stuck transactional offset
    /// commit, ADR 0021, 2 Dec 2026).
    OffsetsUnstable,
    /// Too large a share of one vendor's records is quarantined (ADR 0033 decision 6): for example a BNG
    /// firmware change, while the other vendors keep the overall share low.
    VendorUnparsed,
    /// `isp-search`'s scrub found segments whose whole file no longer matches the catalog's SHA-256; search stops
    /// reading them until an operator acts (ADR 0030, owner decision 5; part 2.3b3).
    SegmentsChanged,
}

/// Every built-in check.
pub const CHECKS: [Check; 11] = [
    Check::DeviceSilent,
    Check::DeviceAllQuarantined,
    Check::ServiceNotReady,
    Check::DiskUsedPercent,
    Check::ConsumerLag,
    Check::QuarantineSpike,
    Check::NatPoolMismatch,
    Check::UnknownSender,
    Check::OffsetsUnstable,
    Check::VendorUnparsed,
    Check::SegmentsChanged,
];

impl Check {
    /// The name used in the rules file.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::DeviceSilent => "device_silent",
            Self::DeviceAllQuarantined => "device_all_quarantined",
            Self::ServiceNotReady => "service_not_ready",
            Self::DiskUsedPercent => "disk_used_percent",
            Self::ConsumerLag => "consumer_lag",
            Self::QuarantineSpike => "quarantine_spike",
            Self::NatPoolMismatch => "nat_pool_mismatch",
            Self::UnknownSender => "unknown_sender",
            Self::OffsetsUnstable => "offsets_unstable",
            Self::VendorUnparsed => "vendor_unparsed",
            Self::SegmentsChanged => "segments_changed",
        }
    }

    /// True for the checks that read each device's settings from the inventory.
    #[must_use]
    pub fn per_device(self) -> bool {
        matches!(self, Self::DeviceSilent | Self::DeviceAllQuarantined)
    }

    /// The `where` fields this check uses: mount, service, device.
    fn filters(self) -> (bool, bool, bool) {
        match self {
            Self::DiskUsedPercent => (true, false, false),
            Self::ServiceNotReady
            | Self::ConsumerLag
            | Self::OffsetsUnstable
            | Self::SegmentsChanged => (false, true, false),
            Self::DeviceSilent | Self::DeviceAllQuarantined | Self::NatPoolMismatch => {
                (false, false, true)
            }
            Self::QuarantineSpike | Self::UnknownSender | Self::VendorUnparsed => {
                (false, false, false)
            }
        }
    }
}

/// Severity of the alert.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    /// Wake someone up.
    Critical,
    /// Look at it today.
    Warning,
    /// Each device's own `monitoring.severity` decides. Only for device checks.
    PerDevice,
}

fn one_or_many<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OneOrMany {
        One(String),
        Many(Vec<String>),
    }
    Ok(match OneOrMany::deserialize(deserializer)? {
        OneOrMany::One(value) => vec![value],
        OneOrMany::Many(values) => values,
    })
}

/// Which subjects a rule looks at. An empty list means all of them. Each field takes one value or a list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Where {
    /// Configured disk paths, where `*` matches any run of characters.
    #[serde(default, deserialize_with = "one_or_many")]
    pub mount: Vec<String>,
    /// Services. `isp-segment-writer` matches every shard, `isp-segment-writer@1` only that one.
    #[serde(default, deserialize_with = "one_or_many")]
    pub service: Vec<String>,
    /// Device ids, where `*` matches any run of characters.
    #[serde(default, deserialize_with = "one_or_many")]
    pub device: Vec<String>,
}

/// When the check's condition holds.
#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Condition {
    /// Threshold: percent for disks and quarantine share, records for lag, lines for event checks.
    pub above: Option<f64>,
    /// Lag threshold in minutes of reading at the rate seen over the window.
    pub above_minutes: Option<f64>,
    /// Seconds the condition must hold before the alert fires. The lifecycle uses it (Step 1.10b2b).
    #[serde(default)]
    pub for_seconds: u64,
    /// Window for event counts and rates, in seconds.
    pub window_seconds: Option<u64>,
    /// Fewest records in the window before a quarantine share counts.
    pub min_records: Option<u64>,
}

/// One rule.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Rule {
    /// Unique, `snake_case`.
    pub id: String,
    /// The alert's name in messages and in `inhibits`. Defaults to the id in `CamelCase`, so
    /// `pipeline_down` raises `PipelineDown`.
    #[serde(default)]
    pub alert: String,
    /// What the rule watches, for people.
    #[serde(default)]
    pub description: String,
    /// The built-in check.
    pub check: Check,
    /// Which subjects.
    #[serde(default, rename = "where")]
    pub filter: Where,
    /// When the condition holds.
    #[serde(default)]
    pub condition: Condition,
    /// Severity.
    pub severity: Severity,
    /// Receiver groups from `monitoring.notify_groups` in `platform.yaml`.
    pub notify: Vec<String>,
    /// Alert names that this alert suppresses while it fires.
    #[serde(default)]
    pub inhibits: Vec<String>,
}

/// Defaults for every rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Defaults {
    /// Repeat a still-firing alert this often.
    pub repeat_hours: u32,
    /// The condition must stay false this long before the alert resolves.
    pub resolve_after_seconds: u64,
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            repeat_hours: 4,
            resolve_after_seconds: 60,
        }
    }
}

/// The whole file.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RulesFile {
    /// Format version, 1.
    pub version: u32,
    /// Defaults.
    #[serde(default)]
    pub defaults: Defaults,
    /// The rules.
    pub rules: Vec<Rule>,
}

fn invalid(message: impl Into<String>) -> MonitorError {
    MonitorError::Config(format!("alert rules: {}", message.into()))
}

/// Names an unknown check plainly, before the schema's more general message.
fn check_names(document: &serde_json::Value) -> Result<(), MonitorError> {
    let rules = document.get("rules").and_then(serde_json::Value::as_array);
    for rule in rules.map(Vec::as_slice).unwrap_or_default() {
        let Some(check) = rule.get("check").and_then(serde_json::Value::as_str) else {
            continue;
        };
        if !CHECKS.iter().any(|known| known.name() == check) {
            let id = rule
                .get("id")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("(no id)");
            let names: Vec<&str> = CHECKS.iter().map(|c| c.name()).collect();
            return Err(invalid(format!(
                "rule {id} names the unknown check {check:?}; the built-in checks are {}",
                names.join(", ")
            )));
        }
    }
    Ok(())
}

fn check_schema(document: &serde_json::Value) -> Result<(), MonitorError> {
    let schema: serde_json::Value =
        serde_json::from_str(SCHEMA).map_err(|e| invalid(format!("the schema is invalid: {e}")))?;
    let validator = jsonschema::draft7::new(&schema)
        .map_err(|e| invalid(format!("the schema is invalid: {e}")))?;
    let errors: Vec<String> = validator
        .iter_errors(document)
        .take(MAX_ERRORS)
        .map(|e| format!("{}: {e}", e.instance_path()))
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid(errors.join("; ")))
    }
}

/// `pipeline_down` becomes `PipelineDown`.
fn camel_case(id: &str) -> String {
    id.split('_')
        .map(|part| {
            let mut chars = part.chars();
            chars.next().map_or_else(String::new, |first| {
                first.to_ascii_uppercase().to_string() + chars.as_str()
            })
        })
        .collect()
}

impl Rule {
    /// The window for event counts and rates, in milliseconds.
    #[must_use]
    pub fn window_ms(&self) -> i64 {
        let seconds = self
            .condition
            .window_seconds
            .unwrap_or(DEFAULT_WINDOW_SECONDS);
        i64::try_from(seconds.saturating_mul(1000)).unwrap_or(i64::MAX)
    }

    /// Fewest records in the window before a quarantine share counts.
    #[must_use]
    pub fn min_records(&self) -> u64 {
        self.condition.min_records.unwrap_or(DEFAULT_MIN_RECORDS)
    }

    fn validate(&self) -> Result<(), MonitorError> {
        let (c, check) = (&self.condition, self.check);
        let refuse = |message: String| Err(invalid(format!("rule {}: {message}", self.id)));
        let percent = |value: Option<f64>| value.is_some_and(|v| (0.0..=100.0).contains(&v));
        if self.severity == Severity::PerDevice && !check.per_device() {
            return refuse(format!(
                "severity per_device is only for device checks, not {}",
                check.name()
            ));
        }
        let (mount, service, device) = check.filters();
        for (used, field, values) in [
            (mount, "mount", &self.filter.mount),
            (service, "service", &self.filter.service),
            (device, "device", &self.filter.device),
        ] {
            if !used && !values.is_empty() {
                return refuse(format!("where.{field} is not used by {}", check.name()));
            }
        }
        match check {
            Check::DiskUsedPercent | Check::QuarantineSpike | Check::VendorUnparsed
                if !percent(c.above) =>
            {
                refuse(format!(
                    "{} needs condition.above, a percent from 0 to 100",
                    check.name()
                ))
            }
            Check::ConsumerLag if c.above.is_none() && c.above_minutes.is_none() => {
                refuse("consumer_lag needs condition.above or condition.above_minutes".to_owned())
            }
            Check::OffsetsUnstable if c.above_minutes.is_none() => {
                refuse("offsets_unstable needs condition.above_minutes".to_owned())
            }
            Check::ServiceNotReady if self.filter.service.is_empty() => {
                refuse("service_not_ready needs where.service".to_owned())
            }
            Check::DeviceSilent | Check::DeviceAllQuarantined if c.above.is_some() => {
                refuse(format!(
                    "{} uses each device's own silence_alert_minutes from the inventory, not condition.above",
                    check.name()
                ))
            }
            _ if c.above_minutes.is_some()
                && !matches!(check, Check::ConsumerLag | Check::OffsetsUnstable) =>
            {
                refuse(format!(
                    "condition.above_minutes is only for consumer_lag and offsets_unstable, not {}",
                    check.name()
                ))
            }
            _ if c.min_records.is_some()
                && !matches!(check, Check::QuarantineSpike | Check::VendorUnparsed) =>
            {
                refuse(format!(
                    "condition.min_records is only for quarantine_spike and vendor_unparsed, not {}",
                    check.name()
                ))
            }
            _ => Ok(()),
        }
    }
}

impl RulesFile {
    /// Parses and checks a rules file. `groups` are the receiver groups in `platform.yaml`.
    ///
    /// # Errors
    /// Fails on a schema violation, an unknown check, a duplicate id, an `inhibits` entry that names no
    /// alert, a receiver group that does not exist, or a condition the check cannot use.
    pub fn parse(text: &str, groups: &BTreeSet<String>) -> Result<Self, MonitorError> {
        let document: serde_json::Value =
            serde_yaml_ng::from_str(text).map_err(|e| invalid(format!("not valid YAML: {e}")))?;
        check_names(&document)?;
        check_schema(&document)?;
        let mut file: Self =
            serde_json::from_value(document).map_err(|e| invalid(format!("invalid rule: {e}")))?;
        for rule in &mut file.rules {
            if rule.alert.is_empty() {
                rule.alert = camel_case(&rule.id);
            }
        }
        let alerts: BTreeSet<&str> = file.rules.iter().map(|r| r.alert.as_str()).collect();
        let mut ids = BTreeSet::new();
        for rule in &file.rules {
            if !ids.insert(rule.id.as_str()) {
                return Err(invalid(format!("rule id {} appears twice", rule.id)));
            }
            if let Some(name) = rule.inhibits.iter().find(|n| !alerts.contains(n.as_str())) {
                return Err(invalid(format!(
                    "rule {} inhibits {name}, which no rule raises",
                    rule.id
                )));
            }
            if let Some(group) = rule.notify.iter().find(|g| !groups.contains(g.as_str())) {
                return Err(invalid(format!(
                    "rule {} notifies {group}, which is not in monitoring.notify_groups",
                    rule.id
                )));
            }
            rule.validate()?;
        }
        Ok(file)
    }

    /// Loads a rules file.
    ///
    /// # Errors
    /// Fails if the file is unreadable or invalid.
    pub fn load(path: &Path, groups: &BTreeSet<String>) -> Result<Self, MonitorError> {
        let unreadable = |e: std::io::Error| {
            MonitorError::Config(format!("cannot read {}: {e}", path.display()))
        };
        if std::fs::metadata(path).map_err(unreadable)?.len() > MAX_RULES_BYTES {
            return Err(invalid(format!("{} is too large", path.display())));
        }
        Self::parse(&std::fs::read_to_string(path).map_err(unreadable)?, groups)
    }
}

/// `*` matches any run of characters, including none. Nothing else is special.
#[must_use]
pub fn wildcard(pattern: &str, text: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    let (Some(first), Some(last)) = (parts.first(), parts.last()) else {
        return pattern == text;
    };
    if parts.len() == 1 {
        return pattern == text;
    }
    if text.len() < first.len() + last.len() || !text.starts_with(first) || !text.ends_with(last) {
        return false;
    }
    let mut rest = &text[first.len()..text.len() - last.len()];
    for middle in &parts[1..parts.len() - 1] {
        match rest.find(middle) {
            Some(at) => rest = &rest[at + middle.len()..],
            None => return false,
        }
    }
    true
}

/// True if `patterns` is empty or one of them matches `text`.
#[must_use]
pub fn any_wildcard(patterns: &[String], text: &str) -> bool {
    patterns.is_empty() || patterns.iter().any(|p| wildcard(p, text))
}

/// True if a service target, e.g. `isp-segment-writer@1`, is one of `names`. An empty list matches all.
#[must_use]
pub fn service_matches(names: &[String], target: &str) -> bool {
    let base = target.split_once('@').map_or(target, |(base, _)| base);
    names.is_empty() || names.iter().any(|n| n == target || n == base)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn groups() -> BTreeSet<String> {
        ["noc".to_owned(), "management".to_owned()].into()
    }

    const SHIPPED: &str = include_str!("../../../configs/alert-rules.example.yaml");

    #[test]
    fn the_shipped_rules_file_is_valid_and_uses_every_check() {
        let file = RulesFile::parse(SHIPPED, &groups()).expect("shipped rules");
        let checks: BTreeSet<Check> = file.rules.iter().map(|r| r.check).collect();
        assert_eq!(checks.len(), CHECKS.len(), "{checks:?}");
        let alerts: BTreeSet<&str> = file.rules.iter().map(|r| r.alert.as_str()).collect();
        for name in [
            "DeviceSilent",
            "DeviceAllQuarantined",
            "PipelineDown",
            "NatPoolMismatch",
            "UnknownSenderSeen",
            "OffsetsUnstable",
            "ApiDown",
        ] {
            assert!(alerts.contains(name), "{name} in {alerts:?}");
        }
    }

    #[test]
    fn the_example_in_the_spec_is_accepted() {
        // Spec section 5.1, plus the two device rules its `inhibits` names.
        let text = "
version: 1
defaults: {repeat_hours: 4, resolve_after_seconds: 60}
rules:
  - id: disk_critical
    description: A data filesystem is above 90% used
    check: disk_used_percent         # one of the built-in checks (section 3)
    where: {mount: \"/data/*\"}
    condition: {above: 90, for_seconds: 300}
    severity: critical
    notify: [noc]
  - id: pipeline_down
    check: service_not_ready
    where: {service: [isp-forward, isp-ingest-worker, isp-segment-writer]}
    condition: {for_seconds: 60}
    severity: critical
    notify: [noc]
    inhibits: [DeviceSilent, DeviceAllQuarantined]
  - {id: device_silent, check: device_silent, severity: per_device, notify: [noc]}
  - {id: device_all_quarantined, check: device_all_quarantined, severity: critical, notify: [noc]}
";
        let file = RulesFile::parse(text, &groups()).expect("spec example");
        assert_eq!(file.rules[0].filter.mount, ["/data/*"]);
        assert_eq!(file.rules[1].alert, "PipelineDown");
        assert_eq!(file.rules[1].condition.for_seconds, 60);
    }

    fn with(replace: (&str, &str)) -> Result<RulesFile, MonitorError> {
        assert!(SHIPPED.contains(replace.0), "{}", replace.0);
        RulesFile::parse(&SHIPPED.replacen(replace.0, replace.1, 1), &groups())
    }

    #[test]
    fn bad_files_are_refused_with_a_clear_reason() {
        let cases = [
            (
                ("check: disk_used_percent", "check: free_form_query"),
                "rule disk_warning names the unknown check \"free_form_query\"; the built-in checks are \
                 device_silent, device_all_quarantined, service_not_ready, disk_used_percent, consumer_lag, \
                 quarantine_spike, nat_pool_mismatch, unknown_sender",
            ),
            (("id: disk_high", "id: disk_critical"), "appears twice"),
            (("notify: [noc]", "notify: [nobody]"), "nobody"),
            (
                ("inhibits: [DeviceSilent", "inhibits: [NoSuchAlert"),
                "NoSuchAlert",
            ),
            (
                (
                    "for_seconds: 60}\n    severity: critical",
                    "for_seconds: 60}\n    severity: per_device",
                ),
                "per_device",
            ),
            (("version: 1", "version: 2"), "version"),
            (("above: 90", "above: 190"), "percent"),
            (("above_minutes: 5", "above_minutes: 0"), "above_minutes"),
            (
                ("window_seconds: 300", "window_seconds: 1"),
                "window_seconds",
            ),
            (
                (
                    "check: device_silent",
                    "check: device_silent\n    where: {mount: /data}",
                ),
                "where.mount",
            ),
            (
                (
                    "check: device_silent",
                    "check: device_silent\n    condition: {above: 5}",
                ),
                "silence_alert_minutes",
            ),
            (
                ("min_records: 1000", "min_records: 1000, above_minutes: 3"),
                "above_minutes",
            ),
        ];
        for (replace, want) in cases {
            let error = with(replace).expect_err(want).to_string();
            assert!(error.contains(want), "{want}: {error}");
        }
        assert!(RulesFile::parse("rules: [", &groups()).is_err());
        assert!(RulesFile::parse("version: 1\nrules: []\nextra: 1\n", &groups()).is_err());
    }

    #[test]
    fn wildcards_and_service_names_match_as_documented() {
        assert!(wildcard("/data/*", "/data/parquet"));
        assert!(wildcard("/data/*", "/data/"));
        assert!(!wildcard("/data/*", "/var/lib/kafka"));
        assert!(wildcard("/", "/"));
        assert!(!wildcard("/", "/data"));
        assert!(wildcard("*kafka*", "/var/lib/kafka/data"));
        assert!(!wildcard("a*b*c", "acb"));
        assert!(any_wildcard(&[], "anything"));
        let names = vec!["isp-segment-writer".to_owned(), "isp-forward".to_owned()];
        assert!(service_matches(&names, "isp-segment-writer@3"));
        assert!(service_matches(&names, "isp-forward"));
        assert!(!service_matches(&names, "isp-ingest-worker"));
        let one = ["isp-segment-writer@1".to_owned()];
        assert!(service_matches(&one, "isp-segment-writer@1"));
        assert!(!service_matches(&one, "isp-segment-writer@2"));
    }
}
