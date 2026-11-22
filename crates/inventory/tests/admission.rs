//! Every quarantine reason and admission rule, from `tests/fixtures/admission/cases.yaml`.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use common::canonical::v1::{QuarantineReason, ValidationFlag};
use common::validation::{ValidationLimits, validate_event, validate_quarantine};
use inventory::{PlatformSettings, Snapshot, load_inventory};
use parser_core::admission::{AdmissionLimits, AdmissionMode, WOULD_QUARANTINE_EXTENSION};
use parser_core::{IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_admitted};
use parser_mikrotik::MikrotikParser;
use pbjson_types::Timestamp;
use serde::Deserialize;

#[derive(Deserialize)]
struct CaseFile {
    receive: String,
    good: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    source: String,
    receive: Option<String>,
    line: Option<String>,
    raw_hex: Option<String>,
    size: Option<usize>,
    #[serde(default)]
    replace: Vec<(String, String)>,
    reason: Option<String>,
    l5: Option<String>,
    flags: Option<Vec<String>>,
}

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/admission")
}

fn snapshot() -> Snapshot {
    let settings = PlatformSettings::offline(AdmissionLimits::default());
    Snapshot::new(load_inventory(&fixtures().join("devices.yaml"), &settings).expect("inventory"))
}

fn registry() -> ParserRegistry {
    let mut registry = ParserRegistry::new();
    registry
        .register(Box::new(MikrotikParser))
        .expect("register");
    registry
}

fn time(text: &str) -> Timestamp {
    let t: jiff::Timestamp = text.parse().expect("time");
    Timestamp {
        seconds: t.as_second(),
        nanos: t.subsec_nanosecond(),
    }
}

fn raw_bytes(case: &Case, good: &str) -> Vec<u8> {
    if let Some(hex) = &case.raw_hex {
        return (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
            .collect();
    }
    if let Some(size) = case.size {
        return vec![b'x'; size];
    }
    let mut text = case.line.clone().unwrap_or_else(|| good.to_owned());
    for (from, to) in &case.replace {
        assert!(text.contains(from.as_str()), "{}: {from}", case.id);
        text = text.replacen(
            from.as_str(),
            to,
            if case.replace.len() > 1 {
                1
            } else {
                usize::MAX
            },
        );
    }
    text.into_bytes()
}

fn reason_name(reason: QuarantineReason) -> &'static str {
    reason
        .as_str_name()
        .trim_start_matches("QUARANTINE_REASON_")
}

fn flag_names(flags: &[i32]) -> BTreeSet<String> {
    flags
        .iter()
        .map(|f| {
            ValidationFlag::try_from(*f)
                .expect("flag")
                .as_str_name()
                .trim_start_matches("VALIDATION_FLAG_")
                .to_owned()
        })
        .collect()
}

fn load_cases() -> CaseFile {
    let text = std::fs::read_to_string(fixtures().join("cases.yaml")).expect("cases");
    serde_yaml_ng::from_str(&text).expect("parse cases")
}

const INFERRED: [&str; 2] = ["YEAR_INFERRED", "TIMEZONE_FROM_DEVICE_CONFIG"];

fn run(case: &Case, file: &CaseFile, mode: AdmissionMode, snap: &Snapshot) -> ParseOutcome {
    let raw = raw_bytes(case, &file.good);
    let ingest = IngestContext {
        stream: "test",
        position: 0,
        receive_time_utc: time(case.receive.as_deref().unwrap_or(&file.receive)),
        source_address: &case.source,
        collector_id: "collector-test",
    };
    let limits = ParserLimits::default();
    let admission = AdmissionLimits {
        mode,
        late_window_seconds: 86_400,
    };
    let outcome = process_admitted(&raw, &ingest, snap, &registry(), &limits, &admission);
    let validation = ValidationLimits::default();
    match &outcome {
        ParseOutcome::Event(e) => {
            assert_eq!(validate_event(e, &validation), Ok(()), "{}", case.id);
            assert_eq!(e.raw_message.as_bytes(), raw, "{}", case.id);
        }
        ParseOutcome::Quarantine(q) => {
            assert_eq!(validate_quarantine(q, &validation), Ok(()), "{}", case.id);
            assert!(
                raw.starts_with(&q.raw_payload),
                "{}: evidence is kept",
                case.id
            );
            assert_eq!(q.raw_length, raw.len() as u64, "{}", case.id);
        }
    }
    outcome
}

#[test]
fn every_case_has_the_expected_outcome_in_both_modes() {
    let file = load_cases();
    let snap = snapshot();
    let mut failures = Vec::new();
    for case in &file.cases {
        for mode in [AdmissionMode::Enforce, AdmissionMode::Monitor] {
            let outcome = run(case, &file, mode, &snap);
            let label = format!("{} ({mode:?})", case.id);
            match (&outcome, &case.reason, &case.l5, &case.flags) {
                (ParseOutcome::Quarantine(q), Some(reason), None, None) => {
                    if reason_name(q.reason()) != reason {
                        failures.push(format!("{label}: got {}", reason_name(q.reason())));
                    }
                }
                (ParseOutcome::Quarantine(q), None, Some(reason), None)
                    if mode == AdmissionMode::Enforce =>
                {
                    if reason_name(q.reason()) != reason {
                        failures.push(format!("{label}: got {}", reason_name(q.reason())));
                    }
                }
                (ParseOutcome::Event(e), None, Some(reason), None)
                    if mode == AdmissionMode::Monitor =>
                {
                    let flags = flag_names(&e.validation_flags);
                    if !flags.contains("ADMISSION_WOULD_QUARANTINE")
                        || e.extensions.get(WOULD_QUARANTINE_EXTENSION) != Some(reason)
                    {
                        failures.push(format!("{label}: not flagged as {reason}"));
                    }
                }
                (ParseOutcome::Event(e), None, None, Some(expected)) => {
                    let got = flag_names(&e.validation_flags);
                    let want: BTreeSet<String> = expected
                        .iter()
                        .map(String::as_str)
                        .chain(INFERRED)
                        .map(str::to_owned)
                        .collect();
                    if got != want {
                        failures.push(format!("{label}: flags {got:?}"));
                    }
                }
                (ParseOutcome::Quarantine(q), ..) => {
                    failures.push(format!(
                        "{label}: unexpected quarantine {}: {}",
                        reason_name(q.reason()),
                        q.reason_detail
                    ));
                }
                (ParseOutcome::Event(_), ..) => failures.push(format!("{label}: unexpected event")),
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn every_quarantine_reason_has_a_case() {
    let file = load_cases();
    let covered: BTreeSet<&str> = file
        .cases
        .iter()
        .filter_map(|c| c.reason.as_deref().or(c.l5.as_deref()))
        .collect();
    let mut missing = Vec::new();
    for number in 1.. {
        let Ok(reason) = QuarantineReason::try_from(number) else {
            break;
        };
        if !covered.contains(reason_name(reason)) {
            missing.push(reason_name(reason));
        }
    }
    assert!(missing.is_empty(), "no admission case for {missing:?}");
}

#[test]
fn a_nat_ip_outside_the_pool_never_reaches_search_unflagged() {
    let file = load_cases();
    let snap = snapshot();
    let in_pool = |octet: u32| (192..=207).contains(&octet);
    for octet in 0..=255u32 {
        let case = Case {
            id: format!("octet {octet}"),
            source: "192.0.2.12".to_owned(),
            receive: None,
            line: None,
            raw_hex: None,
            size: None,
            replace: vec![("203.0.113.197".to_owned(), format!("203.0.113.{octet}"))],
            reason: None,
            l5: None,
            flags: None,
        };
        let enforced = run(&case, &file, AdmissionMode::Enforce, &snap);
        assert_eq!(
            matches!(enforced, ParseOutcome::Event(_)),
            in_pool(octet),
            "{octet}"
        );
        if !in_pool(octet) {
            let ParseOutcome::Quarantine(q) = enforced else {
                unreachable!("checked above");
            };
            assert_eq!(q.reason(), QuarantineReason::NatPoolMismatch);
            assert_eq!(q.device_id, "dev-adm-active");
        }
        let ParseOutcome::Event(monitored) = run(&case, &file, AdmissionMode::Monitor, &snap)
        else {
            unreachable!("monitor mode keeps a known device's record");
        };
        let flagged = monitored
            .validation_flags
            .contains(&(ValidationFlag::AdmissionWouldQuarantine as i32));
        assert_eq!(flagged, !in_pool(octet), "{octet}");
    }
}

#[test]
fn the_example_inventory_is_valid() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../configs");
    let settings = PlatformSettings::load(&root.join("platform.example.yaml")).expect("platform");
    assert_eq!(settings.admission.mode, AdmissionMode::Monitor);
    assert_eq!(settings.default_silence_alert_minutes, 5);
    let inventory = load_inventory(&root.join("devices.example.yaml"), &settings).expect("devices");
    assert_eq!(inventory.config_version, 1);
    assert!(inventory.devices.iter().filter(|d| d.enabled).count() >= 5);
    assert!(
        inventory
            .devices
            .iter()
            .all(|d| { (1..=1440).contains(&d.monitoring.silence_alert_minutes) })
    );
}
