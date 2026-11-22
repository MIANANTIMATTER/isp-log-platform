//! Controlled reload and AT-01: inventory changes take effect with no code change and no restart.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use common::canonical::v1::QuarantineReason as R;
use inventory::{
    ChangeAction, DeviceMetrics, InventoryError, InventoryHandle, PlatformSettings, ReloadOutcome,
    load_inventory,
};
use parser_core::admission::{AdmissionLimits, AdmissionMode};
use parser_core::{
    DeviceDirectory, IngestContext, ParseOutcome, ParserLimits, ParserRegistry, process_admitted,
};
use parser_mikrotik::MikrotikParser;
use pbjson_types::Timestamp;

const GOOD: &str = "Nov 19 00:20:00 EXAMPLE-RELAY EXAMPLE-ADM-R1: EXAMPLE-ADM-R1 forward: in:<pppoe-user1> out:ether4, connection-state:new,snat proto UDP, 198.18.0.5:1000->198.51.100.1:443, NAT (198.18.0.5:1000->203.0.113.197:1000)->198.51.100.1:443, len 60";
/// 2026-11-18T19:20:01Z
const RECEIVE: i64 = 1_795_029_601;

struct Sandbox {
    dir: PathBuf,
    file: PathBuf,
    text: String,
    version: u32,
}

impl Sandbox {
    fn new(name: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("reload-{name}"));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clean");
        }
        std::fs::create_dir_all(&dir).expect("dir");
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/admission/devices.yaml");
        let text = std::fs::read_to_string(source).expect("read");
        let file = dir.join("devices.yaml");
        std::fs::write(&file, &text).expect("write");
        Self {
            dir,
            file,
            text,
            version: 1,
        }
    }

    fn change(&mut self, from: &str, to: &str) {
        assert!(self.text.contains(from), "{from}");
        self.text = self.text.replacen(from, to, 1);
        self.save_new_version();
    }

    fn save_new_version(&mut self) {
        let old = format!("config_version: {}\n\ntenants", self.version);
        self.version += 1;
        let new = format!("config_version: {}\n\ntenants", self.version);
        assert!(self.text.contains(&old));
        self.text = self.text.replacen(&old, &new, 1);
        std::fs::write(&self.file, &self.text).expect("write");
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn settings() -> PlatformSettings {
    PlatformSettings::offline(AdmissionLimits::default())
}

fn registry() -> ParserRegistry {
    let mut registry = ParserRegistry::new();
    registry
        .register(Box::new(MikrotikParser))
        .expect("register");
    registry
}

fn process(line: &str, source: &str, directory: &dyn DeviceDirectory) -> ParseOutcome {
    let ingest = IngestContext {
        stream: "test",
        position: 0,
        receive_time_utc: Timestamp {
            seconds: RECEIVE,
            nanos: 0,
        },
        source_address: source,
        collector_id: "collector-test",
    };
    process_admitted(
        line.as_bytes(),
        &ingest,
        directory,
        &registry(),
        &ParserLimits::default(),
        &AdmissionLimits {
            mode: AdmissionMode::Enforce,
            late_window_seconds: 86_400,
        },
    )
}

fn reason(outcome: &ParseOutcome) -> Option<R> {
    match outcome {
        ParseOutcome::Event(_) => None,
        ParseOutcome::Quarantine(q) => Some(q.reason()),
    }
}

fn new_device() -> String {
    "  - device_id: dev-adm-new
    tenant_id: tenant-admission
    hostname: EXAMPLE-ADM-NEW
    display_name: Added without a code change
    vendor: mikrotik
    model: null
    firmware: null
    parser: { parser_id: mikrotik-firewall-nat, parser_version: \"0.2.0\" }
    identity: { source_addresses: [192.0.2.77], tls_identity: null, reported_name: EXAMPLE-ADM-NEW }
    admission:
      nat_pools: [203.0.113.0/28]
      subscriber_ranges: []
      clock_skew_tolerance_seconds: 300
      expected_eps_max: null
      shared_nat_pool_group: null
    transport: { protocol: udp, port: 514 }
    timestamp_policy:
      format: rfc3164
      timezone: Asia/Karachi
      on_missing_timezone: use_device_timezone
      year_source: receive_time
    expected_subscribers: 0
    enabled: true
    config_version: 1
"
    .to_owned()
}

#[test]
fn at01_add_disable_change_pool_and_threshold_without_a_restart() {
    let mut s = Sandbox::new("at01");
    let handle = InventoryHandle::open(&s.file, settings()).expect("open");
    let metrics = DeviceMetrics::new(handle.snapshot());
    let new_line = GOOD
        .replace("EXAMPLE-ADM-R1", "EXAMPLE-ADM-NEW")
        .replace("203.0.113.197", "203.0.113.5");
    assert_eq!(
        reason(&process(
            &new_line,
            "192.0.2.77",
            handle.snapshot().as_ref()
        )),
        Some(R::UnknownDevice)
    );

    // Add a device.
    s.text.push('\n');
    s.text.push_str(&new_device());
    s.save_new_version();
    let ReloadOutcome::Applied { from, to, changes } = handle.reload().expect("add") else {
        unreachable!("the file changed");
    };
    assert_eq!((from, to), (1, 2));
    assert_eq!(changes[0].device_id, "dev-adm-new");
    assert_eq!(changes[0].action, ChangeAction::Added);
    assert_eq!(
        reason(&process(
            &new_line,
            "192.0.2.77",
            handle.snapshot().as_ref()
        )),
        None
    );

    // Disable it.
    s.change(
        "expected_subscribers: 0\n    enabled: true\n    config_version: 1\n\n  - device_id: dev-adm-new",
        "expected_subscribers: 0\n    enabled: true\n    config_version: 1\n\n  - device_id: dev-adm-new",
    );
    let at = s.text.rfind("enabled: true").expect("flag");
    s.text
        .replace_range(at..at + "enabled: true".len(), "enabled: false");
    s.save_new_version();
    let _ = handle.reload().expect("disable");
    assert_eq!(
        reason(&process(
            &new_line,
            "192.0.2.77",
            handle.snapshot().as_ref()
        )),
        Some(R::DeviceDisabled)
    );
    let at = s.text.rfind("enabled: false").expect("flag");
    s.text
        .replace_range(at..at + "enabled: false".len(), "enabled: true");
    s.save_new_version();
    let ReloadOutcome::Applied { changes, .. } = handle.reload().expect("enable") else {
        unreachable!("the file changed");
    };
    assert_eq!(changes[0].action, ChangeAction::Enabled);

    // Move the NAT pool: the old address is now rejected and the new one accepted.
    s.change(
        "nat_pools: [203.0.113.0/28]",
        "nat_pools: [203.0.113.16/28]",
    );
    let ReloadOutcome::Applied { changes, .. } = handle.reload().expect("pool") else {
        unreachable!("the file changed");
    };
    assert_eq!(changes[0].action, ChangeAction::Changed);
    assert_eq!(changes[0].fields, ["admission.nat_pools"]);
    assert_eq!(
        reason(&process(
            &new_line,
            "192.0.2.77",
            handle.snapshot().as_ref()
        )),
        Some(R::NatPoolMismatch)
    );
    let moved = new_line.replace("203.0.113.5", "203.0.113.20");
    assert_eq!(
        reason(&process(&moved, "192.0.2.77", handle.snapshot().as_ref())),
        None
    );

    // Change a silence threshold.
    s.change("silence_alert_minutes: 5", "silence_alert_minutes: 2");
    let ReloadOutcome::Applied { changes, .. } = handle.reload().expect("threshold") else {
        unreachable!("the file changed");
    };
    assert_eq!(changes[0].fields, ["monitoring.silence_alert_minutes"]);
    metrics.apply_snapshot(handle.snapshot());
    assert!(
        metrics
            .render(jiff::Timestamp::now())
            .contains("isp_device_silence_threshold_seconds{device_id=\"dev-adm-active\"} 120")
    );
}

#[test]
fn a_bad_reload_keeps_the_running_inventory() {
    let s = Sandbox::new("bad");
    let handle = InventoryHandle::open(&s.file, settings()).expect("open");
    let valid = s.text.clone();
    let bump = |text: &str| {
        text.replacen(
            "config_version: 1\n\ntenants",
            "config_version: 2\n\ntenants",
            1,
        )
    };
    let cases: Vec<(&str, String)> = vec![
        ("broken YAML", "devices: [".to_owned()),
        ("empty file", String::new()),
        (
            "unknown field",
            bump(&valid).replacen(
                "display_name: Active router",
                "display_name: Active router\n    surprise: 1",
                1,
            ),
        ),
        (
            "bad NAT pool",
            bump(&valid).replacen("203.0.113.192/28", "203.0.113.193/28", 1),
        ),
        (
            "pool too broad",
            bump(&valid).replacen("203.0.113.192/28", "10.0.0.0/8", 1),
        ),
        (
            "overlapping pools",
            bump(&valid).replacen("203.0.113.208/28", "203.0.113.192/29", 1),
        ),
        (
            "silence 0",
            bump(&valid).replacen("silence_alert_minutes: 5", "silence_alert_minutes: 0", 1),
        ),
        (
            "silence 1441",
            bump(&valid).replacen("silence_alert_minutes: 5", "silence_alert_minutes: 1441", 1),
        ),
        (
            "unknown tenant",
            bump(&valid).replacen(
                "tenant_id: tenant-admission\n    hostname",
                "tenant_id: tenant-other\n    hostname",
                1,
            ),
        ),
        (
            "duplicate source and name",
            bump(&valid)
                .replacen(
                    "192.0.2.13], tls_identity: null, reported_name: EXAMPLE-ADM-OFF",
                    "192.0.2.12], tls_identity: null, reported_name: EXAMPLE-ADM-R1",
                    1,
                )
                .replacen("enabled: false", "enabled: true", 1),
        ),
        (
            "same version, new content",
            valid.replacen("198.18.0.0/15", "198.18.0.0/16", 1),
        ),
        (
            "older version",
            valid.replacen(
                "config_version: 1\n\ntenants",
                "config_version: 0\n\ntenants",
                1,
            ),
        ),
    ];
    for (name, text) in cases {
        std::fs::write(&s.file, &text).expect("write");
        assert!(handle.reload().is_err(), "{name} must be refused");
        let current = handle.snapshot();
        assert_eq!(current.inventory().config_version, 1, "{name}");
        assert_eq!(
            reason(&process(GOOD, "192.0.2.12", current.as_ref())),
            None,
            "{name}"
        );
    }
    std::fs::write(&s.file, &valid).expect("restore");
    assert_eq!(
        handle.reload().expect("same file"),
        ReloadOutcome::Unchanged
    );
}

#[test]
fn a_changed_file_needs_a_higher_version() {
    let s = Sandbox::new("version");
    let handle = InventoryHandle::open(&s.file, settings()).expect("open");
    std::fs::write(
        &s.file,
        s.text.replacen("198.18.0.0/15", "198.18.0.0/16", 1),
    )
    .expect("write");
    assert!(matches!(handle.reload(), Err(InventoryError::Refused(_))));
}

#[test]
fn ingestion_keeps_running_during_reloads() {
    let mut s = Sandbox::new("concurrent");
    let handle = Arc::new(InventoryHandle::open(&s.file, settings()).expect("open"));
    let stop = Arc::new(AtomicBool::new(false));
    let processed = Arc::new(AtomicU64::new(0));
    let workers: Vec<_> = (0..4)
        .map(|_| {
            let (handle, stop, processed) = (handle.clone(), stop.clone(), processed.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let snapshot = handle.snapshot();
                    let outcome = process(GOOD, "192.0.2.12", snapshot.as_ref());
                    assert!(
                        matches!(reason(&outcome), None | Some(R::DeviceDisabled)),
                        "{outcome:?}"
                    );
                    processed.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    for round in 0..20 {
        let (from, to) = if round % 2 == 0 {
            (
                "reported_name: EXAMPLE-ADM-R1 }\n    admission:\n      nat_pools: [203.0.113.192/28]",
                "reported_name: EXAMPLE-ADM-R1 }\n    admission:\n      nat_pools: [203.0.113.192/29, 203.0.113.200/29]",
            )
        } else {
            (
                "reported_name: EXAMPLE-ADM-R1 }\n    admission:\n      nat_pools: [203.0.113.192/29, 203.0.113.200/29]",
                "reported_name: EXAMPLE-ADM-R1 }\n    admission:\n      nat_pools: [203.0.113.192/28]",
            )
        };
        s.change(from, to);
        assert!(matches!(
            handle.reload().expect("reload"),
            ReloadOutcome::Applied { .. }
        ));
    }
    stop.store(true, Ordering::Relaxed);
    for worker in workers {
        worker.join().expect("worker never panics");
    }
    assert!(processed.load(Ordering::Relaxed) > 0);
    assert_eq!(handle.snapshot().inventory().config_version, 21);
}

#[test]
fn metrics_are_bounded_and_survive_a_reload() {
    let mut s = Sandbox::new("metrics");
    let handle = InventoryHandle::open(&s.file, settings()).expect("open");
    let metrics = DeviceMetrics::new(handle.snapshot());
    let observe = |line: &str, source: &str, directory: &dyn DeviceDirectory| {
        let outcome = process(line, source, directory);
        let ingest = IngestContext {
            stream: "test",
            position: 0,
            receive_time_utc: Timestamp {
                seconds: RECEIVE,
                nanos: 0,
            },
            source_address: source,
            collector_id: "collector-test",
        };
        metrics.observe(&outcome, &ingest);
    };
    let snapshot = handle.snapshot();
    observe(GOOD, "192.0.2.12", snapshot.as_ref());
    observe(
        &GOOD.replace("203.0.113.197", "203.0.113.99"),
        "192.0.2.12",
        snapshot.as_ref(),
    );
    for i in 0..1000 {
        // Forged senders must not create new series.
        observe(GOOD, &format!("198.51.100.{}", i % 250), snapshot.as_ref());
    }
    let text = metrics.render(jiff::Timestamp::from_second(RECEIVE).expect("time"));
    let line = |pattern: &str| text.lines().filter(|l| l.contains(pattern)).count();
    assert_eq!(line("isp_device_last_seen_timestamp_seconds{"), 6, "{text}");
    assert_eq!(line("device_id=\"unknown\""), 4);
    assert!(text.contains(&format!(
        "isp_device_last_seen_timestamp_seconds{{device_id=\"dev-adm-active\",router=\"EXAMPLE-ADM-R1\",source_ip=\"192.0.2.12\"}} {RECEIVE}"
    )));
    assert!(text.contains("isp_device_lines_total{device_id=\"dev-adm-active\",router=\"EXAMPLE-ADM-R1\",source_ip=\"192.0.2.12\",stage=\"received\"} 2"));
    assert!(text.contains("isp_device_lines_total{device_id=\"unknown\",router=\"unknown\",source_ip=\"unknown\",stage=\"quarantined\"} 1000"));
    assert!(text.contains(
        "admission_quarantined_total{device=\"dev-adm-active\",reason=\"nat_pool_mismatch\"} 1"
    ));
    assert!(text.contains(
        "admission_quarantined_total{device=\"unknown\",reason=\"unknown_device\"} 1000"
    ));
    assert!(text.contains("isp_device_alerting_enabled{device_id=\"dev-adm-active\"} 1"));
    assert!(text.contains("isp_device_alerting_enabled{device_id=\"dev-adm-off\"} 0"));

    // A mute silences alerts until it expires, and counters survive the reload.
    s.change("muted_until: null", "muted_until: \"2026-11-18T20:00:00Z\"");
    handle.reload().expect("mute");
    metrics.apply_snapshot(handle.snapshot());
    let during = metrics.render(jiff::Timestamp::from_second(RECEIVE).expect("time"));
    assert!(during.contains("isp_device_alerting_enabled{device_id=\"dev-adm-active\"} 0"));
    assert!(during.contains("stage=\"received\"} 2"));
    let after = metrics.render("2026-11-18T20:00:01Z".parse().expect("time"));
    assert!(after.contains("isp_device_alerting_enabled{device_id=\"dev-adm-active\"} 1"));
}

#[test]
fn validation_rejects_what_the_schema_cannot_express() {
    let s = Sandbox::new("rules");
    let check = |text: String, expected: &str| {
        std::fs::write(&s.file, text).expect("write");
        let error = load_inventory(&s.file, &settings()).expect_err(expected);
        assert!(error.to_string().contains(expected), "{error}");
    };
    check(
        s.text.replacen(
            "192.0.2.14], tls_identity: null, reported_name: null",
            "192.0.2.12], tls_identity: null, reported_name: null",
            1,
        ),
        "needs a reported_name",
    );
    let mut with_notify = settings();
    with_notify.notify_groups = Some(std::collections::BTreeSet::from(["management".to_owned()]));
    std::fs::write(&s.file, &s.text).expect("write");
    let error = load_inventory(&s.file, &with_notify).expect_err("unknown group");
    assert!(error.to_string().contains("notify group noc"), "{error}");
    let mut tight = settings();
    tight.admission.late_window_seconds = 10;
    let error = load_inventory(&s.file, &tight).expect_err("late window");
    assert!(error.to_string().contains("late window"), "{error}");
}
