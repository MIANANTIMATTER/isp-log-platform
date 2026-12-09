//! The deployment self-test inventory (Step 1.12c3b1, owner, 3 Dec 2026): a deploy-owned `selftest.yaml` next to
//! `devices.yaml`, loaded the same way by every service. A missing file is fine. Only the one reserved tenant and
//! device with documentation addresses is accepted; ids starting with "_" are refused in the operator's file.

use std::path::{Path, PathBuf};

use inventory::generate::{AllowlistMode, generate};
use inventory::metrics::inventory_info;
use inventory::{
    DeviceMetrics, InventoryHandle, Observation, Observed, PlatformSettings, ReloadOutcome,
    SELFTEST_FILE, SELFTEST_ID, load_inventory,
};
use parser_core::admission::AdmissionLimits;
use parser_core::{DeviceDirectory, DeviceLookup, ReportedNames};

const OPERATOR: &str = include_str!("../../../configs/devices.example.yaml");
const SELFTEST: &str =
    include_str!("../../../deploy/ansible/roles/configure_host/files/selftest.yaml");
const ADDRESS: &str = "198.51.100.254";

struct Sandbox {
    dir: PathBuf,
}

impl Sandbox {
    fn new(name: &str, operator: &str, selftest: Option<&str>) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("selftest-{name}"));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clean");
        }
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("devices.yaml"), operator).expect("write");
        if let Some(text) = selftest {
            std::fs::write(dir.join(SELFTEST_FILE), text).expect("write");
        }
        Self { dir }
    }

    fn devices(&self) -> PathBuf {
        self.dir.join("devices.yaml")
    }

    fn load(&self) -> Result<inventory::Inventory, String> {
        load_inventory(&self.devices(), &settings()).map_err(|e| e.to_string())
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

fn refused(name: &str, operator: &str, selftest: &str, expect: &str) {
    let error = Sandbox::new(name, operator, Some(selftest))
        .load()
        .expect_err("must be refused");
    assert!(error.contains(expect), "{name}: {error}");
}

#[test]
fn a_missing_selftest_file_is_fine() {
    let inventory = Sandbox::new("missing", OPERATOR, None)
        .load()
        .expect("load");
    assert!(inventory.selftest_sha256.is_none());
    assert!(!inventory.devices.iter().any(inventory::Device::is_selftest));
}

#[test]
fn the_selftest_file_adds_one_enabled_device_and_leaves_the_operator_version_alone() {
    let without = Sandbox::new("without", OPERATOR, None)
        .load()
        .expect("load");
    let with = Sandbox::new("with", OPERATOR, Some(SELFTEST))
        .load()
        .expect("load");
    let selftest: Vec<_> = with.devices.iter().filter(|d| d.is_selftest()).collect();
    assert_eq!(selftest.len(), 1);
    assert_eq!(selftest[0].context.device_id, SELFTEST_ID);
    assert!(
        selftest[0].enabled,
        "a disabled device would only reach quarantine"
    );
    assert_eq!(selftest[0].source_addresses, [ADDRESS]);
    assert!(with.tenants.iter().any(|t| t.tenant_id == SELFTEST_ID));
    assert_eq!(
        with.sha256, without.sha256,
        "the operator's file and its version are untouched"
    );
    assert_eq!(with.config_version, without.config_version);
    assert!(with.selftest_sha256.is_some());
}

#[test]
fn a_second_device_is_refused() {
    let device = &SELFTEST[SELFTEST.find("  - device_id:").expect("device")..];
    refused(
        "second",
        OPERATOR,
        &format!("{SELFTEST}{device}"),
        "exactly one tenant and one device",
    );
}

#[test]
fn a_wrong_tenant_is_refused() {
    let wrong = SELFTEST.replacen(
        "  - tenant_id: _selftest",
        "  - tenant_id: tenant-example",
        1,
    );
    refused(
        "tenant",
        OPERATOR,
        &wrong,
        "must be _selftest, not tenant-example",
    );
    let wrong = SELFTEST.replacen("    tenant_id: _selftest", "    tenant_id: tenant-other", 1);
    refused(
        "device-tenant",
        OPERATOR,
        &wrong,
        "must be _selftest, not tenant-other",
    );
}

#[test]
fn a_non_documentation_address_is_refused() {
    refused(
        "source",
        OPERATOR,
        &SELFTEST.replace(ADDRESS, "10.20.30.40"),
        "10.20.30.40 is not a documentation",
    );
    refused(
        "pool",
        OPERATOR,
        &SELFTEST.replace("198.51.100.240/29", "100.64.0.0/29"),
        "100.64.0.0/29 is not",
    );
    // Inside a documentation range is not enough for a pool wider than the range.
    refused(
        "wide",
        OPERATOR,
        &SELFTEST.replace("198.51.100.240/29", "198.51.100.0/23"),
        "198.51.100.0/23 is not",
    );
}

#[test]
fn a_leading_underscore_in_the_operators_file_is_refused() {
    let tenant = OPERATOR.replace("tenant_id: tenant-example", "tenant_id: _selftest");
    let error = Sandbox::new("op-tenant", &tenant, None)
        .load()
        .expect_err("refused");
    assert!(
        error.contains("_selftest: ids starting with \"_\" are reserved"),
        "{error}"
    );
    let device = OPERATOR.replacen("device_id: dev-bras-r6", "device_id: _hidden", 1);
    let error = Sandbox::new("op-device", &device, None)
        .load()
        .expect_err("refused");
    assert!(
        error.contains("_hidden: ids starting with \"_\" are reserved"),
        "{error}"
    );
}

#[test]
fn the_selftest_address_may_belong_to_no_router() {
    let operator = OPERATOR.replacen(
        "source_addresses: [192.0.2.12]",
        &format!("source_addresses: [{ADDRESS}]"),
        1,
    );
    refused(
        "shared",
        &operator,
        SELFTEST,
        "the self-test address must be used by no router",
    );
}

#[test]
fn a_new_selftest_file_reloads_without_a_config_version_and_the_operator_rule_stays() {
    let sandbox = Sandbox::new("reload", OPERATOR, None);
    let handle = InventoryHandle::open(&sandbox.devices(), settings()).expect("open");
    std::fs::write(sandbox.dir.join(SELFTEST_FILE), SELFTEST).expect("write");
    assert!(matches!(
        handle.reload().expect("reload"),
        ReloadOutcome::Applied { .. }
    ));
    assert!(handle.snapshot().inventory().selftest_sha256.is_some());
    assert_eq!(handle.reload().expect("again"), ReloadOutcome::Unchanged);
    // The operator's file still needs a higher config_version.
    std::fs::write(
        sandbox.devices(),
        OPERATOR.replacen("BRAS R6 (example)", "BRAS R6 renamed", 1),
    )
    .expect("write");
    assert!(handle.reload().is_err());
}

#[test]
fn the_selftest_device_is_kept_out_of_counts_allowlists_and_reports() {
    let sandbox = Sandbox::new("isolated", OPERATOR, Some(SELFTEST));
    let handle = InventoryHandle::open(&sandbox.devices(), settings()).expect("open");
    let snapshot = handle.snapshot();
    // The worker still finds it, enabled, so its line is parsed.
    assert!(matches!(
        snapshot.device(ADDRESS, ReportedNames::tag_only("ISP-SELFTEST")),
        DeviceLookup::Found(_)
    ));
    let metrics = DeviceMetrics::new(snapshot.clone());
    metrics.record(&Observation {
        device_id: SELFTEST_ID.to_owned(),
        source_address: ADDRESS.to_owned(),
        receive_seconds: 1_795_029_601,
        kind: Observed::Parsed {
            would_quarantine: None,
        },
    });
    let text = metrics.render(jiff::Timestamp::now());
    assert!(
        !text.contains(&format!("device_id=\"{SELFTEST_ID}\"")),
        "{text}"
    );
    assert!(!text.contains(ADDRESS), "{text}");
    // Not counted as an unknown sender either.
    let unknown_received = text
        .lines()
        .find(|l| {
            l.starts_with("isp_device_lines_total{device_id=\"unknown\"")
                && l.contains("stage=\"received\"")
        })
        .expect("the unknown series");
    assert!(unknown_received.ends_with(" 0"), "{unknown_received}");
    let generated = generate(snapshot.inventory(), &AllowlistMode::Monitor).expect("generate");
    for file in &generated.files {
        assert!(
            !file.contents.contains(ADDRESS),
            "{} allows the self-test address",
            file.path
        );
    }
}

#[test]
fn inventory_info_has_only_the_hash_and_the_selftest_flag() {
    let with = Sandbox::new("info", OPERATOR, Some(SELFTEST))
        .load()
        .expect("load");
    let line = inventory_info(&with);
    let sample = line
        .lines()
        .find(|l| l.starts_with("isp_inventory_info{"))
        .expect("sample");
    assert_eq!(
        sample,
        format!(
            "isp_inventory_info{{sha256=\"{}\",selftest=\"true\"}} 1",
            with.sha256
        )
    );
    let without = Sandbox::new("info-without", OPERATOR, None)
        .load()
        .expect("load");
    assert!(inventory_info(&without).contains("selftest=\"false\""));
}
