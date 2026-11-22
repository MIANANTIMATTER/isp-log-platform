//! Allowlist generation: monitor is the default, and enforce cannot run on a placeholder inventory.

use std::fs;
use std::path::{Path, PathBuf};

use inventory::generate::{AllowlistMode, generate, write_generated};
use inventory::{Inventory, InventoryError, PlatformSettings, load_inventory};
use parser_core::admission::AdmissionLimits;

fn fixture() -> String {
    fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/admission/devices.yaml"),
    )
    .expect("fixture")
}

fn load(name: &str, text: &str) -> Inventory {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("generate");
    fs::create_dir_all(&dir).expect("dir");
    let path = dir.join(name);
    fs::write(&path, text).expect("write");
    load_inventory(
        &path,
        &PlatformSettings::offline(AdmissionLimits::default()),
    )
    .expect("load")
}

fn real_addresses(text: &str) -> String {
    let mut out = text.to_owned();
    for i in 12..=16 {
        out = out.replace(&format!("[192.0.2.{i}]"), &format!("[10.200.0.{i}]"));
    }
    out
}

fn contents<'a>(g: &'a inventory::generate::Generated, path: &str) -> &'a str {
    &g.files
        .iter()
        .find(|f| f.path == path)
        .expect(path)
        .contents
}

fn enforce(reference: &str) -> AllowlistMode {
    AllowlistMode::Enforce {
        owner_approval: reference.to_owned(),
    }
}

#[test]
fn monitor_reports_and_blocks_nothing() {
    let inv = load("monitor.yaml", &fixture());
    let g = generate(&inv, &AllowlistMode::Monitor).expect("generate");
    assert_eq!(g.senders, 5);
    assert_eq!(g.placeholders.len(), 5);
    let l2 = contents(&g, "rsyslog/05-isp-allowed-senders.conf");
    assert!(l2.contains("Mode: monitor"));
    assert!(l2.contains("dyn_inc(\"isp_unknown_senders\", $fromhost-ip)"));
    assert!(
        !l2.lines().any(|l| l.trim() == "stop"),
        "monitor must never drop"
    );
    let apply = contents(&g, "firewalld/l1-apply.sh");
    let added: Vec<&str> = apply
        .lines()
        .filter(|l| l.contains("--add-rich-rule"))
        .collect();
    assert_eq!(added.len(), 4);
    assert!(
        added
            .iter()
            .all(|l| !l.contains(" drop") && !l.contains(" reject")),
        "{added:?}"
    );
    let manifest: serde_json::Value =
        serde_json::from_str(contents(&g, "manifest.json")).expect("manifest");
    assert_eq!(manifest["mode"], "monitor");
    assert_eq!(manifest["blocked_on_owner"], true);
}

#[test]
fn every_sender_is_in_both_allowlists_and_the_device_table() {
    let inv = load("lists.yaml", &fixture());
    let g = generate(&inv, &AllowlistMode::Monitor).expect("generate");
    let (l2, ipset, csv) = (
        contents(&g, "rsyslog/05-isp-allowed-senders.conf"),
        contents(&g, "firewalld/ipsets/isp-log-routers-v4.xml"),
        contents(&g, "vector/isp-devices.csv"),
    );
    for device in &inv.devices {
        for address in &device.source_addresses {
            assert!(l2.contains(&format!("\"{address}\"")), "{address}");
            assert!(
                ipset.contains(&format!("<entry>{address}</entry>")),
                "{address}"
            );
            assert!(csv.contains(&format!("{address},")), "{address}");
        }
    }
    assert!(csv.starts_with("source_address,reported_name,device_id,tenant_id,key_buckets\n"));
    assert!(csv.contains("192.0.2.14,,dev-adm-noparser,tenant-admission,1\n"));
    assert!(ipset.contains("value=\"inet\""));
    assert!(contents(&g, "firewalld/ipsets/isp-log-routers-v6.xml").contains("value=\"inet6\""));
}

#[test]
fn enforce_needs_approval_and_real_addresses() {
    let placeholder = load("placeholder.yaml", &fixture());
    assert!(matches!(
        generate(&placeholder, &enforce("owner approved")),
        Err(InventoryError::Refused(m)) if m.contains("placeholders")
    ));
    let real = load("real.yaml", &real_addresses(&fixture()));
    for empty in ["", "   "] {
        assert!(matches!(
            generate(&real, &enforce(empty)),
            Err(InventoryError::Refused(m)) if m.contains("owner-approval")
        ));
    }
    let g = generate(&real, &enforce("change-1234")).expect("approved");
    assert!(g.placeholders.is_empty());
    let l2 = contents(&g, "rsyslog/05-isp-allowed-senders.conf");
    assert!(l2.lines().any(|l| l.trim() == "stop"));
    let apply = contents(&g, "firewalld/l1-apply.sh");
    assert_eq!(
        apply
            .lines()
            .filter(|l| l.contains("--add-rich-rule") && l.contains(" drop"))
            .count(),
        4
    );
    let manifest: serde_json::Value =
        serde_json::from_str(contents(&g, "manifest.json")).expect("manifest");
    assert_eq!(manifest["owner_approval"], "change-1234");
    assert_eq!(manifest["blocked_on_owner"], false);
}

#[test]
fn a_disabled_device_stays_on_the_allowlist() {
    // Disabling a device quarantines its lines. It must not stop them reaching the archive.
    let inv = load("disabled.yaml", &fixture());
    let g = generate(&inv, &AllowlistMode::Monitor).expect("generate");
    assert!(contents(&g, "rsyslog/05-isp-allowed-senders.conf").contains("\"192.0.2.13\""));
}

#[test]
fn rollback_removes_exactly_what_apply_added() {
    let inv = load("rollback.yaml", &fixture());
    let g = generate(&inv, &AllowlistMode::Monitor).expect("generate");
    let rule = |line: &str| line.split("rich-rule='").nth(1).map(str::to_owned);
    let added: Vec<String> = contents(&g, "firewalld/l1-apply.sh")
        .lines()
        .filter(|l| l.contains("--add-rich-rule"))
        .filter_map(rule)
        .collect();
    let removed: Vec<String> = contents(&g, "firewalld/l1-rollback.sh")
        .lines()
        .filter(|l| l.contains("--remove-rich-rule"))
        .filter_map(rule)
        .collect();
    assert!(added.iter().all(|r| removed.contains(r)));
}

#[test]
fn output_is_private_and_never_overwrites() {
    let inv = load("write.yaml", &fixture());
    let g = generate(&inv, &AllowlistMode::Monitor).expect("generate");
    let out: PathBuf = Path::new(env!("CARGO_TARGET_TMPDIR")).join("generate-out");
    if out.exists() {
        fs::remove_dir_all(&out).expect("clean");
    }
    write_generated(&out, &g).expect("write");
    use std::os::unix::fs::PermissionsExt;
    let mode = |p: &str| fs::metadata(out.join(p)).expect(p).permissions().mode() & 0o777;
    assert_eq!(mode("vector/isp-devices.csv"), 0o600);
    assert_eq!(mode("firewalld/l1-apply.sh"), 0o700);
    assert!(matches!(
        write_generated(&out, &g),
        Err(InventoryError::Refused(_))
    ));
    fs::remove_dir_all(&out).expect("clean");
}
