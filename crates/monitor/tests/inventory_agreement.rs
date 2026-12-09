//! The worker and the monitor load the same inventory the same way, self-test included (owner, 3 Dec 2026).
//! Both report it as `isp_inventory_info`; neither counts or watches the self-test device, while the worker can
//! still parse its line.

use std::path::{Path, PathBuf};

use inventory::metrics::inventory_info;
use inventory::{
    DeviceMetrics, InventoryHandle, PlatformSettings, SELFTEST_FILE, SELFTEST_ID, load_inventory,
};
use monitor::checks::monitored_devices;
use parser_core::admission::AdmissionLimits;
use parser_core::{DeviceDirectory, DeviceLookup, ReportedNames};

const OPERATOR: &str = include_str!("../../../configs/devices.example.yaml");
const SELFTEST: &str =
    include_str!("../../../deploy/ansible/roles/configure_host/files/selftest.yaml");

fn sandbox() -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join("inventory-agreement");
    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("clean");
    }
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(dir.join("devices.yaml"), OPERATOR).expect("write");
    std::fs::write(dir.join(SELFTEST_FILE), SELFTEST).expect("write");
    dir
}

fn info_sample(text: &str) -> String {
    text.lines()
        .find(|l| l.starts_with("isp_inventory_info{"))
        .expect("isp_inventory_info")
        .to_owned()
}

#[test]
fn the_worker_and_the_monitor_agree_on_the_inventory_and_the_selftest() {
    let dir = sandbox();
    let settings = PlatformSettings::offline(AdmissionLimits::default());
    // The worker's path: the reloading handle and its device metrics.
    let handle =
        InventoryHandle::open(&dir.join("devices.yaml"), settings.clone()).expect("worker");
    let worker = DeviceMetrics::new(handle.snapshot()).render(jiff::Timestamp::now());
    // The monitor's path: one load, then the devices its checks watch.
    let loaded = load_inventory(&dir.join("devices.yaml"), &settings).expect("monitor");
    let monitor = inventory_info(&loaded);

    assert_eq!(info_sample(&worker), info_sample(&monitor));
    assert!(info_sample(&monitor).contains("selftest=\"true\""));
    assert!(!worker.contains(&format!("device_id=\"{SELFTEST_ID}\"")));
    let watched = monitored_devices(&loaded);
    assert_eq!(watched.len(), loaded.devices.len() - 1);
    assert!(!watched.iter().any(|d| d.device_id == SELFTEST_ID));
    // The worker still parses the self-test line: the device is found and enabled.
    assert!(matches!(
        handle
            .snapshot()
            .device("198.51.100.254", ReportedNames::tag_only("ISP-SELFTEST")),
        DeviceLookup::Found(_)
    ));
    let _ = std::fs::remove_dir_all(&dir);
}
