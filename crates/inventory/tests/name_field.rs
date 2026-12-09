//! Which header field carries a device's reported name (ADR 0033): the tag by default, the header
//! hostname for a BNG. The source address is always checked first. All names and addresses are
//! fictional.

use std::path::PathBuf;

use inventory::{PlatformSettings, Snapshot, load_inventory};
use parser_core::admission::AdmissionLimits;
use parser_core::{DeviceDirectory, DeviceLookup, NameField, ReportedNames};

const ROUTER: &str = "192.0.2.31";
const BNG: &str = "192.0.2.32";

fn device(id: &str, address: &str, name: &str, field: Option<&str>, pool: &str) -> String {
    let field = field.map_or(String::new(), |f| format!(", reported_name_field: {f}"));
    format!(
        "  - device_id: {id}
    tenant_id: tenant-names
    hostname: {name}
    display_name: {id}
    vendor: {vendor}
    model: null
    firmware: null
    parser: {{ parser_id: {parser}, parser_version: \"0.1.0\" }}
    identity: {{ source_addresses: [{address}], tls_identity: null, reported_name: {name}{field} }}
    admission:
      nat_pools: [{pool}]
      subscriber_ranges: []
      clock_skew_tolerance_seconds: 300
      expected_eps_max: null
      shared_nat_pool_group: null
    transport: {{ protocol: udp, port: 514 }}
    timestamp_policy:
      format: rfc5424
      timezone: Asia/Karachi
      on_missing_timezone: use_device_timezone
      year_source: receive_time
    expected_subscribers: 10
    enabled: true
    config_version: 1
",
        vendor = if field.is_empty() { "mikrotik" } else { "bng" },
        parser = if field.is_empty() {
            "mikrotik-firewall-nat"
        } else {
            "bng-nat-session"
        },
    )
}

fn inventory_text(devices: &[String]) -> String {
    format!(
        "config_version: 1
tenants:
  - {{ tenant_id: tenant-names, display_name: Names, enabled: true }}
devices:
{}",
        devices.concat()
    )
}

fn load(name: &str, devices: &[String]) -> Result<Snapshot, String> {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("name-field-{name}"));
    std::fs::create_dir_all(&dir).expect("dir");
    let file = dir.join("devices.yaml");
    std::fs::write(&file, inventory_text(devices)).expect("write");
    let settings = PlatformSettings::offline(AdmissionLimits::default());
    load_inventory(&file, &settings)
        .map(Snapshot::new)
        .map_err(|e| e.to_string())
}

fn found(lookup: DeviceLookup<'_>) -> Option<&str> {
    match lookup {
        DeviceLookup::Found(device) => Some(device.device_id.as_str()),
        _ => None,
    }
}

#[test]
fn a_bng_is_matched_on_its_hostname_and_a_router_on_its_tag() {
    let snapshot = load(
        "both",
        &[
            device("dev-router", ROUTER, "EXAMPLE-R1", None, "203.0.113.0/28"),
            device(
                "dev-bng",
                BNG,
                "example-bng-01",
                Some("hostname"),
                "203.0.113.64/28",
            ),
        ],
    )
    .expect("valid inventory");
    let bng = snapshot
        .inventory()
        .devices
        .iter()
        .find(|d| d.context.device_id == "dev-bng")
        .expect("bng");
    assert_eq!(bng.reported_name_field, NameField::Hostname);

    let bng_line = ReportedNames {
        tag: "NAT",
        hostname: "example-bng-01",
    };
    assert_eq!(found(snapshot.device(BNG, bng_line)), Some("dev-bng"));
    // Another hostname from the BNG's own source is a contradiction.
    let other = ReportedNames {
        tag: "NAT",
        hostname: "example-bng-02",
    };
    assert_eq!(snapshot.device(BNG, other), DeviceLookup::Mismatch);
    // The source address is still checked first: the right hostname from elsewhere is not enough.
    assert_eq!(
        snapshot.device("192.0.2.99", bng_line),
        DeviceLookup::Unknown
    );
    assert_eq!(snapshot.device(ROUTER, bng_line), DeviceLookup::Mismatch);

    // The router is still matched on its tag, as before.
    let router_line = ReportedNames {
        tag: "EXAMPLE-R1",
        hostname: "relay",
    };
    assert_eq!(
        found(snapshot.device(ROUTER, router_line)),
        Some("dev-router")
    );
    assert_eq!(
        snapshot.device(
            ROUTER,
            ReportedNames {
                tag: "relay",
                hostname: "EXAMPLE-R1"
            }
        ),
        DeviceLookup::Mismatch
    );

    // Archive and audit lookups, which have no sender address, use the same fields.
    let named = |names| {
        snapshot
            .device_by_names(names)
            .map(|d| d.context.device_id.as_str())
    };
    assert_eq!(named(bng_line), Some("dev-bng"));
    assert_eq!(named(router_line), Some("dev-router"));
    assert_eq!(named(ReportedNames::tag_only("NAT")), None);
    assert_eq!(
        snapshot
            .device_by_name("example-bng-01")
            .map(|d| d.context.device_id.as_str()),
        None
    );
    // A tag and a hostname that name two different devices match neither.
    let both = ReportedNames {
        tag: "EXAMPLE-R1",
        hostname: "example-bng-01",
    };
    assert_eq!(named(both), None);
}

#[test]
fn devices_sharing_a_source_use_one_name_field() {
    let error = load(
        "mixed",
        &[
            device("dev-router", ROUTER, "EXAMPLE-R1", None, "203.0.113.0/28"),
            device(
                "dev-bng",
                ROUTER,
                "example-bng-01",
                Some("hostname"),
                "203.0.113.64/28",
            ),
        ],
    )
    .err()
    .expect("mixed fields are refused");
    assert!(
        error.contains("uses another reported_name_field"),
        "{error}"
    );

    let error = load(
        "unknown-field",
        &[device(
            "dev-bng",
            BNG,
            "example-bng-01",
            Some("app_name"),
            "203.0.113.64/28",
        )],
    )
    .err()
    .expect("an unknown field is refused");
    assert!(error.contains("reported_name_field"), "{error}");

    // The default is the tag, so a file without the setting is unchanged.
    let snapshot = load(
        "default",
        &[device(
            "dev-router",
            ROUTER,
            "EXAMPLE-R1",
            None,
            "203.0.113.0/28",
        )],
    )
    .expect("valid");
    assert_eq!(
        snapshot.inventory().devices[0].reported_name_field,
        NameField::Tag
    );
}
