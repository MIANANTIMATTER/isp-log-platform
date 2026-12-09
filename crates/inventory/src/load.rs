//! Loads `devices.yaml`: JSON Schema first, then the rules a schema cannot express.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::IpAddr;
use std::path::Path;

use common::canonical::v1::Vendor;
use jiff::tz::TimeZone;
use parser_core::admission::{AdmissionPolicy, IpNetwork};
use parser_core::{DeviceContext, NameField};
use serde::Deserialize;
use sha2::{Digest, Sha256};

use crate::settings::PlatformSettings;
use crate::{InventoryError, check_schema, read_bounded};

const SCHEMA: &str = include_str!("../../../configs/schema/devices.schema.json");
/// The reserved tenant and device id of the deployment self-test (owner, 3 Dec 2026). Only the deploy-owned
/// [`SELFTEST_FILE`] may use it; an operator's inventory may not use any id that starts with `_`.
pub const SELFTEST_ID: &str = common::validation::SELFTEST_ID;
/// The deploy-owned self-test inventory, next to `devices.yaml`. A missing file means no self-test.
pub const SELFTEST_FILE: &str = "selftest.yaml";
/// The only addresses the self-test may use: documentation ranges (RFC 5737, RFC 3849).
const DOCUMENTATION: [&str; 4] = [
    "192.0.2.0/24",
    "198.51.100.0/24",
    "203.0.113.0/24",
    "2001:db8::/32",
];
/// Stands in for [`SELFTEST_ID`] while the self-test file is checked against the inventory schema, whose id
/// pattern does not allow `_`.
const SCHEMA_STAND_IN: &str = "selftest-reserved";
const MAX_BYTES: u64 = 4 * 1024 * 1024;
/// Broader NAT pools would effectively switch the check off.
const MIN_NAT_PREFIX_V4: u8 = 16;
const MIN_NAT_PREFIX_V6: u8 = 32;
const MIN_SUBSCRIBER_PREFIX_V4: u8 = 8;
const MIN_SUBSCRIBER_PREFIX_V6: u8 = 16;

#[derive(Deserialize)]
struct InventoryDoc {
    config_version: u32,
    tenants: Vec<TenantDoc>,
    devices: Vec<DeviceDoc>,
}

#[derive(Deserialize)]
struct TenantDoc {
    tenant_id: String,
    display_name: String,
    enabled: bool,
}

#[derive(Deserialize)]
struct DeviceDoc {
    device_id: String,
    tenant_id: String,
    hostname: String,
    display_name: String,
    vendor: String,
    model: Option<String>,
    firmware: Option<String>,
    parser: Option<ParserDoc>,
    identity: IdentityDoc,
    admission: AdmissionDoc,
    transport: TransportDoc,
    timestamp_policy: TimestampDoc,
    #[serde(default)]
    monitoring: Option<MonitoringDoc>,
    #[serde(default)]
    partitioning: Option<PartitioningDoc>,
    expected_subscribers: u32,
    enabled: bool,
    config_version: u32,
}

#[derive(Deserialize)]
struct PartitioningDoc {
    key_buckets: u32,
}

#[derive(Deserialize)]
struct ParserDoc {
    parser_id: String,
    parser_version: String,
}

#[derive(Deserialize)]
struct IdentityDoc {
    source_addresses: Vec<String>,
    tls_identity: Option<String>,
    reported_name: Option<String>,
    #[serde(default)]
    reported_name_field: Option<String>,
}

#[derive(Deserialize)]
struct AdmissionDoc {
    nat_pools: Vec<String>,
    subscriber_ranges: Vec<String>,
    clock_skew_tolerance_seconds: i64,
    expected_eps_max: Option<u64>,
    shared_nat_pool_group: Option<String>,
}

#[derive(Deserialize)]
struct TransportDoc {
    protocol: String,
    port: u16,
}

#[derive(Deserialize)]
struct TimestampDoc {
    timezone: Option<String>,
    on_missing_timezone: String,
}

#[derive(Deserialize, Default)]
struct MonitoringDoc {
    silence_alert_minutes: Option<u32>,
    severity: Option<String>,
    #[serde(default)]
    notify: Vec<String>,
    expected_min_eps: Option<f64>,
    muted_until: Option<String>,
}

/// A tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Tenant {
    /// Tenant id.
    pub tenant_id: String,
    /// Display name.
    pub display_name: String,
    /// False stops all of the tenant's devices.
    pub enabled: bool,
}

/// Resolved monitoring settings for one device.
#[derive(Debug, Clone, PartialEq)]
pub struct Monitoring {
    /// Minutes without logs before `DeviceSilent` fires.
    pub silence_alert_minutes: u32,
    /// `critical` or `warning`.
    pub severity: String,
    /// Notification groups.
    pub notify: Vec<String>,
    /// Alert if the rate falls below this.
    pub expected_min_eps: Option<f64>,
    /// No alerts until this time.
    pub muted_until: Option<jiff::Timestamp>,
}

/// One validated device.
#[derive(Debug, Clone, PartialEq)]
pub struct Device {
    /// What the record pipeline needs.
    pub context: DeviceContext,
    /// Display name.
    pub display_name: String,
    /// Vendor name from the file.
    pub vendor_name: String,
    /// Firmware, if known.
    pub firmware: Option<String>,
    /// Canonical sender addresses.
    pub source_addresses: Vec<String>,
    /// Certificate identity, if TLS is used.
    pub tls_identity: Option<String>,
    /// Router name in the log tag, or the header hostname (see `reported_name_field`). `None` only
    /// for a device with no parser yet.
    pub reported_name: Option<String>,
    /// Which header field carries `reported_name` (ADR 0033). `Tag` unless configured.
    pub reported_name_field: NameField,
    /// Alert threshold only. Traffic is never dropped because of rate.
    pub expected_eps_max: Option<u64>,
    /// Group that may share NAT pools.
    pub shared_nat_pool_group: Option<String>,
    /// `udp`, `tcp` or `tls`.
    pub transport_protocol: String,
    /// Transport port.
    pub transport_port: u16,
    /// Timezone name, if set.
    pub timezone_name: Option<String>,
    /// Planned subscribers.
    pub expected_subscribers: u32,
    /// Monitoring settings with defaults applied.
    pub monitoring: Monitoring,
    /// Kafka key buckets. 1 keeps all of this device's records on one partition.
    pub key_buckets: u32,
    /// True if the device and its tenant are both enabled.
    pub enabled: bool,
    /// Device-level config version.
    pub config_version: u32,
    /// Normalized configuration, used to report exactly what changed.
    pub document: serde_json::Value,
}

impl Device {
    /// True for the deployment self-test device: kept out of device counts, alerts, allowlists and reports.
    #[must_use]
    pub fn is_selftest(&self) -> bool {
        self.context.tenant_id == SELFTEST_ID
    }
}

/// A complete, validated inventory.
#[derive(Debug, Clone, PartialEq)]
pub struct Inventory {
    /// Monotonic version of the whole file.
    pub config_version: u32,
    /// SHA-256 of the operator's file. A change needs a higher `config_version`.
    pub sha256: String,
    /// SHA-256 of the deploy-owned [`SELFTEST_FILE`], if there is one. It is versioned by the deployment, not by
    /// `config_version`.
    pub selftest_sha256: Option<String>,
    /// Tenants.
    pub tenants: Vec<Tenant>,
    /// Devices.
    pub devices: Vec<Device>,
}

fn invalid(message: impl Into<String>) -> InventoryError {
    InventoryError::Invalid(message.into())
}

fn vendor(name: &str) -> Vendor {
    match name {
        "mikrotik" => Vendor::Mikrotik,
        "bng" => Vendor::Bng,
        "cisco" => Vendor::Cisco,
        "huawei" => Vendor::Huawei,
        _ => Vendor::Other,
    }
}

fn networks(
    device: &str,
    field: &str,
    values: &[String],
    min_v4: u8,
    min_v6: u8,
) -> Result<Vec<IpNetwork>, InventoryError> {
    let mut parsed = Vec::with_capacity(values.len());
    for value in values {
        let network: IpNetwork = value
            .parse()
            .map_err(|e| invalid(format!("{device}: admission.{field}: {e}")))?;
        let minimum = if network.is_ipv4() { min_v4 } else { min_v6 };
        if network.prefix() < minimum {
            return Err(invalid(format!(
                "{device}: admission.{field}: {value} is too broad"
            )));
        }
        parsed.push(network);
    }
    for (i, a) in parsed.iter().enumerate() {
        if let Some(b) = parsed.iter().skip(i + 1).find(|b| a.overlaps(b)) {
            return Err(invalid(format!(
                "{device}: admission.{field}: {a} overlaps {b}"
            )));
        }
    }
    Ok(parsed)
}

fn monitoring(doc: &DeviceDoc, settings: &PlatformSettings) -> Result<Monitoring, InventoryError> {
    let empty = MonitoringDoc::default();
    let m = doc.monitoring.as_ref().unwrap_or(&empty);
    if let Some(groups) = &settings.notify_groups
        && let Some(unknown) = m.notify.iter().find(|n| !groups.contains(*n))
    {
        return Err(invalid(format!(
            "{}: monitoring.notify group {unknown} is not in platform.yaml",
            doc.device_id
        )));
    }
    let muted_until = m
        .muted_until
        .as_deref()
        .map(str::parse::<jiff::Timestamp>)
        .transpose()
        .map_err(|e| invalid(format!("{}: monitoring.muted_until: {e}", doc.device_id)))?;
    Ok(Monitoring {
        silence_alert_minutes: m
            .silence_alert_minutes
            .unwrap_or(settings.default_silence_alert_minutes),
        severity: m.severity.clone().unwrap_or_else(|| "critical".to_owned()),
        notify: m.notify.clone(),
        expected_min_eps: m.expected_min_eps,
        muted_until,
    })
}

fn normalized_document(raw: &serde_json::Value, m: &Monitoring) -> serde_json::Value {
    let mut document = raw.clone();
    if let Some(object) = document.as_object_mut() {
        object.insert(
            "monitoring".to_owned(),
            serde_json::json!({
                "silence_alert_minutes": m.silence_alert_minutes,
                "severity": m.severity,
                "notify": m.notify,
                "expected_min_eps": m.expected_min_eps,
                "muted_until": m.muted_until.map(|t| t.to_string()),
            }),
        );
    }
    document
}

fn build_device(
    doc: DeviceDoc,
    raw: &serde_json::Value,
    tenant_enabled: bool,
    settings: &PlatformSettings,
) -> Result<Device, InventoryError> {
    let id = doc.device_id.clone();
    let monitoring = monitoring(&doc, settings)?;
    let document = normalized_document(raw, &monitoring);
    let timezone = if doc.timestamp_policy.on_missing_timezone == "quarantine" {
        None
    } else {
        let name = doc
            .timestamp_policy
            .timezone
            .as_deref()
            .ok_or_else(|| invalid(format!("{id}: no timezone")))?;
        Some(TimeZone::get(name).map_err(|_| invalid(format!("{id}: unknown timezone {name}")))?)
    };
    if doc.admission.clock_skew_tolerance_seconds > settings.admission.late_window_seconds {
        return Err(invalid(format!(
            "{id}: clock skew tolerance is longer than the late window"
        )));
    }
    let nat_pools = networks(
        &id,
        "nat_pools",
        &doc.admission.nat_pools,
        MIN_NAT_PREFIX_V4,
        MIN_NAT_PREFIX_V6,
    )?;
    let subscriber_ranges = networks(
        &id,
        "subscriber_ranges",
        &doc.admission.subscriber_ranges,
        MIN_SUBSCRIBER_PREFIX_V4,
        MIN_SUBSCRIBER_PREFIX_V6,
    )?;
    for address in &doc.identity.source_addresses {
        let parsed: IpAddr = address
            .parse()
            .map_err(|_| invalid(format!("{id}: invalid source address {address}")))?;
        if parsed.to_string() != *address {
            return Err(invalid(format!(
                "{id}: source address {address} is not canonical"
            )));
        }
    }
    let reported_name_field = match doc.identity.reported_name_field.as_deref() {
        None | Some("tag") => NameField::Tag,
        Some("hostname") => NameField::Hostname,
        Some(other) => {
            return Err(invalid(format!(
                "{id}: unknown reported_name_field {other}"
            )));
        }
    };
    let (parser_id, parser_version) = doc.parser.map_or((String::new(), String::new()), |p| {
        (p.parser_id, p.parser_version)
    });
    Ok(Device {
        context: DeviceContext {
            tenant_id: doc.tenant_id,
            device_id: doc.device_id,
            hostname: doc.hostname,
            vendor: vendor(&doc.vendor),
            model: doc.model.unwrap_or_default(),
            parser_id,
            parser_version,
            timezone,
            clock_skew_tolerance_seconds: doc.admission.clock_skew_tolerance_seconds,
            admission: AdmissionPolicy {
                nat_pools,
                subscriber_ranges,
            },
        },
        display_name: doc.display_name,
        vendor_name: doc.vendor,
        firmware: doc.firmware,
        source_addresses: doc.identity.source_addresses,
        tls_identity: doc.identity.tls_identity,
        reported_name: doc.identity.reported_name,
        reported_name_field,
        expected_eps_max: doc.admission.expected_eps_max,
        shared_nat_pool_group: doc.admission.shared_nat_pool_group,
        transport_protocol: doc.transport.protocol,
        transport_port: doc.transport.port,
        timezone_name: doc.timestamp_policy.timezone,
        expected_subscribers: doc.expected_subscribers,
        monitoring,
        key_buckets: doc.partitioning.map_or(1, |p| p.key_buckets),
        enabled: doc.enabled && tenant_enabled,
        config_version: doc.config_version,
        document,
    })
}

fn cross_check(inventory: &Inventory) -> Result<(), InventoryError> {
    let mut ids = BTreeSet::new();
    let mut by_source: BTreeMap<&str, Vec<&Device>> = BTreeMap::new();
    for d in &inventory.devices {
        let id = &d.context.device_id;
        if !ids.insert(id.as_str()) {
            return Err(invalid(format!("duplicate device_id {id}")));
        }
        if d.config_version > inventory.config_version {
            return Err(invalid(format!(
                "{id}: config_version is newer than the file's"
            )));
        }
        for address in &d.source_addresses {
            by_source.entry(address).or_default().push(d);
        }
    }
    for (address, devices) in &by_source {
        let tenants: BTreeSet<&str> = devices
            .iter()
            .map(|d| d.context.tenant_id.as_str())
            .collect();
        if tenants.len() > 1 {
            return Err(invalid(format!(
                "source address {address} is shared by several tenants (ADR 0010 forbids)"
            )));
        }
        if devices.len() > 1 {
            // One field per source, so a record's names can only match one way (ADR 0033).
            if let Some(d) = devices
                .iter()
                .find(|d| d.reported_name_field != devices[0].reported_name_field)
            {
                return Err(invalid(format!(
                    "{}: shares source {address} with {} but uses another reported_name_field",
                    d.context.device_id, devices[0].context.device_id
                )));
            }
            if let Some(d) = devices.iter().find(|d| d.reported_name.is_none()) {
                return Err(invalid(format!(
                    "{}: shares source {address}, so it needs a reported_name",
                    d.context.device_id
                )));
            }
            let mut names = BTreeSet::new();
            for d in devices.iter().filter(|d| d.enabled) {
                if !names.insert(d.reported_name.as_deref()) {
                    return Err(invalid(format!(
                        "{}: source {address} and its reported_name are already used",
                        d.context.device_id
                    )));
                }
            }
        }
    }
    for (i, a) in inventory.devices.iter().enumerate() {
        for b in inventory.devices.iter().skip(i + 1) {
            if a.shared_nat_pool_group.is_some()
                && a.shared_nat_pool_group == b.shared_nat_pool_group
            {
                continue;
            }
            for x in &a.context.admission.nat_pools {
                if let Some(y) = b.context.admission.nat_pools.iter().find(|y| x.overlaps(y)) {
                    return Err(invalid(format!(
                        "{} and {}: NAT pools {x} and {y} overlap",
                        a.context.device_id, b.context.device_id
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Loads and fully validates an inventory file.
///
/// # Errors
/// Fails if the file is unreadable, breaks the schema or fails a cross-record rule.
pub fn load_inventory(
    path: &Path,
    settings: &PlatformSettings,
) -> Result<Inventory, InventoryError> {
    let mut inventory = read_file(path, settings, false)?;
    let selftest_path = path.with_file_name(SELFTEST_FILE);
    match std::fs::symlink_metadata(&selftest_path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(invalid(format!(
                "cannot read {}: {e}",
                selftest_path.display()
            )));
        }
        Ok(_) => {
            let selftest = read_file(&selftest_path, settings, true)?;
            check_selftest(&selftest, &inventory)?;
            inventory.selftest_sha256 = Some(selftest.sha256);
            inventory.tenants.extend(selftest.tenants);
            inventory.devices.extend(selftest.devices);
        }
    }
    cross_check(&inventory)?;
    Ok(inventory)
}

/// Ids starting with `_` are reserved. In the operator's file each one is refused; in the self-test file every id
/// must be exactly [`SELFTEST_ID`] and stands in for a schema-valid id while the schema is checked.
fn reserved_ids(
    document: &mut serde_json::Value,
    path: &Path,
    selftest: bool,
) -> Result<(), InventoryError> {
    let check = |id: &mut serde_json::Value| -> Result<(), InventoryError> {
        let text = id.as_str().unwrap_or_default().to_owned();
        if selftest {
            if text != SELFTEST_ID {
                return Err(invalid(format!(
                    "{}: every tenant and device id must be {SELFTEST_ID}, not {text}",
                    path.display()
                )));
            }
            *id = serde_json::Value::String(SCHEMA_STAND_IN.to_owned());
        } else if text.starts_with('_') {
            return Err(invalid(format!(
                "{}: {text}: ids starting with \"_\" are reserved for the deployment self-test, which \
                 lives in {SELFTEST_FILE}",
                path.display()
            )));
        }
        Ok(())
    };
    if let Some(tenants) = document
        .get_mut("tenants")
        .and_then(serde_json::Value::as_array_mut)
    {
        for id in tenants.iter_mut().filter_map(|t| t.get_mut("tenant_id")) {
            check(id)?;
        }
    }
    if let Some(devices) = document
        .get_mut("devices")
        .and_then(serde_json::Value::as_array_mut)
    {
        for device in devices
            .iter_mut()
            .filter_map(serde_json::Value::as_object_mut)
        {
            for (key, value) in device.iter_mut() {
                if key == "device_id" || key == "tenant_id" {
                    check(value)?;
                }
            }
        }
    }
    Ok(())
}

/// True if `value`, an address or a network, lies wholly inside a documentation range.
fn documentation(value: &str) -> bool {
    let (address, prefix) = match value.split_once('/') {
        Some((address, _)) => match value.parse::<IpNetwork>() {
            Ok(network) => (address, Some(network.prefix())),
            Err(_) => return false,
        },
        None => (value, None),
    };
    let Ok(ip) = address.parse::<IpAddr>() else {
        return false;
    };
    DOCUMENTATION
        .iter()
        .filter_map(|d| d.parse::<IpNetwork>().ok())
        .any(|d| d.contains(ip) && prefix.is_none_or(|p| p >= d.prefix()))
}

/// The self-test file holds exactly the one reserved tenant and device, with documentation addresses only, and its
/// address is no operator device's (owner, 3 Dec 2026).
fn check_selftest(selftest: &Inventory, operator: &Inventory) -> Result<(), InventoryError> {
    let refuse = |why: String| Err(invalid(format!("{SELFTEST_FILE}: {why}")));
    if selftest.tenants.len() != 1 || selftest.devices.len() != 1 {
        return refuse(format!(
            "it must hold exactly one tenant and one device, not {} and {}",
            selftest.tenants.len(),
            selftest.devices.len()
        ));
    }
    let device = &selftest.devices[0];
    if device.tls_identity.is_some() {
        return refuse("the self-test device has no TLS identity".to_owned());
    }
    let admission = &device.document["admission"];
    let mut addresses: Vec<String> = device.source_addresses.clone();
    for field in ["nat_pools", "subscriber_ranges"] {
        if let Some(list) = admission.get(field).and_then(serde_json::Value::as_array) {
            addresses.extend(list.iter().filter_map(|v| v.as_str().map(str::to_owned)));
        }
    }
    if let Some(bad) = addresses.iter().find(|a| !documentation(a)) {
        return refuse(format!(
            "{bad} is not a documentation address ({})",
            DOCUMENTATION.join(", ")
        ));
    }
    if let Some(other) = operator.devices.iter().find(|d| {
        d.source_addresses
            .iter()
            .any(|a| device.source_addresses.contains(a))
    }) {
        return refuse(format!(
            "its source address is also {}'s; the self-test address must be used by no router",
            other.context.device_id
        ));
    }
    Ok(())
}

/// Reads one inventory file: the schema, then the per-record rules. Cross-record rules come once both files are
/// merged.
fn read_file(
    path: &Path,
    settings: &PlatformSettings,
    selftest: bool,
) -> Result<Inventory, InventoryError> {
    let data = read_bounded(path, MAX_BYTES)?;
    let document: serde_json::Value = serde_yaml_ng::from_slice(&data)
        .map_err(|e| invalid(format!("invalid {}: {e}", path.display())))?;
    let mut for_schema = document.clone();
    reserved_ids(&mut for_schema, path, selftest)?;
    check_schema(&for_schema, SCHEMA, "device inventory")?;
    let raw_devices: Vec<serde_json::Value> = document
        .get("devices")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    let parsed: InventoryDoc = serde_json::from_value(document)
        .map_err(|e| invalid(format!("invalid {}: {e}", path.display())))?;

    let mut tenant_enabled: HashMap<String, bool> = HashMap::new();
    let mut tenants = Vec::with_capacity(parsed.tenants.len());
    for t in parsed.tenants {
        if tenant_enabled
            .insert(t.tenant_id.clone(), t.enabled)
            .is_some()
        {
            return Err(invalid(format!("duplicate tenant_id {}", t.tenant_id)));
        }
        tenants.push(Tenant {
            tenant_id: t.tenant_id,
            display_name: t.display_name,
            enabled: t.enabled,
        });
    }
    let mut devices = Vec::with_capacity(parsed.devices.len());
    for (doc, raw) in parsed.devices.into_iter().zip(&raw_devices) {
        let Some(enabled) = tenant_enabled.get(&doc.tenant_id).copied() else {
            return Err(invalid(format!(
                "{}: unknown tenant_id {}",
                doc.device_id, doc.tenant_id
            )));
        };
        devices.push(build_device(doc, raw, enabled, settings)?);
    }
    let mut sha256 = String::with_capacity(64);
    for byte in Sha256::digest(&data) {
        sha256.push_str(&format!("{byte:02x}"));
    }
    Ok(Inventory {
        config_version: parsed.config_version,
        sha256,
        selftest_sha256: None,
        tenants,
        devices,
    })
}
