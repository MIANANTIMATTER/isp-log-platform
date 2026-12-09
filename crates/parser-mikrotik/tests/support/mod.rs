//! Test support: loads the example inventory and the fixture manifest.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use common::canonical::v1::Vendor;
use jiff::tz::TimeZone;
use parser_core::{
    DeviceContext, DeviceDirectory, DeviceLookup, ParserRegistry, ReportedNames, SourceInfo,
};
use parser_mikrotik::MikrotikParser;
use pbjson_types::Timestamp;
use serde::Deserialize;

#[derive(Deserialize)]
struct Inventory {
    devices: Vec<DeviceYaml>,
}

#[derive(Deserialize)]
struct DeviceYaml {
    device_id: String,
    tenant_id: String,
    hostname: String,
    vendor: String,
    model: Option<String>,
    parser: Option<ParserYaml>,
    identity: IdentityYaml,
    admission: AdmissionYaml,
    timestamp_policy: TimestampYaml,
    enabled: bool,
}

#[derive(Deserialize)]
struct ParserYaml {
    parser_id: String,
    parser_version: String,
}

#[derive(Deserialize)]
struct IdentityYaml {
    source_addresses: Vec<String>,
    reported_name: Option<String>,
}

#[derive(Deserialize)]
struct AdmissionYaml {
    clock_skew_tolerance_seconds: i64,
}

#[derive(Deserialize)]
struct TimestampYaml {
    timezone: Option<String>,
    on_missing_timezone: String,
}

struct Entry {
    context: DeviceContext,
    addresses: Vec<String>,
    reported_name: Option<String>,
    enabled: bool,
}

/// Inventory-backed directory, used only by tests.
pub struct Directory {
    entries: Vec<Entry>,
}

impl DeviceDirectory for Directory {
    fn source(&self, source_address: &str) -> Option<SourceInfo<'_>> {
        let mut at_source = self
            .entries
            .iter()
            .filter(|e| e.addresses.iter().any(|a| a == source_address));
        let first = at_source.next()?;
        let vendor = if at_source.all(|e| e.context.vendor == first.context.vendor) {
            first.context.vendor
        } else {
            Vendor::Other
        };
        Some(SourceInfo {
            tenant_id: &first.context.tenant_id,
            vendor,
        })
    }

    fn device(&self, source_address: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
        let at_source: Vec<&Entry> = self
            .entries
            .iter()
            .filter(|e| e.addresses.iter().any(|a| a == source_address))
            .collect();
        if let Some(first) = at_source.first()
            && at_source.iter().all(|e| !e.enabled)
        {
            return DeviceLookup::Disabled(&first.context);
        }
        at_source
            .iter()
            .find(|e| e.enabled && e.reported_name.as_deref() == Some(names.tag))
            .map_or(DeviceLookup::Mismatch, |e| DeviceLookup::Found(&e.context))
    }
}

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

pub fn fixtures_root() -> PathBuf {
    repo_root().join("tests/fixtures")
}

fn vendor(name: &str) -> Vendor {
    match name {
        "mikrotik" => Vendor::Mikrotik,
        "cisco" => Vendor::Cisco,
        "huawei" => Vendor::Huawei,
        "bng" => Vendor::Bng,
        _ => Vendor::Other,
    }
}

pub fn load_directory() -> Directory {
    let text = std::fs::read_to_string(repo_root().join("configs/devices.example.yaml"))
        .expect("read example inventory");
    let inventory: Inventory = serde_yaml_ng::from_str(&text).expect("parse example inventory");
    let entries = inventory
        .devices
        .into_iter()
        .map(|d| {
            let (parser_id, parser_version) =
                d.parser.map_or((String::new(), String::new()), |p| {
                    (p.parser_id, p.parser_version)
                });
            let timezone = if d.timestamp_policy.on_missing_timezone == "quarantine" {
                None
            } else {
                d.timestamp_policy
                    .timezone
                    .as_deref()
                    .map(|z| TimeZone::get(z).expect("valid timezone"))
            };
            Entry {
                context: DeviceContext {
                    tenant_id: d.tenant_id,
                    device_id: d.device_id,
                    hostname: d.hostname,
                    vendor: vendor(&d.vendor),
                    model: d.model.unwrap_or_default(),
                    parser_id,
                    parser_version,
                    timezone,
                    clock_skew_tolerance_seconds: d.admission.clock_skew_tolerance_seconds,
                    admission: parser_core::admission::AdmissionPolicy::default(),
                },
                addresses: d.identity.source_addresses,
                reported_name: d.identity.reported_name,
                enabled: d.enabled,
            }
        })
        .collect();
    Directory { entries }
}

pub fn registry() -> ParserRegistry {
    let mut registry = ParserRegistry::new();
    registry
        .register(Box::new(MikrotikParser))
        .expect("register parser");
    registry
}

#[derive(Deserialize)]
pub struct Manifest {
    pub fixtures: Vec<FixtureEntry>,
}

#[derive(Deserialize)]
pub struct FixtureEntry {
    pub id: String,
    pub input: String,
    pub expected: String,
    pub receive_time_utc: String,
    pub source_address: Option<String>,
    #[serde(default)]
    pub line_source_addresses: BTreeMap<usize, String>,
}

pub fn load_manifest() -> Manifest {
    let text =
        std::fs::read_to_string(fixtures_root().join("manifest.yaml")).expect("read manifest");
    serde_yaml_ng::from_str(&text).expect("parse manifest")
}

pub fn timestamp(text: &str) -> Timestamp {
    let t: jiff::Timestamp = text.parse().expect("timestamp");
    Timestamp {
        seconds: t.as_second(),
        nanos: 0,
    }
}
