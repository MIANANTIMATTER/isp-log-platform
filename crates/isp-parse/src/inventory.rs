//! Read-only view of the device inventory for offline parsing.
//!
//! Archive lines carry no sender address (ADR 0010, rule 7), so devices are matched by router name.
//! The full inventory service, with reload and admission checks, is Phase 1 step 1.6.

use std::collections::HashMap;
use std::path::Path;

use common::canonical::v1::Vendor;
use jiff::tz::TimeZone;
use parser_core::envelope::parse_header;
use parser_core::{DeviceContext, DeviceDirectory, DeviceLookup, SourceInfo};
use parser_mikrotik::{PARSER_ID, PARSER_VERSION};
use serde::Deserialize;

use crate::CliError;

/// Source address used when a line has no matched device. Archive lines have no sender address;
/// this marks the record as read from the local log server.
pub const ARCHIVE_SOURCE: &str = "127.0.0.1";

#[derive(Deserialize)]
struct InventoryFile {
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

struct Device {
    context: DeviceContext,
    source_address: String,
    enabled: bool,
}

/// Which inventory devices a run may resolve to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope<'a> {
    /// A single device.
    Device(&'a str),
    /// All devices of a tenant.
    Tenant(&'a str),
}

/// Device lookup for file input.
pub struct FileDirectory {
    devices: Vec<Device>,
    by_name: HashMap<String, usize>,
    any_name: bool,
    tenant_id: String,
    vendor: Vendor,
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

fn config(message: impl Into<String>) -> CliError {
    CliError::Config(message.into())
}

impl FileDirectory {
    /// A synthetic device that accepts every router name. For measurement only.
    ///
    /// # Errors
    /// Fails if the timezone is unknown.
    pub fn measure(timezone: &str) -> Result<Self, CliError> {
        let zone =
            TimeZone::get(timezone).map_err(|_| config(format!("unknown timezone {timezone}")))?;
        Ok(Self {
            devices: vec![Device {
                context: DeviceContext {
                    tenant_id: "tenant-measure".to_owned(),
                    device_id: "dev-measure".to_owned(),
                    hostname: "measure".to_owned(),
                    vendor: Vendor::Mikrotik,
                    model: String::new(),
                    parser_id: PARSER_ID.to_owned(),
                    parser_version: PARSER_VERSION.to_owned(),
                    timezone: Some(zone),
                    clock_skew_tolerance_seconds: 300,
                },
                source_address: ARCHIVE_SOURCE.to_owned(),
                enabled: true,
            }],
            by_name: HashMap::new(),
            any_name: true,
            tenant_id: "tenant-measure".to_owned(),
            vendor: Vendor::Mikrotik,
        })
    }

    /// Loads the devices in `scope` from an inventory file.
    ///
    /// # Errors
    /// Fails if the file cannot be read, is invalid, or the scope matches no device.
    pub fn load(path: &Path, scope: Scope<'_>) -> Result<Self, CliError> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| config(format!("cannot read inventory {}: {e}", path.display())))?;
        let file: InventoryFile = serde_yaml_ng::from_str(&text)
            .map_err(|e| config(format!("invalid inventory {}: {e}", path.display())))?;

        let selected: Vec<DeviceYaml> = file
            .devices
            .into_iter()
            .filter(|d| match scope {
                Scope::Device(id) => d.device_id == id,
                Scope::Tenant(id) => d.tenant_id == id,
            })
            .collect();
        let Some(first) = selected.first() else {
            return Err(config(match scope {
                Scope::Device(id) => format!("device {id} is not in the inventory"),
                Scope::Tenant(id) => format!("tenant {id} has no devices in the inventory"),
            }));
        };
        let tenant_id = first.tenant_id.clone();
        let first_vendor = vendor(&first.vendor);
        let same_vendor = selected.iter().all(|d| vendor(&d.vendor) == first_vendor);

        let mut devices = Vec::with_capacity(selected.len());
        let mut by_name: HashMap<String, usize> = HashMap::new();
        for d in selected {
            let index = devices.len();
            if d.enabled && (d.parser.is_none() || d.identity.reported_name.is_none()) {
                return Err(config(format!(
                    "enabled device {} needs a parser and reported_name",
                    d.device_id
                )));
            }
            if let Some(name) = &d.identity.reported_name {
                match by_name.get(name).copied() {
                    Some(other) if d.enabled => {
                        let other_enabled = devices
                            .get(other)
                            .is_some_and(|device: &Device| device.enabled);
                        if other_enabled {
                            return Err(config(format!(
                                "two enabled devices report the name {name}"
                            )));
                        }
                        by_name.insert(name.clone(), index);
                    }
                    Some(_) => {}
                    None => {
                        by_name.insert(name.clone(), index);
                    }
                }
            }
            let timezone = if d.timestamp_policy.on_missing_timezone == "quarantine" {
                None
            } else {
                let name = d
                    .timestamp_policy
                    .timezone
                    .as_deref()
                    .ok_or_else(|| config(format!("device {} has no timezone", d.device_id)))?;
                Some(TimeZone::get(name).map_err(|_| {
                    config(format!("device {}: unknown timezone {name}", d.device_id))
                })?)
            };
            let source_address = d
                .identity
                .source_addresses
                .first()
                .cloned()
                .unwrap_or_else(|| ARCHIVE_SOURCE.to_owned());
            let (parser_id, parser_version) =
                d.parser.map_or((String::new(), String::new()), |p| {
                    (p.parser_id, p.parser_version)
                });
            devices.push(Device {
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
                },
                source_address,
                enabled: d.enabled,
            });
        }
        Ok(Self {
            devices,
            by_name,
            any_name: false,
            tenant_id,
            vendor: if same_vendor {
                first_vendor
            } else {
                Vendor::Other
            },
        })
    }

    /// The source address to record for a line: its device's address, or [`ARCHIVE_SOURCE`].
    #[must_use]
    pub fn source_for(&self, raw: &[u8]) -> &str {
        if self.any_name {
            return ARCHIVE_SOURCE;
        }
        std::str::from_utf8(raw)
            .ok()
            .and_then(parse_header)
            .and_then(|header| self.by_name.get(header.tag))
            .and_then(|index| self.devices.get(*index))
            .map_or(ARCHIVE_SOURCE, |device| device.source_address.as_str())
    }
}

impl DeviceDirectory for FileDirectory {
    fn source(&self, _source_address: &str) -> Option<SourceInfo<'_>> {
        // The configured archive is the trusted source for file input (ADR 0010, rule 7).
        Some(SourceInfo {
            tenant_id: &self.tenant_id,
            vendor: self.vendor,
        })
    }

    fn device(&self, _source_address: &str, reported_name: &str) -> DeviceLookup<'_> {
        if self.any_name
            && let Some(device) = self.devices.first()
        {
            return DeviceLookup::Found(&device.context);
        }
        if let Some(first) = self.devices.first()
            && self.devices.iter().all(|d| !d.enabled)
        {
            return DeviceLookup::Disabled(&first.context);
        }
        match self
            .by_name
            .get(reported_name)
            .and_then(|index| self.devices.get(*index))
        {
            Some(device) if device.enabled => DeviceLookup::Found(&device.context),
            Some(device) => DeviceLookup::Disabled(&device.context),
            None => DeviceLookup::Mismatch,
        }
    }
}
