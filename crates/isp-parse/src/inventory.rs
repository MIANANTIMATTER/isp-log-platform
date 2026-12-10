//! Read-only view of the device inventory for offline parsing.
//!
//! Archive lines carry no sender address (ADR 0010, rule 7), so devices are matched by router name.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use crate::CliError;
use crate::args::MeasureVendor;
use common::canonical::v1::Vendor;
use inventory::{PlatformSettings, Snapshot, load_inventory};
use jiff::tz::TimeZone;
use parser_core::admission::{AdmissionLimits, AdmissionPolicy};
use parser_core::envelope::parse_header;
use parser_core::{
    DeviceContext, DeviceDirectory, DeviceLookup, NameField, ReportedNames, SourceInfo,
};

/// Source address used when a line has no matched device. Archive lines have no sender address;
/// this marks the record as read from the local log server.
pub const ARCHIVE_SOURCE: &str = "127.0.0.1";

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
    by_name: HashMap<(NameField, String), usize>,
    any_name: bool,
    single_device: bool,
    tenant_id: String,
    vendor: Vendor,
    snapshot: Option<Arc<Snapshot>>,
}

fn config(message: impl Into<String>) -> CliError {
    CliError::Config(message.into())
}

impl FileDirectory {
    /// A synthetic device that accepts every router name. For measurement only.
    ///
    /// # Errors
    /// Fails if the timezone is unknown.
    pub fn measure(timezone: &str, parser: MeasureVendor) -> Result<Self, CliError> {
        let zone =
            TimeZone::get(timezone).map_err(|_| config(format!("unknown timezone {timezone}")))?;
        let (vendor, parser_id, parser_version) = match parser {
            MeasureVendor::Mikrotik => (
                Vendor::Mikrotik,
                parser_mikrotik::PARSER_ID,
                parser_mikrotik::PARSER_VERSION,
            ),
            MeasureVendor::Bng => (
                Vendor::Bng,
                parser_bng::PARSER_ID,
                parser_bng::PARSER_VERSION,
            ),
        };
        Ok(Self {
            devices: vec![Device {
                context: DeviceContext {
                    tenant_id: "tenant-measure".to_owned(),
                    device_id: "dev-measure".to_owned(),
                    hostname: "measure".to_owned(),
                    vendor,
                    model: String::new(),
                    parser_id: parser_id.to_owned(),
                    parser_version: parser_version.to_owned(),
                    timezone: Some(zone),
                    clock_skew_tolerance_seconds: 300,
                    admission: AdmissionPolicy::default(),
                },
                source_address: ARCHIVE_SOURCE.to_owned(),
                enabled: true,
            }],
            by_name: HashMap::new(),
            any_name: true,
            single_device: true,
            tenant_id: "tenant-measure".to_owned(),
            vendor,
            snapshot: None,
        })
    }

    /// Loads the devices in `scope` from a validated inventory file.
    ///
    /// # Errors
    /// Fails if the file cannot be read, is invalid, or the scope matches no device.
    pub fn load(
        path: &Path,
        scope: Scope<'_>,
        admission: AdmissionLimits,
    ) -> Result<Self, CliError> {
        let settings = PlatformSettings::offline(admission);
        let inventory = load_inventory(path, &settings).map_err(|e| config(e.to_string()))?;
        let snapshot = Arc::new(Snapshot::new(inventory.clone()));
        let selected: Vec<inventory::Device> = inventory
            .devices
            .into_iter()
            .filter(|d| match scope {
                Scope::Device(id) => d.context.device_id == id,
                Scope::Tenant(id) => d.context.tenant_id == id,
            })
            .collect();
        let Some(first) = selected.first() else {
            return Err(config(match scope {
                Scope::Device(id) => format!("device {id} is not in the inventory"),
                Scope::Tenant(id) => format!("tenant {id} has no devices in the inventory"),
            }));
        };
        let tenant_id = first.context.tenant_id.clone();
        let first_vendor = first.context.vendor;
        let same_vendor = selected.iter().all(|d| d.context.vendor == first_vendor);

        let mut devices: Vec<Device> = Vec::with_capacity(selected.len());
        let mut by_name: HashMap<(NameField, String), usize> = HashMap::new();
        for d in selected {
            let index = devices.len();
            if let Some(name) = &d.reported_name {
                let key = (d.reported_name_field, name.clone());
                match by_name.get(&key).copied() {
                    Some(other) if d.enabled => {
                        if devices.get(other).is_some_and(|device| device.enabled) {
                            return Err(config(format!(
                                "two enabled devices report the name {name}"
                            )));
                        }
                        by_name.insert(key, index);
                    }
                    Some(_) => {}
                    None => {
                        by_name.insert(key, index);
                    }
                }
            }
            let source_address = d
                .source_addresses
                .first()
                .cloned()
                .unwrap_or_else(|| ARCHIVE_SOURCE.to_owned());
            devices.push(Device {
                context: d.context,
                source_address,
                enabled: d.enabled,
            });
        }
        Ok(Self {
            devices,
            by_name,
            any_name: false,
            single_device: matches!(scope, Scope::Device(_)),
            tenant_id,
            vendor: if same_vendor {
                first_vendor
            } else {
                Vendor::Other
            },
            snapshot: Some(snapshot),
        })
    }

    /// The validated inventory, when one was loaded.
    #[must_use]
    pub fn snapshot(&self) -> Option<Arc<Snapshot>> {
        self.snapshot.clone()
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
            .and_then(|header| self.find(ReportedNames::from_header(&header)))
            .and_then(|index| self.devices.get(index))
            .map_or(ARCHIVE_SOURCE, |device| device.source_address.as_str())
    }

    /// The device a record's names point to, each device on its own name field (ADR 0033). A tag
    /// and a hostname that name two different devices match neither.
    fn find(&self, names: ReportedNames<'_>) -> Option<usize> {
        let find = |field| {
            let name = names.get(field);
            (!name.is_empty())
                .then(|| self.by_name.get(&(field, name.to_owned())))
                .flatten()
                .copied()
        };
        match (find(NameField::Tag), find(NameField::Hostname)) {
            (Some(a), Some(b)) if a != b => None,
            (Some(index), _) | (None, Some(index)) => Some(index),
            (None, None) => None,
        }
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

    fn device(&self, _source_address: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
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
        match self.find(names).and_then(|index| self.devices.get(index)) {
            Some(device) if device.enabled => DeviceLookup::Found(&device.context),
            Some(device) => DeviceLookup::Disabled(&device.context),
            // With one chosen device, another name is a contradiction. In a tenant's mixed minute
            // files it is a sender we do not know.
            None if self.single_device => DeviceLookup::Mismatch,
            None => DeviceLookup::Unknown,
        }
    }
}
