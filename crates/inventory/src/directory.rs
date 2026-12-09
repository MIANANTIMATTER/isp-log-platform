//! Immutable lookup tables built from a validated inventory.

use std::collections::HashMap;

use common::canonical::v1::Vendor;
use parser_core::{DeviceDirectory, DeviceLookup, NameField, ReportedNames, SourceInfo};

use crate::load::{Device, Inventory};

struct SourceEntry {
    tenant_id: String,
    vendor: Vendor,
    devices: Vec<usize>,
}

/// One version of the inventory. Records are always processed against a single snapshot.
pub struct Snapshot {
    inventory: Inventory,
    sources: HashMap<String, SourceEntry>,
    names: HashMap<(NameField, String), usize>,
}

impl Snapshot {
    /// Builds the lookup tables.
    #[must_use]
    pub fn new(inventory: Inventory) -> Self {
        let mut sources: HashMap<String, SourceEntry> = HashMap::new();
        let mut names: HashMap<(NameField, String), usize> = HashMap::new();
        for (index, device) in inventory.devices.iter().enumerate() {
            for address in &device.source_addresses {
                let entry = sources
                    .entry(address.clone())
                    .or_insert_with(|| SourceEntry {
                        tenant_id: device.context.tenant_id.clone(),
                        vendor: device.context.vendor,
                        devices: Vec::new(),
                    });
                if entry.vendor != device.context.vendor {
                    entry.vendor = Vendor::Other;
                }
                entry.devices.push(index);
            }
            if let Some(name) = &device.reported_name {
                let key = (device.reported_name_field, name.clone());
                // An enabled device always wins the name over a disabled one.
                let replace = names
                    .get(&key)
                    .and_then(|i| inventory.devices.get(*i))
                    .is_none_or(|d| !d.enabled && device.enabled);
                if replace {
                    names.insert(key, index);
                }
            }
        }
        Self {
            inventory,
            sources,
            names,
        }
    }

    /// The inventory behind this snapshot.
    #[must_use]
    pub fn inventory(&self) -> &Inventory {
        &self.inventory
    }

    /// The only device behind this sender address, if there is exactly one.
    #[must_use]
    pub fn sole_device_for_source(&self, address: &str) -> Option<&Device> {
        match self.sources.get(address)?.devices.as_slice() {
            [index] => self.inventory.devices.get(*index),
            _ => None,
        }
    }

    /// The device that reports this router name in its tag, if any.
    #[must_use]
    pub fn device_by_name(&self, name: &str) -> Option<&Device> {
        self.device_by_names(ReportedNames::tag_only(name))
    }

    /// The device named by a record's header, each device on its own name field (ADR 0033). A
    /// record whose tag and hostname name two different devices matches neither.
    #[must_use]
    pub fn device_by_names(&self, names: ReportedNames<'_>) -> Option<&Device> {
        let find = |field| {
            let name = names.get(field);
            (!name.is_empty())
                .then(|| self.names.get(&(field, name.to_owned())))
                .flatten()
                .copied()
        };
        let index = match (find(NameField::Tag), find(NameField::Hostname)) {
            (Some(a), Some(b)) if a != b => return None,
            (Some(index), _) | (None, Some(index)) => index,
            (None, None) => return None,
        };
        self.inventory.devices.get(index)
    }

    fn lookup(device: &Device) -> DeviceLookup<'_> {
        if device.enabled {
            DeviceLookup::Found(&device.context)
        } else {
            DeviceLookup::Disabled(&device.context)
        }
    }
}

impl DeviceDirectory for Snapshot {
    fn source(&self, source_address: &str) -> Option<SourceInfo<'_>> {
        self.sources.get(source_address).map(|e| SourceInfo {
            tenant_id: &e.tenant_id,
            vendor: e.vendor,
        })
    }

    fn device(&self, source_address: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
        let Some(entry) = self.sources.get(source_address) else {
            return DeviceLookup::Unknown;
        };
        let behind = || {
            entry
                .devices
                .iter()
                .filter_map(|index| self.inventory.devices.get(*index))
        };
        // Each device is matched on its own field: the tag for MikroTik, the hostname for BNG.
        let named = || {
            behind()
                .filter(|d| d.reported_name.as_deref() == Some(names.get(d.reported_name_field)))
        };
        if let Some(device) = named().find(|d| d.enabled).or_else(|| named().next()) {
            return Self::lookup(device);
        }
        // A device with no parser yet may have no known name. Validation keeps it alone on its source.
        match behind().find(|d| d.reported_name.is_none()) {
            Some(device) => Self::lookup(device),
            None => DeviceLookup::Mismatch,
        }
    }

    fn sole_device(&self, source_address: &str) -> Option<DeviceLookup<'_>> {
        let entry = self.sources.get(source_address)?;
        match entry.devices.as_slice() {
            [index] => self.inventory.devices.get(*index).map(Self::lookup),
            _ => None,
        }
    }
}

/// Resolves archive lines, which carry no sender address, by router name (ADR 0010, rule 7).
pub struct ArchiveDirectory<'a> {
    snapshot: &'a Snapshot,
    tenant_id: &'a str,
    vendor: Vendor,
}

impl<'a> ArchiveDirectory<'a> {
    /// A directory for one tenant's archive.
    #[must_use]
    pub fn new(snapshot: &'a Snapshot, tenant_id: &'a str) -> Self {
        let mut vendors = snapshot
            .inventory
            .devices
            .iter()
            .filter(|d| d.context.tenant_id == tenant_id)
            .map(|d| d.context.vendor);
        let first = vendors.next().unwrap_or(Vendor::Other);
        let vendor = if vendors.all(|v| v == first) {
            first
        } else {
            Vendor::Other
        };
        Self {
            snapshot,
            tenant_id,
            vendor,
        }
    }
}

impl DeviceDirectory for ArchiveDirectory<'_> {
    fn source(&self, _source_address: &str) -> Option<SourceInfo<'_>> {
        // The configured archive is the trusted source for file input.
        Some(SourceInfo {
            tenant_id: self.tenant_id,
            vendor: self.vendor,
        })
    }

    fn device(&self, _source_address: &str, names: ReportedNames<'_>) -> DeviceLookup<'_> {
        match self.snapshot.device_by_names(names) {
            Some(device) if device.context.tenant_id == self.tenant_id => Snapshot::lookup(device),
            _ => DeviceLookup::Unknown,
        }
    }
}
