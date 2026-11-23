//! Immutable lookup tables built from a validated inventory.

use std::collections::HashMap;

use common::canonical::v1::Vendor;
use parser_core::{DeviceDirectory, DeviceLookup, SourceInfo};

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
    names: HashMap<String, usize>,
}

impl Snapshot {
    /// Builds the lookup tables.
    #[must_use]
    pub fn new(inventory: Inventory) -> Self {
        let mut sources: HashMap<String, SourceEntry> = HashMap::new();
        let mut names: HashMap<String, usize> = HashMap::new();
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
                // An enabled device always wins the name over a disabled one.
                let replace = names
                    .get(name)
                    .and_then(|i| inventory.devices.get(*i))
                    .is_none_or(|d| !d.enabled && device.enabled);
                if replace {
                    names.insert(name.clone(), index);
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

    /// The device that reports this router name, if any.
    #[must_use]
    pub fn device_by_name(&self, name: &str) -> Option<&Device> {
        self.names
            .get(name)
            .and_then(|index| self.inventory.devices.get(*index))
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

    fn device(&self, source_address: &str, reported_name: &str) -> DeviceLookup<'_> {
        let Some(entry) = self.sources.get(source_address) else {
            return DeviceLookup::Unknown;
        };
        let behind = || {
            entry
                .devices
                .iter()
                .filter_map(|index| self.inventory.devices.get(*index))
        };
        let named = || behind().filter(|d| d.reported_name.as_deref() == Some(reported_name));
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

    fn device(&self, _source_address: &str, reported_name: &str) -> DeviceLookup<'_> {
        match self.snapshot.device_by_name(reported_name) {
            Some(device) if device.context.tenant_id == self.tenant_id => Snapshot::lookup(device),
            _ => DeviceLookup::Unknown,
        }
    }
}
