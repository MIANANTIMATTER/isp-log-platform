//! What changed between two inventories, for the audit trail.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::load::{Device, Inventory};

/// The kind of change to a device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ChangeAction {
    /// New device.
    Added,
    /// Configuration changed.
    Changed,
    /// Turned on.
    Enabled,
    /// Turned off.
    Disabled,
    /// No longer in the file. Its history is kept.
    Removed,
}

impl ChangeAction {
    /// The name stored in the audit table.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Added => "added",
            Self::Changed => "changed",
            Self::Enabled => "enabled",
            Self::Disabled => "disabled",
            Self::Removed => "removed",
        }
    }
}

/// One device's change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceChange {
    /// Device id.
    pub device_id: String,
    /// What happened.
    pub action: ChangeAction,
    /// Dotted names of the fields that differ.
    pub fields: Vec<String>,
}

fn changed_fields(prefix: &str, old: &Value, new: &Value, out: &mut Vec<String>) {
    match (old, new) {
        (Value::Object(a), Value::Object(b)) => {
            let keys: std::collections::BTreeSet<&String> = a.keys().chain(b.keys()).collect();
            for key in keys {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                changed_fields(
                    &path,
                    a.get(key).unwrap_or(&Value::Null),
                    b.get(key).unwrap_or(&Value::Null),
                    out,
                );
            }
        }
        _ if old != new => out.push(prefix.to_owned()),
        _ => {}
    }
}

/// The fields that differ between two device documents.
#[must_use]
pub fn document_changes(old: &Value, new: &Value) -> Vec<String> {
    let mut fields = Vec::new();
    changed_fields("", old, new, &mut fields);
    fields.retain(|f| f != "config_version");
    fields
}

/// Classifies a change from the old and new documents. `None` means nothing changed.
#[must_use]
pub fn classify(old_enabled: bool, new_enabled: bool, fields: &[String]) -> Option<ChangeAction> {
    match (old_enabled, new_enabled) {
        (false, true) => Some(ChangeAction::Enabled),
        (true, false) => Some(ChangeAction::Disabled),
        _ if fields.is_empty() => None,
        _ => Some(ChangeAction::Changed),
    }
}

/// Compares two inventories.
#[must_use]
pub fn diff(old: &Inventory, new: &Inventory) -> Vec<DeviceChange> {
    let previous: BTreeMap<&str, &Device> = old
        .devices
        .iter()
        .map(|d| (d.context.device_id.as_str(), d))
        .collect();
    let mut changes = Vec::new();
    for device in &new.devices {
        let id = device.context.device_id.as_str();
        let Some(before) = previous.get(id) else {
            changes.push(DeviceChange {
                device_id: id.to_owned(),
                action: ChangeAction::Added,
                fields: Vec::new(),
            });
            continue;
        };
        let fields = document_changes(&before.document, &device.document);
        if let Some(action) = classify(before.enabled, device.enabled, &fields) {
            changes.push(DeviceChange {
                device_id: id.to_owned(),
                action,
                fields,
            });
        }
    }
    let current: std::collections::BTreeSet<&str> = new
        .devices
        .iter()
        .map(|d| d.context.device_id.as_str())
        .collect();
    for id in previous.keys().filter(|id| !current.contains(*id)) {
        changes.push(DeviceChange {
            device_id: (*id).to_owned(),
            action: ChangeAction::Removed,
            fields: Vec::new(),
        });
    }
    changes.sort_by(|a, b| a.device_id.cmp(&b.device_id));
    changes
}
