//! The parts of `platform.yaml` that admission and monitoring depend on.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use parser_core::admission::{AdmissionLimits, AdmissionMode};
use serde::Deserialize;

use crate::{InventoryError, check_schema, read_bounded};

const SCHEMA: &str = include_str!("../../../configs/schema/platform.schema.json");
const MAX_BYTES: u64 = 1024 * 1024;

/// The default silence threshold when `platform.yaml` is not in use.
pub const DEFAULT_SILENCE_MINUTES: u32 = 5;

#[derive(Deserialize)]
struct PlatformDoc {
    ingest: IngestDoc,
    admission: AdmissionDoc,
    monitoring: MonitoringDoc,
}

#[derive(Deserialize)]
struct IngestDoc {
    late_window_seconds: i64,
}

#[derive(Deserialize)]
struct AdmissionDoc {
    mode: String,
}

#[derive(Deserialize)]
struct MonitoringDoc {
    default_silence_alert_minutes: u32,
    notify_groups: BTreeMap<String, Vec<String>>,
}

/// Validated platform settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlatformSettings {
    /// Admission mode and late window.
    pub admission: AdmissionLimits,
    /// Silence threshold for devices that do not set their own.
    pub default_silence_alert_minutes: u32,
    /// Allowed notification groups. `None` skips the check, for offline tools.
    pub notify_groups: Option<BTreeSet<String>>,
}

impl PlatformSettings {
    /// Settings for offline tools that run without `platform.yaml`.
    #[must_use]
    pub fn offline(admission: AdmissionLimits) -> Self {
        Self {
            admission,
            default_silence_alert_minutes: DEFAULT_SILENCE_MINUTES,
            notify_groups: None,
        }
    }

    /// Loads and validates `platform.yaml`.
    ///
    /// # Errors
    /// Fails if the file is unreadable or breaks its schema.
    pub fn load(path: &Path) -> Result<Self, InventoryError> {
        let data = read_bounded(path, MAX_BYTES)?;
        let document: serde_json::Value = serde_yaml_ng::from_slice(&data)
            .map_err(|e| InventoryError::Invalid(format!("invalid {}: {e}", path.display())))?;
        check_schema(&document, SCHEMA, "platform configuration")?;
        let parsed: PlatformDoc = serde_json::from_value(document)
            .map_err(|e| InventoryError::Invalid(format!("invalid {}: {e}", path.display())))?;
        let mode = match parsed.admission.mode.as_str() {
            "monitor" => AdmissionMode::Monitor,
            "enforce" => AdmissionMode::Enforce,
            other => {
                return Err(InventoryError::Invalid(format!(
                    "unknown admission mode {other}"
                )));
            }
        };
        Ok(Self {
            admission: AdmissionLimits {
                mode,
                late_window_seconds: parsed.ingest.late_window_seconds,
            },
            default_silence_alert_minutes: parsed.monitoring.default_silence_alert_minutes,
            notify_groups: Some(parsed.monitoring.notify_groups.into_keys().collect()),
        })
    }
}
