//! The device inventory: the only source of a record's tenant, vendor, parser and admission rules
//! (ADR 0010).
//!
//! A file is accepted only after JSON Schema and cross-record validation. A reload builds and checks
//! a complete new snapshot first, so a bad file can never affect running ingestion.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod diff;
pub mod directory;
pub mod generate;
pub mod handle;
pub mod load;
pub mod metrics;
pub mod settings;

use std::fmt;

pub use diff::{ChangeAction, DeviceChange, diff};
pub use directory::{ArchiveDirectory, Snapshot};
pub use handle::{InventoryHandle, ReloadOutcome};
pub use load::{Device, Inventory, Monitoring, SELFTEST_FILE, SELFTEST_ID, Tenant, load_inventory};
pub use metrics::{DeviceMetrics, Observation, Observed};
pub use settings::PlatformSettings;

/// An inventory failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InventoryError {
    /// The file could not be read.
    Io(String),
    /// The file is invalid.
    Invalid(String),
    /// The change was refused, for example a version that did not increase.
    Refused(String),
}

impl fmt::Display for InventoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(m) | Self::Invalid(m) | Self::Refused(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for InventoryError {}

/// Reads a config file of bounded size.
pub(crate) fn read_bounded(path: &std::path::Path, limit: u64) -> Result<Vec<u8>, InventoryError> {
    use std::io::Read;
    let unreadable =
        |e: std::io::Error| InventoryError::Io(format!("cannot read {}: {e}", path.display()));
    let file = std::fs::File::open(path).map_err(unreadable)?;
    let mut data = Vec::new();
    file.take(limit + 1)
        .read_to_end(&mut data)
        .map_err(unreadable)?;
    if data.len() as u64 > limit {
        return Err(InventoryError::Invalid(format!(
            "{} is larger than {limit} bytes",
            path.display()
        )));
    }
    Ok(data)
}

/// Validates a document against a JSON Schema and reports a bounded number of errors.
pub(crate) fn check_schema(
    document: &serde_json::Value,
    schema: &str,
    what: &str,
) -> Result<(), InventoryError> {
    const MAX_ERRORS: usize = 5;
    let schema: serde_json::Value = serde_json::from_str(schema)
        .map_err(|e| InventoryError::Invalid(format!("{what} schema is invalid: {e}")))?;
    let validator = jsonschema::draft7::new(&schema)
        .map_err(|e| InventoryError::Invalid(format!("{what} schema is invalid: {e}")))?;
    let errors: Vec<String> = validator
        .iter_errors(document)
        .take(MAX_ERRORS)
        .map(|e| format!("{}: {e}", e.instance_path()))
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(InventoryError::Invalid(format!(
            "{what} fails its schema: {}",
            errors.join("; ")
        )))
    }
}
