//! Controlled reload: validate a complete new inventory, then swap it in one step.

use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::InventoryError;
use crate::diff::{DeviceChange, diff};
use crate::directory::Snapshot;
use crate::load::load_inventory;
use crate::settings::PlatformSettings;

/// The result of a reload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReloadOutcome {
    /// The file has not changed.
    Unchanged,
    /// A new version is now active.
    Applied {
        /// Previous version.
        from: u32,
        /// New version.
        to: u32,
        /// What changed.
        changes: Vec<DeviceChange>,
    },
}

/// The live inventory. Workers take a snapshot per batch and never wait for a reload.
pub struct InventoryHandle {
    path: PathBuf,
    settings: PlatformSettings,
    current: RwLock<Arc<Snapshot>>,
}

impl InventoryHandle {
    /// Loads the first version.
    ///
    /// # Errors
    /// Fails if the file is invalid.
    pub fn open(path: &Path, settings: PlatformSettings) -> Result<Self, InventoryError> {
        let inventory = load_inventory(path, &settings)?;
        Ok(Self {
            path: path.to_owned(),
            settings,
            current: RwLock::new(Arc::new(Snapshot::new(inventory))),
        })
    }

    /// The current snapshot. It stays valid for as long as the caller holds it.
    #[must_use]
    pub fn snapshot(&self) -> Arc<Snapshot> {
        // The lock only guards a pointer swap, so a poisoned value is still a valid snapshot.
        self.current
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Validates the file and activates it. On any error the running version stays active.
    ///
    /// # Errors
    /// Fails if the file is invalid or changed without a higher `config_version`.
    pub fn reload(&self) -> Result<ReloadOutcome, InventoryError> {
        let next = load_inventory(&self.path, &self.settings)?;
        let mut current = self
            .current
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let active = current.inventory();
        if next.sha256 == active.sha256 && next.selftest_sha256 == active.selftest_sha256 {
            return Ok(ReloadOutcome::Unchanged);
        }
        // Only the operator's file is versioned; the deploy-owned self-test file may change at a deployment.
        if next.sha256 != active.sha256 && next.config_version <= active.config_version {
            return Err(InventoryError::Refused(format!(
                "the inventory changed but config_version {} is not above {}",
                next.config_version, active.config_version
            )));
        }
        let changes = diff(active, &next);
        let from = active.config_version;
        let to = next.config_version;
        *current = Arc::new(Snapshot::new(next));
        Ok(ReloadOutcome::Applied { from, to, changes })
    }
}
