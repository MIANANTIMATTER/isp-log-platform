//! Restart recovery. Segments published by a checkpoint that never committed are moved aside.
//!
//! Their rows are replayed from the last committed offset, so registering them would duplicate
//! rows. They are renamed into `.superseded`, never deleted, and are never searchable.

use std::collections::HashSet;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;

use segment_writer::list_manifests;
use segment_writer::manifest::{INPROGRESS_DIR, SUPERSEDED_DIR, read_manifest};

use crate::ServiceError;

/// What a sweep moved.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Published segments from an uncommitted checkpoint.
    pub segments: u64,
    /// Unfinished temporary files from a killed process.
    pub temp_files: u64,
}

fn io(what: &str, path: &Path, e: &std::io::Error) -> ServiceError {
    ServiceError::Io(format!("{what} {}: {e}", path.display()))
}

fn sync_dir(dir: &Path) -> Result<(), ServiceError> {
    fs::File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| io("cannot sync", dir, &e))
}

fn move_file(from: &Path, to: &Path) -> Result<bool, ServiceError> {
    let parent = to
        .parent()
        .ok_or_else(|| ServiceError::Io(format!("{} has no parent", to.display())))?;
    // `.superseded` is never searched, so it stays private even though the segments moved into it
    // are group-readable (ADR 0030, decision 6).
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)
        .map_err(|e| io("cannot create", parent, &e))?;
    match fs::rename(from, to) {
        Ok(()) => {
            sync_dir(parent)?;
            if let Some(source) = from.parent() {
                sync_dir(source)?;
            }
            Ok(true)
        }
        // An earlier sweep stopped halfway and already moved this one.
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(false),
        Err(e) => Err(io("cannot move", from, &e)),
    }
}

/// Moves this writer's uncommitted segments and leftover temp files into `.superseded/<run>/`.
///
/// # Errors
/// Fails on file-system errors.
pub fn sweep(
    root: &Path,
    writer_id: &str,
    registered: &HashSet<String>,
    run: &str,
) -> Result<SweepReport, ServiceError> {
    let mut report = SweepReport::default();
    let target = root.join(SUPERSEDED_DIR).join(run);
    for manifest_path in list_manifests(root)? {
        let Ok(manifest) = read_manifest(&manifest_path) else {
            continue; // Reported by catalog reconciliation.
        };
        if !manifest.checkpointed || manifest.writer_id != writer_id {
            continue;
        }
        let Some(dir) = manifest_path.parent() else {
            continue;
        };
        let parquet = dir.join(&manifest.file);
        let Ok(relative) = parquet.strip_prefix(root) else {
            continue;
        };
        if relative.to_str().is_some_and(|r| registered.contains(r)) {
            continue;
        }
        // The data file goes first, so a stop in between leaves a manifest the next sweep finds.
        move_file(&parquet, &target.join(relative))?;
        if let Ok(manifest_relative) = manifest_path.strip_prefix(root) {
            move_file(&manifest_path, &target.join(manifest_relative))?;
        }
        report.segments += 1;
    }
    let inprogress = root.join(INPROGRESS_DIR);
    let prefixes = [
        format!("{writer_id}-"),
        format!("part-{writer_id}-"),
        format!("late-{writer_id}-"),
    ];
    match fs::read_dir(&inprogress) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry.map_err(|e| io("cannot list", &inprogress, &e))?;
                let name = entry.file_name();
                if name
                    .to_str()
                    .is_some_and(|n| prefixes.iter().any(|p| n.starts_with(p.as_str())))
                    && move_file(&entry.path(), &target.join(INPROGRESS_DIR).join(&name))?
                {
                    report.temp_files += 1;
                }
            }
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => return Err(io("cannot list", &inprogress, &e)),
    }
    Ok(report)
}
