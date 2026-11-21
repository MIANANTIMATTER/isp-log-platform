//! Safe output: never overwrites, never writes into the log archive, always bounded.

use std::collections::BTreeSet;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Write};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::CliError;
use crate::input::archive_path;

/// Directories that must never receive output: each archive root, or the parent of a plain file.
#[must_use]
pub fn protected_dirs(files: &[PathBuf]) -> BTreeSet<PathBuf> {
    files
        .iter()
        .filter_map(|file| match archive_path(file) {
            Some(archive) => Some(archive.root),
            None => file.parent().map(Path::to_path_buf),
        })
        .collect()
}

/// Resolves an output path through its existing parent directory.
fn resolve(path: &Path) -> Result<PathBuf, CliError> {
    let name = path
        .file_name()
        .ok_or_else(|| CliError::Usage(format!("output {} has no file name", path.display())))?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    let parent = std::fs::canonicalize(parent).map_err(|e| {
        CliError::Io(format!(
            "output directory {} is not usable: {e}",
            parent.display()
        ))
    })?;
    Ok(parent.join(name))
}

/// Checks every output path before anything is created.
///
/// # Errors
/// Fails if an output already exists, is repeated, or lies inside a protected directory.
pub fn check_outputs(outputs: &[&Path], inputs: &[PathBuf]) -> Result<(), CliError> {
    let protected = protected_dirs(inputs);
    let mut seen = BTreeSet::new();
    for output in outputs {
        let resolved = resolve(output)?;
        if std::fs::symlink_metadata(&resolved).is_ok() {
            return Err(CliError::Usage(format!(
                "output {} already exists; refusing to overwrite it",
                resolved.display()
            )));
        }
        if let Some(dir) = protected.iter().find(|dir| resolved.starts_with(dir)) {
            return Err(CliError::Usage(format!(
                "output {} is inside the input location {}; refusing to write there",
                resolved.display(),
                dir.display()
            )));
        }
        if !seen.insert(resolved.clone()) {
            return Err(CliError::Usage(format!(
                "output {} is used twice",
                resolved.display()
            )));
        }
    }
    Ok(())
}

/// Creates a new private file. Fails if anything already exists at `path`.
///
/// # Errors
/// Returns the I/O error.
pub fn create_private(path: &Path) -> Result<File, CliError> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|e| CliError::Io(format!("cannot create {}: {e}", path.display())))
}

/// Remaining byte budget shared by all output files.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    /// Bytes still allowed.
    pub remaining: u64,
}

/// Writes one JSON document per line.
pub struct JsonlWriter {
    path: PathBuf,
    writer: BufWriter<File>,
    scratch: Vec<u8>,
    /// Records written.
    pub records: u64,
}

impl JsonlWriter {
    /// Creates the output file.
    ///
    /// # Errors
    /// Fails if the file exists or cannot be created.
    pub fn create(path: &Path) -> Result<Self, CliError> {
        Ok(Self {
            path: path.to_path_buf(),
            writer: BufWriter::with_capacity(1 << 20, create_private(path)?),
            scratch: Vec::with_capacity(4096),
            records: 0,
        })
    }

    /// Writes one record, unless that would exceed the budget.
    ///
    /// # Errors
    /// `OutputLimit` when the budget is exhausted, or an I/O error.
    pub fn write<T: Serialize>(&mut self, record: &T, budget: &mut Budget) -> Result<(), CliError> {
        self.scratch.clear();
        serde_json::to_writer(&mut self.scratch, record)
            .map_err(|e| CliError::Io(format!("cannot serialize a record: {e}")))?;
        self.scratch.push(b'\n');
        let size = self.scratch.len() as u64;
        if size > budget.remaining {
            return Err(CliError::OutputLimit(format!(
                "--max-output-mib reached while writing {}",
                self.path.display()
            )));
        }
        self.writer
            .write_all(&self.scratch)
            .map_err(|e| CliError::Io(format!("cannot write {}: {e}", self.path.display())))?;
        budget.remaining -= size;
        self.records += 1;
        Ok(())
    }

    /// Flushes to stable storage.
    ///
    /// # Errors
    /// Returns the I/O error.
    pub fn finish(self) -> Result<u64, CliError> {
        let path = self.path;
        let records = self.records;
        let file = self
            .writer
            .into_inner()
            .map_err(|e| CliError::Io(format!("cannot flush {}: {e}", path.display())))?;
        file.sync_all()
            .map_err(|e| CliError::Io(format!("cannot sync {}: {e}", path.display())))?;
        Ok(records)
    }
}
