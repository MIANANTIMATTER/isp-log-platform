//! Startup reconciliation between disk and catalog (spec 6.4, ADR 0017). **It never deletes a file
//! or a catalog row.** By default it only reports. With `apply` it registers verified segments and
//! moves damaged ones out of search.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use postgres::Client;
use segment_writer::manifest::{INPROGRESS_DIR, MANIFEST_SUFFIX, SUPERSEDED_DIR, read_manifest};
use segment_writer::{Manifest, SegmentError, verify_segment};

use crate::CatalogError;
use crate::register::{Published, RegisterOutcome, register_batch};

const MAX_WALK_DEPTH: usize = 16;
const MAX_FILES: usize = 5_000_000;
const PAGE_ROWS: i64 = 10_000;
const MAX_SAMPLES: usize = 20;
const APPLY_LOCK: i64 = 7_464_321_002;

/// How to reconcile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileOptions {
    /// Make changes. Otherwise only report.
    pub apply: bool,
    /// Re-hash every catalogued file. Slow on a large archive.
    pub verify_checksums: bool,
    /// Refuse to apply if more segments than this would leave search.
    pub max_quarantine: usize,
}

impl Default for ReconcileOptions {
    fn default() -> Self {
        Self {
            apply: false,
            verify_checksums: false,
            max_quarantine: 16,
        }
    }
}

/// What reconciliation found and did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    /// Findings per kind.
    pub counts: BTreeMap<&'static str, u64>,
    /// A bounded sample of relative paths per kind.
    pub samples: BTreeMap<&'static str, Vec<String>>,
    /// Rows in the catalog.
    pub catalog_rows: u64,
    /// Manifests on disk.
    pub manifests: u64,
    /// True if changes were allowed.
    pub applied: bool,
    /// Segments registered by this run.
    pub registered: u64,
    /// Segments moved out of search by this run.
    pub quarantined: u64,
    /// Segments returned to search by this run.
    pub restored: u64,
}

impl ReconcileReport {
    fn add(&mut self, kind: &'static str, path: &str) {
        *self.counts.entry(kind).or_default() += 1;
        let sample = self.samples.entry(kind).or_default();
        if sample.len() < MAX_SAMPLES {
            sample.push(path.to_owned());
        }
    }

    /// How many findings of this kind were seen.
    #[must_use]
    pub fn count(&self, kind: &str) -> u64 {
        self.counts.get(kind).copied().unwrap_or(0)
    }

    /// True if a person still needs to look at something.
    #[must_use]
    pub fn needs_attention(&self) -> bool {
        self.counts
            .keys()
            .any(|kind| !(self.applied && matches!(*kind, "unregistered" | "recoverable")))
    }

    /// A printable summary. It holds counts and segment paths only.
    #[must_use]
    pub fn text(&self) -> String {
        let mut out = format!(
            "catalog_rows={} manifests={} mode={}\n",
            self.catalog_rows,
            self.manifests,
            if self.applied { "apply" } else { "report-only" }
        );
        if self.applied {
            out.push_str(&format!(
                "registered={} quarantined={} restored={}\n",
                self.registered, self.quarantined, self.restored
            ));
        }
        if self.counts.is_empty() {
            out.push_str("no findings\n");
        }
        for (kind, count) in &self.counts {
            out.push_str(&format!("{kind}={count}\n"));
            for path in self.samples.get(kind).into_iter().flatten() {
                out.push_str(&format!("  {path}\n"));
            }
        }
        out
    }
}

#[derive(Default)]
struct Disk {
    temp: Vec<String>,
    parquet: BTreeSet<String>,
    manifests: BTreeMap<String, PathBuf>,
    files: usize,
}

fn io(context: &str, path: &Path, e: impl std::fmt::Display) -> CatalogError {
    CatalogError::Io(format!("{context} {}: {e}", path.display()))
}

fn relative(root: &Path, path: &Path) -> Result<String, CatalogError> {
    path.strip_prefix(root)
        .ok()
        .and_then(Path::to_str)
        .map(str::to_owned)
        .ok_or_else(|| CatalogError::Invalid(format!("unusable path {}", path.display())))
}

fn walk(
    root: &Path,
    dir: &Path,
    depth: usize,
    temp: bool,
    disk: &mut Disk,
) -> Result<(), CatalogError> {
    if depth > MAX_WALK_DEPTH {
        return Err(CatalogError::Invalid(format!(
            "{} is nested too deeply",
            dir.display()
        )));
    }
    for entry in fs::read_dir(dir).map_err(|e| io("cannot list", dir, e))? {
        let entry = entry.map_err(|e| io("cannot list", dir, e))?;
        let path = entry.path();
        let kind = entry.file_type().map_err(|e| io("cannot read", &path, e))?;
        if kind.is_dir() {
            if entry.file_name() == SUPERSEDED_DIR {
                continue; // Kept as evidence. Never registered and never searchable.
            }
            let is_temp = temp || entry.file_name() == INPROGRESS_DIR;
            walk(root, &path, depth + 1, is_temp, disk)?;
            continue;
        }
        if !kind.is_file() {
            continue; // Symlinks are never followed or trusted as evidence.
        }
        disk.files += 1;
        if disk.files > MAX_FILES {
            return Err(CatalogError::Invalid(format!(
                "more than {MAX_FILES} files under {}",
                root.display()
            )));
        }
        let rel = relative(root, &path)?;
        if temp {
            disk.temp.push(rel);
        } else if let Some(stem) = rel.strip_suffix(MANIFEST_SUFFIX) {
            disk.manifests.insert(format!("{stem}.parquet"), path);
        } else if rel.ends_with(".parquet") {
            disk.parquet.insert(rel);
        }
    }
    Ok(())
}

struct Row {
    id: String,
    path: String,
    sha256: String,
    size: i64,
    rows: i64,
    time_min: i64,
    time_max: i64,
    published: bool,
}

fn load_rows(client: &mut Client) -> Result<Vec<Row>, CatalogError> {
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = client.query(
            "SELECT segment_id::text, relative_path, sha256, size_bytes, row_count,
                    event_time_min_ns, event_time_max_ns, status
             FROM isp_catalog.segments
             WHERE relative_path > $1
             ORDER BY relative_path
             LIMIT $2",
            &[&after, &PAGE_ROWS],
        )?;
        for row in &page {
            let status: String = row.try_get(7)?;
            out.push(Row {
                id: row.try_get(0)?,
                path: row.try_get(1)?,
                sha256: row.try_get(2)?,
                size: row.try_get(3)?,
                rows: row.try_get(4)?,
                time_min: row.try_get(5)?,
                time_max: row.try_get(6)?,
                published: status == "published",
            });
        }
        match out.last() {
            Some(last) if page.len() as i64 == PAGE_ROWS => after.clone_from(&last.path),
            _ => return Ok(out),
        }
    }
}

fn segment_io(e: &SegmentError) -> CatalogError {
    CatalogError::Io(e.to_string())
}

fn agrees(row: &Row, m: &Manifest) -> bool {
    m.sha256 == row.sha256
        && i64::try_from(m.size_bytes).is_ok_and(|v| v == row.size)
        && i64::try_from(m.row_count).is_ok_and(|v| v == row.rows)
        && m.event_time_min_nanos == row.time_min
        && m.event_time_max_nanos == row.time_max
}

/// The reason a catalogued segment cannot be trusted, if any. Read errors are returned, because a
/// transient I/O problem must never take evidence out of search.
fn problem(
    root: &Path,
    row: &Row,
    disk: &Disk,
    deep: bool,
) -> Result<Option<&'static str>, CatalogError> {
    let Some(manifest_path) = disk.manifests.get(&row.path) else {
        return Ok(Some("missing_file"));
    };
    if !disk.parquet.contains(&row.path) {
        return Ok(Some("missing_file"));
    }
    let parquet = root.join(&row.path);
    let size = fs::metadata(&parquet)
        .map_err(|e| io("cannot read", &parquet, e))?
        .len();
    if i64::try_from(size).ok() != Some(row.size) {
        return Ok(Some("size_mismatch"));
    }
    let manifest = match read_manifest(manifest_path) {
        Ok(m) => m,
        Err(SegmentError::Verification(_)) => return Ok(Some("manifest_mismatch")),
        Err(e) => return Err(segment_io(&e)),
    };
    if !agrees(row, &manifest) {
        return Ok(Some("manifest_mismatch"));
    }
    if deep {
        match verify_segment(manifest_path) {
            Ok(_) => {}
            Err(SegmentError::Verification(_)) => return Ok(Some("checksum_mismatch")),
            Err(e) => return Err(segment_io(&e)),
        }
    }
    Ok(None)
}

fn set_status(
    client: &mut Client,
    quarantine: &[(String, &'static str)],
    restore: &[String],
) -> Result<(u64, u64), CatalogError> {
    let mut tx = client.transaction()?;
    let (mut moved, mut back) = (0, 0);
    for (id, reason) in quarantine {
        moved += tx.execute(
            "UPDATE isp_catalog.segments
             SET status = 'quarantined', status_reason = $2, status_changed_at = now()
             WHERE segment_id = $1::text::uuid AND status = 'published'",
            &[id, reason],
        )?;
    }
    for id in restore {
        back += tx.execute(
            "UPDATE isp_catalog.segments
             SET status = 'published', status_reason = NULL, status_changed_at = now()
             WHERE segment_id = $1::text::uuid AND status = 'quarantined'",
            &[id],
        )?;
    }
    tx.commit()?;
    Ok((moved, back))
}

fn inspect(
    client: &mut Client,
    root: &Path,
    options: &ReconcileOptions,
) -> Result<ReconcileReport, CatalogError> {
    let meta = fs::metadata(root).map_err(|e| io("cannot read data root", root, e))?;
    if !meta.is_dir() {
        return Err(CatalogError::Config(format!(
            "data root {} is not a directory",
            root.display()
        )));
    }
    let mut disk = Disk::default();
    walk(root, root, 0, false, &mut disk)?;
    let rows = load_rows(client)?;
    let mut report = ReconcileReport {
        catalog_rows: rows.len() as u64,
        manifests: disk.manifests.len() as u64,
        applied: options.apply,
        ..ReconcileReport::default()
    };
    for path in &disk.temp {
        report.add("temp_file", path);
    }
    for path in &disk.parquet {
        if !disk.manifests.contains_key(path) {
            report.add("orphan_parquet", path);
        }
    }
    for path in disk.manifests.keys() {
        if !disk.parquet.contains(path) {
            report.add("manifest_without_file", path);
        }
    }

    let (mut to_quarantine, mut to_restore) = (Vec::new(), Vec::new());
    for row in &rows {
        if row.published {
            if let Some(reason) = problem(root, row, &disk, options.verify_checksums)? {
                report.add(reason, &row.path);
                to_quarantine.push((row.id.clone(), reason));
            }
        } else if problem(root, row, &disk, true)?.is_none() {
            report.add("recoverable", &row.path);
            to_restore.push(row.id.clone());
        } else {
            report.add("still_quarantined", &row.path);
        }
    }

    let known: BTreeSet<&str> = rows.iter().map(|r| r.path.as_str()).collect();
    let mut candidates = Vec::new();
    for (path, manifest_path) in &disk.manifests {
        if known.contains(path.as_str()) || !disk.parquet.contains(path) {
            continue;
        }
        let verified = match verify_segment(manifest_path) {
            Ok(m) => m,
            Err(SegmentError::Verification(_)) => {
                report.add("invalid_segment", path);
                continue;
            }
            Err(e) => return Err(segment_io(&e)),
        };
        if verified.checkpointed {
            // Its rows are replayed from the last checkpoint, so registering it would duplicate them.
            report.add("uncommitted_checkpoint", path);
            continue;
        }
        match Published::load(root, manifest_path, &verified) {
            Ok(item) if item.relative_path == *path => {
                report.add("unregistered", path);
                candidates.push(item);
            }
            Ok(_) | Err(CatalogError::Invalid(_)) => report.add("invalid_segment", path),
            Err(e) => return Err(e),
        }
    }

    if !options.apply {
        return Ok(report);
    }
    // An unmounted volume looks exactly like "every file vanished".
    if !rows.is_empty() && disk.manifests.is_empty() {
        return Err(CatalogError::Refused(format!(
            "the catalog has {} segments but {} holds none; is the volume mounted? Nothing was changed",
            rows.len(),
            root.display()
        )));
    }
    if to_quarantine.len() > options.max_quarantine {
        return Err(CatalogError::Refused(format!(
            "{} segments would leave search, above the limit of {}. Nothing was changed",
            to_quarantine.len(),
            options.max_quarantine
        )));
    }
    let (moved, back) = set_status(client, &to_quarantine, &to_restore)?;
    report.quarantined = moved;
    report.restored = back;
    for (item, outcome) in candidates.iter().zip(register_batch(client, &candidates)?) {
        match outcome {
            RegisterOutcome::Registered => report.registered += 1,
            RegisterOutcome::AlreadyRegistered => {}
            RegisterOutcome::DuplicateInputRange => {
                report.add("duplicate_input_range", &item.relative_path);
            }
        }
    }
    Ok(report)
}

/// Compares disk and catalog. Never deletes anything.
///
/// # Errors
/// Fails on I/O or database errors, and refuses changes that look like an unmounted volume.
pub fn reconcile(
    client: &mut Client,
    root: &Path,
    options: &ReconcileOptions,
) -> Result<ReconcileReport, CatalogError> {
    if !options.apply {
        return inspect(client, root, options);
    }
    let locked: bool = client
        .query_one("SELECT pg_try_advisory_lock($1)", &[&APPLY_LOCK])?
        .try_get(0)?;
    if !locked {
        return Err(CatalogError::Refused(
            "another reconciliation is running".to_owned(),
        ));
    }
    let result = inspect(client, root, options);
    let unlocked = client.query_one("SELECT pg_advisory_unlock($1)", &[&APPLY_LOCK]);
    let report = result?;
    unlocked?;
    Ok(report)
}
