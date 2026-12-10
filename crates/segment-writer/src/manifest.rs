//! Segment manifests, verification and reading.
//!
//! The manifest is the commit record: a Parquet file without one is an unpublished orphan. Step 1.5
//! registers these same fields in the PostgreSQL catalog.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Read;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use arrow_array::{Array, TimestampNanosecondArray};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::file::statistics::Statistics;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use common::canonical::v1::CanonicalEvent;

use crate::SegmentError;
use crate::schema::{self, MIN_READABLE_FORMAT_VERSION, SEGMENT_FORMAT_VERSION, TIME_COLUMN};

/// Manifest file suffix.
pub const MANIFEST_SUFFIX: &str = ".manifest.json";
/// Directory for files that are not published yet.
pub const INPROGRESS_DIR: &str = ".inprogress";
/// Segments from a checkpoint that never committed. Kept as evidence and never searchable.
pub const SUPERSEDED_DIR: &str = ".superseded";
const MAX_WALK_DEPTH: usize = 16;

/// The offsets of one input stream covered by a segment.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct InputRange {
    /// Ingest stream.
    pub stream: String,
    /// Lowest position.
    pub first_position: u64,
    /// Highest position.
    pub last_position: u64,
    /// Rows from this stream.
    pub rows: u64,
}

/// What is known about a published segment.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    /// Segment column-layout version.
    pub segment_format_version: u32,
    /// Canonical schema version.
    pub schema_version: u32,
    /// Parquet file name, in the same directory.
    pub file: String,
    /// SHA-256 of the Parquet file, in lowercase hex.
    pub sha256: String,
    /// File size in bytes.
    pub size_bytes: u64,
    /// Rows in the file.
    pub row_count: u64,
    /// Row groups in the file.
    pub row_groups: u64,
    /// Owning tenant.
    pub tenant_id: String,
    /// Event type path name.
    pub event_type: String,
    /// Window start, RFC 3339 UTC.
    pub window_start: String,
    /// Window start in seconds since the epoch.
    pub window_start_seconds: i64,
    /// Window length.
    pub window_minutes: u32,
    /// True for a late-data segment (ADR 0011).
    pub late: bool,
    /// Earliest event time, in nanoseconds since the epoch.
    pub event_time_min_nanos: i64,
    /// Latest event time, in nanoseconds since the epoch.
    pub event_time_max_nanos: i64,
    /// Compression codec.
    pub codec: String,
    /// Zstd level.
    pub zstd_level: i32,
    /// Writer that produced the file.
    pub writer_id: String,
    /// Writer sequence number.
    pub sequence: u64,
    /// `parser_id@parser_version` values in the file.
    pub parser_versions: Vec<String>,
    /// Input offsets covered.
    pub input_ranges: Vec<InputRange>,
    /// Bytes of the original log lines in this file.
    pub raw_log_bytes: u64,
    /// Compressed bytes per column.
    pub column_bytes: BTreeMap<String, u64>,
    /// True if only a checkpoint transaction may register this segment (ADR 0021).
    #[serde(default)]
    pub checkpointed: bool,
    /// The file's page-index region and its SHA-256 (ADR 0012, step 5). `None` for segments written
    /// before part 2.2b, and for a file without a page index.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_index: Option<PageIndexRegion>,
}

/// The bytes of a Parquet file that hold its page index: every column index and offset index, which the
/// writer puts together between the last row group and the footer. Parquet has no checksum over them, so a
/// damaged min/max could prune a page that holds a match; search checks this hash before it trusts the page
/// index (ADR 0012, step 5).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PageIndexRegion {
    /// First byte of the region in the file.
    pub offset: u64,
    /// Length of the region in bytes.
    pub length: u64,
    /// SHA-256 of the region's bytes, in lowercase hex.
    pub sha256: String,
}

/// Facts read back from a Parquet file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileFacts {
    /// Rows in the file.
    pub rows: u64,
    /// Row groups in the file.
    pub row_groups: u64,
    /// Earliest event time.
    pub time_min: i64,
    /// Latest event time.
    pub time_max: i64,
    /// Compressed bytes per column.
    pub column_bytes: BTreeMap<String, u64>,
}

fn io(context: &str, path: &Path, e: impl std::fmt::Display) -> SegmentError {
    SegmentError::Io(format!("{context} {}: {e}", path.display()))
}

fn verify_error(path: &Path, what: &str) -> SegmentError {
    SegmentError::Verification(format!("{}: {what}", path.display()))
}

/// Re-opens a Parquet file and reads its row count, time bounds and column sizes.
///
/// # Errors
/// Fails if the file is unreadable or has no rows.
pub fn inspect_parquet(path: &Path) -> Result<FileFacts, SegmentError> {
    let file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| verify_error(path, &format!("unreadable Parquet: {e}")))?;
    let metadata = builder.metadata().clone();
    let mut column_bytes: BTreeMap<String, u64> = BTreeMap::new();
    for group in metadata.row_groups() {
        for column in group.columns() {
            *column_bytes
                .entry(column.column_path().string())
                .or_default() += u64::try_from(column.compressed_size()).unwrap_or(0);
        }
    }
    let mask = ProjectionMask::columns(builder.parquet_schema(), [TIME_COLUMN]);
    let reader = builder
        .with_projection(mask)
        .build()
        .map_err(|e| verify_error(path, &format!("cannot read: {e}")))?;
    let (mut rows, mut min, mut max) = (0u64, i64::MAX, i64::MIN);
    for batch in reader {
        let batch = batch.map_err(|e| verify_error(path, &format!("corrupt data: {e}")))?;
        let times = batch
            .column_by_name(TIME_COLUMN)
            .and_then(|c| c.as_any().downcast_ref::<TimestampNanosecondArray>())
            .ok_or_else(|| verify_error(path, "event time column is missing"))?;
        if times.null_count() > 0 {
            return Err(verify_error(path, "event time has nulls"));
        }
        rows += times.len() as u64;
        for value in times.values() {
            min = min.min(*value);
            max = max.max(*value);
        }
    }
    if rows == 0 {
        return Err(verify_error(path, "file has no rows"));
    }
    Ok(FileFacts {
        rows,
        row_groups: metadata.num_row_groups() as u64,
        time_min: min,
        time_max: max,
        column_bytes,
    })
}

/// Address columns whose value ranges are recorded for pruning.
pub const IP_RANGE_COLUMNS: [&str; 4] = ["public_ip", "private_ip", "source_ip", "destination_ip"];
const IP_BYTES: usize = 16;

/// The exact range of one address column in a file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IpRange {
    /// Column name.
    pub column: String,
    /// Smallest address, as 16 bytes.
    pub min: Vec<u8>,
    /// Largest address, as 16 bytes.
    pub max: Vec<u8>,
}

/// Reads address ranges from the Parquet footer, without scanning rows. A column is left out if
/// any row group lacks exact statistics, so a missing range means "cannot prune", never "no
/// addresses".
///
/// # Errors
/// Fails if the file is unreadable.
pub fn ip_ranges(path: &Path) -> Result<Vec<IpRange>, SegmentError> {
    let file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| verify_error(path, &format!("unreadable Parquet: {e}")))?;
    let metadata = builder.metadata();
    let mut out = Vec::with_capacity(IP_RANGE_COLUMNS.len());
    'columns: for name in IP_RANGE_COLUMNS {
        let mut range: Option<(Vec<u8>, Vec<u8>)> = None;
        for group in metadata.row_groups() {
            let Some(column) = group
                .columns()
                .iter()
                .find(|c| c.column_path().string() == name)
            else {
                continue 'columns;
            };
            let Some(Statistics::FixedLenByteArray(stats)) = column.statistics() else {
                continue 'columns;
            };
            match (stats.min_bytes_opt(), stats.max_bytes_opt()) {
                (Some(min), Some(max))
                    if stats.min_is_exact()
                        && stats.max_is_exact()
                        && min.len() == IP_BYTES
                        && max.len() == IP_BYTES =>
                {
                    range = Some(match range.take() {
                        Some((low, high)) => (low.min(min.to_vec()), high.max(max.to_vec())),
                        None => (min.to_vec(), max.to_vec()),
                    });
                }
                (None, None) if stats.null_count_opt() == u64::try_from(group.num_rows()).ok() => {}
                _ => continue 'columns,
            }
        }
        if let Some((min, max)) = range {
            out.push(IpRange {
                column: name.to_owned(),
                min,
                max,
            });
        }
    }
    Ok(out)
}

/// The receive-time column, whose footer bounds tell range reconciliation which files to read (ADR 0024).
pub const RECEIVE_TIME_COLUMN: &str = "receive_time_utc";

/// Smallest and largest receive time of a file, in nanoseconds, from the Parquet footer and without scanning
/// rows (Step 1.10e1, ADR 0024). `None` if any row group lacks exact statistics, which means "read this file",
/// never "no rows".
///
/// # Errors
/// Fails if the file is unreadable.
pub fn receive_time_range(path: &Path) -> Result<Option<(i64, i64)>, SegmentError> {
    let file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| verify_error(path, &format!("unreadable Parquet: {e}")))?;
    let mut range: Option<(i64, i64)> = None;
    for group in builder.metadata().row_groups() {
        let Some(column) = group
            .columns()
            .iter()
            .find(|c| c.column_path().string() == RECEIVE_TIME_COLUMN)
        else {
            return Ok(None);
        };
        let Some(Statistics::Int64(stats)) = column.statistics() else {
            return Ok(None);
        };
        match (stats.min_opt(), stats.max_opt()) {
            (Some(min), Some(max))
                if stats.min_is_exact() && stats.max_is_exact() && min <= max =>
            {
                range = Some(match range {
                    Some((low, high)) => (low.min(*min), high.max(*max)),
                    None => (*min, *max),
                });
            }
            _ => return Ok(None),
        }
    }
    Ok(range)
}

/// The page-index region of a file from its footer: from the first column or offset index to the end of the
/// last. `None` if no column chunk has either.
///
/// # Errors
/// A region that is not inside the file, or index offsets and lengths that are negative.
pub fn page_index_bounds(
    metadata: &ParquetMetaData,
    file_length: u64,
) -> Result<Option<(u64, u64)>, String> {
    let mut bounds: Option<(u64, u64)> = None;
    for group in metadata.row_groups() {
        for column in group.columns() {
            let parts = [
                (column.column_index_offset(), column.column_index_length()),
                (column.offset_index_offset(), column.offset_index_length()),
            ];
            for (offset, length) in parts {
                let (Some(offset), Some(length)) = (offset, length) else {
                    continue;
                };
                let (Ok(start), Ok(length)) = (u64::try_from(offset), u64::try_from(length)) else {
                    return Err("a page index has a negative offset or length".to_owned());
                };
                let end = start
                    .checked_add(length)
                    .ok_or_else(|| "a page index ends past the largest file size".to_owned())?;
                bounds = Some(match bounds {
                    Some((low, high)) => (low.min(start), high.max(end)),
                    None => (start, end),
                });
            }
        }
    }
    match bounds {
        // The footer's length and magic take the last 8 bytes.
        Some((_, end)) if end > file_length.saturating_sub(8) => {
            Err("the page index runs into the footer or past the file".to_owned())
        }
        Some((start, end)) => Ok(Some((start, end - start))),
        None => Ok(None),
    }
}

/// SHA-256 of bytes, in lowercase hex.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
    hex(&Sha256::digest(data))
}

fn hex(digest: &[u8]) -> String {
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

/// Reads a file's footer, finds its page-index region and hashes it (ADR 0012, step 5).
///
/// # Errors
/// An unreadable file or footer, or a region outside the file.
pub fn page_index_region(path: &Path) -> Result<Option<PageIndexRegion>, SegmentError> {
    let file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let length = file
        .metadata()
        .map_err(|e| io("cannot read", path, e))?
        .len();
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .map_err(|e| verify_error(path, &format!("unreadable Parquet footer: {e}")))?;
    let Some((offset, size)) =
        page_index_bounds(&metadata, length).map_err(|e| verify_error(path, &e))?
    else {
        return Ok(None);
    };
    let mut bytes =
        vec![0u8; usize::try_from(size).map_err(|_| verify_error(path, "page index too large"))?];
    file.read_exact_at(&mut bytes, offset)
        .map_err(|e| io("cannot read the page index of", path, e))?;
    Ok(Some(PageIndexRegion {
        offset,
        length: size,
        sha256: sha256_hex(&bytes),
    }))
}

/// SHA-256 of a file, in lowercase hex, read with a bounded buffer.
///
/// # Errors
/// Returns read errors.
pub fn sha256_file(path: &Path) -> Result<String, SegmentError> {
    let mut file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 20];
    loop {
        let n = file
            .read(&mut buffer)
            .map_err(|e| io("cannot read", path, e))?;
        if n == 0 {
            break;
        }
        hasher.update(buffer.get(..n).unwrap_or_default());
    }
    Ok(hex(&hasher.finalize()))
}

/// Lists published manifests under `root`, sorted. In-progress files are never included.
///
/// # Errors
/// Returns directory-read errors.
pub fn list_manifests(root: &Path) -> Result<Vec<PathBuf>, SegmentError> {
    let mut found = Vec::new();
    walk(root, 0, &mut found)?;
    found.sort();
    Ok(found)
}

fn walk(dir: &Path, depth: usize, found: &mut Vec<PathBuf>) -> Result<(), SegmentError> {
    if depth > MAX_WALK_DEPTH {
        return Ok(());
    }
    for entry in fs::read_dir(dir).map_err(|e| io("cannot list", dir, e))? {
        let entry = entry.map_err(|e| io("cannot list", dir, e))?;
        let path = entry.path();
        let kind = entry.file_type().map_err(|e| io("cannot read", &path, e))?;
        if kind.is_dir() {
            if entry.file_name() != INPROGRESS_DIR && entry.file_name() != SUPERSEDED_DIR {
                walk(&path, depth + 1, found)?;
            }
        } else if kind.is_file()
            && path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(MANIFEST_SUFFIX))
        {
            found.push(path);
        }
    }
    Ok(())
}

/// Reads a manifest.
///
/// # Errors
/// Fails if it is unreadable or invalid.
pub fn read_manifest(path: &Path) -> Result<Manifest, SegmentError> {
    let text = fs::read_to_string(path).map_err(|e| io("cannot read", path, e))?;
    serde_json::from_str(&text).map_err(|_| verify_error(path, "invalid manifest"))
}

/// Checks a published segment against its manifest: checksum, size, rows and time bounds.
///
/// # Errors
/// `Verification` if anything differs.
pub fn verify_segment(manifest_path: &Path) -> Result<Manifest, SegmentError> {
    let manifest = read_manifest(manifest_path)?;
    if !(MIN_READABLE_FORMAT_VERSION..=SEGMENT_FORMAT_VERSION)
        .contains(&manifest.segment_format_version)
    {
        return Err(verify_error(manifest_path, "unsupported segment format"));
    }
    if manifest.file.contains('/') || manifest.file.contains("..") {
        return Err(verify_error(manifest_path, "invalid file name in manifest"));
    }
    let parquet = manifest_path
        .parent()
        .ok_or_else(|| verify_error(manifest_path, "manifest has no directory"))?
        .join(&manifest.file);
    let size = fs::metadata(&parquet)
        .map_err(|e| io("cannot read", &parquet, e))?
        .len();
    if size != manifest.size_bytes {
        return Err(verify_error(&parquet, "size differs from the manifest"));
    }
    if sha256_file(&parquet)? != manifest.sha256 {
        return Err(verify_error(&parquet, "checksum differs from the manifest"));
    }
    if manifest.page_index.is_some() && page_index_region(&parquet)? != manifest.page_index {
        return Err(verify_error(
            &parquet,
            "page index region differs from the manifest",
        ));
    }
    let facts = inspect_parquet(&parquet)?;
    if facts.rows != manifest.row_count {
        return Err(verify_error(
            &parquet,
            "row count differs from the manifest",
        ));
    }
    if facts.time_min != manifest.event_time_min_nanos
        || facts.time_max != manifest.event_time_max_nanos
    {
        return Err(verify_error(
            &parquet,
            "time bounds differ from the manifest",
        ));
    }
    let start = manifest.window_start_seconds.saturating_mul(1_000_000_000);
    let length = i64::from(manifest.window_minutes) * 60 * 1_000_000_000;
    if facts.time_min < start || facts.time_max >= start.saturating_add(length) {
        return Err(verify_error(&parquet, "rows fall outside the window"));
    }
    Ok(manifest)
}

/// Reads every event of a Parquet segment.
///
/// # Errors
/// Fails if the file is unreadable or holds invalid values.
pub fn read_events(path: &Path) -> Result<Vec<CanonicalEvent>, SegmentError> {
    let file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| verify_error(path, &format!("cannot read: {e}")))?
        .build()
        .map_err(|e| verify_error(path, &format!("cannot read: {e}")))?;
    let mut events = Vec::new();
    for batch in reader {
        let batch = batch.map_err(|e| verify_error(path, &format!("corrupt data: {e}")))?;
        events.extend(schema::decode(&batch)?);
    }
    Ok(events)
}
