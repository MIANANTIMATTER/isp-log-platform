//! Opening a pruned segment safely, with its row-group metadata (Phase 2 part 2.1b, ADR 0030 item 4).
//!
//! A segment's file is reached only through the catalog's relative path, and only below the data root:
//!
//! 1. **The path** is checked before any system call. It must be a plain relative path to a `.parquet` file: not
//!    absolute, no `.` or `..`, no hidden component (`.inprogress`, `.superseded`), no empty component, no control
//!    character.
//! 2. **The kernel** resolves it with `openat2(RESOLVE_BENEATH | RESOLVE_NO_MAGICLINKS)` from the data root, so
//!    neither `..` nor a symlink can lead outside it, and nothing can change between the check and the open. A
//!    symlink that stays inside the root is followed (ADR 0030); every check below still applies to what it leads to.
//! 3. **The file** must be a regular file of the catalog's size.
//! 4. **The footer** is read once, up to a configured size, and must agree with the catalog row: tenant, event type,
//!    window, late flag, schema and format versions, rows, row groups, event-time bounds and codec. Every row group
//!    needs exact event-time statistics, and every column chunk must lie inside the file's data.
//!
//! The opened file is kept, so the file that was checked is the file that is read. The full SHA-256 is checked only
//! on request (`SegmentFile::verify_sha256`): ADR 0030 leaves it to the verify and rebuild commands, and part 2.2a
//! measures what it would cost per query.

use std::collections::BTreeMap;
use std::fmt;
use std::fs::File;
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parquet::basic::Compression;
use parquet::file::FOOTER_SIZE;
use parquet::file::metadata::{
    ColumnChunkMetaData, FooterTail, KeyValue, ParquetMetaData, ParquetMetaDataReader,
};
use parquet::file::statistics::Statistics;
use rustix::fs::{Mode, OFlags, ResolveFlags};
use rustix::io::Errno;
use segment_writer::schema::{MIN_READABLE_FORMAT_VERSION, SEGMENT_FORMAT_VERSION, TIME_COLUMN};
use sha2::{Digest, Sha256};

use crate::prune::SegmentRef;

/// Default for the largest footer that is read. The writer's footers are far smaller (`docs/schema/segment-v1.md`).
pub const DEFAULT_MAX_FOOTER_BYTES: u64 = 16 * 1024 * 1024;
/// The longest relative path accepted (Linux `PATH_MAX` less its terminating NUL).
const MAX_PATH_BYTES: usize = 4095;
/// The longest path component accepted (Linux `NAME_MAX`).
const MAX_NAME_BYTES: usize = 255;
/// The magic bytes at both ends of a Parquet file.
const MAGIC: &[u8; 4] = b"PAR1";
const MAGIC_LEN: u64 = 4;
const TAIL_LEN: u64 = FOOTER_SIZE as u64;
/// Read size when hashing a whole file.
const HASH_CHUNK: usize = 1 << 20;

/// Why a segment cannot be read. A search must report it (`segment_unavailable`), never skip it silently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reason {
    /// The catalog's path is not a plain relative path to a `.parquet` file. Refused before any system call.
    UnsafePath(&'static str),
    /// The kernel refused the path: it, or a symlink on it, leads outside the data root.
    OutsideRoot,
    /// No file at the path.
    Missing,
    /// Something other than a regular file is at the path.
    NotAFile,
    /// The file could not be opened or read.
    Io(String),
    /// The file's size is not the catalog's.
    SizeDiffers {
        /// What the catalog says.
        catalog: i64,
        /// What the file has.
        file: u64,
    },
    /// The file does not start and end with the Parquet magic bytes.
    NotParquet,
    /// The footer is larger than the configured limit, so it was not read.
    FooterTooLarge {
        /// The footer's declared length.
        bytes: u64,
        /// The limit.
        limit: u64,
    },
    /// The footer cannot be decoded, or disagrees with the file itself.
    BadFooter(String),
    /// The footer disagrees with the catalog.
    FooterDiffers {
        /// What differs.
        field: &'static str,
        /// What the catalog says.
        catalog: String,
        /// What the footer says.
        footer: String,
    },
    /// The file's SHA-256 is not the catalog's. Only from [`SegmentFile::verify_sha256`].
    ChecksumDiffers,
    /// The rows a lookup reads cannot be decoded (part 2.2b2b).
    BadData(String),
}

impl Reason {
    /// Every reason's name, for metrics; [`Reason::name`] gives one of these.
    pub const NAMES: [&'static str; 12] = [
        "unsafe_path",
        "outside_root",
        "missing",
        "not_a_file",
        "io",
        "size_differs",
        "not_parquet",
        "footer_too_large",
        "bad_footer",
        "footer_differs",
        "checksum_differs",
        "bad_data",
    ];

    /// The reason's name in metrics: a fixed word, without the details.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::UnsafePath(_) => "unsafe_path",
            Self::OutsideRoot => "outside_root",
            Self::Missing => "missing",
            Self::NotAFile => "not_a_file",
            Self::Io(_) => "io",
            Self::SizeDiffers { .. } => "size_differs",
            Self::NotParquet => "not_parquet",
            Self::FooterTooLarge { .. } => "footer_too_large",
            Self::BadFooter(_) => "bad_footer",
            Self::FooterDiffers { .. } => "footer_differs",
            Self::ChecksumDiffers => "checksum_differs",
            Self::BadData(_) => "bad_data",
        }
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsafePath(why) => write!(f, "unsafe path: {why}"),
            Self::OutsideRoot => write!(f, "the path leads outside the data root"),
            Self::Missing => write!(f, "no file at the path"),
            Self::NotAFile => write!(f, "not a regular file"),
            Self::Io(error) => write!(f, "cannot read: {error}"),
            Self::SizeDiffers { catalog, file } => {
                write!(f, "the file has {file} bytes, the catalog says {catalog}")
            }
            Self::NotParquet => write!(f, "not a Parquet file"),
            Self::FooterTooLarge { bytes, limit } => {
                write!(f, "the footer has {bytes} bytes, over the limit of {limit}")
            }
            Self::BadFooter(why) => write!(f, "bad footer: {why}"),
            Self::FooterDiffers {
                field,
                catalog,
                footer,
            } => write!(
                f,
                "the footer's {field} is {footer}, the catalog says {catalog}"
            ),
            Self::ChecksumDiffers => write!(f, "the SHA-256 differs from the catalog"),
            Self::BadData(why) => write!(f, "bad data: {why}"),
        }
    }
}

/// A segment that cannot be read, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unavailable {
    /// Catalog id.
    pub segment_id: String,
    /// The catalog's path, as given.
    pub relative_path: String,
    /// Why.
    pub reason: Reason,
}

impl fmt::Display for Unavailable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "segment {} ({}) is unavailable: {}",
            self.segment_id,
            self.relative_path.escape_debug(),
            self.reason
        )
    }
}

impl std::error::Error for Unavailable {}

/// One row group of a checked segment, from its footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowGroupInfo {
    /// Position in the file.
    pub index: usize,
    /// Rows in it.
    pub rows: u64,
    /// Earliest event time in it, exact.
    pub event_time_min_ns: i64,
    /// Latest event time in it, exact.
    pub event_time_max_ns: i64,
    /// Compressed bytes of its column chunks.
    pub compressed_bytes: u64,
}

/// A segment whose path, size and footer agree with its catalog row.
#[derive(Debug)]
pub struct SegmentFile {
    /// The catalog row it was checked against.
    pub segment: SegmentRef,
    /// Where it is, for messages. Reads go through `file`, never through this path again.
    pub path: PathBuf,
    /// The open file that was checked.
    pub file: File,
    /// Its decoded footer.
    pub metadata: Arc<ParquetMetaData>,
    /// Bytes of the footer that were read.
    pub footer_bytes: u64,
    /// Its row groups, in file order.
    pub row_groups: Vec<RowGroupInfo>,
}

impl SegmentFile {
    /// Reads the whole file and compares its SHA-256 with the catalog's.
    ///
    /// # Errors
    /// `ChecksumDiffers` if it differs, `Io` if the file cannot be read.
    pub fn verify_sha256(&self) -> Result<(), Unavailable> {
        self.verify_sha256_paced(&mut |_| true).map(|_| ())
    }

    /// [`Self::verify_sha256`], calling `pace` with the bytes of each chunk after hashing it, so a periodic check
    /// can keep to a rate (part 2.2b3). `pace` returns whether to go on: `false` stops at once, and the answer is
    /// `Ok(false)`, which says nothing about the file (part 2.3b3, so stopping `isp-search` never waits for a whole
    /// file). `Ok(true)` means the whole file matches the catalog.
    ///
    /// # Errors
    /// As [`Self::verify_sha256`].
    pub fn verify_sha256_paced(
        &self,
        pace: &mut dyn FnMut(u64) -> bool,
    ) -> Result<bool, Unavailable> {
        let fail = |reason| unavailable(&self.segment, reason);
        let mut hasher = Sha256::new();
        let mut buffer = vec![0u8; HASH_CHUNK];
        let mut offset = 0u64;
        loop {
            let n = match self.file.read_at(&mut buffer, offset) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(fail(Reason::Io(e.to_string()))),
            };
            hasher.update(buffer.get(..n).unwrap_or_default());
            offset += n as u64;
            if !pace(n as u64) {
                return Ok(false);
            }
        }
        let mut hex = String::with_capacity(64);
        for byte in hasher.finalize() {
            hex.push_str(&format!("{byte:02x}"));
        }
        if hex == self.segment.sha256 && i64::try_from(offset).ok() == Some(self.segment.size_bytes)
        {
            Ok(true)
        } else {
            Err(fail(Reason::ChecksumDiffers))
        }
    }
}

/// The directory that holds every segment, opened once (for example once per search).
#[derive(Debug)]
pub struct DataRoot {
    dir: OwnedFd,
    path: PathBuf,
    max_footer_bytes: u64,
}

impl DataRoot {
    /// Opens the data root. The root itself may be a symlink; nothing below it may lead outside it.
    ///
    /// # Errors
    /// If it is not a directory that can be opened.
    pub fn open(path: &Path, max_footer_bytes: u64) -> io::Result<Self> {
        let dir = rustix::fs::open(
            path,
            OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        Ok(Self {
            dir,
            path: path.to_path_buf(),
            max_footer_bytes,
        })
    }

    /// Opens a pruned segment and checks it against its catalog row.
    ///
    /// # Errors
    /// [`Unavailable`] with the reason.
    pub fn open_segment(&self, segment: &SegmentRef) -> Result<SegmentFile, Unavailable> {
        let fail = |reason| unavailable(segment, reason);
        check_relative_path(&segment.relative_path).map_err(|why| fail(Reason::UnsafePath(why)))?;
        let fd = rustix::fs::openat2(
            &self.dir,
            segment.relative_path.as_str(),
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOCTTY | OFlags::NONBLOCK,
            Mode::empty(),
            ResolveFlags::BENEATH | ResolveFlags::NO_MAGICLINKS,
        )
        .map_err(|errno| fail(open_failure(errno)))?;
        let file = File::from(fd);
        let stat = file
            .metadata()
            .map_err(|e| fail(Reason::Io(e.to_string())))?;
        if !stat.is_file() {
            return Err(fail(Reason::NotAFile));
        }
        let size = stat.len();
        if i64::try_from(size).ok() != Some(segment.size_bytes) {
            return Err(fail(Reason::SizeDiffers {
                catalog: segment.size_bytes,
                file: size,
            }));
        }
        let (metadata, footer_bytes) =
            read_footer(&file, size, self.max_footer_bytes).map_err(fail)?;
        let row_groups =
            check_footer(segment, &metadata, size - TAIL_LEN - footer_bytes).map_err(fail)?;
        Ok(SegmentFile {
            segment: segment.clone(),
            path: self.path.join(&segment.relative_path),
            file,
            metadata: Arc::new(metadata),
            footer_bytes,
            row_groups,
        })
    }
}

/// Checks a catalog path before any system call.
///
/// # Errors
/// Why it is refused.
pub fn check_relative_path(path: &str) -> Result<(), &'static str> {
    if path.is_empty() {
        return Err("empty path");
    }
    if path.len() > MAX_PATH_BYTES {
        return Err("path too long");
    }
    if path.starts_with('/') {
        return Err("absolute path");
    }
    if path.chars().any(char::is_control) {
        return Err("control character in the path");
    }
    if !path.ends_with(".parquet") {
        return Err("not a .parquet file");
    }
    for part in path.split('/') {
        match part {
            "" => return Err("empty path component"),
            "." => return Err("'.' in the path"),
            ".." => return Err("'..' in the path"),
            _ if part.starts_with('.') => {
                return Err("hidden path component (.inprogress, .superseded)");
            }
            _ if part.len() > MAX_NAME_BYTES => return Err("path component too long"),
            _ => {}
        }
    }
    Ok(())
}

pub(crate) fn unavailable(segment: &SegmentRef, reason: Reason) -> Unavailable {
    Unavailable {
        segment_id: segment.segment_id.clone(),
        relative_path: segment.relative_path.clone(),
        reason,
    }
}

fn open_failure(errno: Errno) -> Reason {
    match errno {
        Errno::NOENT => Reason::Missing,
        Errno::XDEV => Reason::OutsideRoot,
        Errno::NOSYS => {
            Reason::Io("openat2 is not available: Linux 5.6 or later is needed".to_owned())
        }
        other => Reason::Io(io::Error::from(other).to_string()),
    }
}

/// Reads and decodes the footer, refusing one over `limit` bytes. Returns it with its length.
fn read_footer(file: &File, size: u64, limit: u64) -> Result<(ParquetMetaData, u64), Reason> {
    let io_error = |e: io::Error| Reason::Io(e.to_string());
    if size < MAGIC_LEN + TAIL_LEN {
        return Err(Reason::NotParquet);
    }
    let mut head = [0u8; 4];
    file.read_exact_at(&mut head, 0).map_err(io_error)?;
    let mut tail = [0u8; FOOTER_SIZE];
    file.read_exact_at(&mut tail, size - TAIL_LEN)
        .map_err(io_error)?;
    if &head != MAGIC {
        return Err(Reason::NotParquet);
    }
    let tail = FooterTail::try_new(&tail).map_err(|_| Reason::NotParquet)?;
    if tail.is_encrypted_footer() {
        return Err(Reason::BadFooter("encrypted footer".to_owned()));
    }
    let footer = u64::try_from(tail.metadata_length()).unwrap_or(u64::MAX);
    if footer > limit {
        return Err(Reason::FooterTooLarge {
            bytes: footer,
            limit,
        });
    }
    if footer > size - MAGIC_LEN - TAIL_LEN {
        return Err(Reason::BadFooter("longer than the file".to_owned()));
    }
    let mut buffer =
        vec![0u8; usize::try_from(footer).map_err(|_| Reason::BadFooter("too long".to_owned()))?];
    file.read_exact_at(&mut buffer, size - TAIL_LEN - footer)
        .map_err(io_error)?;
    let metadata = ParquetMetaDataReader::decode_metadata(&buffer)
        .map_err(|e| Reason::BadFooter(e.to_string()))?;
    Ok((metadata, footer))
}

/// The writer's `isp.*` footer keys. A key given twice, or without a value, is refused.
fn footer_keys(pairs: Option<&Vec<KeyValue>>) -> Result<BTreeMap<&str, &str>, Reason> {
    let mut keys = BTreeMap::new();
    for pair in pairs.map(Vec::as_slice).unwrap_or_default() {
        if !pair.key.starts_with("isp.") {
            continue;
        }
        let value = pair
            .value
            .as_deref()
            .ok_or_else(|| Reason::BadFooter(format!("{} has no value", pair.key)))?;
        if keys.insert(pair.key.as_str(), value).is_some() {
            return Err(Reason::BadFooter(format!("{} is given twice", pair.key)));
        }
    }
    Ok(keys)
}

fn differs(field: &'static str, catalog: impl ToString, footer: impl ToString) -> Reason {
    Reason::FooterDiffers {
        field,
        catalog: catalog.to_string(),
        footer: footer.to_string(),
    }
}

/// Checks the footer against the catalog row and the file. `data_end` is where the footer starts.
fn check_footer(
    segment: &SegmentRef,
    metadata: &ParquetMetaData,
    data_end: u64,
) -> Result<Vec<RowGroupInfo>, Reason> {
    let file_metadata = metadata.file_metadata();
    let keys = footer_keys(file_metadata.key_value_metadata())?;
    let identity = [
        ("isp.tenant_id", segment.tenant_id.clone()),
        ("isp.event_type", segment.event_type.clone()),
        (
            "isp.window_start_seconds",
            segment.window_start_seconds.to_string(),
        ),
        ("isp.window_minutes", segment.window_minutes.to_string()),
        ("isp.late", segment.is_late.to_string()),
        ("isp.schema_version", segment.schema_version.to_string()),
        (
            "isp.segment_format_version",
            segment.segment_format_version.to_string(),
        ),
    ];
    for (key, catalog) in identity {
        match keys.get(key) {
            Some(footer) if **footer == catalog => {}
            footer => {
                return Err(differs(
                    key,
                    catalog,
                    footer.copied().unwrap_or("(missing)"),
                ));
            }
        }
    }
    let readable = u32::try_from(segment.segment_format_version)
        .is_ok_and(|v| (MIN_READABLE_FORMAT_VERSION..=SEGMENT_FORMAT_VERSION).contains(&v));
    if !readable {
        return Err(Reason::BadFooter(format!(
            "segment format {} is not readable here ({MIN_READABLE_FORMAT_VERSION} to {SEGMENT_FORMAT_VERSION})",
            segment.segment_format_version
        )));
    }
    if i64::try_from(metadata.num_row_groups()).ok() != Some(i64::from(segment.row_groups)) {
        return Err(differs(
            "row groups",
            segment.row_groups,
            metadata.num_row_groups(),
        ));
    }
    if file_metadata.num_rows() != segment.row_count {
        return Err(differs("rows", segment.row_count, file_metadata.num_rows()));
    }
    let time = file_metadata
        .schema_descr()
        .columns()
        .iter()
        .position(|c| c.path().string() == TIME_COLUMN)
        .ok_or_else(|| Reason::BadFooter(format!("no {TIME_COLUMN} column")))?;
    let mut groups = Vec::with_capacity(metadata.num_row_groups());
    let (mut rows, mut earliest, mut latest) = (0u64, i64::MAX, i64::MIN);
    for (index, group) in metadata.row_groups().iter().enumerate() {
        let bad = |what: &str| Reason::BadFooter(format!("row group {index}: {what}"));
        let group_rows = u64::try_from(group.num_rows())
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| bad("no rows"))?;
        let (min, max) = time_range(group.columns().get(time))
            .ok_or_else(|| bad("no exact event-time statistics"))?;
        let mut bytes = 0u64;
        for column in group.columns() {
            if !codec_matches(&segment.codec, column.compression()) {
                return Err(differs(
                    "codec",
                    &segment.codec,
                    format!("{:?}", column.compression()),
                ));
            }
            let length = chunk_length(column, data_end)
                .ok_or_else(|| bad("a column chunk lies outside the file's data"))?;
            bytes = bytes.saturating_add(length);
        }
        rows = rows.saturating_add(group_rows);
        earliest = earliest.min(min);
        latest = latest.max(max);
        groups.push(RowGroupInfo {
            index,
            rows: group_rows,
            event_time_min_ns: min,
            event_time_max_ns: max,
            compressed_bytes: bytes,
        });
    }
    if i64::try_from(rows).ok() != Some(segment.row_count) {
        return Err(differs("rows in its row groups", segment.row_count, rows));
    }
    if earliest != segment.event_time_min_ns {
        return Err(differs(
            "earliest event time",
            segment.event_time_min_ns,
            earliest,
        ));
    }
    if latest != segment.event_time_max_ns {
        return Err(differs(
            "latest event time",
            segment.event_time_max_ns,
            latest,
        ));
    }
    Ok(groups)
}

/// A row group's exact event-time range, or `None` if its statistics are missing or inexact.
fn time_range(column: Option<&ColumnChunkMetaData>) -> Option<(i64, i64)> {
    match column?.statistics()? {
        Statistics::Int64(stats) if stats.min_is_exact() && stats.max_is_exact() => {
            let (min, max) = (*stats.min_opt()?, *stats.max_opt()?);
            (min <= max).then_some((min, max))
        }
        _ => None,
    }
}

/// The chunk's compressed length, if the whole chunk lies between the leading magic bytes and the footer. Computed
/// here rather than with `ColumnChunkMetaData::byte_range`, which panics on a negative offset.
fn chunk_length(column: &ColumnChunkMetaData, data_end: u64) -> Option<u64> {
    let start = u64::try_from(
        column
            .dictionary_page_offset()
            .unwrap_or(column.data_page_offset()),
    )
    .ok()?;
    let length = u64::try_from(column.compressed_size()).ok()?;
    let end = start.checked_add(length)?;
    (start >= MAGIC_LEN && end <= data_end && length > 0).then_some(length)
}

/// The writer records `zstd`; a file whose chunks use another codec is not the catalogued one.
fn codec_matches(catalog: &str, codec: Compression) -> bool {
    match catalog {
        "zstd" => matches!(codec, Compression::ZSTD(_)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::check_relative_path;

    #[test]
    fn writer_paths_pass() {
        let path = "tenant=isp-a/event_type=nat_translation/year=2026/month=11/day=18/hour=19/\
                    window_start=20261118T1920/part-w1-000001.parquet";
        assert_eq!(check_relative_path(path), Ok(()));
        assert_eq!(check_relative_path("late-w1-000002.parquet"), Ok(()));
    }

    #[test]
    fn unsafe_paths_are_refused() {
        let long_name = format!("{}.parquet", "a".repeat(250));
        let long_path = format!("{}x.parquet", "a/".repeat(2048));
        for (path, why) in [
            ("", "empty path"),
            ("/data/parquet/x.parquet", "absolute path"),
            ("a/../../etc/x.parquet", "'..' in the path"),
            ("../x.parquet", "'..' in the path"),
            ("./x.parquet", "'.' in the path"),
            ("a/./x.parquet", "'.' in the path"),
            (
                ".superseded/run-1/x.parquet",
                "hidden path component (.inprogress, .superseded)",
            ),
            (
                ".inprogress/w1-1-000001.parquet",
                "hidden path component (.inprogress, .superseded)",
            ),
            (
                "a/.parquet",
                "hidden path component (.inprogress, .superseded)",
            ),
            ("a//x.parquet", "empty path component"),
            ("a/x.parquet\0", "control character in the path"),
            ("a/x\n.parquet", "control character in the path"),
            ("a/x.parquet.tmp", "not a .parquet file"),
            ("a/x.parquet/", "not a .parquet file"),
            (long_name.as_str(), "path component too long"),
            (long_path.as_str(), "path too long"),
        ] {
            assert_eq!(check_relative_path(path), Err(why), "{path:?}");
        }
    }
}
