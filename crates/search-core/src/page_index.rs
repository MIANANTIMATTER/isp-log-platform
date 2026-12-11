//! Loading a segment's page index, checked, into a cache bounded in bytes (Phase 2 part 2.2b2a, ADR 0012 steps 4
//! to 6).
//!
//! A lookup trusts the page index's min/max values to skip pages, and Parquet has no checksum over them: a damaged
//! value could skip a page that holds a match, which would be a missing row, not a slower answer. So before a page
//! index is used:
//!
//! 1. **The catalog must have the region's hash.** A segment written before part 2.2b has none and is read with
//!    row-group statistics only, never with its unchecked page index (owner, 10 Dec 2026, decision B).
//! 2. **The footer's region must be where the catalog says,** and every sort column of every row group must have a
//!    column index and an offset index.
//! 3. **The region is read once and hashed;** it must equal the catalog's SHA-256.
//! 4. **Only the four sort columns' entries are decoded,** from the bytes already read, and checked for shape.
//!
//! Any failure is a [`Fallback`], with its reason: the segment is then read with row-group statistics, which is
//! slower and correct. A read error makes the segment unavailable, as in part 2.1b. Results, fallbacks included,
//! are kept in a [`PageIndexCache`], least recently used first out, within a byte limit.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::Cursor;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMask, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::reader::{ChunkReader, Length};
use segment_writer::manifest::{page_index_bounds, sha256_hex};

use crate::segment_file::{Reason, SegmentFile, Unavailable, unavailable};

/// The four sort columns a lookup tests, in this order (ADR 0021).
pub const SORT_COLUMNS: [&str; 4] = ["public_ip", "public_port", "protocol", "event_time_utc"];
/// The columns a search returns (part 2.3a1), the sort columns included. Their page locations (offset index) are
/// decoded too, so a search reads only the pages that hold its rows; their min/max are not needed.
pub const OUTPUT_COLUMNS: [&str; 16] = [
    "event_time_utc",
    "device_id",
    "device_hostname",
    "subscriber_ref",
    "private_ip",
    "private_port",
    "public_ip",
    "public_port",
    "destination_ip",
    "destination_port",
    "protocol",
    "event_type",
    "raw_archive_ref",
    "ingest_stream",
    "ingest_position",
    "validation_flags",
];
/// Default limit of the cache: footers and decoded page indexes of the sort columns.
pub const DEFAULT_CACHE_BYTES: u64 = 256 * 1024 * 1024;
/// Default limit on one page-index region that is read and hashed. A production file's region is about 7.3 MB
/// (part 2.2a2a); a larger one is not read.
pub const DEFAULT_MAX_REGION_BYTES: u64 = 64 * 1024 * 1024;
/// What a cached fallback counts against the limit: it holds no index.
const FALLBACK_ENTRY_BYTES: u64 = 256;

/// Why a segment is read with row-group statistics instead of its page index. Every one is counted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Fallback {
    /// The catalog has no hash of its page-index region: it was written before part 2.2b (decision B).
    NoRegionHash,
    /// The footer has no page index, or a sort column of a row group lacks its column or offset index.
    NoPageIndex,
    /// The footer's page-index region is not the one the catalog recorded.
    RegionDiffers,
    /// The region is larger than the configured limit, so it is not read.
    RegionTooLarge,
    /// The region's bytes do not hash to the catalog's SHA-256.
    ChecksumDiffers,
    /// The region hashes correctly, but its entries cannot be decoded or do not fit the row groups.
    Undecodable,
}

impl Fallback {
    /// Every reason, for metrics.
    pub const ALL: [Self; 6] = [
        Self::NoRegionHash,
        Self::NoPageIndex,
        Self::RegionDiffers,
        Self::RegionTooLarge,
        Self::ChecksumDiffers,
        Self::Undecodable,
    ];

    /// Its name in reports and metrics.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::NoRegionHash => "no_region_hash",
            Self::NoPageIndex => "no_page_index",
            Self::RegionDiffers => "region_differs",
            Self::RegionTooLarge => "region_too_large",
            Self::ChecksumDiffers => "checksum_differs",
            Self::Undecodable => "undecodable",
        }
    }
}

impl fmt::Display for Fallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What a lookup may use for one segment.
#[derive(Debug, Clone)]
pub enum PageIndexState {
    /// The checked page index: the segment's footer with the sort columns' column and offset indexes attached.
    Checked(Arc<ParquetMetaData>),
    /// Row-group statistics only, and why.
    Fallback(Fallback),
}

impl PageIndexState {
    /// The fallback reason, if any.
    #[must_use]
    pub const fn fallback(&self) -> Option<Fallback> {
        match self {
            Self::Checked(_) => None,
            Self::Fallback(reason) => Some(*reason),
        }
    }
}

/// The leaf columns of the four sort columns, in [`SORT_COLUMNS`] order.
///
/// # Errors
/// The name of a missing column.
pub fn sort_columns(metadata: &ParquetMetaData) -> Result<[usize; 4], &'static str> {
    let schema = metadata.file_metadata().schema_descr();
    let mut out = [0; 4];
    for (slot, name) in out.iter_mut().zip(SORT_COLUMNS) {
        *slot = schema
            .columns()
            .iter()
            .position(|c| c.path().string() == name)
            .ok_or(name)?;
    }
    Ok(out)
}

/// Serves the page-index region from memory to the Parquet decoder; anything outside it is refused, so decoding
/// cannot read bytes that were not hashed.
struct RegionReader {
    start: u64,
    bytes: Bytes,
    file_length: u64,
}

impl RegionReader {
    fn slice(&self, start: u64, length: u64) -> parquet::errors::Result<Range<usize>> {
        let outside =
            || ParquetError::General("read outside the checked page-index region".to_owned());
        let from = start.checked_sub(self.start).ok_or_else(outside)?;
        let to = from.checked_add(length).ok_or_else(outside)?;
        if to > self.bytes.len() as u64 {
            return Err(outside());
        }
        Ok(usize::try_from(from).map_err(|_| outside())?
            ..usize::try_from(to).map_err(|_| outside())?)
    }
}

impl Length for RegionReader {
    fn len(&self) -> u64 {
        self.file_length
    }
}

impl ChunkReader for RegionReader {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let rest = (self.start + self.bytes.len() as u64).saturating_sub(start);
        let range = self.slice(start, rest)?;
        Ok(Cursor::new(self.bytes.slice(range)))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let range = self.slice(start, length as u64)?;
        Ok(self.bytes.slice(range))
    }
}

/// Loads and checks a segment's page index (steps 1 to 4 above), without the cache.
///
/// # Errors
/// [`Unavailable`] if the region cannot be read; every other problem is a [`Fallback`].
pub fn load(file: &SegmentFile, max_region_bytes: u64) -> Result<PageIndexState, Unavailable> {
    let fallback = |reason| Ok(PageIndexState::Fallback(reason));
    let Some(recorded) = &file.segment.page_index else {
        return fallback(Fallback::NoRegionHash);
    };
    let Ok(columns) = sort_columns(&file.metadata) else {
        return fallback(Fallback::NoPageIndex);
    };
    let has_indexes = file.metadata.row_groups().iter().all(|group| {
        columns.iter().all(|c| {
            let chunk = group.column(*c);
            chunk.column_index_offset().is_some() && chunk.offset_index_offset().is_some()
        })
    });
    let file_length = u64::try_from(file.segment.size_bytes).unwrap_or(0);
    let bounds = match page_index_bounds(&file.metadata, file_length) {
        Ok(Some(bounds)) if has_indexes => bounds,
        Ok(_) => return fallback(Fallback::NoPageIndex),
        Err(_) => return fallback(Fallback::RegionDiffers),
    };
    if (i64::try_from(bounds.0).ok(), i64::try_from(bounds.1).ok())
        != (Some(recorded.offset), Some(recorded.length))
    {
        return fallback(Fallback::RegionDiffers);
    }
    let (start, length) = bounds;
    if length > max_region_bytes {
        return fallback(Fallback::RegionTooLarge);
    }
    let size = usize::try_from(length)
        .map_err(|_| unavailable(&file.segment, Reason::Io("region too large".to_owned())))?;
    let mut buffer = vec![0u8; size];
    file.file
        .read_exact_at(&mut buffer, start)
        .map_err(|e| unavailable(&file.segment, Reason::Io(e.to_string())))?;
    if sha256_hex(&buffer) != recorded.sha256 {
        return fallback(Fallback::ChecksumDiffers);
    }
    let reader = RegionReader {
        start,
        bytes: Bytes::from(buffer),
        file_length,
    };
    // Page locations also for the output columns that have them in every row group (Parquet always writes them).
    let located = located_columns(&file.metadata, &columns);
    let decoded = ParquetMetaDataReader::new_with_metadata((*file.metadata).clone())
        .with_column_index_policy(PageIndexPolicy::Required)
        .with_offset_index_policy(PageIndexPolicy::Required)
        .with_column_index_mask(ColumnChunkMask::columns(columns))
        .with_offset_index_mask(ColumnChunkMask::columns(located.iter().copied()))
        .read_page_index_sized_and_finish(&reader, file_length);
    let Ok((metadata, Some(index))) = decoded else {
        return fallback(Fallback::Undecodable);
    };
    let metadata = metadata
        .into_builder()
        .set_page_index(Some(Arc::new(index)))
        .build();
    if !fits_row_groups(&metadata, &columns, &located) {
        return fallback(Fallback::Undecodable);
    }
    Ok(PageIndexState::Checked(Arc::new(metadata)))
}

/// The sort columns, then the other output columns whose offset index every row group's footer points to.
fn located_columns(metadata: &ParquetMetaData, sort: &[usize; 4]) -> Vec<usize> {
    let schema = metadata.file_metadata().schema_descr();
    let mut out = sort.to_vec();
    for name in OUTPUT_COLUMNS {
        let Some(c) = schema
            .columns()
            .iter()
            .position(|column| column.path().string() == name)
        else {
            continue;
        };
        let everywhere = metadata
            .row_groups()
            .iter()
            .all(|group| group.column(c).offset_index_offset().is_some());
        if everywhere && !out.contains(&c) {
            out.push(c);
        }
    }
    out
}

/// Every sort column of every row group has a column index and an offset index of the same number of pages, the
/// first page starts at row 0, and pages start in increasing order inside the row group; every other located column
/// has an offset index of that shape.
fn fits_row_groups(metadata: &ParquetMetaData, columns: &[usize; 4], located: &[usize]) -> bool {
    metadata
        .row_groups()
        .iter()
        .enumerate()
        .all(|(number, group)| {
            let rows = group.num_rows();
            let index = metadata.page_index_for_row_group(number);
            let in_order = |locations: &[PageLocation]| {
                !locations.is_empty()
                    && locations.first().is_some_and(|p| p.first_row_index == 0)
                    && locations
                        .windows(2)
                        .all(|w| w[0].first_row_index < w[1].first_row_index)
                    && locations.last().is_some_and(|p| p.first_row_index < rows)
            };
            columns.iter().all(|c| {
                let (Some(column_index), Some(locations)) =
                    (index.column_index(*c), index.page_locations(*c))
                else {
                    return false;
                };
                pages_of(column_index) == Some(locations.len()) && in_order(locations)
            }) && located
                .iter()
                .all(|c| index.page_locations(*c).is_some_and(|l| in_order(l)))
        })
}

/// Pages in a column index, for the physical types the sort columns use.
fn pages_of(index: &ColumnIndexMetaData) -> Option<usize> {
    match index {
        ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(x) | ColumnIndexMetaData::BYTE_ARRAY(x) => {
            Some(x.num_pages() as usize)
        }
        ColumnIndexMetaData::INT32(x) => Some(x.num_pages() as usize),
        ColumnIndexMetaData::INT64(x) => Some(x.num_pages() as usize),
        _ => None,
    }
}

/// Limits of the cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheLimits {
    /// Bytes of cached footers and page indexes, at most.
    pub max_bytes: u64,
    /// Largest page-index region that is read and hashed.
    pub max_region_bytes: u64,
}

impl Default for CacheLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_CACHE_BYTES,
            max_region_bytes: DEFAULT_MAX_REGION_BYTES,
        }
    }
}

/// The cache's counters, since it was made.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CacheStats {
    /// Lookups answered from the cache.
    pub hits: u64,
    /// Lookups that loaded the page index.
    pub loads: u64,
    /// Loads that gave a checked page index.
    pub checked: u64,
    /// Loads that gave a fallback, by reason.
    pub fallbacks: BTreeMap<Fallback, u64>,
    /// Entries removed to stay within the limit.
    pub evictions: u64,
    /// Results not kept because one alone is larger than the limit.
    pub too_large: u64,
    /// Entries held now.
    pub entries: u64,
    /// Bytes held now.
    pub bytes: u64,
}

/// A segment's identity in the cache: its catalog id and the SHA-256 of its whole file, so a file registered
/// again with other contents is never served from an old entry.
type Key = (String, String);

struct Entry {
    state: PageIndexState,
    bytes: u64,
    used: u64,
}

#[derive(Default)]
struct Inner {
    entries: HashMap<Key, Entry>,
    by_use: BTreeMap<u64, Key>,
    tick: u64,
    stats: CacheStats,
}

/// Checked page indexes and fallbacks of recently used segments, within a byte limit. Safe to share between
/// searches.
pub struct PageIndexCache {
    limits: CacheLimits,
    inner: Mutex<Inner>,
}

impl PageIndexCache {
    /// An empty cache.
    #[must_use]
    pub fn new(limits: CacheLimits) -> Self {
        Self {
            limits,
            inner: Mutex::new(Inner::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        // A panic elsewhere while holding the lock cannot leave an entry half-written: every change is one step.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The segment's page index or fallback, from the cache or loaded and kept. Loading happens outside the lock,
    /// so two searches may load the same segment at once; both get the same answer.
    ///
    /// # Errors
    /// [`Unavailable`] if the region cannot be read. Nothing is cached then.
    pub fn get(&self, file: &SegmentFile) -> Result<PageIndexState, Unavailable> {
        let key: Key = (file.segment.segment_id.clone(), file.segment.sha256.clone());
        {
            let mut inner = self.lock();
            inner.tick += 1;
            let tick = inner.tick;
            if let Some(entry) = inner.entries.get_mut(&key) {
                let (before, state) = (entry.used, entry.state.clone());
                entry.used = tick;
                inner.by_use.remove(&before);
                inner.by_use.insert(tick, key);
                inner.stats.hits += 1;
                return Ok(state);
            }
        }
        let state = load(file, self.limits.max_region_bytes)?;
        let bytes = match &state {
            PageIndexState::Checked(metadata) => metadata.memory_size() as u64,
            PageIndexState::Fallback(_) => FALLBACK_ENTRY_BYTES,
        };
        let mut inner = self.lock();
        inner.stats.loads += 1;
        match state.fallback() {
            None => inner.stats.checked += 1,
            Some(reason) => *inner.stats.fallbacks.entry(reason).or_default() += 1,
        }
        if bytes > self.limits.max_bytes {
            inner.stats.too_large += 1;
            return Ok(state);
        }
        if let Some(old) = inner.entries.remove(&key) {
            inner.by_use.remove(&old.used);
            inner.stats.bytes -= old.bytes;
        }
        while inner.stats.bytes + bytes > self.limits.max_bytes {
            let Some((_, oldest)) = inner.by_use.pop_first() else {
                break;
            };
            if let Some(old) = inner.entries.remove(&oldest) {
                inner.stats.bytes -= old.bytes;
                inner.stats.evictions += 1;
            }
        }
        inner.tick += 1;
        let used = inner.tick;
        inner.by_use.insert(used, key.clone());
        inner.entries.insert(
            key,
            Entry {
                state: state.clone(),
                bytes,
                used,
            },
        );
        inner.stats.bytes += bytes;
        inner.stats.entries = inner.entries.len() as u64;
        Ok(state)
    }

    /// A snapshot of the counters.
    #[must_use]
    pub fn stats(&self) -> CacheStats {
        let inner = self.lock();
        let mut stats = inner.stats.clone();
        stats.entries = inner.entries.len() as u64;
        stats
    }
}
