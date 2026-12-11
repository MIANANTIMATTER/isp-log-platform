//! The lookup read path of one segment (Phase 2 part 2.2b2b, ADR 0012 steps 2, 4 and 6).
//!
//! A lookup asks for the rows of one public IP, a port or port range (or no port: ICMP and port blocks, part 2.3b2),
//! one protocol and an event-time range. In one segment that the catalog kept (part 2.1a) and that opened and checked (part 2.1b):
//!
//! 1. **Row groups** are kept by the footer's statistics of the four sort columns.
//! 2. **Pages** are kept by the checked page index ([`PageIndexState::Checked`], part 2.2b2a): only the pages of
//!    each sort column whose min/max may hold a match, intersected over the four columns as row ranges. With a
//!    fallback ([`PageIndexState::Fallback`]) a kept row group is read whole: the footer [`SegmentFile`] opened
//!    with has no page index, so an unchecked one is never used (owner, 10 Dec 2026, decision B).
//! 3. **Reads are planned and merged:** the byte ranges of the pages kept (with each column's dictionary page), or
//!    of the whole column chunks, are merged when they are at most [`MERGE_GAP_BYTES`] apart and read with one
//!    request each, before decoding. The Parquet reader is then served from those bytes; a read outside them goes
//!    to the file and is counted as unplanned, so a wrong plan costs time, never rows.
//! 4. **Every row decoded is tested against the whole lookup,** so pruning can cost time but cannot add a row, and
//!    a page of nulls is never a match.
//!
//! The answer is each matching row's position (row group, row); part 2.3a reads the output columns of those rows.
//! Every step's cost is counted for the metrics of part 2.2b3.

// Lists of row ranges are meant: `vec![0..rows]` is one range covering a row group, not its row numbers.
#![allow(clippy::single_range_in_vec_init)]

use std::fs::File;
use std::io::Cursor;
use std::net::IpAddr;
use std::ops::Range;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::{
    Array, FixedSizeBinaryArray, Int32Array, RecordBatch, TimestampNanosecondArray, UInt16Array,
};
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy, RowSelector,
};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;

use crate::page_index::{Fallback, PageIndexState, SORT_COLUMNS, sort_columns};
use crate::segment_file::{Reason, SegmentFile, Unavailable, unavailable};

/// Planned reads at most this far apart are merged into one request. Reading the gap costs less than another
/// request on a spinning disk (about 8 ms per seek, inferred); to be tuned on the pilot's disks.
pub const MERGE_GAP_BYTES: u64 = 64 * 1024;
/// Rows decoded per batch.
const BATCH_ROWS: usize = 8_192;
/// A page header read outside the plan reads at most this much; headers are a few hundred bytes.
const UNPLANNED_HEADER_BYTES: u64 = 64 * 1024;

/// One lookup in one tenant's segments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Lookup {
    /// The public IP as stored: IPv6, or IPv4 mapped into IPv6 ([`stored_ip`]).
    pub public_ip: [u8; 16],
    /// Public ports, inclusive: one port or a range. `None` does not test the port at all: ICMP rows and port-block
    /// records have none (part 2.3b2).
    pub ports: Option<(u16, u16)>,
    /// The protocol, as in `canonical.v1.Protocol` (1 TCP, 2 UDP, 3 ICMP, 4 ICMPv6).
    pub protocol: i32,
    /// Whether a row with no protocol (`PROTOCOL_UNSPECIFIED`, 0) also matches: a port-block record may not log one
    /// (ADR 0016).
    pub or_unspecified_protocol: bool,
    /// Event time from, in nanoseconds since the epoch, inclusive.
    pub from_ns: i64,
    /// Event time to, in nanoseconds since the epoch, inclusive.
    pub to_ns: i64,
}

impl Lookup {
    /// Whether a row with these values is a match. A row without a public IP or port never is.
    #[must_use]
    pub fn matches(
        &self,
        ip: Option<&[u8]>,
        port: Option<u16>,
        protocol: i32,
        time_ns: i64,
    ) -> bool {
        ip == Some(self.public_ip.as_slice())
            && self
                .ports
                .is_none_or(|(lo, hi)| port.is_some_and(|p| (lo..=hi).contains(&p)))
            && (protocol == self.protocol || (self.or_unspecified_protocol && protocol == 0))
            && (self.from_ns..=self.to_ns).contains(&time_ns)
    }

    /// Whether no row can match: an empty port or time range.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ports.is_some_and(|(lo, hi)| lo > hi) || self.from_ns > self.to_ns
    }

    /// The tests of [`SORT_COLUMNS`], in that order. A protocol that may also be unspecified is tested as the range
    /// from 0 to it: wider, and every row decoded is tested exactly.
    fn tests(&self) -> [Test<'_>; 4] {
        let protocol = i64::from(self.protocol);
        [
            Test::Bytes(&self.public_ip),
            self.ports.map_or(Test::Any, |(lo, hi)| {
                Test::Int(i64::from(lo), i64::from(hi))
            }),
            if self.or_unspecified_protocol {
                Test::Int(protocol.min(0), protocol.max(0))
            } else {
                Test::Int(protocol, protocol)
            },
            Test::Int(self.from_ns, self.to_ns),
        ]
    }
}

/// An IP address as the segment writer stores it: IPv4 mapped into IPv6.
#[must_use]
pub fn stored_ip(ip: IpAddr) -> [u8; 16] {
    match ip {
        IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
        IpAddr::V6(v6) => v6.octets(),
    }
}

/// One test on one column's min/max: equal bytes, an inclusive integer range, or none (every value and null).
#[derive(Debug, Clone, Copy)]
enum Test<'a> {
    Bytes(&'a [u8]),
    Int(i64, i64),
    Any,
}

impl Test<'_> {
    fn bytes_may_match(self, min: &[u8], max: &[u8]) -> bool {
        match self {
            Self::Bytes(v) => min <= v && v <= max,
            Self::Int(..) | Self::Any => true,
        }
    }

    fn int_may_match(self, min: i64, max: i64) -> bool {
        match self {
            Self::Int(lo, hi) => max >= lo && min <= hi,
            Self::Bytes(_) | Self::Any => true,
        }
    }
}

/// Whether a column chunk's footer statistics may hold a match. Missing statistics keep the chunk.
fn chunk_may_match(stats: Option<&Statistics>, test: Test<'_>) -> bool {
    match stats {
        Some(Statistics::Int32(s)) => match (s.min_opt(), s.max_opt()) {
            (Some(a), Some(b)) => test.int_may_match(i64::from(*a), i64::from(*b)),
            _ => true,
        },
        Some(Statistics::Int64(s)) => match (s.min_opt(), s.max_opt()) {
            (Some(a), Some(b)) => test.int_may_match(*a, *b),
            _ => true,
        },
        Some(Statistics::FixedLenByteArray(s)) => match (s.min_opt(), s.max_opt()) {
            (Some(a), Some(b)) => test.bytes_may_match(a.data(), b.data()),
            _ => true,
        },
        _ => true,
    }
}

/// Whether page `page` of a column index may hold a match. A page of nulls never does, unless the column is not
/// tested (a port lookup of ICMP rows or port blocks, whose ports are null).
fn page_may_match(index: &ColumnIndexMetaData, page: usize, test: Test<'_>) -> bool {
    if matches!(test, Test::Any) {
        return true;
    }
    if index.is_null_page(page) {
        return false;
    }
    match index {
        ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(x) => {
            match (x.min_value(page), x.max_value(page)) {
                (Some(a), Some(b)) => test.bytes_may_match(a, b),
                _ => true,
            }
        }
        ColumnIndexMetaData::INT32(x) => match (x.min_value(page), x.max_value(page)) {
            (Some(a), Some(b)) => test.int_may_match(i64::from(*a), i64::from(*b)),
            _ => true,
        },
        ColumnIndexMetaData::INT64(x) => match (x.min_value(page), x.max_value(page)) {
            (Some(a), Some(b)) => test.int_may_match(*a, *b),
            _ => true,
        },
        _ => true,
    }
}

/// What a segment was read with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadWith {
    /// The checked page index: only the pages that may match.
    PageIndex,
    /// Row-group statistics only, whole column chunks, and why.
    Statistics(Fallback),
}

/// A matching row: its row group, and its row inside the row group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowRef {
    /// Row group.
    pub row_group: usize,
    /// Row inside the row group, from 0.
    pub row: u64,
}

/// What a lookup in one segment cost.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LookupCost {
    /// Row groups in the segment.
    pub row_groups: u64,
    /// Row groups the footer's statistics kept.
    pub row_groups_kept: u64,
    /// Row groups read: kept, and with at least one page that may match.
    pub row_groups_read: u64,
    /// Data pages of the sort columns read; 0 when whole column chunks are read.
    pub pages_read: u64,
    /// Rows decoded and tested.
    pub rows_decoded: u64,
    /// Bytes read from the file, planned and unplanned.
    pub bytes_read: u64,
    /// Read requests, after merging, planned and unplanned.
    pub read_requests: u64,
    /// Requests the plan did not foresee (expected 0); each is also in `read_requests`.
    pub unplanned_requests: u64,
}

/// The answer of one segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentLookup {
    /// Matching rows, in file order.
    pub rows: Vec<RowRef>,
    /// What the segment was read with.
    pub read_with: ReadWith,
    /// What it cost.
    pub cost: LookupCost,
}

/// Looks up rows in one opened segment, with its page index state from [`crate::PageIndexCache`].
///
/// # Errors
/// [`Unavailable`] if the segment cannot be read or decoded; the search must report it.
pub fn lookup_segment(
    file: &SegmentFile,
    state: &PageIndexState,
    lookup: &Lookup,
) -> Result<SegmentLookup, Unavailable> {
    let fail = |reason| unavailable(&file.segment, reason);
    let (metadata, read_with) = segment_metadata(file, state);
    let columns = sort_columns(&metadata)
        .map_err(|name| fail(Reason::BadFooter(format!("no sort column {name}"))))?;
    let mut cost = LookupCost {
        row_groups: metadata.num_row_groups() as u64,
        ..LookupCost::default()
    };
    let mut rows = Vec::new();
    if lookup.is_empty() {
        return Ok(SegmentLookup {
            rows,
            read_with,
            cost,
        });
    }
    let arrow = ArrowReaderMetadata::try_new(Arc::clone(&metadata), ArrowReaderOptions::new())
        .map_err(|e| fail(Reason::BadFooter(e.to_string())))?;
    let projection = ProjectionMask::leaves(metadata.file_metadata().schema_descr(), columns);
    let (shared, file_length) = shared_file(file).map_err(fail)?;
    let tests = lookup.tests();
    for group in 0..metadata.num_row_groups() {
        let meta = metadata.row_group(group);
        let kept = columns
            .iter()
            .zip(tests)
            .all(|(c, test)| chunk_may_match(meta.column(*c).statistics(), test));
        if !kept {
            continue;
        }
        cost.row_groups_kept += 1;
        let total = usize::try_from(meta.num_rows())
            .map_err(|_| fail(Reason::BadFooter("negative row count".to_owned())))?;
        let ranges = match read_with {
            ReadWith::PageIndex => page_ranges(&metadata, group, &columns, tests, total)
                .ok_or_else(|| fail(Reason::BadFooter("page index of a sort column".to_owned())))?,
            ReadWith::Statistics(_) => vec![0..total],
        };
        if ranges.is_empty() {
            continue;
        }
        cost.row_groups_read += 1;
        let mut planned = Vec::new();
        for c in columns {
            cost.pages_read += plan_column(&metadata, group, c, total, &ranges, &mut planned)
                .map_err(|why| fail(Reason::BadFooter(why.to_owned())))?;
        }
        let merged = merge(planned, MERGE_GAP_BYTES);
        let reader = Prefetched::read(&shared, file_length, &merged).map_err(fail)?;
        cost.read_requests += merged.len() as u64;
        cost.bytes_read += merged.iter().map(|r| r.end - r.start).sum::<u64>();
        let unplanned = Arc::clone(&reader.unplanned);
        let found = read_rows(&reader, &arrow, &projection, group, &ranges, total, lookup);
        let (requests, bytes) = unplanned.take();
        cost.unplanned_requests += requests;
        cost.read_requests += requests;
        cost.bytes_read += bytes;
        let (matched, decoded) = found.map_err(|why| fail(Reason::BadData(why)))?;
        cost.rows_decoded += decoded;
        rows.extend(matched.into_iter().map(|row| RowRef {
            row_group: group,
            row,
        }));
    }
    Ok(SegmentLookup {
        rows,
        read_with,
        cost,
    })
}

/// What a segment is read with: its checked page index, or its footer alone (which has no page index) and why.
pub(crate) fn segment_metadata(
    file: &SegmentFile,
    state: &PageIndexState,
) -> (Arc<ParquetMetaData>, ReadWith) {
    match state {
        // The checked index is of this file's footer (the cache keys it by the file's SHA-256); one with another
        // shape is never used.
        PageIndexState::Checked(checked)
            if checked.num_row_groups() == file.metadata.num_row_groups() =>
        {
            (Arc::clone(checked), ReadWith::PageIndex)
        }
        PageIndexState::Checked(_) => (
            Arc::clone(&file.metadata),
            ReadWith::Statistics(Fallback::Undecodable),
        ),
        PageIndexState::Fallback(reason) => {
            (Arc::clone(&file.metadata), ReadWith::Statistics(*reason))
        }
    }
}

/// A handle on the segment's open file for the reader, and the file's length.
pub(crate) fn shared_file(file: &SegmentFile) -> Result<(Arc<File>, u64), Reason> {
    let shared = Arc::new(
        file.file
            .try_clone()
            .map_err(|e| Reason::Io(e.to_string()))?,
    );
    let length = u64::try_from(file.segment.size_bytes)
        .map_err(|_| Reason::Io("negative size".to_owned()))?;
    Ok((shared, length))
}

/// Adds the byte ranges of column `c` that the page reader will read for `ranges` of a row group: the pages that
/// hold those rows when the metadata has the column's page locations, else the whole column chunk. Returns the
/// data pages planned (0 for a whole chunk).
pub(crate) fn plan_column(
    metadata: &ParquetMetaData,
    group: usize,
    c: usize,
    total: usize,
    ranges: &[Range<usize>],
    out: &mut Vec<Range<u64>>,
) -> Result<u64, &'static str> {
    let chunk = metadata.row_group(group).column(c);
    match metadata.page_index_for_row_group(group).page_locations(c) {
        Some(locations) => plan_pages(chunk, locations, total, ranges, out),
        None => {
            out.push(chunk_range(chunk)?);
            Ok(0)
        }
    }
}

/// The rows of a row group that the page index may match, as sorted row ranges: for each sort column the pages
/// that may match, intersected over the four columns. `None` if a sort column has no page index.
fn page_ranges(
    metadata: &ParquetMetaData,
    group: usize,
    columns: &[usize; 4],
    tests: [Test<'_>; 4],
    total: usize,
) -> Option<Vec<Range<usize>>> {
    let index = metadata.page_index_for_row_group(group);
    let mut kept: Option<Vec<Range<usize>>> = None;
    for (c, test) in columns.iter().zip(tests) {
        let (column_index, locations) = (index.column_index(*c)?, index.page_locations(*c)?);
        let mut ranges = Vec::new();
        for (page, rows) in page_rows(locations, total)?.into_iter().enumerate() {
            if page_may_match(column_index, page, test) {
                push_range(&mut ranges, rows);
            }
        }
        kept = Some(match kept {
            None => ranges,
            Some(before) => intersect(&before, &ranges),
        });
    }
    kept
}

/// Each page's rows in a row group of `total` rows.
fn page_rows(locations: &[PageLocation], total: usize) -> Option<Vec<Range<usize>>> {
    let mut out = Vec::with_capacity(locations.len());
    for (page, location) in locations.iter().enumerate() {
        let start = usize::try_from(location.first_row_index).ok()?;
        let end = match locations.get(page + 1) {
            Some(next) => usize::try_from(next.first_row_index).ok()?,
            None => total,
        };
        if start >= end || end > total {
            return None;
        }
        out.push(start..end);
    }
    Some(out)
}

/// The intersection of two sorted lists of disjoint row ranges.
fn intersect(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let (mut i, mut j, mut out) = (0, 0, Vec::new());
    while let (Some(x), Some(y)) = (a.get(i), b.get(j)) {
        let (start, end) = (x.start.max(y.start), x.end.min(y.end));
        if start < end {
            out.push(start..end);
        }
        if x.end <= y.end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// Adds a range to a sorted list, merging it with the last one when they touch.
pub(crate) fn push_range(list: &mut Vec<Range<usize>>, range: Range<usize>) {
    if let Some(last) = list.last_mut()
        && last.end >= range.start
    {
        last.end = last.end.max(range.end);
        return;
    }
    list.push(range);
}

/// A column chunk's bytes, as the page reader reads them.
fn chunk_range(chunk: &ColumnChunkMetaData) -> Result<Range<u64>, &'static str> {
    let (start, length) = chunk.byte_range();
    Ok(start
        ..start
            .checked_add(length)
            .ok_or("column chunk past the end")?)
}

/// Adds the byte ranges of the pages of one column chunk that hold a row of `ranges`, and of its dictionary page,
/// exactly as the page reader reads them. Returns the number of data pages.
fn plan_pages(
    chunk: &ColumnChunkMetaData,
    locations: &[PageLocation],
    total: usize,
    ranges: &[Range<usize>],
    out: &mut Vec<Range<u64>>,
) -> Result<u64, &'static str> {
    let bad = "page location outside its column chunk";
    let chunk = chunk_range(chunk)?;
    let page_bytes = |location: &PageLocation| -> Result<Range<u64>, &'static str> {
        let start = u64::try_from(location.offset).map_err(|_| bad)?;
        let length = u64::try_from(location.compressed_page_size).map_err(|_| bad)?;
        let end = start.checked_add(length).ok_or(bad)?;
        if start < chunk.start || end > chunk.end {
            return Err(bad);
        }
        Ok(start..end)
    };
    // The page reader reads a dictionary page first when the first data page does not start the chunk.
    if let Some(first) = locations.first() {
        let first = page_bytes(first)?;
        if first.start > chunk.start {
            out.push(chunk.start..first.start);
        }
    }
    let rows = page_rows(locations, total).ok_or("page locations do not fit the row group")?;
    let mut pages = 0;
    for (location, rows) in locations.iter().zip(rows) {
        if ranges
            .iter()
            .any(|r| r.start < rows.end && rows.start < r.end)
        {
            out.push(page_bytes(location)?);
            pages += 1;
        }
    }
    Ok(pages)
}

/// Sorts byte ranges and merges those at most `gap` bytes apart.
pub(crate) fn merge(mut ranges: Vec<Range<u64>>, gap: u64) -> Vec<Range<u64>> {
    ranges.sort_by_key(|r| r.start);
    let mut out: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for range in ranges {
        if let Some(last) = out.last_mut()
            && range.start <= last.end.saturating_add(gap)
        {
            last.end = last.end.max(range.end);
            continue;
        }
        out.push(range);
    }
    out
}

/// Reads not in the plan: requests and bytes.
#[derive(Default)]
pub(crate) struct Unplanned {
    requests: AtomicU64,
    bytes: AtomicU64,
}

impl Unplanned {
    fn add(&self, bytes: u64) {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn take(&self) -> (u64, u64) {
        (
            self.requests.swap(0, Ordering::Relaxed),
            self.bytes.swap(0, Ordering::Relaxed),
        )
    }
}

/// The planned byte ranges of one row group, read before decoding; the Parquet reader is served from them, and
/// anything else is read from the file and counted. Cloning shares the bytes.
#[derive(Clone)]
pub(crate) struct Prefetched {
    file: Arc<File>,
    file_length: u64,
    /// Sorted, disjoint: start and bytes.
    buffers: Vec<(u64, Bytes)>,
    pub(crate) unplanned: Arc<Unplanned>,
}

impl Prefetched {
    pub(crate) fn read(
        file: &Arc<File>,
        file_length: u64,
        ranges: &[Range<u64>],
    ) -> Result<Self, Reason> {
        let mut buffers = Vec::with_capacity(ranges.len());
        for range in ranges {
            if range.end > file_length {
                return Err(Reason::BadFooter(
                    "a read past the end of the file".to_owned(),
                ));
            }
            let length = usize::try_from(range.end - range.start)
                .map_err(|_| Reason::Io("read too large".to_owned()))?;
            let mut buffer = vec![0u8; length];
            file.read_exact_at(&mut buffer, range.start)
                .map_err(|e| Reason::Io(e.to_string()))?;
            buffers.push((range.start, Bytes::from(buffer)));
        }
        Ok(Self {
            file: Arc::clone(file),
            file_length,
            buffers,
            unplanned: Arc::new(Unplanned::default()),
        })
    }

    /// The prefetched bytes from `start`, up to the end of the buffer holding it.
    fn rest_from(&self, start: u64) -> Option<Bytes> {
        let after = self.buffers.partition_point(|(s, _)| *s <= start);
        let (s, bytes) = self.buffers.get(after.checked_sub(1)?)?;
        let from = usize::try_from(start - s).ok()?;
        (from < bytes.len()).then(|| bytes.slice(from..))
    }

    fn read_file(&self, start: u64, length: u64) -> parquet::errors::Result<Bytes> {
        let size = usize::try_from(length)
            .map_err(|_| parquet::errors::ParquetError::General("read too large".to_owned()))?;
        let mut buffer = vec![0u8; size];
        self.file
            .read_exact_at(&mut buffer, start)
            .map_err(|e| parquet::errors::ParquetError::External(Box::new(e)))?;
        self.unplanned.add(length);
        Ok(Bytes::from(buffer))
    }
}

impl Length for Prefetched {
    fn len(&self) -> u64 {
        self.file_length
    }
}

impl ChunkReader for Prefetched {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if let Some(bytes) = self.rest_from(start) {
            return Ok(Cursor::new(bytes));
        }
        let length = UNPLANNED_HEADER_BYTES.min(self.file_length.saturating_sub(start));
        Ok(Cursor::new(self.read_file(start, length)?))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if let Some(bytes) = self.rest_from(start)
            && length <= bytes.len()
        {
            return Ok(bytes.slice(..length));
        }
        self.read_file(start, length as u64)
    }
}

/// The row selection covering `ranges` in a row group of `total` rows.
pub(crate) fn selection(ranges: &[Range<usize>], total: usize) -> RowSelection {
    let mut selectors = Vec::with_capacity(ranges.len() * 2 + 1);
    let mut at = 0;
    for r in ranges {
        if r.start > at {
            selectors.push(RowSelector::skip(r.start - at));
        }
        selectors.push(RowSelector::select(r.end - r.start));
        at = r.end;
    }
    if total > at {
        selectors.push(RowSelector::skip(total - at));
    }
    RowSelection::from(selectors)
}

/// Decodes the sort columns of `ranges` in one row group and tests every row. Returns the matching rows and the
/// rows decoded.
fn read_rows(
    reader: &Prefetched,
    arrow: &ArrowReaderMetadata,
    projection: &ProjectionMask,
    group: usize,
    ranges: &[Range<usize>],
    total: usize,
    lookup: &Lookup,
) -> Result<(Vec<u64>, u64), String> {
    let batches = ParquetRecordBatchReaderBuilder::new_with_metadata(reader.clone(), arrow.clone())
        .with_projection(projection.clone())
        .with_row_groups(vec![group])
        .with_row_selection(selection(ranges, total))
        .with_row_selection_policy(RowSelectionPolicy::Selectors)
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|e| e.to_string())?;
    let mut positions = ranges.iter().flat_map(Clone::clone);
    let (mut matched, mut decoded) = (Vec::new(), 0u64);
    for batch in batches {
        let batch = batch.map_err(|e| e.to_string())?;
        let columns = SortColumns::of(&batch)?;
        for i in 0..batch.num_rows() {
            let row = positions.next().ok_or("more rows than selected")?;
            decoded += 1;
            if columns.matches(lookup, i) {
                matched.push(row as u64);
            }
        }
    }
    if positions.next().is_some() {
        return Err("fewer rows than selected".to_owned());
    }
    Ok((matched, decoded))
}

/// The four sort columns of a batch, by name and type.
struct SortColumns<'a> {
    ip: &'a FixedSizeBinaryArray,
    port: &'a UInt16Array,
    protocol: &'a Int32Array,
    time: &'a TimestampNanosecondArray,
}

impl<'a> SortColumns<'a> {
    fn of(batch: &'a RecordBatch) -> Result<Self, String> {
        fn get<'b, T: 'static>(batch: &'b RecordBatch, name: &str) -> Result<&'b T, String> {
            batch
                .column_by_name(name)
                .and_then(|c| c.as_any().downcast_ref::<T>())
                .ok_or_else(|| format!("column {name} missing or of another type"))
        }
        Ok(Self {
            ip: get(batch, SORT_COLUMNS[0])?,
            port: get(batch, SORT_COLUMNS[1])?,
            protocol: get(batch, SORT_COLUMNS[2])?,
            time: get(batch, SORT_COLUMNS[3])?,
        })
    }

    fn matches(&self, lookup: &Lookup, i: usize) -> bool {
        let ip = (!self.ip.is_null(i)).then(|| self.ip.value(i));
        let port = (!self.port.is_null(i)).then(|| self.port.value(i));
        !self.protocol.is_null(i)
            && !self.time.is_null(i)
            && lookup.matches(ip, port, self.protocol.value(i), self.time.value(i))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nearby_reads_merge_and_distant_ones_do_not() {
        let merged = merge(vec![250..350, 0..100, 100..150, 70_000..70_100], 64);
        assert_eq!(merged, vec![0..150, 250..350, 70_000..70_100]);
        assert_eq!(merge(vec![0..10, 74..80], 64), vec![0..80]);
        assert_eq!(merge(vec![0..10, 75..80], 64), vec![0..10, 75..80]);
        assert_eq!(merge(vec![0..100, 10..20], 0), vec![0..100]);
        assert_eq!(merge(Vec::new(), 64), Vec::<Range<u64>>::new());
    }

    #[test]
    fn row_ranges_intersect() {
        assert_eq!(
            intersect(&[0..10, 20..30, 40..50], &[5..25, 45..60]),
            vec![5..10, 20..25, 45..50]
        );
        assert_eq!(intersect(&[0..10], &[10..20]), Vec::<Range<usize>>::new());
        let mut list = vec![0..10];
        push_range(&mut list, 10..20);
        push_range(&mut list, 30..40);
        assert_eq!(list, vec![0..20, 30..40]);
    }

    #[test]
    fn a_selection_covers_the_row_group_exactly() {
        let rows: usize = selection(&[5..10, 20..30], 40)
            .iter()
            .map(|s| s.row_count)
            .sum();
        assert_eq!(rows, 40);
        assert_eq!(selection(&[5..10, 20..30], 40).row_count(), 15);
    }

    #[test]
    fn min_max_tests_keep_only_possible_matches() {
        assert!(Test::Int(5, 9).int_may_match(0, 5));
        assert!(Test::Int(5, 9).int_may_match(9, 20));
        assert!(!Test::Int(5, 9).int_may_match(10, 20));
        assert!(!Test::Int(5, 9).int_may_match(0, 4));
        assert!(Test::Bytes(&[2]).bytes_may_match(&[1], &[3]));
        assert!(!Test::Bytes(&[4]).bytes_may_match(&[1], &[3]));
    }

    #[test]
    fn an_ipv4_address_is_stored_mapped() {
        let v4 = stored_ip(IpAddr::from([192, 0, 2, 1]));
        assert_eq!(&v4[..12], &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff]);
        assert_eq!(&v4[12..], &[192, 0, 2, 1]);
    }
}
