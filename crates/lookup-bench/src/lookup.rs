//! Parts 2.2a2a and 2.2a2b: the lookup benchmark's Parquet options, run on the dataset of part 2.2a1 and on
//! copies of it with other writer settings (`rewrite`).
//!
//! A lookup asks for the rows of one public IP, one port or port block, one protocol and a time ± tolerance, in
//! one tenant. Catalog pruning (part 2.1a) first keeps the tenant's files whose event times overlap the lookup.
//! Inside those files the benchmark compares:
//! - **row-group statistics:** the footer's min/max of the four sort columns keep a row group, which is then read
//!   whole;
//! - **page index:** the same row groups, then the column and offset indexes of the four sort columns keep only
//!   the pages that may match, and only those are read;
//! - **bloom filters** (on a copy written with them): the row groups the statistics keep, then only those whose
//!   bloom filters of `public_ip` and `public_port` may hold the lookup's address and port, read whole; a port
//!   block tests the address only;
//! - **bloom filters, then the page index;**
//! - **full scan:** every row group of those files, on a few lookups per kind, as the reference cost.
//!
//! Every answer is checked against one full scan of all the data, and every sampled line must be found. Footers
//! and page indexes are read once per file and kept, as a search service would keep them; their size and read time
//! are reported apart from the lookups. Bloom filters are read per lookup and counted in it. Bytes are counted at
//! the file, below the Parquet reader.
//!
//! With `cold`, some exact lookups run again after each data file is dropped from the page cache with
//! `posix_fadvise(POSIX_FADV_DONTNEED)`: only these files, no root, no global cache drop. Footers and page indexes
//! stay in memory. A virtual machine's host may still cache its disk, so this is not a server-disk measurement.
//!
//! The full scan also counts the distinct (public IP, port, protocol) keys per row group and per file: the entries
//! a sidecar index would hold (ADR 0012), measured without building it.

// Lists of row ranges are meant: `vec![0..rows]` is one range covering a row group, not its row numbers.
#![allow(clippy::single_range_in_vec_init)]

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::net::Ipv4Addr;
use std::ops::Range;
use std::os::fd::AsFd;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use arrow_array::{
    Array, FixedSizeBinaryArray, Int32Array, RecordBatch, StringArray, TimestampNanosecondArray,
    UInt16Array, UInt64Array,
};
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelectionPolicy, RowSelector,
};
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::{
    ColumnChunkMask, PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader,
};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::reader::{ChunkReader, Length};
use parquet::file::statistics::Statistics;
use segment_writer::list_manifests;
use segment_writer::manifest::read_manifest;
use serde::{Deserialize, Serialize};

use crate::generate::{Probe, Report};
use crate::model::{Model, Rng};

/// The four sort columns a lookup tests, in this order.
const PREDICATE: [&str; 4] = ["public_ip", "public_port", "protocol", "event_time_utc"];
/// The event id is not stored; it is `<ingest_stream>@<ingest_position>` (ADR 0008).
const EVENT_ID: [&str; 2] = ["ingest_stream", "ingest_position"];
const NANOS: i64 = 1_000_000_000;
/// The ports the generator draws public ports from.
const EPHEMERAL: (u32, u32) = (32_768, 65_535);
const BATCH_ROWS: usize = 8_192;
/// The name of the report written next to the dataset.
pub const REPORT_FILE: &str = "lookup-report.json";

/// What to run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LookupOptions {
    /// Lookups per kind.
    pub queries: usize,
    /// Lookups per kind that also run as a full scan.
    pub full_scans: usize,
    /// ± seconds around the lookup's time.
    pub tolerance_seconds: i64,
    /// Ports in a port block, aligned to a multiple of it.
    pub block: u32,
    /// Seed of the random lookups.
    pub seed: u64,
    /// Exact lookups that also run with the data files dropped from the page cache first.
    #[serde(default)]
    pub cold: usize,
}

impl Default for LookupOptions {
    fn default() -> Self {
        Self {
            queries: 300,
            full_scans: 10,
            tolerance_seconds: 60,
            block: 1_024,
            seed: 7,
            cold: 0,
        }
    }
}

/// The kind of lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// A sampled line's public IP, port and protocol.
    Exact,
    /// A sampled line's public IP and protocol, and the port block around its port.
    Block,
    /// A random pool address, port and protocol of a sampled line's tenant, at its time: a hit or a miss.
    Random,
}

/// How a lookup finds its rows inside the files the catalog kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Method {
    /// Every row group, every page.
    FullScan,
    /// Row groups kept by the footer's statistics, read whole.
    RowGroupStats,
    /// Row groups kept by the footer's statistics, then only the pages the page index keeps.
    PageIndex,
    /// Row groups kept by the footer's statistics and the bloom filters, read whole.
    Bloom,
    /// Row groups kept by the footer's statistics and the bloom filters, then only the pages the page index keeps.
    BloomPageIndex,
}

impl Method {
    fn bloom(self) -> bool {
        matches!(self, Self::Bloom | Self::BloomPageIndex)
    }

    fn pages(self) -> bool {
        matches!(self, Self::PageIndex | Self::BloomPageIndex)
    }
}

/// The methods to run: the bloom ones only on files written with bloom filters.
fn methods(bloom: bool) -> Vec<Method> {
    let mut list = vec![Method::FullScan, Method::RowGroupStats, Method::PageIndex];
    if bloom {
        list.extend([Method::Bloom, Method::BloomPageIndex]);
    }
    list
}

/// Whether the data was read from the page cache or with these files dropped from it first.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Cache {
    /// As it was: after the first lookups, in the page cache.
    #[default]
    Warm,
    /// Dropped from the page cache before each lookup.
    Cold,
}

/// One lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    /// Its kind.
    pub kind: Kind,
    /// Tenant.
    pub tenant_id: String,
    /// Public IP, as stored: IPv4-mapped IPv6.
    pub ip: [u8; 16],
    /// Public ports, inclusive.
    pub ports: (u32, u32),
    /// 1 TCP, 2 UDP.
    pub protocol: i32,
    /// Event time from, in nanoseconds, inclusive.
    pub from_ns: i64,
    /// Event time to, in nanoseconds, inclusive.
    pub to_ns: i64,
    /// The sampled line that must be found, if any.
    pub probe: Option<String>,
}

/// A row: segment, row group and row inside the row group.
pub type Position = (u32, u32, u32);

/// One test on one column's min/max.
#[derive(Debug, Clone, Copy)]
enum Test<'a> {
    /// The value equals these bytes.
    Bytes(&'a [u8]),
    /// An unsigned value (the port, UInt16), stored as INT32, in this inclusive range.
    Unsigned(u32, u32),
    /// A signed 32-bit value in this inclusive range.
    Signed(i32, i32),
    /// A 64-bit value in this inclusive range.
    Long(i64, i64),
}

impl Query {
    fn tests(&self) -> [Test<'_>; 4] {
        [
            Test::Bytes(&self.ip),
            Test::Unsigned(self.ports.0, self.ports.1),
            Test::Signed(self.protocol, self.protocol),
            Test::Long(self.from_ns, self.to_ns),
        ]
    }

    fn matches(&self, ip: &[u8], port: Option<u32>, protocol: i32, time: i64) -> bool {
        ip == self.ip
            && port.is_some_and(|p| (self.ports.0..=self.ports.1).contains(&p))
            && protocol == self.protocol
            && (self.from_ns..=self.to_ns).contains(&time)
    }
}

/// A value's bits, read as unsigned: Parquet stores unsigned integers as INT32.
fn unsigned(v: i32) -> u32 {
    u32::from_ne_bytes(v.to_ne_bytes())
}

/// Whether min/max may hold a value that passes `test`. Missing values keep the data.
fn range_may_match(min: &[u8], max: &[u8], test: Test<'_>) -> bool {
    match test {
        Test::Bytes(v) => min <= v && v <= max,
        Test::Unsigned(lo, hi) => match (le_i32(min), le_i32(max)) {
            (Some(a), Some(b)) => unsigned(b) >= lo && unsigned(a) <= hi,
            _ => true,
        },
        Test::Signed(lo, hi) => match (le_i32(min), le_i32(max)) {
            (Some(a), Some(b)) => b >= lo && a <= hi,
            _ => true,
        },
        Test::Long(lo, hi) => match (le_i64(min), le_i64(max)) {
            (Some(a), Some(b)) => b >= lo && a <= hi,
            _ => true,
        },
    }
}

fn le_i32(bytes: &[u8]) -> Option<i32> {
    Some(i32::from_le_bytes(bytes.try_into().ok()?))
}

fn le_i64(bytes: &[u8]) -> Option<i64> {
    Some(i64::from_le_bytes(bytes.try_into().ok()?))
}

/// Whether a column chunk's footer statistics may hold a match.
fn chunk_may_match(stats: Option<&Statistics>, test: Test<'_>) -> bool {
    let Some(stats) = stats else { return true };
    match (stats.min_bytes_opt(), stats.max_bytes_opt()) {
        (Some(min), Some(max)) => range_may_match(min, max, test),
        _ => true,
    }
}

/// Whether page `page` of a column index may hold a match. A page of nulls never matches.
fn page_may_match(index: &ColumnIndexMetaData, page: usize, test: Test<'_>) -> bool {
    if index.is_null_page(page) {
        return false;
    }
    let bounds: Option<(Vec<u8>, Vec<u8>)> = match index {
        ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(x) | ColumnIndexMetaData::BYTE_ARRAY(x) => x
            .min_value(page)
            .zip(x.max_value(page))
            .map(|(a, b)| (a.to_vec(), b.to_vec())),
        ColumnIndexMetaData::INT32(x) => x
            .min_value(page)
            .zip(x.max_value(page))
            .map(|(a, b)| (a.to_le_bytes().to_vec(), b.to_le_bytes().to_vec())),
        ColumnIndexMetaData::INT64(x) => x
            .min_value(page)
            .zip(x.max_value(page))
            .map(|(a, b)| (a.to_le_bytes().to_vec(), b.to_le_bytes().to_vec())),
        _ => None,
    };
    bounds.is_none_or(|(min, max)| range_may_match(&min, &max, test))
}

/// The intersection of two sorted lists of disjoint row ranges.
#[must_use]
pub fn intersect(a: &[Range<usize>], b: &[Range<usize>]) -> Vec<Range<usize>> {
    let (mut i, mut j, mut out) = (0, 0, Vec::new());
    while i < a.len() && j < b.len() {
        let start = a[i].start.max(b[j].start);
        let end = a[i].end.min(b[j].end);
        if start < end {
            out.push(start..end);
        }
        if a[i].end <= b[j].end {
            i += 1;
        } else {
            j += 1;
        }
    }
    out
}

/// Adds a range to a sorted list, merging it with the last range when they touch.
fn push_range(list: &mut Vec<Range<usize>>, range: Range<usize>) {
    if let Some(last) = list.last_mut()
        && last.end >= range.start
    {
        last.end = last.end.max(range.end);
        return;
    }
    list.push(range);
}

/// The row selection covering `ranges` in a row group of `rows` rows.
#[must_use]
pub fn selection(ranges: &[Range<usize>], rows: usize) -> RowSelection {
    let mut selectors = Vec::new();
    let mut at = 0;
    for r in ranges {
        if r.start > at {
            selectors.push(RowSelector::skip(r.start - at));
        }
        selectors.push(RowSelector::select(r.end - r.start));
        at = r.end;
    }
    if rows > at {
        selectors.push(RowSelector::skip(rows - at));
    }
    RowSelection::from(selectors)
}

/// A file whose reads are counted.
#[derive(Clone)]
struct Counted {
    file: Arc<File>,
    length: u64,
    bytes: Arc<AtomicU64>,
    requests: Arc<AtomicU64>,
}

impl Counted {
    fn take(&self) -> (u64, u64) {
        (
            self.bytes.swap(0, Ordering::Relaxed),
            self.requests.swap(0, Ordering::Relaxed),
        )
    }
}

/// A reader at a position of a counted file.
struct Positioned {
    file: Arc<File>,
    at: u64,
    bytes: Arc<AtomicU64>,
    requests: Arc<AtomicU64>,
}

impl Read for Positioned {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.file.read_at(buf, self.at)?;
        self.at += n as u64;
        self.bytes.fetch_add(n as u64, Ordering::Relaxed);
        self.requests.fetch_add(1, Ordering::Relaxed);
        Ok(n)
    }
}

impl Length for Counted {
    fn len(&self) -> u64 {
        self.length
    }
}

impl ChunkReader for Counted {
    type T = BufReader<Positioned>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        Ok(BufReader::new(Positioned {
            file: Arc::clone(&self.file),
            at: start,
            bytes: Arc::clone(&self.bytes),
            requests: Arc::clone(&self.requests),
        }))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let mut buffer = vec![0; length];
        self.file.read_exact_at(&mut buffer, start)?;
        self.bytes.fetch_add(length as u64, Ordering::Relaxed);
        self.requests.fetch_add(1, Ordering::Relaxed);
        Ok(Bytes::from(buffer))
    }
}

/// A published segment, with its footer and page index kept in memory.
struct Segment {
    tenant_id: String,
    min_ns: i64,
    max_ns: i64,
    reader: Counted,
    /// The footer alone.
    plain: ArrowReaderMetadata,
    /// The footer with the page index of the four sort columns.
    paged: ArrowReaderMetadata,
    /// Leaf indexes of [`PREDICATE`].
    columns: [usize; 4],
    /// Leaf indexes of [`EVENT_ID`].
    event_id: [usize; 2],
    /// Whether `public_ip` and `public_port` have bloom filters.
    bloom: bool,
    /// The file.
    path: PathBuf,
}

impl Segment {
    fn footer(&self) -> &ParquetMetaData {
        self.plain.metadata()
    }

    fn row_group_rows(&self, rg: usize) -> usize {
        usize::try_from(self.footer().row_group(rg).num_rows()).unwrap_or(0)
    }
}

/// What reading the footers and page indexes cost, once per file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetadataCost {
    /// Files.
    pub files: u64,
    /// Row groups.
    pub row_groups: u64,
    /// Rows.
    pub rows: u64,
    /// Bytes of the files.
    pub file_bytes: u64,
    /// Bytes read for the footers.
    pub footer_bytes: u64,
    /// Seconds to read and decode the footers.
    pub footer_seconds: f64,
    /// Bytes read for the page index of the four sort columns.
    pub page_index_bytes_read: u64,
    /// Bytes of the page index entries of the four sort columns.
    pub page_index_bytes_needed: u64,
    /// Seconds to read and decode those page indexes.
    pub page_index_seconds: f64,
    /// Data pages per column chunk of each sort column, as a mean.
    pub pages_per_chunk: Vec<(String, f64)>,
    /// Compressed bytes per row group of the four sort columns, as a mean.
    pub sort_column_bytes_per_row_group: f64,
    /// Bytes of the bloom filters of `public_ip` and `public_port`, all files.
    #[serde(default)]
    pub bloom_bytes: u64,
    /// Compressed bytes of each sort column's dictionary page per row group, as a mean. A reader of any page of a
    /// dictionary-encoded column chunk reads its dictionary page too.
    #[serde(default)]
    pub dictionary_bytes_per_row_group: Vec<(String, f64)>,
}

fn open_segments(data: &Path) -> Result<(Vec<Segment>, MetadataCost), String> {
    let mut segments = Vec::new();
    let mut cost = MetadataCost::default();
    let mut chunks = [0u64; 4];
    let mut pages = [0u64; 4];
    let mut sort_bytes = 0u64;
    let mut dictionary = [0u64; 4];
    for manifest_path in list_manifests(data).map_err(|e| e.to_string())? {
        let m = read_manifest(&manifest_path).map_err(|e| e.to_string())?;
        let path: PathBuf = manifest_path
            .parent()
            .ok_or("a manifest has no directory")?
            .join(&m.file);
        let file = File::open(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let length = file.metadata().map_err(|e| e.to_string())?.len();
        let reader = Counted {
            file: Arc::new(file),
            length,
            bytes: Arc::new(AtomicU64::new(0)),
            requests: Arc::new(AtomicU64::new(0)),
        };
        let started = Instant::now();
        let footer = ParquetMetaDataReader::new()
            .parse_and_finish(&reader)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        cost.footer_seconds += started.elapsed().as_secs_f64();
        let footer_bytes = reader.take().0;
        cost.footer_bytes += footer_bytes;
        let schema = footer.file_metadata().schema_descr();
        let leaf = |name: &str| {
            schema
                .columns()
                .iter()
                .position(|c| c.path().string() == name)
                .ok_or_else(|| format!("{}: no column {name}", path.display()))
        };
        let columns = [
            leaf(PREDICATE[0])?,
            leaf(PREDICATE[1])?,
            leaf(PREDICATE[2])?,
            leaf(PREDICATE[3])?,
        ];
        let event_id = [leaf(EVENT_ID[0])?, leaf(EVENT_ID[1])?];
        let started = Instant::now();
        let indexed = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Required)
            .with_page_index_mask(ColumnChunkMask::columns(columns))
            .parse_and_finish(&reader)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        let elapsed = started.elapsed().as_secs_f64();
        let read = reader.take().0;
        // The second read includes the footer again; the share of the page index is what is left.
        cost.page_index_seconds += elapsed;
        cost.page_index_bytes_read += read.saturating_sub(footer_bytes);
        cost.files += 1;
        cost.rows += m.row_count;
        cost.file_bytes += length;
        let mut bloom = !indexed.row_groups().is_empty();
        for rg in indexed.row_groups() {
            cost.row_groups += 1;
            for c in &columns[..2] {
                let chunk = rg.column(*c);
                bloom &= chunk.bloom_filter_offset().is_some();
                cost.bloom_bytes +=
                    u64::try_from(chunk.bloom_filter_length().unwrap_or(0)).unwrap_or(0);
            }
            for (i, c) in columns.iter().enumerate() {
                let chunk = rg.column(*c);
                sort_bytes += u64::try_from(chunk.compressed_size()).unwrap_or(0);
                if let Some(start) = chunk.dictionary_page_offset() {
                    dictionary[i] += u64::try_from(chunk.data_page_offset() - start).unwrap_or(0);
                }
                cost.page_index_bytes_needed += u64::try_from(
                    chunk.column_index_length().unwrap_or(0)
                        + chunk.offset_index_length().unwrap_or(0),
                )
                .unwrap_or(0);
                chunks[i] += 1;
            }
        }
        for rg in 0..indexed.num_row_groups() {
            let index = indexed.page_index_for_row_group(rg);
            for (i, c) in columns.iter().enumerate() {
                pages[i] += index.num_data_pages(*c).unwrap_or(0) as u64;
            }
        }
        let options = ArrowReaderOptions::new();
        segments.push(Segment {
            tenant_id: m.tenant_id,
            min_ns: m.event_time_min_nanos,
            max_ns: m.event_time_max_nanos,
            reader,
            plain: ArrowReaderMetadata::try_new(Arc::new(footer), options.clone())
                .map_err(|e| e.to_string())?,
            paged: ArrowReaderMetadata::try_new(Arc::new(indexed), options)
                .map_err(|e| e.to_string())?,
            columns,
            event_id,
            bloom,
            path,
        });
    }
    cost.pages_per_chunk = PREDICATE
        .iter()
        .enumerate()
        .map(|(i, name)| ((*name).to_owned(), ratio(pages[i], chunks[i])))
        .collect();
    cost.sort_column_bytes_per_row_group = ratio(sort_bytes, cost.row_groups);
    cost.dictionary_bytes_per_row_group = PREDICATE
        .iter()
        .enumerate()
        .map(|(i, name)| ((*name).to_owned(), ratio(dictionary[i], cost.row_groups)))
        .collect();
    Ok((segments, cost))
}

fn ratio(a: u64, b: u64) -> f64 {
    if b == 0 { 0.0 } else { a as f64 / b as f64 }
}

/// What one lookup did with one method.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outcome {
    /// The rows found, sorted.
    pub positions: Vec<Position>,
    /// Files the catalog kept.
    pub files: u64,
    /// Row groups read.
    pub row_groups: u64,
    /// Data pages of the four sort columns read.
    pub pages: u64,
    /// Rows decoded.
    pub rows_read: u64,
    /// Bytes read from the files.
    pub bytes: u64,
    /// Read requests to the files.
    pub requests: u64,
    /// Seconds.
    pub seconds: f64,
}

/// The pages of each sort column that may match, as row ranges; `None` without a page index.
fn page_ranges(seg: &Segment, rg: usize, q: &Query) -> Option<Vec<Range<usize>>> {
    let rows = seg.row_group_rows(rg);
    let index = seg.paged.metadata().page_index_for_row_group(rg);
    let mut kept: Option<Vec<Range<usize>>> = None;
    for (c, test) in seg.columns.iter().zip(q.tests()) {
        let (column_index, locations) = (index.column_index(*c)?, index.page_locations(*c)?);
        let mut ranges = Vec::new();
        for (page, location) in locations.iter().enumerate() {
            let start = usize::try_from(location.first_row_index).ok()?;
            let end = locations.get(page + 1).map_or(Some(rows), |next| {
                usize::try_from(next.first_row_index).ok()
            })?;
            if page_may_match(column_index, page, test) {
                push_range(&mut ranges, start..end);
            }
        }
        kept = Some(match kept {
            None => ranges,
            Some(before) => intersect(&before, &ranges),
        });
    }
    kept
}

/// Data pages of the four sort columns that hold a row of `ranges`.
fn pages_touched(seg: &Segment, rg: usize, ranges: &[Range<usize>]) -> u64 {
    let rows = seg.row_group_rows(rg);
    let index = seg.paged.metadata().page_index_for_row_group(rg);
    let mut touched = 0;
    for c in seg.columns {
        let Some(locations) = index.page_locations(c) else {
            continue;
        };
        for (page, location) in locations.iter().enumerate() {
            let start = usize::try_from(location.first_row_index).unwrap_or(0);
            let end = locations.get(page + 1).map_or(rows, |next| {
                usize::try_from(next.first_row_index).unwrap_or(rows)
            });
            if ranges.iter().any(|r| r.start < end && start < r.end) {
                touched += 1;
            }
        }
    }
    touched
}

/// Reads the sort columns of `ranges` in one row group and returns the matching rows.
fn read_matches(
    seg: &Segment,
    seg_index: u32,
    rg: usize,
    ranges: &[Range<usize>],
    metadata: &ArrowReaderMetadata,
    q: &Query,
) -> Result<Vec<Position>, String> {
    let rows = seg.row_group_rows(rg);
    let mask = ProjectionMask::leaves(
        metadata.metadata().file_metadata().schema_descr(),
        seg.columns,
    );
    let reader =
        ParquetRecordBatchReaderBuilder::new_with_metadata(seg.reader.clone(), metadata.clone())
            .with_projection(mask)
            .with_row_groups(vec![rg])
            .with_row_selection(selection(ranges, rows))
            .with_row_selection_policy(RowSelectionPolicy::Selectors)
            .with_batch_size(BATCH_ROWS)
            .build()
            .map_err(|e| e.to_string())?;
    let mut rows_at = ranges.iter().flat_map(Clone::clone);
    let mut found = Vec::new();
    let rg_index = u32::try_from(rg).map_err(|e| e.to_string())?;
    for batch in reader {
        let batch = batch.map_err(|e| e.to_string())?;
        let columns = SortColumns::of(&batch)?;
        for i in 0..batch.num_rows() {
            let row = rows_at.next().ok_or("more rows than selected")?;
            if columns.matches(q, i) {
                found.push((
                    seg_index,
                    rg_index,
                    u32::try_from(row).map_err(|e| e.to_string())?,
                ));
            }
        }
    }
    if rows_at.next().is_some() {
        return Err("fewer rows than selected".to_owned());
    }
    Ok(found)
}

/// The four sort columns of a batch.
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
            ip: get(batch, PREDICATE[0])?,
            port: get(batch, PREDICATE[1])?,
            protocol: get(batch, PREDICATE[2])?,
            time: get(batch, PREDICATE[3])?,
        })
    }

    fn matches(&self, q: &Query, i: usize) -> bool {
        let port = (!self.port.is_null(i)).then(|| u32::from(self.port.value(i)));
        !self.ip.is_null(i)
            && q.matches(
                self.ip.value(i),
                port,
                self.protocol.value(i),
                self.time.value(i),
            )
    }
}

/// Whether the bloom filters of row group `rg` may hold the lookup's address and, for one port, its port. A
/// missing filter keeps the row group. The filters are read from the file, and counted, on every call.
fn bloom_may_match(seg: &Segment, rg: usize, q: &Query) -> Result<bool, String> {
    let meta = seg.footer().row_group(rg);
    let read = |c: usize| {
        Sbbf::read_from_column_chunk(meta.column(c), &seg.reader).map_err(|e| e.to_string())
    };
    if let Some(filter) = read(seg.columns[0])?
        && !filter.check(&q.ip[..])
    {
        return Ok(false);
    }
    if q.ports.0 == q.ports.1 {
        // The port is UInt16, stored as INT32: the filter holds the INT32 value.
        let port = i32::try_from(q.ports.0).map_err(|e| e.to_string())?;
        if let Some(filter) = read(seg.columns[1])?
            && !filter.check(&port)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Drops the data files from the page cache: these files only.
fn evict(segments: &[Segment]) -> Result<(), String> {
    for seg in segments {
        rustix::fs::fadvise(
            seg.reader.file.as_fd(),
            0,
            None,
            rustix::fs::Advice::DontNeed,
        )
        .map_err(|e| format!("posix_fadvise: {e}"))?;
    }
    Ok(())
}

/// Runs one lookup with one method.
fn lookup(segments: &[Segment], q: &Query, method: Method) -> Result<Outcome, String> {
    let started = Instant::now();
    let mut out = Outcome::default();
    for (s, seg) in segments.iter().enumerate() {
        if seg.tenant_id != q.tenant_id || seg.max_ns < q.from_ns || seg.min_ns > q.to_ns {
            continue;
        }
        out.files += 1;
        let footer = seg.footer();
        for rg in 0..footer.num_row_groups() {
            let rows = seg.row_group_rows(rg);
            let meta = footer.row_group(rg);
            let kept = method == Method::FullScan
                || seg
                    .columns
                    .iter()
                    .zip(q.tests())
                    .all(|(c, test)| chunk_may_match(meta.column(*c).statistics(), test));
            if !kept || (method.bloom() && !bloom_may_match(seg, rg, q)?) {
                continue;
            }
            let (ranges, metadata) = if method.pages() {
                (
                    page_ranges(seg, rg, q).unwrap_or_else(|| vec![0..rows]),
                    &seg.paged,
                )
            } else {
                (vec![0..rows], &seg.plain)
            };
            if ranges.is_empty() {
                continue;
            }
            out.row_groups += 1;
            out.pages += pages_touched(seg, rg, &ranges);
            out.rows_read += ranges.iter().map(|r| (r.end - r.start) as u64).sum::<u64>();
            let s = u32::try_from(s).map_err(|e| e.to_string())?;
            out.positions
                .extend(read_matches(seg, s, rg, &ranges, metadata, q)?);
        }
        // Bloom filters of row groups that were then skipped count too.
        let (bytes, requests) = seg.reader.take();
        out.bytes += bytes;
        out.requests += requests;
    }
    out.positions.sort_unstable();
    out.seconds = started.elapsed().as_secs_f64();
    Ok(out)
}

/// The answer of the full scan: each lookup's rows, and whether its sampled line was among them.
struct Oracle {
    positions: Vec<Vec<Position>>,
    probe_found: Vec<bool>,
    rows: u64,
    keys: DistinctKeys,
    seconds: f64,
}

/// Distinct (public IP, port, protocol) keys: the entries of a sidecar index per row group or per file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DistinctKeys {
    /// Rows.
    pub rows: u64,
    /// Row groups.
    pub row_groups: u64,
    /// Files.
    pub files: u64,
    /// Distinct keys of each row group, summed: the entries of an index from key to row group.
    pub row_group_keys: u64,
    /// Distinct keys of each file, summed: the entries of an index from key to file.
    pub file_keys: u64,
}

/// Reads every row of every segment once and answers all lookups from it.
fn oracle(segments: &[Segment], queries: &[Query]) -> Result<Oracle, String> {
    let started = Instant::now();
    let per_segment: Vec<Result<Found, String>> = std::thread::scope(|scope| {
        let handles: Vec<_> = segments
            .iter()
            .enumerate()
            .map(|(s, seg)| scope.spawn(move || scan_segment(s, seg, queries)))
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err("a scan thread panicked".to_owned()))
            })
            .collect()
    });
    let mut positions = vec![Vec::new(); queries.len()];
    let mut probe_found = vec![false; queries.len()];
    let mut rows = 0;
    let mut keys = DistinctKeys::default();
    for result in per_segment {
        let (found, scanned, k) = result?;
        rows += scanned;
        keys.rows += k.rows;
        keys.row_groups += k.row_groups;
        keys.files += k.files;
        keys.row_group_keys += k.row_group_keys;
        keys.file_keys += k.file_keys;
        for (q, position, is_probe) in found {
            positions[q].push(position);
            probe_found[q] |= is_probe;
        }
    }
    for p in &mut positions {
        p.sort_unstable();
    }
    Ok(Oracle {
        positions,
        probe_found,
        rows,
        keys,
        seconds: started.elapsed().as_secs_f64(),
    })
}

type Found = (Vec<(usize, Position, bool)>, u64, DistinctKeys);

/// A (public IP, port, protocol) key in 64 bits: the IPv4 address (the last 4 bytes of the stored IPv4-mapped
/// address, or a hash of an IPv6 one), the port and the protocol.
fn key(ip: &[u8], port: Option<u32>, protocol: i32) -> u64 {
    let address = match ip.get(12..16) {
        Some(v4) if ip[..12] == [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff] => {
            u64::from(u32::from_be_bytes([v4[0], v4[1], v4[2], v4[3]]))
        }
        _ => ip.iter().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
            (h ^ u64::from(*b)).wrapping_mul(0x100_0000_01b3)
        }),
    };
    (address << 32)
        ^ (u64::from(port.unwrap_or(u32::MAX) & 0xff_ffff) << 8)
        ^ u64::from(protocol.to_le_bytes()[0])
}

fn distinct(mut keys: Vec<u64>) -> Vec<u64> {
    keys.sort_unstable();
    keys.dedup();
    keys
}

fn scan_segment(s: usize, seg: &Segment, queries: &[Query]) -> Result<Found, String> {
    let mut by_key: HashMap<([u8; 16], i32), Vec<usize>> = HashMap::new();
    for (i, q) in queries.iter().enumerate() {
        if q.tenant_id == seg.tenant_id {
            by_key.entry((q.ip, q.protocol)).or_default().push(i);
        }
    }
    let mut found = Vec::new();
    let mut rows = 0;
    let mut keys = DistinctKeys {
        files: 1,
        ..DistinctKeys::default()
    };
    let mut file_keys = Vec::new();
    let s_index = u32::try_from(s).map_err(|e| e.to_string())?;
    let metadata = &seg.plain;
    let mut leaves = seg.columns.to_vec();
    leaves.extend(seg.event_id);
    for rg in 0..metadata.metadata().num_row_groups() {
        let mask = ProjectionMask::leaves(
            metadata.metadata().file_metadata().schema_descr(),
            leaves.clone(),
        );
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            seg.reader.clone(),
            metadata.clone(),
        )
        .with_projection(mask)
        .with_row_groups(vec![rg])
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|e| e.to_string())?;
        let rg_index = u32::try_from(rg).map_err(|e| e.to_string())?;
        let mut row = 0u32;
        let mut rg_keys = Vec::new();
        for batch in reader {
            let batch = batch.map_err(|e| e.to_string())?;
            let columns = SortColumns::of(&batch)?;
            let stream = batch
                .column_by_name(EVENT_ID[0])
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or("column ingest_stream missing or of another type")?;
            let position = batch
                .column_by_name(EVENT_ID[1])
                .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
                .ok_or("column ingest_position missing or of another type")?;
            for i in 0..batch.num_rows() {
                if !columns.ip.is_null(i) {
                    let port = (!columns.port.is_null(i)).then(|| u32::from(columns.port.value(i)));
                    rg_keys.push(key(columns.ip.value(i), port, columns.protocol.value(i)));
                    let mut key = [0u8; 16];
                    key.copy_from_slice(columns.ip.value(i));
                    if let Some(list) = by_key.get(&(key, columns.protocol.value(i))) {
                        for q in list {
                            let query = &queries[*q];
                            if columns.matches(query, i) {
                                let is_probe = query.probe.as_deref().is_some_and(|id| {
                                    *id == format!("{}@{}", stream.value(i), position.value(i))
                                });
                                found.push((*q, (s_index, rg_index, row), is_probe));
                            }
                        }
                    }
                }
                row += 1;
            }
            rows += batch.num_rows() as u64;
        }
        let rg_keys = distinct(rg_keys);
        keys.row_groups += 1;
        keys.row_group_keys += rg_keys.len() as u64;
        file_keys.extend(rg_keys);
    }
    keys.rows = rows;
    keys.file_keys = distinct(file_keys).len() as u64;
    seg.reader.take();
    Ok((found, rows, keys))
}

/// Percentiles of one measure.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Dist {
    /// Mean.
    pub mean: f64,
    /// Median.
    pub p50: f64,
    /// 95th percentile.
    pub p95: f64,
    /// 99th percentile.
    pub p99: f64,
    /// Largest.
    pub max: f64,
}

impl Dist {
    fn of(mut values: Vec<f64>) -> Self {
        if values.is_empty() {
            return Self::default();
        }
        values.sort_by(f64::total_cmp);
        let at = |p: f64| {
            let rank = (p * values.len() as f64).ceil() as usize;
            values[rank.clamp(1, values.len()) - 1]
        };
        Self {
            mean: values.iter().sum::<f64>() / values.len() as f64,
            p50: at(0.50),
            p95: at(0.95),
            p99: at(0.99),
            max: values[values.len() - 1],
        }
    }
}

/// The results of one method on one kind of lookup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Summary {
    /// Method.
    pub method: Method,
    /// Page cache.
    #[serde(default)]
    pub cache: Cache,
    /// Kind of lookup.
    pub kind: Kind,
    /// Lookups.
    pub queries: u64,
    /// Lookups that found at least one row.
    pub found: u64,
    /// Rows found, all lookups together.
    pub rows_found: u64,
    /// Files the catalog kept.
    pub files: Dist,
    /// Row groups read.
    pub row_groups: Dist,
    /// Data pages of the four sort columns read.
    pub pages: Dist,
    /// Rows decoded.
    pub rows_read: Dist,
    /// Bytes read.
    pub bytes: Dist,
    /// Read requests.
    pub requests: Dist,
    /// Milliseconds.
    pub milliseconds: Dist,
}

/// Everything a lookup run measured.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LookupReport {
    /// What was run.
    pub options: LookupOptions,
    /// The footers and page indexes, read once per file.
    pub metadata: MetadataCost,
    /// Rows the full scan read.
    pub oracle_rows: u64,
    /// Seconds the full scan took, all files in parallel.
    pub oracle_seconds: f64,
    /// The entries a sidecar index would hold.
    #[serde(default)]
    pub distinct_keys: DistinctKeys,
    /// Bytes hashed with SHA-256, every file once, after the full scan (so from the page cache, one thread).
    #[serde(default)]
    pub sha256_bytes: u64,
    /// Seconds for those hashes: what checking every file's SHA-256 per query would add.
    #[serde(default)]
    pub sha256_seconds: f64,
    /// Results per method and kind.
    pub results: Vec<Summary>,
    /// Answers that differed from the full scan, and sampled lines not found.
    pub mismatches: Vec<String>,
}

/// The lookups: `options.queries` of each kind, from the sampled lines.
///
/// # Errors
/// If there are no sampled lines or an address is not IPv4.
pub fn queries(
    model: &Model,
    probes: &[Probe],
    options: &LookupOptions,
) -> Result<Vec<Query>, String> {
    if probes.is_empty() {
        return Err("no sampled lines".to_owned());
    }
    let mut pools: HashMap<&str, Vec<Ipv4Addr>> = HashMap::new();
    for r in &model.routers {
        pools.entry(&r.tenant_id).or_default().extend(&r.pool);
    }
    let ip = |text: &str| -> Result<[u8; 16], String> {
        let v4: Ipv4Addr = text.parse().map_err(|_| format!("not IPv4: {text}"))?;
        Ok(v4.to_ipv6_mapped().octets())
    };
    let protocol = |text: &str| i32::from(text != "tcp") + 1;
    let tolerance = options.tolerance_seconds;
    let window = |t: i64| ((t - tolerance) * NANOS, (t + tolerance + 1) * NANOS - 1);
    let block = options.block.max(1);
    let mut out = Vec::new();
    let n = options.queries;
    for i in 0..n {
        let p = &probes[i * probes.len() / n.max(1)];
        let (from_ns, to_ns) = window(p.event_time_seconds);
        let exact = Query {
            kind: Kind::Exact,
            tenant_id: p.tenant_id.clone(),
            ip: ip(&p.public_ip)?,
            ports: (p.public_port, p.public_port),
            protocol: protocol(&p.protocol),
            from_ns,
            to_ns,
            probe: Some(p.event_id.clone()),
        };
        let start = p.public_port - p.public_port % block;
        out.push(Query {
            kind: Kind::Block,
            ports: (start, (start + block - 1).min(65_535)),
            ..exact.clone()
        });
        out.push(exact);
    }
    for i in 0..n {
        let mut rng = Rng::for_line(options.seed, i as u64);
        let p = &probes[rng.below(u32::try_from(probes.len()).unwrap_or(u32::MAX)) as usize];
        let pool = pools
            .get(p.tenant_id.as_str())
            .ok_or_else(|| format!("no pool for {}", p.tenant_id))?;
        let address = pool[rng.below(u32::try_from(pool.len()).unwrap_or(1)) as usize];
        let port = EPHEMERAL.0 + rng.below(EPHEMERAL.1 - EPHEMERAL.0 + 1);
        let (from_ns, to_ns) = window(p.event_time_seconds);
        out.push(Query {
            kind: Kind::Random,
            tenant_id: p.tenant_id.clone(),
            ip: address.to_ipv6_mapped().octets(),
            ports: (port, port),
            protocol: if rng.unit() < 0.75 { 1 } else { 2 },
            from_ns,
            to_ns,
            probe: None,
        });
    }
    out.sort_by_key(|q| q.kind);
    Ok(out)
}

fn read_probes(path: &Path) -> Result<Vec<Probe>, String> {
    fs::read_to_string(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .lines()
        .map(|l| serde_json::from_str(l).map_err(|e| format!("{}: {e}", path.display())))
        .collect()
}

/// Runs the benchmark on the dataset in `dir` (written by `generate`) and writes [`REPORT_FILE`] there.
///
/// # Errors
/// If the dataset cannot be read, or an answer differs from the full scan (the report is written first).
pub fn run(dir: &Path, options: &LookupOptions) -> Result<LookupReport, String> {
    let generated: Report = serde_json::from_str(
        &fs::read_to_string(dir.join("report.json")).map_err(|e| format!("report.json: {e}"))?,
    )
    .map_err(|e| format!("report.json: {e}"))?;
    let model = Model::new(&generated.shape)?;
    let probes = read_probes(&dir.join("probes.jsonl"))?;
    let queries = queries(&model, &probes, options)?;
    let (segments, metadata) = open_segments(&dir.join("data"))?;
    let truth = oracle(&segments, &queries)?;
    let started = Instant::now();
    let mut sha256_bytes = 0;
    for seg in &segments {
        segment_writer::manifest::sha256_file(&seg.path).map_err(|e| e.to_string())?;
        sha256_bytes += seg.reader.length;
    }
    let sha256_seconds = started.elapsed().as_secs_f64();

    let bloom = !segments.is_empty() && segments.iter().all(|s| s.bloom);
    let methods = methods(bloom);
    let mut mismatches = Vec::new();
    let mut measured: HashMap<(Method, Kind, Cache), Vec<Outcome>> = HashMap::new();
    let mut full_scans: HashMap<Kind, usize> = HashMap::new();
    let differs = |i: usize, q: &Query, method: Method, outcome: &Outcome, cache: Cache| {
        (outcome.positions != truth.positions[i]).then(|| {
            format!(
                "{:?} lookup {i} with {method:?} ({cache:?}): {} rows, the full scan found {}",
                q.kind,
                outcome.positions.len(),
                truth.positions[i].len()
            )
        })
    };
    for (i, q) in queries.iter().enumerate() {
        if q.probe.is_some() && !truth.probe_found[i] {
            mismatches.push(format!(
                "{:?} lookup {i}: the sampled line was not found",
                q.kind
            ));
        }
        for &method in &methods {
            if method == Method::FullScan {
                let done = full_scans.entry(q.kind).or_default();
                if *done >= options.full_scans {
                    continue;
                }
                *done += 1;
            }
            let outcome = lookup(&segments, q, method)?;
            mismatches.extend(differs(i, q, method, &outcome, Cache::Warm));
            measured
                .entry((method, q.kind, Cache::Warm))
                .or_default()
                .push(outcome);
        }
    }
    // The cold pass: the first `cold` exact lookups, each method after the files are dropped from the cache.
    let exact = queries
        .iter()
        .enumerate()
        .filter(|(_, q)| q.kind == Kind::Exact)
        .take(options.cold);
    for (i, q) in exact {
        for &method in methods.iter().filter(|m| **m != Method::FullScan) {
            evict(&segments)?;
            let outcome = lookup(&segments, q, method)?;
            mismatches.extend(differs(i, q, method, &outcome, Cache::Cold));
            measured
                .entry((method, q.kind, Cache::Cold))
                .or_default()
                .push(outcome);
        }
    }
    let mut results: Vec<Summary> = measured
        .into_iter()
        .map(|((method, kind, cache), outcomes)| summarize(method, kind, cache, &outcomes))
        .collect();
    results.sort_by_key(|s| (s.cache, s.kind, s.method));
    let report = LookupReport {
        options: options.clone(),
        metadata,
        oracle_rows: truth.rows,
        oracle_seconds: truth.seconds,
        distinct_keys: truth.keys,
        sha256_bytes,
        sha256_seconds,
        results,
        mismatches,
    };
    let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    fs::write(dir.join(REPORT_FILE), text + "\n").map_err(|e| e.to_string())?;
    if !report.mismatches.is_empty() {
        return Err(format!(
            "{} answers differ from the full scan; first: {}",
            report.mismatches.len(),
            report.mismatches[0]
        ));
    }
    Ok(report)
}

fn summarize(method: Method, kind: Kind, cache: Cache, outcomes: &[Outcome]) -> Summary {
    let dist = |f: &dyn Fn(&Outcome) -> f64| Dist::of(outcomes.iter().map(f).collect());
    Summary {
        method,
        cache,
        kind,
        queries: outcomes.len() as u64,
        found: outcomes.iter().filter(|o| !o.positions.is_empty()).count() as u64,
        rows_found: outcomes.iter().map(|o| o.positions.len() as u64).sum(),
        files: dist(&|o| o.files as f64),
        row_groups: dist(&|o| o.row_groups as f64),
        pages: dist(&|o| o.pages as f64),
        rows_read: dist(&|o| o.rows_read as f64),
        bytes: dist(&|o| o.bytes as f64),
        requests: dist(&|o| o.requests as f64),
        milliseconds: dist(&|o| o.seconds * 1_000.0),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn ranges_intersect_and_merge() {
        assert_eq!(intersect(&[0..10, 20..30], &[5..25]), vec![5..10, 20..25]);
        assert_eq!(intersect(&[0..10], &[10..20]), Vec::<Range<usize>>::new());
        assert_eq!(intersect(&[], &[0..5]), Vec::<Range<usize>>::new());
        let mut list = vec![0..10];
        push_range(&mut list, 10..20);
        push_range(&mut list, 30..40);
        assert_eq!(list, vec![0..20, 30..40]);
    }

    #[test]
    fn a_selection_covers_the_row_group_exactly() {
        let s = selection(&[2..4, 8..10], 12);
        let selectors: Vec<RowSelector> = s.into();
        assert_eq!(
            selectors,
            vec![
                RowSelector::skip(2),
                RowSelector::select(2),
                RowSelector::skip(4),
                RowSelector::select(2),
                RowSelector::skip(2),
            ]
        );
    }

    #[test]
    fn min_max_tests_keep_only_possible_matches() {
        let ip = [7u8; 16];
        assert!(range_may_match(&[0; 16], &[9; 16], Test::Bytes(&ip)));
        assert!(!range_may_match(&[8; 16], &[9; 16], Test::Bytes(&ip)));
        let le = |v: i32| v.to_le_bytes();
        assert!(range_may_match(
            &le(40_000),
            &le(50_000),
            Test::Unsigned(49_000, 60_000)
        ));
        assert!(!range_may_match(
            &le(40_000),
            &le(50_000),
            Test::Unsigned(50_001, 60_000)
        ));
        assert!(!range_may_match(&le(1), &le(1), Test::Signed(2, 2)));
        let ll = |v: i64| v.to_le_bytes();
        assert!(range_may_match(&ll(10), &ll(20), Test::Long(20, 30)));
        assert!(!range_may_match(&ll(10), &ll(20), Test::Long(21, 30)));
        // Unknown bounds never drop data.
        assert!(range_may_match(&[1, 2], &[3], Test::Unsigned(0, 1)));
        assert!(chunk_may_match(None, Test::Signed(1, 1)));
    }
}
