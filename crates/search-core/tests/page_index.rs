//! The checked page-index loader and its cache (part 2.2b2a, ADR 0012 steps 4 to 6), without PostgreSQL. Segments
//! are written by the real segment writer, and each catalog row is built from the writer's own manifest, as
//! registration records it.

use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::canonical::v1::{CanonicalEvent, IngestRef};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use pbjson_types::Timestamp;
use search_core::page_index::{load, sort_columns};
use search_core::{
    CacheLimits, DEFAULT_MAX_FOOTER_BYTES, DataRoot, Fallback, PageIndexCache, PageIndexRef,
    PageIndexState, SegmentFile, SegmentRef,
};
use segment_writer::manifest::{read_manifest, sha256_hex};
use segment_writer::{SegmentConfig, SegmentWriter, list_manifests};

/// 2026-11-18T19:20:00Z, on a 5-minute boundary.
const T0: i64 = 1_795_029_600;
const ROWS: u64 = 2_500;

struct Sandbox {
    dir: PathBuf,
}

impl Sandbox {
    fn new(test: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("page_index_{test}_{}", std::process::id()));
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        fs::create_dir_all(dir.join("data")).expect("data root");
        Self { dir }
    }

    fn root(&self) -> PathBuf {
        self.dir.join("data")
    }

    /// One window per tenant, `ROWS` rows each, in row groups of 1,000 rows and the writer's 1,024-row pages.
    fn write(&self, tenants: &[&str]) -> Vec<SegmentRef> {
        let mut config = SegmentConfig::new(self.root());
        config.allowed_lateness_seconds = 86_400;
        config.max_batch_events = 1_000;
        let mut writer = SegmentWriter::new(config).expect("writer");
        for tenant in tenants {
            for position in 0..ROWS {
                writer.push(event(tenant, position)).expect("push");
            }
        }
        writer.finish().expect("finish");
        let mut rows: Vec<SegmentRef> = list_manifests(&self.root())
            .expect("manifests")
            .iter()
            .map(|m| catalog_row(&self.root(), m))
            .collect();
        rows.sort_by(|a, b| a.tenant_id.cmp(&b.tenant_id));
        rows
    }

    fn open(&self, row: &SegmentRef) -> SegmentFile {
        DataRoot::open(&self.root(), DEFAULT_MAX_FOOTER_BYTES)
            .expect("data root")
            .open_segment(row)
            .expect("the segment opens")
    }

    fn path(&self, row: &SegmentRef) -> PathBuf {
        self.root().join(&row.relative_path)
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn catalog_row(root: &Path, manifest: &Path) -> SegmentRef {
    let m = read_manifest(manifest).expect("manifest");
    let file = manifest.parent().expect("directory").join(&m.file);
    SegmentRef {
        segment_id: format!("{}-{}", m.writer_id, m.sequence),
        tenant_id: m.tenant_id,
        event_type: m.event_type,
        relative_path: file
            .strip_prefix(root)
            .expect("under the root")
            .to_str()
            .expect("UTF-8")
            .to_owned(),
        schema_version: i32::try_from(m.schema_version).expect("version"),
        segment_format_version: i32::try_from(m.segment_format_version).expect("version"),
        window_start_seconds: m.window_start_seconds,
        window_minutes: i16::try_from(m.window_minutes).expect("minutes"),
        is_late: m.late,
        event_time_min_ns: m.event_time_min_nanos,
        event_time_max_ns: m.event_time_max_nanos,
        size_bytes: i64::try_from(m.size_bytes).expect("size"),
        row_count: i64::try_from(m.row_count).expect("rows"),
        row_groups: i32::try_from(m.row_groups).expect("row groups"),
        sha256: m.sha256,
        codec: m.codec,
        page_index: m.page_index.map(|r| PageIndexRef {
            offset: i64::try_from(r.offset).expect("offset"),
            length: i64::try_from(r.length).expect("length"),
            sha256: r.sha256,
        }),
    }
}

fn event(tenant: &str, position: u64) -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    let mut e: CanonicalEvent = serde_json::from_value(v["events"][0].clone()).expect("event");
    let second = T0 + i64::try_from(position % 290).expect("second");
    e.tenant_id = tenant.to_owned();
    e.event_time_utc = Some(Timestamp {
        seconds: second,
        nanos: 0,
    });
    e.receive_time_utc = e.event_time_utc;
    e.public_port = Some(u32::try_from(1_024 + position * 13 % 60_000).expect("port"));
    e.ingest_ref = Some(IngestRef {
        stream: format!("test-{tenant}"),
        position,
    });
    e.event_id = format!("test-{tenant}@{position}");
    e.validation_flags.retain(|f| *f < 5);
    e
}

fn region(row: &SegmentRef) -> PageIndexRef {
    row.page_index.clone().expect("the writer records a region")
}

fn overwrite(file: &Path, offset: u64, bytes: &[u8]) {
    fs::OpenOptions::new()
        .write(true)
        .open(file)
        .expect("open")
        .write_all_at(bytes, offset)
        .expect("write");
}

fn checked(state: &PageIndexState) -> &Arc<parquet::file::metadata::ParquetMetaData> {
    match state {
        PageIndexState::Checked(metadata) => metadata,
        PageIndexState::Fallback(reason) => panic!("expected a checked page index, got {reason}"),
    }
}

const LIMIT: u64 = 64 * 1024 * 1024;

#[test]
fn a_new_segment_gives_a_checked_page_index_with_min_max_of_the_sort_columns_only() {
    let sandbox = Sandbox::new("checked");
    let row = sandbox.write(&["tenant-a"]).remove(0);
    let file = sandbox.open(&row);
    let state = load(&file, LIMIT).expect("load");
    let metadata = checked(&state);
    let columns = sort_columns(metadata).expect("sort columns");
    let raw = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|c| c.path().string() == "raw_message")
        .expect("raw_message");
    assert_eq!(metadata.num_row_groups(), 3);
    for number in 0..metadata.num_row_groups() {
        let index = metadata.page_index_for_row_group(number);
        for c in columns {
            assert!(index.column_index(c).is_some(), "column index of {c}");
            assert!(index.page_locations(c).is_some(), "offset index of {c}");
        }
        // Min/max only for the sort columns; page locations for every column (part 2.3b1), so a session's records
        // are read whole, page by page.
        assert!(index.column_index(raw).is_none());
        assert!(index.page_locations(raw).is_some());
    }
}

#[test]
fn a_segment_without_a_region_hash_is_read_by_statistics_only() {
    // Owner, 10 Dec 2026, decision B: a segment written before part 2.2b is never read with its unchecked page
    // index, even though the file has one.
    let sandbox = Sandbox::new("no-hash");
    let mut row = sandbox.write(&["tenant-a"]).remove(0);
    row.page_index = None;
    let file = sandbox.open(&row);
    assert!(
        file.metadata
            .row_group(0)
            .column(0)
            .offset_index_offset()
            .is_some()
    );
    let state = load(&file, LIMIT).expect("load");
    assert_eq!(state.fallback(), Some(Fallback::NoRegionHash));
}

#[test]
fn a_changed_byte_in_the_region_is_caught_by_the_checksum() {
    let sandbox = Sandbox::new("changed");
    let row = sandbox.write(&["tenant-a"]).remove(0);
    let at = u64::try_from(region(&row).offset + region(&row).length / 2).expect("offset");
    let path = sandbox.path(&row);
    let mut byte = [0u8; 1];
    File::open(&path)
        .expect("open")
        .read_exact_at(&mut byte, at)
        .expect("read");
    overwrite(&path, at, &[byte[0] ^ 0x01]);
    // The size and footer are unchanged, so the segment still opens (part 2.1b); only the region check sees it.
    let file = sandbox.open(&row);
    assert_eq!(
        load(&file, LIMIT).expect("load").fallback(),
        Some(Fallback::ChecksumDiffers)
    );
}

#[test]
fn a_region_that_hashes_right_but_cannot_be_decoded_is_refused() {
    let sandbox = Sandbox::new("undecodable");
    let mut row = sandbox.write(&["tenant-a"]).remove(0);
    let r = region(&row);
    let garbage = vec![0xFFu8; usize::try_from(r.length).expect("length")];
    overwrite(
        &sandbox.path(&row),
        u64::try_from(r.offset).expect("offset"),
        &garbage,
    );
    // As if the catalog had recorded this region: the hash matches, the contents are not a page index.
    row.page_index = Some(PageIndexRef {
        sha256: sha256_hex(&garbage),
        ..r
    });
    let file = sandbox.open(&row);
    assert_eq!(
        load(&file, LIMIT).expect("load").fallback(),
        Some(Fallback::Undecodable)
    );
}

#[test]
fn a_region_other_than_the_catalogs_is_refused() {
    let sandbox = Sandbox::new("elsewhere");
    let row = sandbox.write(&["tenant-a"]).remove(0);
    for change in [(1, 0), (0, -1), (0, 1)] {
        let mut moved = row.clone();
        let r = region(&row);
        moved.page_index = Some(PageIndexRef {
            offset: r.offset + change.0,
            length: r.length + change.1,
            ..r
        });
        let file = sandbox.open(&moved);
        assert_eq!(
            load(&file, LIMIT).expect("load").fallback(),
            Some(Fallback::RegionDiffers),
            "{change:?}"
        );
    }
}

#[test]
fn a_region_above_the_limit_is_not_read() {
    let sandbox = Sandbox::new("too-large");
    let row = sandbox.write(&["tenant-a"]).remove(0);
    let file = sandbox.open(&row);
    let length = u64::try_from(region(&row).length).expect("length");
    assert_eq!(
        load(&file, length - 1).expect("load").fallback(),
        Some(Fallback::RegionTooLarge)
    );
    assert!(load(&file, length).expect("load").fallback().is_none());
}

#[test]
fn a_file_without_a_page_index_is_read_by_statistics_only() {
    let sandbox = Sandbox::new("no-index");
    let original = sandbox.write(&["tenant-a"]).remove(0);
    let path = sandbox.path(&original);
    // The same rows, row groups and footer keys, written with chunk statistics only: no column index.
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(File::open(&path).expect("open")).expect("reader");
    let keys: Vec<_> = reader
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .expect("keys")
        .iter()
        .filter(|k| k.key.starts_with("isp."))
        .cloned()
        .collect();
    let schema = reader.schema().clone();
    let batches: Vec<_> = reader
        .build()
        .expect("batches")
        .collect::<Result<_, _>>()
        .expect("read");
    let copy = path.with_file_name("part-w9-000001.parquet");
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).expect("level")))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_max_row_group_row_count(Some(1_000))
        .set_key_value_metadata(Some(keys))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create(&copy).expect("create"),
        schema,
        Some(properties),
    )
    .expect("writer");
    for batch in &batches {
        writer.write(batch).expect("write");
    }
    writer.close().expect("close");
    let bytes = fs::read(&copy).expect("read");
    let mut row = original.clone();
    row.relative_path = copy
        .strip_prefix(sandbox.root())
        .expect("under the root")
        .to_str()
        .expect("UTF-8")
        .to_owned();
    row.size_bytes = i64::try_from(bytes.len()).expect("size");
    row.sha256 = sha256_hex(&bytes);
    let file = sandbox.open(&row);
    // Parquet always writes offset indexes; without page statistics there is no column index, so no min/max to
    // skip pages by.
    assert!(
        file.metadata
            .row_group(0)
            .column(0)
            .column_index_offset()
            .is_none()
    );
    assert_eq!(
        load(&file, LIMIT).expect("load").fallback(),
        Some(Fallback::NoPageIndex)
    );
}

#[test]
fn the_cache_answers_again_and_counts_every_outcome() {
    let sandbox = Sandbox::new("cache");
    let rows = sandbox.write(&["tenant-a"]);
    let cache = PageIndexCache::new(CacheLimits::default());
    let file = sandbox.open(&rows[0]);
    let first = cache.get(&file).expect("first");
    let second = cache.get(&file).expect("second");
    assert!(
        Arc::ptr_eq(checked(&first), checked(&second)),
        "served from the cache"
    );
    let mut old = rows[0].clone();
    old.page_index = None;
    old.segment_id.push_str("-old");
    let old_file = sandbox.open(&old);
    for _ in 0..2 {
        assert_eq!(
            cache.get(&old_file).expect("old").fallback(),
            Some(Fallback::NoRegionHash)
        );
    }
    let stats = cache.stats();
    assert_eq!((stats.loads, stats.hits, stats.checked), (2, 2, 1));
    assert_eq!(stats.fallbacks.get(&Fallback::NoRegionHash), Some(&1));
    assert_eq!(stats.entries, 2);
    assert!(stats.bytes > 0);
}

#[test]
fn the_cache_stays_within_its_byte_limit() {
    let sandbox = Sandbox::new("limit");
    let rows = sandbox.write(&["tenant-a", "tenant-b"]);
    let files: Vec<SegmentFile> = rows.iter().map(|r| sandbox.open(r)).collect();
    let one = {
        let probe = PageIndexCache::new(CacheLimits::default());
        probe.get(&files[0]).expect("probe");
        probe.stats().bytes
    };
    // Room for one entry: the second evicts the first, which must then be loaded again.
    let cache = PageIndexCache::new(CacheLimits {
        max_bytes: one + one / 2,
        ..CacheLimits::default()
    });
    cache.get(&files[0]).expect("a");
    cache.get(&files[1]).expect("b");
    cache.get(&files[0]).expect("a again");
    let stats = cache.stats();
    assert_eq!((stats.loads, stats.hits, stats.evictions), (3, 0, 2));
    assert_eq!(stats.entries, 1);
    assert!(stats.bytes <= one + one / 2);

    // A result larger than the whole limit is answered and not kept.
    let tiny = PageIndexCache::new(CacheLimits {
        max_bytes: 1_000,
        ..CacheLimits::default()
    });
    assert!(tiny.get(&files[0]).expect("answered").fallback().is_none());
    let stats = tiny.stats();
    assert_eq!((stats.too_large, stats.entries, stats.bytes), (1, 0, 0));
}
