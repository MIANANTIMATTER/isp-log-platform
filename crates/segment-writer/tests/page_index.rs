//! Part 2.2b1 (ADR 0012): small data pages, `public_port` delta-encoded without a dictionary, and the
//! page-index region's SHA-256 in the manifest.

use std::fs::{self, File};
use std::path::{Path, PathBuf};

use common::canonical::v1::{CanonicalEvent, IngestRef};
use parquet::basic::Encoding;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use segment_writer::manifest::{page_index_bounds, read_manifest, sha256_hex};
use segment_writer::{
    Manifest, SegmentConfig, SegmentWriter, list_manifests, page_index_region, verify_segment,
};
use serde::Deserialize;

const ROWS: u64 = 5_000;
const PAGE_ROWS: usize = 256;

#[derive(Deserialize)]
struct Expected {
    events: Vec<CanonicalEvent>,
}

fn base_event() -> CanonicalEvent {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
    let text = fs::read_to_string(path).expect("read fixture");
    serde_json::from_str::<Expected>(&text)
        .expect("parse fixture")
        .events
        .remove(0)
}

fn sandbox(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("page-index-{name}"));
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("clean");
    }
    dir
}

/// One segment of `ROWS` rows in one window, with many public ports.
fn write_segment(name: &str, page_rows: usize) -> (PathBuf, PathBuf, Manifest) {
    let dir = sandbox(name);
    let mut config = SegmentConfig::new(dir.clone());
    config.allowed_lateness_seconds = 86_400;
    config.data_page_rows = page_rows;
    let mut writer = SegmentWriter::new(config).expect("writer");
    let base = base_event();
    for position in 0..ROWS {
        let mut e = base.clone();
        e.event_id = format!("page-index@{position}");
        e.ingest_ref = Some(IngestRef {
            stream: "page-index".to_owned(),
            position,
        });
        e.public_port = Some(u32::try_from(1_024 + position * 7 % 60_000).expect("port"));
        writer.push(e).expect("push");
    }
    writer.finish().expect("finish");
    let manifests = list_manifests(&dir).expect("list");
    assert_eq!(manifests.len(), 1, "one window, one segment");
    let manifest_path = manifests.into_iter().next().expect("manifest");
    let manifest = verify_segment(&manifest_path).expect("verify");
    (dir, manifest_path, manifest)
}

#[test]
fn pages_hold_at_most_the_configured_rows_and_public_port_is_delta_encoded() {
    let (dir, manifest_path, manifest) = write_segment("pages", PAGE_ROWS);
    let file = File::open(manifest_path.with_file_name(&manifest.file)).expect("open");
    let metadata = ParquetMetaDataReader::new()
        .with_page_index_policy(PageIndexPolicy::Required)
        .parse_and_finish(&file)
        .expect("footer and page index");
    let schema = metadata.file_metadata().schema_descr();
    let port = schema
        .columns()
        .iter()
        .position(|c| c.path().string() == "public_port")
        .expect("public_port");
    let mut port_pages = 0;
    for (number, group) in metadata.row_groups().iter().enumerate() {
        let rows = u64::try_from(group.num_rows()).expect("rows");
        let index = metadata.page_index_for_row_group(number);
        for column in 0..group.num_columns() {
            let locations = index
                .page_locations(column)
                .expect("an offset index per column");
            let starts: Vec<u64> = locations
                .iter()
                .map(|p| u64::try_from(p.first_row_index).expect("first row"))
                .chain(std::iter::once(rows))
                .collect();
            for pair in starts.windows(2) {
                let (start, end) = (pair[0], pair[1]);
                assert!(end > start, "pages are in order");
                assert!(
                    end - start <= PAGE_ROWS as u64,
                    "a page holds {} rows",
                    end - start
                );
            }
        }
        port_pages += index.page_locations(port).expect("public_port pages").len();
        let chunk = group.column(port);
        assert!(
            chunk.dictionary_page_offset().is_none(),
            "public_port has no dictionary"
        );
        assert!(
            chunk
                .encodings()
                .any(|e| e == Encoding::DELTA_BINARY_PACKED),
            "public_port is delta-encoded"
        );
    }
    assert!(
        port_pages >= (ROWS as usize).div_ceil(PAGE_ROWS),
        "{port_pages} pages"
    );
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn the_manifest_records_the_page_index_region_and_its_hash() {
    let (dir, manifest_path, manifest) = write_segment("region", PAGE_ROWS);
    let parquet = manifest_path.with_file_name(&manifest.file);
    let region = manifest.page_index.clone().expect("a region");
    assert_eq!(
        page_index_region(&parquet).expect("region"),
        Some(region.clone())
    );

    // Recomputed from the footer's own offsets: the region holds every column and offset index.
    let bytes = fs::read(&parquet).expect("read");
    let file = File::open(&parquet).expect("open");
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .expect("footer");
    let (offset, length) = page_index_bounds(&metadata, bytes.len() as u64)
        .expect("bounds")
        .expect("a page index");
    assert_eq!((offset, length), (region.offset, region.length));
    let start = usize::try_from(offset).expect("offset");
    let end = start + usize::try_from(length).expect("length");
    assert_eq!(sha256_hex(&bytes[start..end]), region.sha256);
    for group in metadata.row_groups() {
        for column in group.columns() {
            let index = column.column_index_offset().expect("column index");
            let offsets = column.offset_index_offset().expect("offset index");
            for at in [index, offsets] {
                let at = u64::try_from(at).expect("offset");
                assert!(at >= region.offset && at < region.offset + region.length);
            }
        }
    }
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn a_manifest_whose_region_hash_differs_is_refused() {
    let (dir, manifest_path, mut manifest) = write_segment("refused", PAGE_ROWS);
    if let Some(region) = manifest.page_index.as_mut() {
        region.sha256 = "0".repeat(64);
    }
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).expect("json"),
    )
    .expect("write");
    let error = verify_segment(&manifest_path).expect_err("refused");
    assert!(error.to_string().contains("page index region"), "{error}");
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn a_manifest_from_before_2_2b_without_a_region_still_verifies() {
    let (dir, manifest_path, _) = write_segment("older", PAGE_ROWS);
    let mut json: serde_json::Value =
        serde_json::from_slice(&fs::read(&manifest_path).expect("read")).expect("json");
    json.as_object_mut()
        .expect("object")
        .remove("page_index")
        .expect("the writer records a region");
    fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&json).expect("json"),
    )
    .expect("write");
    let manifest = verify_segment(&manifest_path).expect("an older manifest verifies");
    assert_eq!(manifest.page_index, None);
    // Written back, it still has no region, so older manifests keep their exact shape.
    let text = serde_json::to_string(&read_manifest(&manifest_path).expect("read")).expect("json");
    assert!(!text.contains("page_index"));
    fs::remove_dir_all(dir).expect("clean");
}

#[test]
fn data_page_rows_out_of_bounds_are_refused() {
    for rows in [0, 127, 100_001] {
        let mut config = SegmentConfig::new(sandbox("bounds"));
        config.data_page_rows = rows;
        let error = SegmentWriter::new(config)
            .err()
            .unwrap_or_else(|| panic!("{rows} rows accepted"));
        assert!(error.to_string().contains("data page rows"), "{error}");
    }
    let mut config = SegmentConfig::new(sandbox("bounds-ok"));
    config.data_page_rows = 100_000;
    assert!(SegmentWriter::new(config).is_ok());
}
