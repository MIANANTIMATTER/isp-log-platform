//! The lookup benchmark (parts 2.2a2a and 2.2a2b) on a small generated dataset: every answer equals the full scan's,
//! on the dataset and on a copy rewritten with bloom filters and smaller pages.

use std::fs;
use std::path::{Path, PathBuf};

use lookup_bench::lookup::{
    self, Cache, Kind, LookupOptions, LookupReport, Method, REPORT_FILE, Summary,
};
use lookup_bench::{RewriteOptions, Shape, generate, rewrite};

fn sandbox(test: &str) -> PathBuf {
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("bench_{test}_{}", std::process::id()));
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("clean");
    }
    fs::create_dir_all(&dir).expect("sandbox");
    dir
}

#[test]
fn every_method_finds_exactly_what_the_full_scan_finds() {
    let dir = sandbox("lookup");
    let shape = Shape {
        tenants: 2,
        routers_per_tenant: 2,
        pool_size: 2,
        subscribers_per_router: 200,
        lines_per_second: 600,
        seconds: 120,
        writers: 1,
        ..Shape::default()
    };
    generate(&shape, &dir, 200).expect("generate");
    let options = LookupOptions {
        queries: 20,
        full_scans: 3,
        tolerance_seconds: 10,
        block: 1_024,
        seed: 3,
        cold: 0,
    };
    let report = lookup::run(&dir, &options).expect("no answer differs from the full scan");
    assert!(report.mismatches.is_empty());
    assert!(dir.join(REPORT_FILE).is_file());
    assert_eq!(report.metadata.rows, shape.lines());
    assert_eq!(report.oracle_rows, shape.lines());

    let get = |method, kind| {
        report
            .results
            .iter()
            .find(|s| s.method == method && s.kind == kind)
            .unwrap_or_else(|| panic!("no result for {method:?} {kind:?}"))
    };
    for kind in [Kind::Exact, Kind::Block, Kind::Random] {
        let (scan, stats, pages) = (
            get(Method::FullScan, kind),
            get(Method::RowGroupStats, kind),
            get(Method::PageIndex, kind),
        );
        assert_eq!(scan.queries, 3);
        assert_eq!((stats.queries, pages.queries), (20, 20));
        assert_eq!(stats.rows_found, pages.rows_found, "{kind:?}");
        assert!(pages.row_groups.mean <= stats.row_groups.mean, "{kind:?}");
        assert!(pages.rows_read.mean <= stats.rows_read.mean, "{kind:?}");
        assert!(pages.pages.mean <= stats.pages.mean, "{kind:?}");
        assert!(stats.bytes.mean > 0.0, "{kind:?}: bytes are counted");
        if kind != Kind::Random {
            assert_eq!(stats.found, 20, "{kind:?}: every sampled line is found");
        }
    }
    // A port block holds the exact port, so it finds at least as many rows.
    assert!(
        get(Method::PageIndex, Kind::Block).rows_found
            >= get(Method::PageIndex, Kind::Exact).rows_found
    );
    fs::remove_dir_all(&dir).expect("clean");
}

#[test]
fn a_dataset_without_samples_is_refused() {
    let dir = sandbox("empty");
    let error = lookup::run(&dir, &LookupOptions::default()).expect_err("nothing to read");
    assert!(error.contains("report.json"), "{error}");
    fs::remove_dir_all(&dir).expect("clean");
}

fn result(report: &LookupReport, method: Method, kind: Kind, cache: Cache) -> &Summary {
    report
        .results
        .iter()
        .find(|s| s.method == method && s.kind == kind && s.cache == cache)
        .unwrap_or_else(|| panic!("no result for {method:?} {kind:?} {cache:?}"))
}

#[test]
fn a_copy_with_bloom_filters_and_small_pages_finds_the_same_rows() {
    let dir = sandbox("rewrite");
    let (original, copy) = (dir.join("original"), dir.join("copy"));
    let shape = Shape {
        tenants: 2,
        routers_per_tenant: 2,
        pool_size: 2,
        subscribers_per_router: 200,
        lines_per_second: 600,
        seconds: 120,
        writers: 1,
        ..Shape::default()
    };
    generate(&shape, &original, 200).expect("generate");
    let options = LookupOptions {
        queries: 20,
        full_scans: 2,
        tolerance_seconds: 10,
        block: 1_024,
        seed: 3,
        cold: 3,
    };
    let before = lookup::run(&original, &options).expect("the original");
    let rewritten = rewrite(
        &original,
        &copy,
        &RewriteOptions {
            bloom_fpp: Some(0.01),
            page_rows: Some(256),
            port_delta: true,
        },
    )
    .expect("rewrite");
    assert_eq!(rewritten.rows, shape.lines());
    assert_eq!(rewritten.row_groups, before.metadata.row_groups);
    assert!(rewritten.bloom_bytes > 0, "bloom filters are written");
    assert!(rewritten.page_index_bytes_after > rewritten.page_index_bytes_before);
    let after =
        lookup::run(&copy, &options).expect("no answer on the copy differs from the full scan");
    assert!(after.mismatches.is_empty());
    assert_eq!(after.metadata.rows, before.metadata.rows);
    assert!(after.metadata.bloom_bytes > 0);
    assert_eq!(before.metadata.bloom_bytes, 0);
    // Pages of at most 256 rows: more pages per chunk than the original's.
    for ((name, a), (_, b)) in after
        .metadata
        .pages_per_chunk
        .iter()
        .zip(&before.metadata.pages_per_chunk)
    {
        assert!(a > b, "{name}: {a} pages per chunk, before {b}");
    }
    // `public_port` has no dictionary page in either: the production writer has written it delta-encoded without
    // one since part 2.2b (ADR 0012), and the copy keeps that.
    let port_dictionary = |r: &LookupReport| {
        r.metadata
            .dictionary_bytes_per_row_group
            .iter()
            .find(|(name, _)| name == "public_port")
            .map(|(_, bytes)| *bytes)
            .expect("public_port")
    };
    assert!(port_dictionary(&before).abs() < f64::EPSILON);
    assert!(port_dictionary(&after).abs() < f64::EPSILON);
    // The original has no bloom filters, so its run has no bloom method.
    assert!(!before.results.iter().any(|s| s.method == Method::Bloom));
    // The sidecar's entries cannot outnumber the rows.
    assert!(after.distinct_keys.row_group_keys <= after.distinct_keys.rows);
    assert!(after.distinct_keys.file_keys <= after.distinct_keys.row_group_keys);
    assert!(after.distinct_keys.file_keys > 0);

    for kind in [Kind::Exact, Kind::Block, Kind::Random] {
        let stats = result(&after, Method::RowGroupStats, kind, Cache::Warm);
        // The same rows as on the original, which the copy holds in the same row groups.
        assert_eq!(
            stats.rows_found,
            result(&before, Method::RowGroupStats, kind, Cache::Warm).rows_found,
            "{kind:?}"
        );
        for method in [Method::PageIndex, Method::Bloom, Method::BloomPageIndex] {
            let s = result(&after, method, kind, Cache::Warm);
            assert_eq!(s.rows_found, stats.rows_found, "{kind:?} {method:?}");
            assert!(
                s.row_groups.mean <= stats.row_groups.mean,
                "{kind:?} {method:?}"
            );
        }
        let (bloom, both) = (
            result(&after, Method::Bloom, kind, Cache::Warm),
            result(&after, Method::BloomPageIndex, kind, Cache::Warm),
        );
        assert!(both.row_groups.mean <= bloom.row_groups.mean, "{kind:?}");
        assert!(both.rows_read.mean <= bloom.rows_read.mean, "{kind:?}");
    }
    // The cold pass ran on exact lookups only, and its answers were checked too.
    for method in [
        Method::RowGroupStats,
        Method::PageIndex,
        Method::Bloom,
        Method::BloomPageIndex,
    ] {
        assert_eq!(result(&after, method, Kind::Exact, Cache::Cold).queries, 3);
    }
    assert!(
        !after
            .results
            .iter()
            .any(|s| s.cache == Cache::Cold && s.kind != Kind::Exact)
    );
    assert!(
        copy.join(lookup_bench::rewrite::REWRITE_REPORT_FILE)
            .is_file()
    );

    // A copy is never written over files.
    let again = rewrite(
        &original,
        &copy,
        &RewriteOptions {
            bloom_fpp: None,
            page_rows: None,
            port_delta: false,
        },
    );
    assert!(
        again
            .expect_err("data/ holds files")
            .contains("already holds files")
    );
    fs::remove_dir_all(&dir).expect("clean");
}
