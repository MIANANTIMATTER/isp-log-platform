//! The lookup benchmark (part 2.2a2a) on a small generated dataset: every answer equals the full scan's.

use std::fs;
use std::path::{Path, PathBuf};

use lookup_bench::lookup::{self, Kind, LookupOptions, Method, REPORT_FILE};
use lookup_bench::{Shape, generate};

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
