//! The lookup read path (part 2.2b2b, ADR 0012 steps 2, 4 and 6), without PostgreSQL. Segments are written by the
//! real segment writer, and each catalog row is built from the writer's own manifest, as registration records it.
//! Every answer is compared with a full scan of the same file, read whole and tested here, not by the code under
//! test.

use std::fs::{self, File};
use std::net::IpAddr;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use arrow_array::{Array, FixedSizeBinaryArray, Int32Array, TimestampNanosecondArray, UInt16Array};
use common::canonical::v1::{CanonicalEvent, IngestRef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use pbjson_types::Timestamp;
use search_core::page_index::load;
use search_core::{
    CacheLimits, DEFAULT_MAX_FOOTER_BYTES, DataRoot, Fallback, Lookup, PageIndexCache,
    PageIndexRef, PageIndexState, ReadWith, Reason, RowRef, SearchMetrics, SegmentFile,
    SegmentLookup, SegmentRef, lookup_segment, stored_ip,
};
use segment_writer::manifest::read_manifest;
use segment_writer::{SegmentConfig, SegmentWriter, list_manifests};

/// 2026-11-18T19:20:00Z, on a 5-minute boundary.
const T0: i64 = 1_795_029_600;
const NANOS: i64 = 1_000_000_000;
const ROWS: u64 = 6_000;
/// Rows per row group, and per data page (the writer's lower bound, so each row group has many pages).
const GROUP_ROWS: usize = 2_000;
const PAGE_ROWS: usize = 128;
const LIMIT: u64 = 64 * 1024 * 1024;
/// Documentation addresses (RFC 5737), unevenly used. IPv4 only: the fixtures' private sides are IPv4, and
/// IPv6 lookups are part 2.3b; the stored bytes compare the same way for both.
const ADDRESSES: [&str; 5] = [
    "203.0.113.7",
    "203.0.113.8",
    "198.51.100.20",
    "192.0.2.44",
    "203.0.113.200",
];
const TCP: i32 = 1;
const UDP: i32 = 2;
const ICMP: i32 = 3;

struct Sandbox {
    dir: PathBuf,
}

impl Sandbox {
    fn new(test: &str) -> Self {
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("lookup_{test}_{}", std::process::id()));
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        fs::create_dir_all(dir.join("data")).expect("data root");
        Self { dir }
    }

    fn root(&self) -> PathBuf {
        self.dir.join("data")
    }

    /// One window, `ROWS` rows, in row groups of `GROUP_ROWS` rows and data pages of `PAGE_ROWS` rows.
    fn write(&self) -> SegmentRef {
        let mut config = SegmentConfig::new(self.root());
        config.allowed_lateness_seconds = 86_400;
        config.max_batch_events = GROUP_ROWS;
        config.data_page_rows = PAGE_ROWS;
        let mut writer = SegmentWriter::new(config).expect("writer");
        for position in 0..ROWS {
            writer.push(event(position)).expect("push");
        }
        writer.finish().expect("finish");
        let manifests = list_manifests(&self.root()).expect("manifests");
        assert_eq!(manifests.len(), 1, "one window, one segment");
        catalog_row(&self.root(), &manifests[0])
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

/// Fictional NAT rows from the golden fixtures: five addresses used unevenly, TCP and UDP with ports that repeat,
/// and ICMP, which has no port.
fn event(position: u64) -> CanonicalEvent {
    let protocol = match position % 7 {
        0 => ICMP,
        1..=3 => TCP,
        _ => UDP,
    };
    let text = match protocol {
        ICMP => include_str!("../../../tests/fixtures/mikrotik/icmp.expected.json"),
        TCP => include_str!("../../../tests/fixtures/mikrotik/tcp-flags-syn.expected.json"),
        _ => include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json"),
    };
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    let mut e: CanonicalEvent = serde_json::from_value(v["events"][0].clone()).expect("event");
    assert_eq!(e.protocol, protocol, "the fixture's protocol");
    let address = (position * position + position / 3) % 5;
    e.tenant_id = "tenant-a".to_owned();
    e.public_ip = ADDRESSES[usize::try_from(address).expect("index")].to_owned();
    if protocol != ICMP {
        e.public_port = Some(u32::try_from(1_024 + position * 37 % 3_000).expect("port"));
    }
    e.event_time_utc = Some(Timestamp {
        seconds: T0 + i64::try_from(position * 13 % 290).expect("second"),
        nanos: i32::try_from(position % 1_000 * 1_000).expect("nanos"),
    });
    e.receive_time_utc = e.event_time_utc;
    e.ingest_ref = Some(IngestRef {
        stream: "test-tenant-a".to_owned(),
        position,
    });
    e.event_id = format!("test-tenant-a@{position}");
    e.validation_flags.retain(|f| *f < 5);
    e
}

/// One row as the full scan reads it.
struct Row {
    at: RowRef,
    ip: Option<[u8; 16]>,
    port: Option<u16>,
    protocol: i32,
    time: i64,
}

/// Every row of the file, read whole without its page index.
fn full_scan(path: &Path) -> Vec<Row> {
    let groups = ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("open"))
        .expect("reader")
        .metadata()
        .num_row_groups();
    let mut out = Vec::new();
    for group in 0..groups {
        let batches = ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("open"))
            .expect("reader")
            .with_row_groups(vec![group])
            .build()
            .expect("batches");
        let mut row = 0u64;
        for batch in batches {
            let batch = batch.expect("batch");
            let column = |name: &str| batch.column_by_name(name).expect("column").clone();
            let (ip, port, protocol, time) = (
                column("public_ip"),
                column("public_port"),
                column("protocol"),
                column("event_time_utc"),
            );
            let ip = ip
                .as_any()
                .downcast_ref::<FixedSizeBinaryArray>()
                .expect("ip");
            let port = port.as_any().downcast_ref::<UInt16Array>().expect("port");
            let protocol = protocol
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("protocol");
            let time = time
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("time");
            for i in 0..batch.num_rows() {
                out.push(Row {
                    at: RowRef {
                        row_group: group,
                        row,
                    },
                    ip: (!ip.is_null(i)).then(|| ip.value(i).try_into().expect("16 bytes")),
                    port: (!port.is_null(i)).then(|| port.value(i)),
                    protocol: protocol.value(i),
                    time: time.value(i),
                });
                row += 1;
            }
        }
    }
    out
}

/// The full scan's answer, tested here.
fn expected(rows: &[Row], q: &Lookup) -> Vec<RowRef> {
    rows.iter()
        .filter(|r| {
            let port = match q.ports {
                None => true,
                Some((lo, hi)) => r.port.is_some_and(|p| lo <= p && p <= hi),
            };
            let protocol =
                r.protocol == q.protocol || (q.or_unspecified_protocol && r.protocol == 0);
            r.ip == Some(q.public_ip)
                && port
                && protocol
                && q.from_ns <= r.time
                && r.time <= q.to_ns
        })
        .map(|r| r.at)
        .collect()
}

fn ip(text: &str) -> [u8; 16] {
    stored_ip(text.parse::<IpAddr>().expect("address"))
}

/// Exact lookups (± 60 s and to the nanosecond) and port ranges around sampled rows, lookups with no port (ICMP rows
/// have none; part 2.3b2), and lookups that must find nothing: an ICMP row has no port, an address and a time outside
/// the data, an empty port range.
fn lookups(rows: &[Row]) -> Vec<Lookup> {
    let mut out = Vec::new();
    for row in rows.iter().step_by(97) {
        let (Some(public_ip), Some(port)) = (row.ip, row.port) else {
            continue;
        };
        let exact = Lookup {
            public_ip,
            ports: Some((port, port)),
            protocol: row.protocol,
            or_unspecified_protocol: false,
            from_ns: row.time - 60 * NANOS,
            to_ns: row.time + 60 * NANOS,
        };
        out.push(Lookup {
            from_ns: row.time,
            to_ns: row.time,
            ..exact.clone()
        });
        out.push(Lookup {
            ports: Some((port & !63, port | 63)),
            from_ns: row.time - 300 * NANOS,
            to_ns: row.time + 300 * NANOS,
            ..exact.clone()
        });
        out.push(exact);
    }
    let everything = (T0 * NANOS, (T0 + 300) * NANOS);
    for address in ADDRESSES {
        for protocol in [TCP, UDP, ICMP] {
            let all = Lookup {
                public_ip: ip(address),
                ports: Some((0, u16::MAX)),
                protocol,
                or_unspecified_protocol: false,
                from_ns: everything.0,
                to_ns: everything.1,
            };
            out.push(Lookup {
                ports: None,
                ..all.clone()
            });
            out.push(all);
        }
    }
    let outside = Lookup {
        public_ip: ip("192.0.2.99"),
        ports: Some((0, u16::MAX)),
        protocol: TCP,
        or_unspecified_protocol: false,
        from_ns: everything.0,
        to_ns: everything.1,
    };
    out.push(outside.clone());
    out.push(Lookup {
        public_ip: ip(ADDRESSES[0]),
        from_ns: (T0 - 1_000) * NANOS,
        to_ns: (T0 - 900) * NANOS,
        ..outside.clone()
    });
    out.push(Lookup {
        public_ip: ip(ADDRESSES[0]),
        ports: Some((2_000, 1_999)),
        ..outside
    });
    out
}

/// Runs every lookup, checks each answer against the full scan and that nothing was read outside the plan, and
/// returns the answers.
fn run_all(
    file: &SegmentFile,
    state: &PageIndexState,
    rows: &[Row],
    queries: &[Lookup],
) -> Vec<SegmentLookup> {
    queries
        .iter()
        .map(|q| {
            let answer = lookup_segment(file, state, q).expect("lookup");
            assert_eq!(answer.rows, expected(rows, q), "answer of {q:?}");
            assert_eq!(
                answer.cost.unplanned_requests, 0,
                "reads outside the plan for {q:?}"
            );
            answer
        })
        .collect()
}

fn sum(answers: &[SegmentLookup], f: impl Fn(&SegmentLookup) -> u64) -> u64 {
    answers.iter().map(f).sum()
}

#[test]
fn lookups_through_the_checked_page_index_equal_a_full_scan_and_read_less() {
    let sandbox = Sandbox::new("checked");
    let row = sandbox.write();
    let file = sandbox.open(&row);
    assert_eq!(file.metadata.num_row_groups(), 3);
    let rows = full_scan(&sandbox.path(&row));
    let queries = lookups(&rows);
    let cache = PageIndexCache::new(CacheLimits::default());
    let state = cache.get(&file).expect("load");
    assert!(
        state.fallback().is_none(),
        "a new segment's page index checks out"
    );

    let paged = run_all(&file, &state, &rows, &queries);
    assert!(paged.iter().all(|a| a.read_with == ReadWith::PageIndex));
    let icmp: usize = queries
        .iter()
        .zip(&paged)
        .filter(|(q, _)| q.ports.is_none() && q.protocol == ICMP)
        .map(|(_, a)| a.rows.len())
        .sum();
    assert!(icmp > 0, "a lookup with no port finds the ICMP rows");
    let found = sum(&paged, |a| a.rows.len() as u64);
    assert!(
        found > queries.len() as u64,
        "the lookups find rows: {found}"
    );
    assert!(paged.iter().filter(|a| a.rows.is_empty()).count() >= 5);

    // The same lookups with row-group statistics only: the same answers, more rows decoded and bytes read.
    let whole = run_all(
        &file,
        &PageIndexState::Fallback(Fallback::NoRegionHash),
        &rows,
        &queries,
    );
    let decoded = (
        sum(&paged, |a| a.cost.rows_decoded),
        sum(&whole, |a| a.cost.rows_decoded),
    );
    let bytes = (
        sum(&paged, |a| a.cost.bytes_read),
        sum(&whole, |a| a.cost.bytes_read),
    );
    let (requests, pages) = (
        sum(&paged, |a| a.cost.read_requests),
        sum(&paged, |a| a.cost.pages_read),
    );
    eprintln!(
        "{} lookups, {found} rows found; page index: {} rows decoded, {} bytes, {requests} requests for {pages} \
         pages; statistics only: {} rows decoded, {} bytes, {} requests",
        queries.len(),
        decoded.0,
        bytes.0,
        decoded.1,
        bytes.1,
        sum(&whole, |a| a.cost.read_requests),
    );
    assert!(decoded.0 * 4 < decoded.1, "rows decoded: {decoded:?}");
    // In a file this small the sort columns' chunks are a few KB apart, so merging nearby reads (gaps up to
    // MERGE_GAP_BYTES) reads about the same bytes either way; the rows decoded show the pages skipped.
    assert!(bytes.0 <= bytes.1, "bytes read: {bytes:?}");

    // An exact lookup decodes a few pages, not its row groups.
    for (q, a) in queries.iter().zip(&paged) {
        if q.ports.is_some_and(|(lo, hi)| lo == hi) && a.cost.row_groups_read > 0 {
            assert!(
                a.cost.rows_decoded <= a.cost.row_groups_read * 4 * PAGE_ROWS as u64,
                "{q:?}: {:?}",
                a.cost
            );
        }
    }
    // Nearby page reads are merged: fewer requests than pages.
    assert!(requests < pages, "requests {requests}, pages {pages}");
    assert!(cache.stats().hits == 0 && cache.stats().checked == 1);
}

#[test]
fn a_segment_without_a_region_hash_is_read_by_statistics_only_and_equals_a_full_scan() {
    // The owner's test for decision B (10 Dec 2026): a segment written before part 2.2b has no region hash in the
    // catalog. Its file here still has a page index; it must not be used.
    let sandbox = Sandbox::new("no-hash");
    let mut row = sandbox.write();
    row.page_index = None;
    let file = sandbox.open(&row);
    assert!(
        file.metadata
            .row_group(0)
            .column(0)
            .column_index_offset()
            .is_some(),
        "the file has a page index"
    );
    let rows = full_scan(&sandbox.path(&row));
    let queries = lookups(&rows);
    let state = PageIndexCache::new(CacheLimits::default())
        .get(&file)
        .expect("load");
    assert_eq!(state.fallback(), Some(Fallback::NoRegionHash));

    let answers = run_all(&file, &state, &rows, &queries);
    for a in &answers {
        assert_eq!(a.read_with, ReadWith::Statistics(Fallback::NoRegionHash));
        assert_eq!(a.cost.pages_read, 0, "no page is chosen by its page index");
        assert_eq!(a.cost.row_groups_read, a.cost.row_groups_kept);
        assert_eq!(
            a.cost.rows_decoded,
            a.cost.row_groups_read * GROUP_ROWS as u64,
            "each kept row group is decoded whole"
        );
    }
    assert!(sum(&answers, |a| a.rows.len() as u64) > 0);
}

#[test]
fn a_damaged_page_index_is_not_used_and_the_answer_still_equals_a_full_scan() {
    let sandbox = Sandbox::new("damaged");
    let row = sandbox.write();
    let path = sandbox.path(&row);
    // The full scan first: it reads the data pages, which the damage does not touch.
    let rows = full_scan(&path);
    let queries = lookups(&rows);
    let region = row.page_index.clone().expect("a region");
    let middle = u64::try_from(region.offset + region.length / 2).expect("offset");
    let mut byte = [0u8; 1];
    let handle = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .expect("open");
    handle.read_exact_at(&mut byte, middle).expect("read");
    handle
        .write_all_at(&[byte[0] ^ 0x5a], middle)
        .expect("write");
    drop(handle);

    let file = sandbox.open(&row);
    let state = load(&file, LIMIT).expect("load");
    assert_eq!(state.fallback(), Some(Fallback::ChecksumDiffers));
    let answers = run_all(&file, &state, &rows, &queries);
    assert!(
        answers
            .iter()
            .all(|a| a.read_with == ReadWith::Statistics(Fallback::ChecksumDiffers))
    );
    assert!(sum(&answers, |a| a.rows.len() as u64) > 0);
}

#[test]
fn lookups_that_no_row_group_can_answer_read_nothing() {
    let sandbox = Sandbox::new("nothing");
    let row = sandbox.write();
    let file = sandbox.open(&row);
    let state = load(&file, LIMIT).expect("load");
    let any = Lookup {
        // Below every address in the file, so the footer's statistics skip every row group.
        public_ip: ip("192.0.2.1"),
        ports: Some((0, u16::MAX)),
        protocol: TCP,
        or_unspecified_protocol: false,
        from_ns: T0 * NANOS,
        to_ns: (T0 + 300) * NANOS,
    };
    let cases = [
        any.clone(),
        Lookup {
            public_ip: ip(ADDRESSES[0]),
            from_ns: (T0 + 400) * NANOS,
            to_ns: (T0 + 500) * NANOS,
            ..any.clone()
        },
        Lookup {
            public_ip: ip(ADDRESSES[0]),
            ports: Some((9, 8)),
            ..any.clone()
        },
        Lookup {
            public_ip: ip(ADDRESSES[0]),
            from_ns: (T0 + 10) * NANOS,
            to_ns: T0 * NANOS,
            ..any
        },
    ];
    for q in &cases {
        let answer = lookup_segment(&file, &state, q).expect("lookup");
        assert!(answer.rows.is_empty(), "{q:?}");
        assert_eq!(answer.cost.row_groups, 3);
        assert_eq!(
            (
                answer.cost.row_groups_read,
                answer.cost.read_requests,
                answer.cost.bytes_read
            ),
            (0, 0, 0),
            "{q:?}"
        );
    }
}

/// The value of one series in a scrape parsed by `isp-monitor`'s own parser.
fn series(parsed: &monitor::parse::Parsed, name: &str, labels: &[(&str, &str)]) -> u64 {
    let mut want: Vec<(String, String)> = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    want.sort();
    let value = parsed
        .samples
        .iter()
        .find(|s| s.name == name && s.labels == want)
        .unwrap_or_else(|| panic!("no series {name} {labels:?}"))
        .value;
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let whole = value as u64;
    whole
}

#[test]
fn the_metrics_count_what_the_lookups_did_and_isp_monitor_reads_them() {
    // Part 2.2b3.
    let sandbox = Sandbox::new("metrics");
    let row = sandbox.write();
    let file = sandbox.open(&row);
    let rows = full_scan(&sandbox.path(&row));
    let queries = lookups(&rows);
    let cache = PageIndexCache::new(CacheLimits::default());
    let metrics = SearchMetrics::default();
    let mut answers = Vec::new();
    for q in &queries {
        metrics.record_search();
        let state = cache.get(&file).expect("load");
        let answer = lookup_segment(&file, &state, q).expect("lookup");
        metrics.record_segment(&answer);
        answers.push(answer);
    }
    // The same file as a segment from before 2.2b: read with statistics, counted by its reason.
    let mut old = row.clone();
    old.segment_id = format!("{}-before-2.2b", row.segment_id);
    old.page_index = None;
    let old_file = sandbox.open(&old);
    metrics.record_search();
    let state = cache.get(&old_file).expect("load");
    let answer = lookup_segment(&old_file, &state, &queries[0]).expect("lookup");
    assert_eq!(
        answer.read_with,
        ReadWith::Statistics(Fallback::NoRegionHash)
    );
    metrics.record_segment(&answer);
    answers.push(answer);
    metrics.record_unavailable(&Reason::Missing);

    let text = metrics.render(&cache.stats(), &CacheLimits::default());
    let parsed = monitor::parse::parse(&text, &monitor::parse::Limits::default());
    assert_eq!((parsed.malformed, parsed.refused), (0, 0), "{text}");
    let mut keys: Vec<_> = parsed
        .samples
        .iter()
        .map(|s| (&s.name, &s.labels))
        .collect();
    keys.sort();
    let before = keys.len();
    keys.dedup();
    assert_eq!(keys.len(), before, "every series once");

    let n = queries.len() as u64;
    assert_eq!(series(&parsed, "isp_search_searches_total", &[]), n + 1);
    let reads = "isp_search_segment_reads_total";
    assert_eq!(
        series(
            &parsed,
            reads,
            &[("path", "page_index"), ("reason", "none")]
        ),
        n
    );
    for reason in Fallback::ALL {
        let want = u64::from(reason == Fallback::NoRegionHash);
        assert_eq!(
            series(
                &parsed,
                reads,
                &[("path", "statistics"), ("reason", reason.name())]
            ),
            want,
            "{reason}"
        );
        let loads = "isp_search_page_index_loads_total";
        assert_eq!(series(&parsed, loads, &[("result", reason.name())]), want);
    }
    for reason in Reason::NAMES {
        assert_eq!(
            series(
                &parsed,
                "isp_search_segments_unavailable_total",
                &[("reason", reason)]
            ),
            u64::from(reason == "missing")
        );
    }
    for (name, total) in [
        (
            "isp_search_rows_matched_total",
            sum(&answers, |a| a.rows.len() as u64),
        ),
        (
            "isp_search_rows_decoded_total",
            sum(&answers, |a| a.cost.rows_decoded),
        ),
        (
            "isp_search_read_bytes_total",
            sum(&answers, |a| a.cost.bytes_read),
        ),
        (
            "isp_search_read_requests_total",
            sum(&answers, |a| a.cost.read_requests),
        ),
        (
            "isp_search_pages_read_total",
            sum(&answers, |a| a.cost.pages_read),
        ),
        (
            "isp_search_row_groups_kept_total",
            sum(&answers, |a| a.cost.row_groups_kept),
        ),
        (
            "isp_search_row_groups_read_total",
            sum(&answers, |a| a.cost.row_groups_read),
        ),
    ] {
        assert_eq!(series(&parsed, name, &[]), total, "{name}");
        assert!(total > 0, "{name}");
    }
    assert_eq!(
        series(&parsed, "isp_search_unplanned_read_requests_total", &[]),
        0
    );
    assert_eq!(
        series(&parsed, "isp_search_page_index_cache_hits_total", &[]),
        n - 1
    );
    assert_eq!(
        series(
            &parsed,
            "isp_search_page_index_loads_total",
            &[("result", "checked")]
        ),
        1
    );
    assert_eq!(
        series(
            &parsed,
            "isp_search_page_index_checksum_failures_total",
            &[]
        ),
        0
    );
    assert_eq!(
        series(&parsed, "isp_search_page_index_cache_entries", &[]),
        2
    );
    assert_eq!(
        series(&parsed, "isp_search_page_index_cache_limit_bytes", &[]),
        256 * 1024 * 1024
    );
    assert_eq!(series(&parsed, "isp_search_scrub_passes_total", &[]), 0);
    assert_eq!(
        series(&parsed, "isp_search_scrub_last_pass_end_seconds", &[]),
        0
    );
}
