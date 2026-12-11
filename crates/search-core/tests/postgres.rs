//! Catalog pruning (part 2.1a) and opening the pruned segments (part 2.1b) against a real PostgreSQL. Run with `make test-integration`. Every test has its own
//! database and sandbox. Segments are written by the real segment writer and registered by the real catalog code,
//! except where a test needs tens of thousands of catalog rows (written by SQL, marked "synthetic").

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use catalog::{CatalogConfig, CatalogSink, ReconcileOptions, migrate, reconcile};
use common::canonical::v1::{
    CanonicalEvent, EventType, IngestRef, IpFamily, NatEventAction, Protocol, ValidationFlag,
};
use pbjson_types::Timestamp;
use postgres::types::{FromSql, Type};
use postgres::{Client, IsolationLevel};
use search_core::sessions::pair;
use search_core::{
    CacheLimits, CacheStats, DEFAULT_MAX_FOOTER_BYTES, DataRoot, ExactLookup, Filters, Incomplete,
    PruneError, PruneRequest, Reason, ResultRow, ScrubLimits, SearchAnswer, SearchError,
    SearchLimits, SearchMetrics, Searcher, SegmentRef, SessionResult, prune, prune_in, scrub_pass,
};
use segment_writer::{SegmentConfig, SegmentWriter, list_manifests};

const ADMIN: &str = "isp_dev_admin";
const NAT: &str = "nat_translation";
const NS: i64 = 1_000_000_000;
/// 2026-11-18T19:20:00Z, on a 5-minute boundary.
const T0: i64 = 1_795_029_600;

fn pg_password() -> String {
    std::env::var("ISP_DEV_PG_PASSWORD").expect("run through make test-integration")
}

fn pg_port() -> u16 {
    std::env::var("ISP_TEST_PG_PORT").map_or(55432, |p| p.parse().expect("port"))
}

struct TestDb {
    name: String,
    dir: PathBuf,
    password_file: PathBuf,
}

impl TestDb {
    fn new(test: &str) -> Self {
        let name = format!("it_search_{test}_{}", std::process::id());
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(&name);
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        fs::create_dir_all(dir.join("data")).expect("sandbox");
        let password_file = dir.join("password");
        fs::write(&password_file, format!("{}\n", pg_password())).expect("password");
        fs::set_permissions(&password_file, fs::Permissions::from_mode(0o600)).expect("chmod");
        let db = Self {
            name,
            dir,
            password_file,
        };
        db.config_for("isp_log_catalog", ADMIN)
            .connect()
            .expect("admin")
            .batch_execute(&format!("CREATE DATABASE {}", db.name))
            .expect("create database");
        migrate(&mut db.admin()).expect("migrate");
        db
    }

    fn config_for(&self, database: &str, user: &str) -> CatalogConfig {
        CatalogConfig {
            host: "127.0.0.1".to_owned(),
            port: pg_port(),
            database: database.to_owned(),
            user: user.to_owned(),
            password_file: self.password_file.clone(),
            sslmode: "disable".to_owned(),
            data_root: self.root(),
        }
    }

    fn root(&self) -> PathBuf {
        self.dir.join("data")
    }

    fn admin(&self) -> Client {
        self.config_for(&self.name, ADMIN).connect().expect("admin")
    }

    /// A login holding only the given group role.
    fn login(&self, group: &str) -> Client {
        let user = format!("it_search_{group}");
        self.admin()
            .batch_execute(&format!(
                "DO $$ BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{user}') THEN
                        CREATE ROLE {user} LOGIN;
                    END IF;
                 END $$;
                 ALTER ROLE {user} PASSWORD '{}';
                 GRANT {group} TO {user};",
                pg_password()
            ))
            .expect("login role");
        self.config_for(&self.name, &user).connect().expect("login")
    }

    /// Search's role (migration 16): it can read only the searchable views.
    fn reader(&self) -> Client {
        self.login("search_reader")
    }

    fn tenants(&self, ids: &[&str]) {
        let mut admin = self.admin();
        for id in ids {
            admin
                .execute(
                    "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ($1)",
                    &[id],
                )
                .expect("tenant");
        }
    }

    /// Writes events with the real segment writer. Registered through the real catalog sink, or left on disk only.
    fn write(&self, writer_id: &str, events: Vec<CanonicalEvent>, registered: bool) {
        let mut config = SegmentConfig::new(self.root());
        config.writer_id = writer_id.to_owned();
        config.allowed_lateness_seconds = 0;
        let mut writer = SegmentWriter::new(config).expect("writer");
        if registered {
            let sink = CatalogSink::new(self.login("catalog_writer"), self.root());
            writer = writer.with_sink(Box::new(sink));
        }
        for event in events {
            writer.push(event).expect("push");
        }
        writer.finish().expect("finish");
    }

    /// Synthetic catalog rows (no files): one 5-minute segment every `step` seconds from `start`.
    fn synthetic(&self, tenant: &str, event_type: &str, start: i64, count: i64, step: i64) {
        self.admin()
            .execute(
                "INSERT INTO isp_catalog.segments (tenant_id, event_type, schema_version, segment_format_version,
                    window_start, window_minutes, is_late, event_time_min_ns, event_time_max_ns, relative_path,
                    size_bytes, row_count, row_groups, raw_log_bytes, sha256, codec, zstd_level, writer_id,
                    writer_sequence, parser_versions, idempotency_key)
                 SELECT $1::text, $2::text, 1, 2, to_timestamp(w), 5, false, w * 1000000000, w * 1000000000 + 299000000000,
                    format('tenant=%s/event_type=%s/synthetic/%s.parquet', $1, $2, w), 1000, 10, 1, 100,
                    encode(sha256(convert_to('f' || $1 || $2 || w, 'UTF8')), 'hex'), 'zstd', 3, 'synthetic', w,
                    ARRAY['synthetic@0.0.0'], encode(sha256(convert_to('k' || $1 || $2 || w, 'UTF8')), 'hex')
                 FROM generate_series($3::bigint, $3::bigint + ($4::bigint - 1) * $5::bigint, $5::bigint) AS w",
                &[&tenant, &event_type, &start, &count, &step],
            )
            .expect("synthetic segments");
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        if let Ok(mut admin) = self.config_for("isp_log_catalog", ADMIN).connect() {
            let _ = admin.batch_execute(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            ));
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn base_event() -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    serde_json::from_value(v["events"][0].clone()).expect("event")
}

/// One fictional event of `tenant` at `event_time`, received at `receive_time` (seconds).
fn event(tenant: &str, position: u64, event_time: i64, receive_time: i64) -> CanonicalEvent {
    let mut e = base_event();
    e.tenant_id = tenant.to_owned();
    e.event_time_utc = Some(Timestamp {
        seconds: event_time,
        nanos: 0,
    });
    e.receive_time_utc = Some(Timestamp {
        seconds: receive_time,
        nanos: 0,
    });
    e.ingest_ref = Some(IngestRef {
        stream: format!("test-{tenant}"),
        position,
    });
    e.event_id = format!("test-{tenant}@{position}");
    e.validation_flags.retain(|f| *f < 5);
    e
}

fn on_time(tenant: &str, position: u64, at: i64) -> CanonicalEvent {
    event(tenant, position, at, at)
}

fn request(tenants: &[&str], from: i64, to: i64) -> PruneRequest {
    PruneRequest {
        tenants: tenants.iter().map(|t| (*t).to_owned()).collect(),
        event_types: vec![NAT.to_owned()],
        from_ns: from,
        to_ns: to,
        max_segments: 10_000,
        public_ip: None,
    }
}

fn paths(client: &mut Client, r: &PruneRequest) -> Vec<String> {
    prune(client, r)
        .expect("prune")
        .segments
        .into_iter()
        .map(|s| s.relative_path)
        .collect()
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn late_arrivals_are_found_with_their_window() {
    let db = TestDb::new("late");
    db.tenants(&["tenant-a"]);
    db.write(
        "w1",
        vec![
            on_time("tenant-a", 1, T0 + 60),
            // Advances the watermark past T0's window, which closes (lateness 0).
            on_time("tenant-a", 2, T0 + 1200),
            // Belongs to T0's window but arrives after it closed: a late segment.
            event("tenant-a", 3, T0 + 120, T0 + 1260),
        ],
        true,
    );
    let mut reader = db.reader();
    let found = prune(
        &mut reader,
        &request(&["tenant-a"], T0 * NS, (T0 + 299) * NS),
    )
    .expect("prune");
    let late: Vec<bool> = found.segments.iter().map(|s| s.is_late).collect();
    assert_eq!(
        late.len(),
        2,
        "the on-time and the late segment of the window: {found:?}"
    );
    assert!(late.contains(&true) && late.contains(&false));
    assert!(found.segments.iter().all(|s| s.window_start_seconds == T0));
    let late_one = found.segments.iter().find(|s| s.is_late).expect("late");
    assert_eq!(
        (late_one.event_time_min_ns, late_one.event_time_max_ns),
        ((T0 + 120) * NS, (T0 + 120) * NS)
    );
    // The later window is not in it, and is found on its own.
    let later = prune(
        &mut reader,
        &request(&["tenant-a"], (T0 + 1200) * NS, (T0 + 1200) * NS),
    )
    .expect("prune");
    assert_eq!(later.segments.len(), 1);
    assert!(!later.segments[0].is_late);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn only_catalogued_published_segments_are_returned() {
    let db = TestDb::new("catalogued");
    db.tenants(&["tenant-a"]);
    // Two segments on disk, neither registered yet: uncatalogued.
    db.write(
        "w1",
        vec![
            on_time("tenant-a", 1, T0 + 10),
            on_time("tenant-a", 2, T0 + 910),
        ],
        false,
    );
    let window = request(&["tenant-a"], T0 * NS, (T0 + 1799) * NS);
    let mut reader = db.reader();
    assert!(
        paths(&mut reader, &window).is_empty(),
        "files the catalog does not list are never returned"
    );

    // The second is superseded: moved under .superseded/, as the writer's sweep does. Reconcile never registers it.
    let manifests = list_manifests(&db.root()).expect("list");
    assert_eq!(manifests.len(), 2);
    let second = manifests
        .iter()
        .find(|m| m.to_string_lossy().contains("T1935"))
        .expect("second window");
    let parquet = second.with_file_name(
        second
            .file_name()
            .expect("name")
            .to_string_lossy()
            .replace(".manifest.json", ".parquet"),
    );
    for file in [second.clone(), parquet] {
        let relative = file
            .strip_prefix(db.root())
            .expect("under root")
            .to_path_buf();
        let target = db.root().join(".superseded/run-1").join(relative);
        fs::create_dir_all(target.parent().expect("parent")).expect("dir");
        fs::rename(&file, &target).expect("supersede");
    }
    let report = reconcile(
        &mut db.login("catalog_writer"),
        &db.root(),
        &ReconcileOptions {
            apply: true,
            ..ReconcileOptions::default()
        },
    )
    .expect("reconcile");
    assert_eq!(report.registered, 1, "{}", report.text());

    let found = paths(&mut reader, &window);
    assert_eq!(found.len(), 1, "{found:?}");
    assert!(found[0].contains("window_start=20261118T1920"), "{found:?}");
    assert!(found.iter().all(|p| !p.contains(".superseded")));
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_quarantined_segment_leaves_the_list_and_returns_when_restored() {
    let db = TestDb::new("quarantined");
    db.tenants(&["tenant-a"]);
    db.write(
        "w1",
        vec![
            on_time("tenant-a", 1, T0 + 10),
            on_time("tenant-a", 2, T0 + 910),
        ],
        true,
    );
    let window = request(&["tenant-a"], T0 * NS, (T0 + 1799) * NS);
    let mut reader = db.reader();
    assert_eq!(paths(&mut reader, &window).len(), 2);

    let first = list_manifests(&db.root()).expect("list").remove(0);
    let parquet = first.with_file_name(
        first
            .file_name()
            .expect("name")
            .to_string_lossy()
            .replace(".manifest.json", ".parquet"),
    );
    let moved = db.dir.join("moved.parquet");
    fs::rename(&parquet, &moved).expect("move");
    let apply = ReconcileOptions {
        apply: true,
        ..ReconcileOptions::default()
    };
    let mut writer = db.login("catalog_writer");
    assert_eq!(
        reconcile(&mut writer, &db.root(), &apply)
            .expect("apply")
            .quarantined,
        1
    );
    let left = paths(&mut reader, &window);
    assert_eq!(
        left.len(),
        1,
        "the missing file's segment is out of search: {left:?}"
    );

    fs::rename(&moved, &parquet).expect("restore");
    assert_eq!(
        reconcile(&mut writer, &db.root(), &apply)
            .expect("restore")
            .restored,
        1
    );
    assert_eq!(paths(&mut reader, &window).len(), 2);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_segment_published_during_the_query_is_not_mixed_in() {
    let db = TestDb::new("snapshot");
    db.tenants(&["tenant-a"]);
    db.write("w1", vec![on_time("tenant-a", 1, T0 + 10)], true);
    let window = request(&["tenant-a"], T0 * NS, (T0 + 3599) * NS);

    let mut reader = db.reader();
    let mut tx = reader
        .build_transaction()
        .isolation_level(IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .expect("snapshot");
    let first = prune_in(&mut tx, &window).expect("first");
    assert_eq!(first.segments.len(), 1);

    // Another writer publishes and registers a segment in the same window while the snapshot is open.
    db.write("w2", vec![on_time("tenant-a", 2, T0 + 1810)], true);

    let again = prune_in(&mut tx, &window).expect("again");
    assert_eq!(
        again, first,
        "the same snapshot gives the same list and time"
    );
    tx.commit().expect("end");

    let fresh = prune(&mut reader, &window).expect("fresh");
    assert_eq!(fresh.segments.len(), 2, "a new snapshot has it");
    assert!(fresh.snapshot_micros > first.snapshot_micros);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn windows_across_day_month_and_year_boundaries() {
    let db = TestDb::new("boundaries");
    db.tenants(&["tenant-a"]);
    // 2026-11-30T23:59:30Z | 2026-12-01T00:00:30Z, and 2026-12-31T23:59:30Z | 2027-01-01T00:00:30Z.
    let (month_end, year_end) = (1_796_083_200_i64, 1_798_761_600_i64);
    db.write(
        "w1",
        vec![
            on_time("tenant-a", 1, month_end - 30),
            on_time("tenant-a", 2, month_end + 30),
            on_time("tenant-a", 3, year_end - 30),
            on_time("tenant-a", 4, year_end + 30),
        ],
        true,
    );
    let mut reader = db.reader();
    let across = paths(
        &mut reader,
        &request(&["tenant-a"], (month_end - 60) * NS, (month_end + 60) * NS),
    );
    assert_eq!(across.len(), 2, "{across:?}");
    assert!(
        across[0].contains("year=2026/month=11/day=30/hour=23"),
        "{across:?}"
    );
    assert!(
        across[1].contains("year=2026/month=12/day=01/hour=00"),
        "{across:?}"
    );

    let new_year = paths(
        &mut reader,
        &request(&["tenant-a"], (year_end - 60) * NS, (year_end + 60) * NS),
    );
    assert_eq!(new_year.len(), 2, "{new_year:?}");
    assert!(
        new_year[0].contains("year=2026/month=12/day=31/hour=23"),
        "{new_year:?}"
    );
    assert!(
        new_year[1].contains("year=2027/month=01/day=01/hour=00"),
        "{new_year:?}"
    );

    // The gap between the two events overlaps neither segment's events: nothing is returned.
    let gap = paths(
        &mut reader,
        &request(&["tenant-a"], (month_end - 29) * NS, (month_end + 29) * NS),
    );
    assert!(gap.is_empty(), "{gap:?}");
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn empty_windows_and_tenants_without_data_give_empty_lists() {
    let db = TestDb::new("empty");
    db.tenants(&["tenant-a", "tenant-quiet"]);
    db.write("w1", vec![on_time("tenant-a", 1, T0 + 10)], true);
    let mut reader = db.reader();
    for (name, r) in [
        (
            "tenant with no data",
            request(&["tenant-quiet"], T0 * NS, (T0 + 3599) * NS),
        ),
        (
            "tenant not in the catalog",
            request(&["tenant-nobody"], T0 * NS, (T0 + 3599) * NS),
        ),
        (
            "window before the data",
            request(&["tenant-a"], (T0 - 7200) * NS, (T0 - 1) * NS),
        ),
        (
            "window after the data",
            request(&["tenant-a"], (T0 + 11) * NS, (T0 + 7200) * NS),
        ),
    ] {
        let found = prune(&mut reader, &r).expect(name);
        assert!(found.segments.is_empty(), "{name}: {found:?}");
        assert!(
            found.snapshot_micros > 0,
            "{name}: the snapshot is stated even when empty"
        );
    }
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn bounds_are_inclusive_and_never_widened() {
    let db = TestDb::new("bounds");
    db.tenants(&["tenant-a"]);
    db.write(
        "w1",
        vec![
            on_time("tenant-a", 1, T0 + 100),
            on_time("tenant-a", 2, T0 + 200),
        ],
        true,
    );
    let mut reader = db.reader();
    let (first, last) = ((T0 + 100) * NS, (T0 + 200) * NS);
    for (name, from, to, want) in [
        ("exactly the first event", first, first, 1),
        ("exactly the last event", last, last, 1),
        ("ends one nanosecond before", first - 600 * NS, first - 1, 0),
        ("starts one nanosecond after", last + 1, last + 600 * NS, 0),
        ("between the events", first + 1, last - 1, 1),
    ] {
        let found = prune(&mut reader, &request(&["tenant-a"], from, to)).expect(name);
        assert_eq!(found.segments.len(), want, "{name}");
    }
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn tenants_event_types_and_the_self_test_are_kept_apart() {
    let db = TestDb::new("apart");
    db.tenants(&["tenant-a", "tenant-b", "_selftest"]);
    db.write(
        "w1",
        vec![
            on_time("tenant-a", 1, T0 + 10),
            on_time("tenant-b", 1, T0 + 20),
            on_time("_selftest", 1, T0 + 30),
        ],
        true,
    );
    db.synthetic("tenant-a", "session", T0, 1, 300);
    let mut reader = db.reader();
    let window = |tenants: &[&str]| request(tenants, T0 * NS, (T0 + 299) * NS);

    let only_a = prune(&mut reader, &window(&["tenant-a"])).expect("a");
    assert_eq!(only_a.segments.len(), 1);
    assert!(
        only_a
            .segments
            .iter()
            .all(|s| s.tenant_id == "tenant-a" && s.event_type == NAT)
    );

    let both = prune(&mut reader, &window(&["tenant-a", "tenant-b"])).expect("both");
    let tenants: Vec<&str> = both.segments.iter().map(|s| s.tenant_id.as_str()).collect();
    assert_eq!(
        tenants,
        ["tenant-a", "tenant-b"],
        "ordered by earliest event time"
    );

    let mut sessions = window(&["tenant-a"]);
    sessions.event_types = vec!["session".to_owned()];
    let found = prune(&mut reader, &sessions).expect("sessions");
    assert_eq!(found.segments.len(), 1);
    assert_eq!(found.segments[0].event_type, "session");

    // The self-test tenant is refused as a request, and its segments are not in the searchable view at all.
    assert!(matches!(
        prune(&mut reader, &window(&["_selftest"])),
        Err(PruneError::Invalid(_))
    ));
    let selftest: i64 = reader
        .query_one(
            "SELECT count(*) FROM isp_catalog.searchable_segments WHERE tenant_id = '_selftest'",
            &[],
        )
        .expect("view")
        .get(0);
    assert_eq!(selftest, 0);
    let stored: i64 = db
        .admin()
        .query_one(
            "SELECT count(*) FROM isp_catalog.segments WHERE tenant_id = '_selftest'",
            &[],
        )
        .expect("table")
        .get(0);
    assert_eq!(
        stored, 1,
        "the self-test segment exists; only search cannot see it"
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn more_segments_than_allowed_is_an_error_never_a_short_list() {
    let db = TestDb::new("cap");
    db.tenants(&["tenant-a"]);
    db.synthetic("tenant-a", NAT, T0, 30, 300);
    let mut reader = db.reader();
    let mut r = request(&["tenant-a"], T0 * NS, (T0 + 30 * 300) * NS);
    r.max_segments = 30;
    assert_eq!(
        prune(&mut reader, &r)
            .expect("exactly the limit")
            .segments
            .len(),
        30
    );
    r.max_segments = 29;
    assert!(matches!(
        prune(&mut reader, &r),
        Err(PruneError::TooManySegments { limit: 29 })
    ));
}

/// EXPLAIN's `json` column, read as its UTF-8 text.
struct JsonText(String);

impl<'a> FromSql<'a> for JsonText {
    fn from_sql(_: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(String::from_utf8(raw.to_vec())?))
    }

    fn accepts(ty: &Type) -> bool {
        *ty == Type::JSON
    }
}

/// Finds every plan node in EXPLAIN's JSON.
fn nodes(plan: &serde_json::Value, out: &mut Vec<serde_json::Value>) {
    if let Some(node) = plan
        .get("Plan")
        .or_else(|| plan.get("Node Type").map(|_| plan))
    {
        out.push(node.clone());
        if let Some(children) = node.get("Plans").and_then(|p| p.as_array()) {
            for child in children {
                nodes(child, out);
            }
        }
    }
}

fn index_scan(plan_text: &str) -> (Vec<serde_json::Value>, i64) {
    let plan: serde_json::Value = serde_json::from_str(plan_text).expect("plan json");
    let mut all = Vec::new();
    nodes(&plan[0], &mut all);
    let blocks = plan[0]["Plan"]["Shared Hit Blocks"].as_i64().unwrap_or(0)
        + plan[0]["Plan"]["Shared Read Blocks"].as_i64().unwrap_or(0);
    (all, blocks)
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_search_index_is_used_and_the_scan_stays_near_the_window() {
    let db = TestDb::new("explain");
    db.tenants(&["tenant-a", "tenant-b", "tenant-c"]);
    // Synthetic: 90 days of 5-minute segments for each of three tenants, 77,760 catalog rows.
    let days90 = 90 * 288;
    for tenant in ["tenant-a", "tenant-b", "tenant-c"] {
        db.synthetic(tenant, NAT, T0, days90, 300);
    }
    db.admin()
        .batch_execute("ANALYZE isp_catalog.segments")
        .expect("analyze");
    let mut reader = db.reader();

    // One hour on day 60.
    let from = T0 + 60 * 86_400;
    let r = request(&["tenant-a"], from * NS, (from + 3599) * NS);
    let found = prune(&mut reader, &r).expect("prune");
    assert_eq!(found.segments.len(), 12);

    let plan = search_core::explain(&mut reader, &r).expect("explain");
    let (all, blocks) = index_scan(&plan);
    let scans: Vec<&serde_json::Value> = all
        .iter()
        .filter(|n| n["Index Name"] == "segments_search_idx")
        .collect();
    assert_eq!(scans.len(), 1, "the search index is used: {plan}");
    let condition = scans[0]["Index Cond"].as_str().unwrap_or_default();
    assert!(
        condition.contains("event_time_min_ns >=") && condition.contains("event_time_min_ns <="),
        "both bounds are in the index condition: {condition}"
    );
    assert!(
        all.iter().all(|n| n["Node Type"] != "Seq Scan"),
        "no sequential scan of the catalog: {plan}"
    );
    // PostgreSQL 18 reports actual rows with decimals.
    let touched = scans[0]["Actual Rows"].as_f64().unwrap_or(f64::MAX);
    assert!(
        touched <= 13.0,
        "the scan returns about the window's segments, not the tenant's history: {touched}"
    );

    // The same window without the lower bound (what the index would do without migration 13's guarantee) reads
    // the tenant's whole history before the window. Measured for the report.
    let unbounded: String = {
        let row = db
            .admin()
            .query_one(
                "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT segment_id FROM isp_catalog.searchable_segments
                 WHERE tenant_id = ANY($1) AND event_type = ANY($2) AND event_time_min_ns <= $3
                   AND event_time_max_ns >= $4",
                &[&r.tenants, &r.event_types, &r.to_ns, &r.from_ns],
            )
            .expect("explain unbounded");
        row.get::<_, JsonText>(0).0
    };
    let (_, unbounded_blocks) = index_scan(&unbounded);
    eprintln!(
        "pruning one hour of 77,760 catalog rows: {blocks} buffer blocks with the bound, {unbounded_blocks} without"
    );
    assert!(
        blocks * 5 < unbounded_blocks,
        "the bound must cut the work: {blocks} vs {unbounded_blocks} blocks"
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn catalogued_segments_open_and_agree_with_their_footers() {
    let db = TestDb::new("open");
    db.tenants(&["tenant-a", "tenant-b"]);
    for (writer, tenant) in [("w1", "tenant-a"), ("w2", "tenant-b")] {
        let mut events: Vec<_> = (0..300u64)
            .map(|i| on_time(tenant, i, T0 + i64::try_from(i).expect("small")))
            .collect();
        events.push(on_time(tenant, 300, T0 + 1200));
        events.push(event(tenant, 301, T0 + 120, T0 + 1260));
        db.write(writer, events, true);
    }
    let window = request(&["tenant-a", "tenant-b"], T0 * NS, (T0 + 1200) * NS);
    let mut reader = db.reader();
    let found = prune(&mut reader, &window).expect("prune");
    assert_eq!(
        found.segments.len(),
        6,
        "per tenant: two windows and a late file: {found:?}"
    );
    // Rows from the real catalog agree with the real footers: tenant, event type, window, versions, codec, rows.
    let root = DataRoot::open(&db.root(), DEFAULT_MAX_FOOTER_BYTES).expect("data root");
    for segment in &found.segments {
        let file = root.open_segment(segment).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(
            file.row_groups.iter().map(|g| g.rows).sum::<u64>(),
            segment.row_count.unsigned_abs()
        );
        assert_eq!(
            file.row_groups.len(),
            usize::try_from(segment.row_groups).expect("count")
        );
        file.verify_sha256().expect("checksum");
        // Part 2.2b2a: the region the catalog recorded at publication checks out against the file.
        assert!(
            segment.page_index.is_some(),
            "the searchable view gives the region"
        );
        let state = search_core::page_index::load(&file, 64 * 1024 * 1024).expect("load");
        assert_eq!(state.fallback(), None, "{}", segment.relative_path);
        // Part 2.2b2b: catalog, file, checked page index and lookup together. Every row holds the fixture's
        // address, port and protocol, so a lookup over the segment's event times finds each of its rows.
        let base = base_event();
        let port = u16::try_from(base.public_port.expect("port")).expect("port");
        let lookup = search_core::Lookup {
            public_ip: search_core::stored_ip(base.public_ip.parse().expect("address")),
            ports: Some((port, port)),
            protocol: base.protocol,
            or_unspecified_protocol: false,
            from_ns: segment.event_time_min_ns,
            to_ns: segment.event_time_max_ns,
        };
        let answer = search_core::lookup_segment(&file, &state, &lookup).expect("lookup");
        assert_eq!(answer.read_with, search_core::ReadWith::PageIndex);
        assert_eq!(
            i64::try_from(answer.rows.len()).expect("count"),
            segment.row_count,
            "{}",
            segment.relative_path
        );
    }
    // A catalog row that drifts from its file makes that segment unavailable, and only that one.
    let drifted = found
        .segments
        .iter()
        .find(|s| s.tenant_id == "tenant-a" && !s.is_late && s.window_start_seconds == T0)
        .expect("segment");
    db.admin()
        .execute(
            "UPDATE isp_catalog.segments SET row_count = row_count + 1 WHERE segment_id::text = $1",
            &[&drifted.segment_id],
        )
        .expect("update");
    let again = prune(&mut reader, &window).expect("prune");
    assert_eq!(again.segments.len(), 6);
    let refused: Vec<_> = again
        .segments
        .iter()
        .filter_map(|s| root.open_segment(s).err())
        .collect();
    assert_eq!(refused.len(), 1, "{refused:?}");
    assert_eq!(refused[0].segment_id, drifted.segment_id);
    assert!(
        matches!(
            refused[0].reason,
            Reason::FooterDiffers { field: "rows", .. }
        ),
        "{}",
        refused[0]
    );
}

/// Changes one byte halfway through the part of a segment file before its footer, never in the footer: in files this
/// small the footer is more than half the file, and a changed footer byte may or may not still decode. The size and
/// the footer still check out, so only the whole-file SHA-256 sees it.
fn change_a_data_byte(path: &Path) {
    let contents = fs::read(path).expect("read");
    let tail = contents.len() - 8;
    let footer_len = u32::from_le_bytes(contents[tail..tail + 4].try_into().expect("four bytes"));
    let data_end = u64::try_from(tail).expect("small") - u64::from(footer_len);
    let middle = (4 + data_end) / 2;
    let handle = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open");
    let mut byte = [0u8; 1];
    std::os::unix::fs::FileExt::read_exact_at(&handle, &mut byte, middle).expect("read");
    std::os::unix::fs::FileExt::write_all_at(&handle, &[byte[0] ^ 0x5a], middle).expect("write");
}

/// The value of one series in a scrape parsed by `isp-monitor`'s own parser.
fn series(parsed: &monitor::parse::Parsed, name: &str, labels: &[(&str, &str)]) -> f64 {
    let mut want: Vec<(String, String)> = labels
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    want.sort();
    parsed
        .samples
        .iter()
        .find(|s| s.name == name && s.labels == want)
        .unwrap_or_else(|| panic!("no series {name} {labels:?}"))
        .value
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_scrub_confirms_every_segment_resumes_and_reports_what_differs() {
    // Part 2.2b3: the whole-file SHA-256 check over every searchable segment.
    let db = TestDb::new("scrub");
    db.tenants(&["tenant-a", "tenant-b"]);
    for (writer, tenant) in [("w1", "tenant-a"), ("w2", "tenant-b")] {
        let events: Vec<_> = (0..900u64)
            .map(|i| on_time(tenant, i, T0 + i64::try_from(i).expect("small")))
            .collect();
        db.write(writer, events, true);
    }
    let window = request(&["tenant-a", "tenant-b"], T0 * NS, (T0 + 900) * NS);
    let mut reader = db.reader();
    let mut segments = prune(&mut reader, &window).expect("prune").segments;
    assert_eq!(segments.len(), 6, "three windows per tenant");
    segments.sort_by(|a, b| a.segment_id.cmp(&b.segment_id));
    let total: u64 = segments.iter().map(|s| s.size_bytes.unsigned_abs()).sum();
    let root = DataRoot::open(&db.root(), DEFAULT_MAX_FOOTER_BYTES).expect("data root");
    let unlimited = ScrubLimits {
        bytes_per_second: 0,
        ..ScrubLimits::default()
    };

    // One pass over everything.
    let (never, ignore) = (&|| false, &|_: &SegmentRef| {});
    let pass = scrub_pass(&mut reader, &root, None, &unlimited, never, ignore).expect("scrub");
    assert_eq!((pass.checked, pass.confirmed), (6, 6), "{pass:?}");
    assert_eq!(pass.bytes_hashed, total);
    assert!(pass.failures.is_empty() && pass.cycle_completed && pass.resume_after.is_none());

    // Small passes resume where the last stopped, and only the last completes the cycle; a small page of the
    // catalog changes nothing. A byte limit below one file still checks one segment per pass.
    for (limits, most) in [
        (
            ScrubLimits {
                max_segments: 2,
                page_segments: 1,
                ..unlimited
            },
            2,
        ),
        (
            ScrubLimits {
                max_bytes: 1,
                ..unlimited
            },
            1,
        ),
    ] {
        let mut resume: Option<String> = None;
        let mut checked = Vec::new();
        loop {
            let pass = scrub_pass(
                &mut reader,
                &root,
                resume.as_deref(),
                &limits,
                never,
                ignore,
            )
            .expect("scrub");
            checked.push(pass.checked);
            if pass.cycle_completed {
                assert!(pass.resume_after.is_none());
                break;
            }
            assert!(pass.resume_after > resume, "it moves forward");
            resume = pass.resume_after;
            assert!(checked.len() <= 6, "{checked:?}");
        }
        assert_eq!(checked.iter().sum::<u64>(), 6, "{limits:?}: {checked:?}");
        assert!(checked.iter().all(|c| *c <= most), "{checked:?}");
    }

    // The rate limit holds: half the bytes per second takes about two seconds.
    let paced = scrub_pass(
        &mut reader,
        &root,
        None,
        &ScrubLimits {
            bytes_per_second: total / 2,
            ..unlimited
        },
        never,
        ignore,
    )
    .expect("scrub");
    assert_eq!(paced.confirmed, 6);
    assert!(paced.seconds >= 1.9, "{}", paced.seconds);

    // Part 2.3b3: a stop ends the pass at once, even inside a file (asked after its first chunk): that segment is
    // not counted, and the next pass starts before it. A stop asked before any segment checks none.
    for resume in [None, Some(segments[0].segment_id.clone())] {
        let asked = std::cell::Cell::new(0u32);
        let after_one_chunk = || {
            asked.set(asked.get() + 1);
            asked.get() > 1
        };
        let stopped = scrub_pass(
            &mut reader,
            &root,
            resume.as_deref(),
            &unlimited,
            &after_one_chunk,
            ignore,
        )
        .expect("scrub");
        assert_eq!((stopped.checked, stopped.confirmed), (0, 0), "{stopped:?}");
        assert!(stopped.bytes_hashed > 0, "it stopped inside a file");
        assert!(!stopped.cycle_completed);
        assert_eq!(
            stopped.resume_after, resume,
            "the next pass starts before it"
        );
    }
    let at_once =
        scrub_pass(&mut reader, &root, None, &unlimited, &|| true, ignore).expect("scrub");
    assert_eq!((at_once.checked, at_once.bytes_hashed), (0, 0));
    assert!(!at_once.cycle_completed && at_once.resume_after.is_none());

    // A changed byte inside the data (same size, same footer) and a missing file: both reported, by reason, in
    // segment-id order; the others confirmed.
    // The byte is taken halfway through the part before the footer, never from the footer: in files this small the
    // footer is more than half the file, and a changed footer byte may or may not still decode.
    change_a_data_byte(&db.root().join(&segments[1].relative_path));
    assert!(
        root.open_segment(&segments[1]).is_ok(),
        "the footer still checks out"
    );
    fs::remove_file(db.root().join(&segments[4].relative_path)).expect("remove");
    // Part 2.3b3: the changed segment is reported as it is found, and only that one: a missing file is not a
    // changed one.
    let reported = std::cell::RefCell::new(Vec::new());
    let pass = scrub_pass(
        &mut reader,
        &root,
        None,
        &unlimited,
        never,
        &|s: &SegmentRef| {
            reported.borrow_mut().push(s.segment_id.clone());
        },
    )
    .expect("scrub");
    assert_eq!(*reported.borrow(), vec![segments[1].segment_id.clone()]);
    assert_eq!((pass.checked, pass.confirmed), (6, 4), "{pass:?}");
    let failed: Vec<_> = pass
        .failures
        .iter()
        .map(|f| (f.segment_id.clone(), f.reason.name()))
        .collect();
    assert_eq!(
        failed,
        vec![
            (segments[1].segment_id.clone(), "checksum_differs"),
            (segments[4].segment_id.clone(), "missing"),
        ]
    );
    assert_eq!(pass.checksum_failures(), 1);
    assert_eq!(pass.failures_not_listed, 0);

    // The metrics count it, and isp-monitor's own parser reads them.
    let metrics = SearchMetrics::default();
    metrics.record_scrub(&pass, 1_795_030_000);
    let text = metrics.render(&CacheStats::default(), &CacheLimits::default());
    let parsed = monitor::parse::parse(&text, &monitor::parse::Limits::default());
    assert_eq!((parsed.malformed, parsed.refused), (0, 0));
    let failures = "isp_search_scrub_failures_total";
    assert_eq!(
        series(&parsed, failures, &[("reason", "checksum_differs")]),
        1.0
    );
    assert_eq!(series(&parsed, failures, &[("reason", "missing")]), 1.0);
    assert_eq!(series(&parsed, failures, &[("reason", "io")]), 0.0);
    assert_eq!(
        series(&parsed, "isp_search_scrub_segments_checked_total", &[]),
        6.0
    );
    assert_eq!(
        series(&parsed, "isp_search_scrub_segments_confirmed_total", &[]),
        4.0
    );
    assert_eq!(series(&parsed, "isp_search_scrub_cycles_total", &[]), 1.0);
    assert_eq!(
        series(&parsed, "isp_search_scrub_last_pass_end_seconds", &[]),
        1_795_030_000.0
    );
}

// Part 2.3a1: the exact lookup, against the events the test wrote.

const ADDRESSES: [&str; 3] = ["203.0.113.7", "203.0.113.8", "198.51.100.20"];

/// Fictional NAT translations of `tenant` from the golden fixtures, spread over three 5-minute windows: three
/// addresses, ports that repeat, TCP and UDP, an archive reference each, and every 37th one flagged by the
/// monitor-mode admission check.
fn translations(tenant: &str) -> Vec<CanonicalEvent> {
    (0..900u64)
        .map(|position| {
            let tcp = position % 3 == 0;
            let text = if tcp {
                include_str!("../../../tests/fixtures/mikrotik/tcp-flags-syn.expected.json")
            } else {
                include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json")
            };
            let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
            let mut e: CanonicalEvent =
                serde_json::from_value(v["events"][0].clone()).expect("event");
            let at = T0 + i64::try_from(position).expect("small");
            e.tenant_id = tenant.to_owned();
            e.public_ip = ADDRESSES[usize::try_from(position % 3).expect("index")].to_owned();
            e.public_port = Some(u32::try_from(1_024 + position * 7 % 40).expect("port"));
            e.event_time_utc = Some(Timestamp {
                seconds: at,
                nanos: i32::try_from(position * 1_000).expect("nanos"),
            });
            e.receive_time_utc = e.event_time_utc;
            e.raw_archive_ref = format!("test/{tenant}/19-20.log:{position}");
            e.ingest_ref = Some(IngestRef {
                stream: format!("test-{tenant}"),
                position,
            });
            e.event_id = format!("test-{tenant}@{position}");
            e.validation_flags.retain(|f| *f < 5);
            if position % 37 == 0 {
                e.validation_flags.push(9);
            }
            e
        })
        .collect()
}

fn nanos(e: &CanonicalEvent) -> i64 {
    let t = e.event_time_utc.as_ref().expect("time");
    t.seconds * NS + i64::from(t.nanos)
}

/// What the answer must hold, from the events themselves: (rows, admission-flagged matches).
fn oracle(
    events: &[CanonicalEvent],
    q: &ExactLookup,
    answer: &SearchAnswer,
) -> (Vec<ResultRow>, u64) {
    let text = |s: &str| (!s.is_empty()).then(|| s.to_owned());
    let ip = |s: &str| s.parse().ok();
    let port = |p: Option<u32>| p.map(|p| u16::try_from(p).expect("port"));
    let mut rows = Vec::new();
    let mut flagged = 0;
    for e in events {
        let port_hit = match q.public_ports {
            None => true,
            Some((lo, hi)) => e
                .public_port
                .is_some_and(|p| u32::from(lo) <= p && p <= u32::from(hi)),
        };
        let hit = e.event_type == EventType::NatTranslation as i32
            && q.tenants.contains(&e.tenant_id)
            && e.public_ip.parse().ok() == Some(q.public_ip)
            && port_hit
            && e.protocol == q.protocol
            && (answer.from_ns..=answer.to_ns).contains(&nanos(e))
            && filtered_in(e, &q.filters);
        if !hit {
            continue;
        }
        if e.validation_flags.contains(&9) {
            flagged += 1;
            continue;
        }
        rows.push(ResultRow {
            row_id: e.event_id.clone(),
            tenant_id: e.tenant_id.clone(),
            event_time_ns: nanos(e),
            device_id: e.device_id.clone(),
            device_hostname: e.device_hostname.clone(),
            subscriber_ref: text(&e.subscriber_ref),
            private_ip: ip(&e.private_ip),
            private_port: port(e.private_port),
            public_ip: ip(&e.public_ip),
            public_port: port(e.public_port),
            destination_ip: ip(&e.destination_ip),
            destination_port: port(e.destination_port),
            protocol: e.protocol,
            event_type: e.event_type,
            raw_archive_ref: text(&e.raw_archive_ref),
        });
    }
    rows.sort_by(|a, b| (a.event_time_ns, &a.row_id).cmp(&(b.event_time_ns, &b.row_id)));
    (rows, flagged)
}

/// Whether an event passes the filters, decided here from the event's own fields.
fn filtered_in(e: &CanonicalEvent, f: &Filters) -> bool {
    let ip = |want: Option<std::net::IpAddr>, got: &str| {
        want.is_none_or(|w| got.parse::<std::net::IpAddr>().ok() == Some(w))
    };
    let port = |want: Option<u16>, got: Option<u32>| want.is_none_or(|w| got == Some(u32::from(w)));
    ip(f.destination_ip, &e.destination_ip)
        && port(f.destination_port, e.destination_port)
        && ip(f.private_ip, &e.private_ip)
        && port(f.private_port, e.private_port)
        && f.subscriber_ref
            .as_ref()
            .is_none_or(|w| !e.subscriber_ref.is_empty() && *w == e.subscriber_ref)
        && f.device_id.as_ref().is_none_or(|w| *w == e.device_id)
}

fn exact(e: &CanonicalEvent, tenants: &[&str], tolerance: Option<u32>) -> ExactLookup {
    let port = u16::try_from(e.public_port.expect("port")).expect("port");
    ExactLookup {
        tenants: tenants.iter().map(|t| (*t).to_owned()).collect(),
        public_ip: e.public_ip.parse().expect("address"),
        public_ports: Some((port, port)),
        protocol: e.protocol,
        time_ns: nanos(e),
        tolerance_seconds: tolerance,
        max_rows: None,
        filters: Filters::default(),
    }
}

/// Two tenants with the same addresses and ports, registered in the catalog.
fn search_db(name: &str) -> (TestDb, Vec<CanonicalEvent>) {
    let db = TestDb::new(name);
    db.tenants(&["tenant-a", "tenant-b"]);
    let mut all = Vec::new();
    for (writer, tenant) in [("w1", "tenant-a"), ("w2", "tenant-b")] {
        let events = translations(tenant);
        db.write(writer, events.clone(), true);
        all.extend(events);
    }
    (db, all)
}

fn searcher(db: &TestDb, limits: SearchLimits) -> Searcher {
    Searcher::new(
        DataRoot::open(&db.root(), DEFAULT_MAX_FOOTER_BYTES).expect("data root"),
        CacheLimits::default(),
        limits,
    )
    .expect("searcher")
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn exact_lookups_return_exactly_the_matching_events_of_the_callers_tenants() {
    let (db, events) = search_db("exact");
    let mut reader = db.reader();
    let search = searcher(&db, SearchLimits::default());
    let (mut found, mut flagged, mut lookups) = (0, 0, 0);
    for e in events
        .iter()
        .filter(|e| e.tenant_id == "tenant-a")
        .step_by(13)
    {
        for (tenants, tolerance) in [
            (&["tenant-a"][..], None),
            (&["tenant-a"][..], Some(0)),
            (&["tenant-a", "tenant-b"][..], Some(300)),
            (&["tenant-b"][..], Some(3_600)),
        ] {
            let q = exact(e, tenants, tolerance);
            let answer = search.exact(&mut reader, &q).expect("search");
            let tolerance = i64::from(tolerance.unwrap_or(60));
            assert_eq!(
                (
                    answer.from_ns,
                    answer.to_ns,
                    i64::from(answer.tolerance_seconds)
                ),
                (
                    q.time_ns - tolerance * NS,
                    q.time_ns + tolerance * NS,
                    tolerance
                ),
                "the window is exactly the time ± the tolerance"
            );
            let (rows, excluded) = oracle(&events, &q, &answer);
            assert_eq!(answer.rows, rows, "{q:?}");
            assert_eq!(answer.excluded_rows, excluded);
            assert!(
                answer.complete && answer.incomplete.is_empty() && answer.unavailable.is_empty()
            );
            assert!(!answer.index_fallback);
            assert!(answer.segments_read <= answer.segments_considered);
            assert!(
                answer
                    .rows
                    .iter()
                    .all(|r| tenants.contains(&r.tenant_id.as_str()))
            );
            if tenants == ["tenant-a"] && tolerance == 0 && !e.validation_flags.contains(&9) {
                assert_eq!(answer.rows.len(), 1, "the event itself, to the nanosecond");
                assert_eq!(answer.rows[0].row_id, e.event_id);
            }
            found += answer.rows.len();
            flagged += excluded;
            lookups += 1;
        }
    }
    assert!(
        found > lookups && flagged > 0,
        "{found} rows, {flagged} flagged"
    );
    let metrics = search
        .metrics()
        .render(&search.cache().stats(), &CacheLimits::default());
    assert!(metrics.contains(&format!("isp_search_searches_total {lookups}\n")));
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn bad_requests_are_refused_before_anything_is_read() {
    let (db, events) = search_db("refused");
    let mut reader = db.reader();
    let search = searcher(&db, SearchLimits::default());
    let good = exact(&events[1], &["tenant-a"], None);
    let invalid = |q: ExactLookup| {
        matches!(
            search.exact(&mut db.reader(), &q),
            Err(SearchError::Invalid(_))
        )
    };
    assert!(
        invalid(ExactLookup {
            protocol: 3,
            ..good.clone()
        }),
        "ICMP has no port"
    );
    assert!(invalid(ExactLookup {
        tolerance_seconds: Some(3_601),
        ..good.clone()
    }));
    assert!(invalid(ExactLookup {
        max_rows: Some(0),
        ..good.clone()
    }));
    assert!(invalid(ExactLookup {
        max_rows: Some(100_001),
        ..good.clone()
    }));
    assert!(invalid(ExactLookup {
        time_ns: i64::MAX,
        ..good.clone()
    }));
    for tenants in [vec![], vec!["_selftest".to_owned()]] {
        let q = ExactLookup {
            tenants,
            ..good.clone()
        };
        assert!(matches!(
            search.exact(&mut reader, &q),
            Err(SearchError::Prune(PruneError::Invalid(_)))
        ));
    }
    assert!(search.exact(&mut reader, &good).is_ok());
    let stats = search.cache().stats();
    assert_eq!(
        stats.loads + stats.hits,
        1,
        "only the good request opened segments"
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn cut_short_answers_say_why_and_are_never_complete() {
    let (db, events) = search_db("cut");
    let mut reader = db.reader();
    let wide = ExactLookup {
        tolerance_seconds: Some(3_600),
        ..exact(&events[2], &["tenant-a", "tenant-b"], None)
    };
    let full = searcher(&db, SearchLimits::default())
        .exact(&mut reader, &wide)
        .expect("search");
    assert!(full.complete && full.segments_considered == 6 && full.rows.len() > 3);

    // Row cap: the first rows, and the answer says it was cut.
    let capped = searcher(&db, SearchLimits::default())
        .exact(
            &mut reader,
            &ExactLookup {
                max_rows: Some(3),
                ..wide.clone()
            },
        )
        .expect("search");
    assert_eq!(capped.rows.len(), 3);
    assert!(!capped.complete);
    assert_eq!(capped.incomplete, vec![Incomplete::RowCap]);
    assert!(capped.rows.iter().all(|r| full.rows.contains(r)));
    // Exactly as many rows as match is not a cut.
    let exact_cap = u32::try_from(full.rows.len()).expect("small");
    let all = searcher(&db, SearchLimits::default())
        .exact(
            &mut reader,
            &ExactLookup {
                max_rows: Some(exact_cap),
                ..wide.clone()
            },
        )
        .expect("search");
    assert!(all.complete && all.rows == full.rows);

    // Time and read limits stop between segments.
    let timed_out = searcher(
        &db,
        SearchLimits {
            timeout: std::time::Duration::from_nanos(1),
            ..SearchLimits::default()
        },
    )
    .exact(&mut reader, &wide)
    .expect("search");
    assert_eq!(
        (timed_out.complete, timed_out.incomplete.clone()),
        (false, vec![Incomplete::Timeout])
    );
    assert_eq!(timed_out.segments_considered, 6);
    let read_limited = searcher(
        &db,
        SearchLimits {
            max_read_bytes: 1,
            ..SearchLimits::default()
        },
    )
    .exact(&mut reader, &wide)
    .expect("search");
    assert_eq!(read_limited.segments_read, 1);
    assert_eq!(read_limited.incomplete, vec![Incomplete::ReadLimit]);

    // An unreadable segment is listed and makes the answer incomplete; the others still answer.
    let mut segments = prune(
        &mut reader,
        &request(&["tenant-b"], T0 * NS, (T0 + 1_000) * NS),
    )
    .expect("prune")
    .segments;
    segments.sort_by_key(|s| s.event_time_min_ns);
    fs::remove_file(db.root().join(&segments[0].relative_path)).expect("remove");
    let partial = searcher(&db, SearchLimits::default())
        .exact(&mut reader, &wide)
        .expect("search");
    assert!(!partial.complete);
    assert_eq!(partial.incomplete, vec![Incomplete::SegmentUnavailable]);
    assert_eq!(partial.unavailable.len(), 1);
    assert_eq!(partial.unavailable[0].segment_id, segments[0].segment_id);
    assert_eq!(partial.unavailable[0].reason, Reason::Missing);
    assert!(!partial.rows.is_empty() && partial.rows.len() < full.rows.len());
    assert!(partial.rows.iter().all(|r| full.rows.contains(r)));
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_segment_the_scrub_found_changed_is_not_read_again_until_a_restart() {
    // Part 2.3b3, ADR 0030 owner decision 5.
    let (db, events) = search_db("changed");
    let mut reader = db.reader();
    let wide = ExactLookup {
        tolerance_seconds: Some(3_600),
        ..exact(&events[2], &["tenant-a", "tenant-b"], None)
    };
    let search = searcher(&db, SearchLimits::default());
    let full = search.exact(&mut reader, &wide).expect("search");
    assert!(full.complete && full.segments_considered == 6);

    // One data byte of the segment that holds the asked event changes. A lookup checks size and footer only: it
    // never says checksum_differs itself, and notices the change only if it decodes that very page (bad_data).
    let e = &events[2];
    let target = prune(
        &mut reader,
        &request(&[e.tenant_id.as_str()], T0 * NS, (T0 + 1_000) * NS),
    )
    .expect("prune")
    .segments
    .into_iter()
    .find(|s| (s.event_time_min_ns..=s.event_time_max_ns).contains(&nanos(e)))
    .expect("its segment");
    let in_target = |r: &ResultRow| {
        r.tenant_id == target.tenant_id
            && (target.event_time_min_ns..=target.event_time_max_ns).contains(&r.event_time_ns)
    };
    assert!(full.rows.iter().any(in_target), "it holds matches");
    change_a_data_byte(&db.root().join(&target.relative_path));
    let before = search.exact(&mut reader, &wide).expect("search");
    let checksum = |a: &SearchAnswer| {
        a.unavailable
            .iter()
            .any(|u| u.reason == Reason::ChecksumDiffers)
    };
    assert!(!checksum(&before), "{:?}", before.unavailable);

    // The scrub finds it and marks it at once. Every answer that needs it is incomplete and lists it as
    // checksum_differs; the other segments still answer, exactly as before.
    let unlimited = ScrubLimits {
        bytes_per_second: 0,
        ..ScrubLimits::default()
    };
    let new = std::cell::RefCell::new(Vec::new());
    let note = |s: &SegmentRef| new.borrow_mut().push(s.segment_id.clone());
    let pass = search
        .scrub(&mut reader, None, &unlimited, &|| false, &note)
        .expect("scrub");
    assert_eq!((pass.checked, pass.checksum_failures()), (6, 1));
    assert!(search.is_changed(&target.segment_id));
    assert_eq!(
        *new.borrow(),
        vec![target.segment_id.clone()],
        "reported once, when first found"
    );
    let answer = search.exact(&mut reader, &wide).expect("search");
    assert!(!answer.complete);
    assert_eq!(answer.incomplete, vec![Incomplete::SegmentUnavailable]);
    assert_eq!(answer.unavailable.len(), 1);
    assert_eq!(answer.unavailable[0].segment_id, target.segment_id);
    assert_eq!(answer.unavailable[0].reason, Reason::ChecksumDiffers);
    let others: Vec<ResultRow> = full
        .rows
        .iter()
        .filter(|r| !in_target(r))
        .cloned()
        .collect();
    assert_eq!(answer.rows, others);
    // A later pass finds it again; it is marked and reported once.
    search
        .scrub(&mut reader, None, &unlimited, &|| false, &note)
        .expect("scrub");
    assert_eq!(new.borrow().len(), 1);
    assert!(!search.mark_changed(&target.segment_id));

    let text = search
        .metrics()
        .render(&search.cache().stats(), &CacheLimits::default());
    let parsed = monitor::parse::parse(&text, &monitor::parse::Limits::default());
    assert_eq!((parsed.malformed, parsed.refused), (0, 0), "{text}");
    let incomplete = [&full, &before, &answer]
        .iter()
        .filter(|a| !a.complete)
        .count();
    #[allow(clippy::cast_precision_loss)]
    let incomplete = incomplete as f64;
    for (name, labels, want) in [
        ("isp_search_segments_changed", &[][..], 1.0),
        (
            "isp_search_segments_unavailable_total",
            &[("reason", "checksum_differs")][..],
            1.0,
        ),
        (
            "isp_search_answers_total",
            &[("result", "complete")][..],
            3.0 - incomplete,
        ),
        (
            "isp_search_answers_total",
            &[("result", "incomplete")][..],
            incomplete,
        ),
        (
            "isp_search_incomplete_answers_total",
            &[("reason", "segment_unavailable")][..],
            incomplete,
        ),
        (
            "isp_search_incomplete_answers_total",
            &[("reason", "timeout")][..],
            0.0,
        ),
        ("isp_search_answer_seconds_count", &[][..], 3.0),
        (
            "isp_search_answer_seconds_bucket",
            &[("le", "+Inf")][..],
            3.0,
        ),
        (
            "isp_search_scrub_failures_total",
            &[("reason", "checksum_differs")][..],
            2.0,
        ),
        ("isp_search_scrub_passes_total", &[][..], 2.0),
    ] {
        assert_eq!(series(&parsed, name, labels), want, "{name} {labels:?}");
    }

    // Held in memory only: a new process opens it again until its own scrub finds it (the owner's choice).
    let restarted = searcher(&db, SearchLimits::default());
    assert!(!restarted.is_changed(&target.segment_id));
    assert!(!checksum(
        &restarted.exact(&mut reader, &wide).expect("search")
    ));
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn segments_without_a_page_index_checksum_answer_the_same_and_say_so() {
    let (db, events) = search_db("fallback");
    let mut reader = db.reader();
    let q = ExactLookup {
        tolerance_seconds: Some(600),
        ..exact(&events[5], &["tenant-a"], None)
    };
    let checked = searcher(&db, SearchLimits::default())
        .exact(&mut reader, &q)
        .expect("search");
    assert!(!checked.index_fallback);
    // As for segments written before part 2.2b (decision B).
    db.admin()
        .execute(
            "UPDATE isp_catalog.segments
                SET page_index_offset = NULL, page_index_length = NULL, page_index_sha256 = NULL",
            &[],
        )
        .expect("update");
    let search = searcher(&db, SearchLimits::default());
    let fallback = search.exact(&mut reader, &q).expect("search");
    assert!(fallback.index_fallback && fallback.complete);
    assert_eq!(fallback.rows, checked.rows);
    assert_eq!(fallback.rows, oracle(&events, &q, &fallback).0);
    // Never cheaper. With 300 rows a segment every column chunk is one page, so here the two paths read the same
    // bytes; the saving on production-size files was measured in part 2.2a.
    assert!(
        fallback.bytes_read >= checked.bytes_read,
        "whole column chunks never cost less"
    );
    let text = search
        .metrics()
        .render(&search.cache().stats(), &CacheLimits::default());
    assert!(
        text.contains(
            "isp_search_segment_reads_total{path=\"statistics\",reason=\"no_region_hash\"}"
        )
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_search_role_reads_the_searchable_views_and_nothing_else() {
    // Part 2.3a2 (ADR 0030, decision 5): migration 16's search_reader.
    let db = TestDb::new("role");
    db.tenants(&["tenant-a"]);
    db.write("w1", vec![on_time("tenant-a", 0, T0)], true);
    let mut reader = db.reader();
    for view in [
        "isp_catalog.searchable_segments",
        "isp_catalog.searchable_segment_ip_ranges",
    ] {
        let rows = reader
            .query(&format!("SELECT count(*) FROM {view}"), &[])
            .expect(view);
        assert_eq!(rows.len(), 1);
    }
    for refused in [
        "SELECT count(*) FROM isp_catalog.segments",
        "SELECT count(*) FROM isp_catalog.tenants",
        "SELECT count(*) FROM isp_catalog.search_audit",
        "INSERT INTO isp_catalog.search_audit (actor_user_id, tenant_id, request_id, criteria, outcome)
             VALUES (gen_random_uuid(), 'tenant-a', gen_random_uuid(), '{}', 'success')",
        "UPDATE isp_catalog.segments SET status = 'quarantined'",
        "CREATE TABLE isp_catalog.extra (x int)",
    ] {
        let error = reader.batch_execute(refused).expect_err(refused);
        assert_eq!(
            error.code(),
            Some(&postgres::error::SqlState::INSUFFICIENT_PRIVILEGE),
            "{refused}: {error}"
        );
    }
}

// Part 2.3b1: sessions, paired from their CREATE and DELETE records at search time (ADR 0033, decision 3).

const BNG_PORT: u32 = 1024;

/// One fictional BNG session record of `tenant`, from the BNG fixture: a CREATE at its start or a DELETE at its
/// end, logged one second after that session time.
fn session_record(
    tenant: &str,
    position: u64,
    create: bool,
    at: i64,
    port: u32,
    private_port: u32,
) -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/bng/session-pairs.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    let mut e: CanonicalEvent = serde_json::from_value(v["events"][0].clone()).expect("event");
    let time = Some(Timestamp {
        seconds: at,
        nanos: 0,
    });
    e.tenant_id = tenant.to_owned();
    e.public_port = Some(port);
    e.private_port = Some(private_port);
    e.source_port = Some(private_port);
    if create {
        e.nat_event_action = NatEventAction::Create as i32;
        e.vendor_event_code = "SADD".to_owned();
        e.session_start_utc = time;
        e.session_end_utc = None;
    } else {
        e.nat_event_action = NatEventAction::Delete as i32;
        e.vendor_event_code = "SDEL".to_owned();
        e.session_start_utc = None;
        e.session_end_utc = time;
    }
    e.event_time_utc = Some(Timestamp {
        seconds: at + 1,
        nanos: 0,
    });
    e.receive_time_utc = e.event_time_utc;
    e.raw_archive_ref = format!("test/{tenant}/bng.log:{position}");
    e.ingest_ref = Some(IngestRef {
        stream: format!("bng-{tenant}"),
        position,
    });
    e.event_id = format!("bng-{tenant}@{position}");
    e.validation_flags.retain(|f| *f < 5);
    e
}

fn ids(list: &[&str]) -> Vec<String> {
    list.iter().map(|id| (*id).to_owned()).collect()
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn sessions_active_in_the_window_are_paired_from_records_read_up_to_the_maximum_session_length() {
    const H: i64 = 3_600;
    let db = TestDb::new("sessions");
    db.tenants(&["tenant-a", "tenant-b"]);
    let a = "tenant-a";
    let mut flagged = session_record(a, 15, false, T0 + 50, BNG_PORT, 41_008);
    flagged
        .validation_flags
        .push(ValidationFlag::AdmissionWouldQuarantine as i32);
    // Stored in no particular order: each DELETE is pushed before its CREATE.
    let mut events = vec![
        // s0: active across T0; and an exact duplicate of its CREATE.
        session_record(a, 1, false, T0 + 100, BNG_PORT, 41_000),
        session_record(a, 0, true, T0 - 100, BNG_PORT, 41_000),
        session_record(a, 2, true, T0 - 100, BNG_PORT, 41_000),
        // s1: ended two hours before T0.
        session_record(a, 4, false, T0 - 2 * H, BNG_PORT, 41_001),
        session_record(a, 3, true, T0 - 3 * H, BNG_PORT, 41_001),
        // s2: 31 hours long; its CREATE is older than T0 - 24 h - 5 min, so only its DELETE is read.
        session_record(a, 6, false, T0 + H, BNG_PORT, 41_002),
        session_record(a, 5, true, T0 - 30 * H, BNG_PORT, 41_002),
        // s3: started ten minutes before T0, no DELETE yet: never treated as ended.
        session_record(a, 7, true, T0 - 600, BNG_PORT, 41_003),
        // s4: starts an hour after T0.
        session_record(a, 9, false, T0 + H + 100, BNG_PORT, 41_004),
        session_record(a, 8, true, T0 + H, BNG_PORT, 41_004),
        // s5: 60 hours long across T0: both records are outside the session window, so it is missed (the stated
        // cost of the 24-hour maximum).
        session_record(a, 11, false, T0 + 30 * H, BNG_PORT, 41_005),
        session_record(a, 10, true, T0 - 30 * H, BNG_PORT, 41_005),
        // s6: another public port.
        session_record(a, 13, false, T0 + 10, BNG_PORT + 1, 41_006),
        session_record(a, 12, true, T0 - 10, BNG_PORT + 1, 41_006),
        // s8: its DELETE was flagged by the admission check, so it is excluded and the CREATE stays open.
        flagged,
        session_record(a, 14, true, T0 - 50, BNG_PORT, 41_008),
        // s7: tenant-b, same public address and port.
        session_record("tenant-b", 1, false, T0 + 10, BNG_PORT, 41_007),
        session_record("tenant-b", 0, true, T0 - 10, BNG_PORT, 41_007),
    ];
    db.write("w1", std::mem::take(&mut events), true);
    let mut reader = db.reader();
    let search = searcher(&db, SearchLimits::default());
    let lookup = |tenants: &[&str]| ExactLookup {
        tenants: tenants.iter().map(|t| (*t).to_owned()).collect(),
        public_ip: "203.0.113.130".parse().expect("address"),
        public_ports: Some((
            u16::try_from(BNG_PORT).expect("port"),
            u16::try_from(BNG_PORT).expect("port"),
        )),
        protocol: search_core::search::TCP,
        time_ns: T0 * NS,
        tolerance_seconds: Some(60),
        max_rows: None,
        filters: Filters::default(),
    };
    let answer = search
        .exact(&mut reader, &lookup(&["tenant-a"]))
        .expect("search");
    assert!(answer.complete, "{answer:?}");
    assert!(answer.rows.is_empty(), "no translations were written");
    let reach = (24 * H + 300 + 60) * NS;
    assert_eq!(
        (answer.session_read_from_ns, answer.session_read_to_ns),
        (T0 * NS - reach, T0 * NS + reach)
    );
    assert_eq!(answer.max_session_seconds, 86_400);
    // Read: s0 (3), s1 (2), s2's DELETE, s3, s4 (2), s8's CREATE; s8's DELETE excluded.
    assert_eq!((answer.session_records, answer.excluded_rows), (10, 1));
    let found: Vec<_> = answer
        .sessions
        .iter()
        .map(|s| {
            (
                s.start_ns,
                s.end_ns,
                s.create_ids.clone(),
                s.delete_ids.clone(),
            )
        })
        .collect();
    let at = |seconds: i64| Some(seconds * NS);
    assert_eq!(
        found,
        vec![
            (None, at(T0 + H), ids(&[]), ids(&["bng-tenant-a@6"])),
            (at(T0 - 600), None, ids(&["bng-tenant-a@7"]), ids(&[])),
            (
                at(T0 - 100),
                at(T0 + 100),
                ids(&["bng-tenant-a@0", "bng-tenant-a@2"]),
                ids(&["bng-tenant-a@1"])
            ),
            (at(T0 - 50), None, ids(&["bng-tenant-a@14"]), ids(&[])),
        ]
    );
    let s0: &SessionResult = &answer.sessions[2];
    assert_eq!(
        (s0.private_port, s0.public_port, s0.protocol),
        (Some(41_000), Some(1024), search_core::search::TCP)
    );
    assert_eq!(s0.subscriber_ref.as_deref(), Some("user.Example01"));
    assert_eq!(
        s0.raw_archive_refs,
        [
            "test/tenant-a/bng.log:0",
            "test/tenant-a/bng.log:2",
            "test/tenant-a/bng.log:1"
        ]
    );

    // The same answer from the records themselves: every record of the lookup in the session window, paired.
    let window = (T0 * NS - 60 * NS, T0 * NS + 60 * NS);
    let all = [
        session_record(a, 1, false, T0 + 100, BNG_PORT, 41_000),
        session_record(a, 0, true, T0 - 100, BNG_PORT, 41_000),
        session_record(a, 2, true, T0 - 100, BNG_PORT, 41_000),
        session_record(a, 4, false, T0 - 2 * H, BNG_PORT, 41_001),
        session_record(a, 3, true, T0 - 3 * H, BNG_PORT, 41_001),
        session_record(a, 6, false, T0 + H, BNG_PORT, 41_002),
        session_record(a, 7, true, T0 - 600, BNG_PORT, 41_003),
        session_record(a, 9, false, T0 + H + 100, BNG_PORT, 41_004),
        session_record(a, 8, true, T0 + H, BNG_PORT, 41_004),
        session_record(a, 14, true, T0 - 50, BNG_PORT, 41_008),
    ];
    let oracle: Vec<_> = pair(&all)
        .intervals
        .into_iter()
        .filter(|i| i.active_during(window.0, window.1))
        .map(|i| (i.start_ns, i.end_ns, i.create_ids, i.delete_ids))
        .collect();
    let mut sorted = oracle.clone();
    sorted.sort();
    let mut got = found.clone();
    got.sort();
    assert_eq!(got, sorted);

    // Tenants stay apart; both together see both.
    let b = search
        .exact(&mut reader, &lookup(&["tenant-b"]))
        .expect("search");
    assert_eq!(b.sessions.len(), 1);
    assert_eq!(b.sessions[0].tenant_id, "tenant-b");
    let both = search
        .exact(&mut reader, &lookup(&["tenant-a", "tenant-b"]))
        .expect("search");
    assert_eq!(both.sessions.len(), 5);

    // A window that ends before s0 starts: only the sessions with an unknown start or that started before it.
    let early = search
        .exact(
            &mut reader,
            &ExactLookup {
                time_ns: (T0 - 400) * NS,
                ..lookup(&["tenant-a"])
            },
        )
        .expect("search");
    assert_eq!(
        early
            .sessions
            .iter()
            .map(|s| s.start_ns)
            .collect::<Vec<_>>(),
        vec![None, at(T0 - 600)]
    );

    // The catalog's public-IP ranges prune: another address considers no segment at all.
    let other = search
        .exact(
            &mut reader,
            &ExactLookup {
                public_ip: "203.0.113.131".parse().expect("address"),
                ..lookup(&["tenant-a"])
            },
        )
        .expect("search");
    assert_eq!((other.segments_considered, other.session_records), (0, 0));

    // A row cap below the sessions found cuts the answer short and says so.
    let capped = search
        .exact(
            &mut reader,
            &ExactLookup {
                max_rows: Some(2),
                ..lookup(&["tenant-a"])
            },
        )
        .expect("search");
    assert!(!capped.complete);
    assert_eq!(capped.incomplete, vec![Incomplete::RowCap]);
    assert!(capped.sessions.len() <= 2);

    // A shorter maximum reads a narrower window: s2's DELETE (an hour after T0) is then outside it.
    let short = searcher(
        &db,
        SearchLimits {
            max_session_seconds: 1_800,
            ..SearchLimits::default()
        },
    )
    .exact(&mut reader, &lookup(&["tenant-a"]))
    .expect("search");
    assert!(
        short
            .sessions
            .iter()
            .all(|s| s.delete_ids != ids(&["bng-tenant-a@6"]))
    );
    assert_eq!(short.session_read_to_ns, T0 * NS + (1_800 + 300 + 60) * NS);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn pruning_by_address_keeps_segments_without_a_catalogued_range() {
    // Part 2.3b1: no public-IP range row is never "no match" (docs/schema/catalog-v1.md).
    let db = TestDb::new("iprange");
    db.tenants(&["tenant-a"]);
    db.synthetic("tenant-a", NAT, T0, 3, 300);
    db.write("w1", vec![on_time("tenant-a", 0, T0 + 900)], true);
    let mut reader = db.reader();
    let window = request(&["tenant-a"], T0 * NS, (T0 + 1_200) * NS);
    assert_eq!(paths(&mut reader, &window).len(), 4);
    let written: std::net::IpAddr = base_event().public_ip.parse().expect("address");
    let stored = |ip: std::net::IpAddr| match ip {
        std::net::IpAddr::V4(v4) => v4.to_ipv6_mapped().octets(),
        std::net::IpAddr::V6(v6) => v6.octets(),
    };
    for (ip, want) in [(written, 4), ("192.0.2.1".parse().expect("address"), 3)] {
        let by_ip = PruneRequest {
            public_ip: Some(stored(ip)),
            ..window.clone()
        };
        assert_eq!(paths(&mut reader, &by_ip).len(), want, "{ip}");
    }
}

// Part 2.3b2: port ranges, port blocks, ICMP, filters, IPv4 and IPv6; every answer checked against the events.

const BLOCK_V4: &str = "203.0.113.140";
const BLOCK_V6: &str = "2001:db8::140";

/// Seconds since the epoch as a timestamp.
fn ts(seconds: i64) -> Option<Timestamp> {
    Some(Timestamp { seconds, nanos: 0 })
}

/// The same event in IPv6, with fictional documentation and unique-local addresses: the last IPv4 octet is kept as
/// the last IPv6 group, so distinct addresses stay distinct.
fn in_ipv6(mut e: CanonicalEvent, public: &str) -> CanonicalEvent {
    let last = |ip: &str| ip.rsplit('.').next().unwrap_or("1").to_owned();
    e.ip_family = IpFamily::Ipv6 as i32;
    let private = format!("fd00::{}", last(&e.private_ip));
    e.private_ip.clone_from(&private);
    e.source_ip = private;
    if !e.destination_ip.is_empty() {
        e.destination_ip = format!("2001:db8:ffff::{}", last(&e.destination_ip));
    }
    e.public_ip = public.to_owned();
    if e.protocol == Protocol::Icmp as i32 {
        e.protocol = Protocol::Icmpv6 as i32;
        e.protocol_number = Some(58);
    }
    e
}

/// Gives an event its own stream position, id and archive reference.
fn placed(mut e: CanonicalEvent, stream: &str, position: u64) -> CanonicalEvent {
    e.ingest_ref = Some(IngestRef {
        stream: stream.to_owned(),
        position,
    });
    e.event_id = format!("{stream}@{position}");
    e.raw_archive_ref = format!("test/{stream}.log:{position}");
    e
}

/// The IPv6 copies of the translations of `tenant`, on three IPv6 public addresses.
fn translations_v6(tenant: &str) -> Vec<CanonicalEvent> {
    const V6: [&str; 3] = ["2001:db8::7", "2001:db8::8", "2001:db8:1::20"];
    translations(tenant)
        .into_iter()
        .enumerate()
        .map(|(i, e)| {
            let position = u64::try_from(i).expect("position");
            placed(in_ipv6(e, V6[i % 3]), &format!("v6-{tenant}"), position)
        })
        .collect()
}

/// ICMP translations every 10 seconds from T0 on 203.0.113.7, and their ICMPv6 copies on 2001:db8::7.
fn icmp_translations(tenant: &str) -> Vec<CanonicalEvent> {
    let text = include_str!("../../../tests/fixtures/mikrotik/icmp.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    let base: CanonicalEvent = serde_json::from_value(v["events"][0].clone()).expect("event");
    let mut out = Vec::new();
    for position in 0..30u64 {
        let mut e = base.clone();
        e.tenant_id = tenant.to_owned();
        e.public_ip = "203.0.113.7".to_owned();
        e.event_time_utc = ts(T0 + i64::try_from(position).expect("small") * 10);
        e.receive_time_utc = e.event_time_utc;
        e.validation_flags.retain(|f| *f < 5);
        let v6 = in_ipv6(e.clone(), "2001:db8::7");
        out.push(placed(e, &format!("icmp-{tenant}"), position));
        out.push(placed(v6, &format!("icmp6-{tenant}"), position));
    }
    out
}

/// The fixture's ICMP session (query ids 512 and 3072) on 203.0.113.7, from T0 - 30 to T0 + 30.
fn icmp_session(tenant: &str) -> Vec<CanonicalEvent> {
    let text = include_str!("../../../tests/fixtures/bng/session-pairs.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    [(4, T0 - 30), (5, T0 + 30)]
        .into_iter()
        .map(|(i, at)| {
            let mut e: CanonicalEvent =
                serde_json::from_value(v["events"][i].clone()).expect("event");
            e.tenant_id = tenant.to_owned();
            e.public_ip = "203.0.113.7".to_owned();
            if e.session_start_utc.is_some() {
                e.session_start_utc = ts(at);
            } else {
                e.session_end_utc = ts(at);
            }
            e.event_time_utc = ts(at + 1);
            e.receive_time_utc = e.event_time_utc;
            e.validation_flags.retain(|f| *f < 5);
            placed(
                e,
                &format!("bng-icmp-{tenant}"),
                u64::try_from(i).expect("index"),
            )
        })
        .collect()
}

/// One fictional port-block record (ADR 0016) from the BNG fixture: no public, private or destination port, no
/// destination, the block `start..=end`, and an allocation (`CREATE` with its start) or a release (`DELETE` with its
/// end) logged one second later.
struct Block {
    position: u64,
    create: bool,
    at: i64,
    ports: (u32, u32),
    protocol: Protocol,
    subscriber: &'static str,
    private_last: u8,
}

fn block(tenant: &str, public: &str, b: &Block) -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/bng/session-pairs.expected.json");
    let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
    let mut e: CanonicalEvent = serde_json::from_value(v["events"][0].clone()).expect("event");
    e.tenant_id = tenant.to_owned();
    e.event_type = EventType::NatPortBlock as i32;
    e.public_port = None;
    e.private_port = None;
    e.source_port = None;
    e.destination_ip = String::new();
    e.destination_port = None;
    e.public_port_start = Some(b.ports.0);
    e.public_port_end = Some(b.ports.1);
    e.protocol = b.protocol as i32;
    e.protocol_number = match b.protocol {
        Protocol::Tcp => Some(6),
        Protocol::Udp => Some(17),
        _ => None,
    };
    e.subscriber_ref = b.subscriber.to_owned();
    e.private_ip = format!("100.64.12.{}", b.private_last);
    e.source_ip.clone_from(&e.private_ip);
    e.public_ip = BLOCK_V4.to_owned();
    if b.create {
        e.nat_event_action = NatEventAction::Create as i32;
        e.session_start_utc = ts(b.at);
        e.session_end_utc = None;
    } else {
        e.nat_event_action = NatEventAction::Delete as i32;
        e.session_start_utc = None;
        e.session_end_utc = ts(b.at);
    }
    e.event_time_utc = ts(b.at + 1);
    e.receive_time_utc = e.event_time_utc;
    e.validation_flags.retain(|f| *f < 5);
    if public == BLOCK_V6 {
        e = in_ipv6(e, BLOCK_V6);
        return placed(e, &format!("block6-{tenant}"), b.position);
    }
    placed(e, &format!("block-{tenant}"), b.position)
}

/// b1: 1024-2047, no protocol, across T0. b2: 2048-3071, TCP, allocated ten minutes before T0, not released. b3:
/// b1's ports, released 90 minutes before T0. b4: 3072-4095, UDP, a minute either side of T0. Stored releases first.
fn blocks() -> Vec<Block> {
    const H: i64 = 3_600;
    let b = |position, create, at, ports, protocol, subscriber, private_last| Block {
        position,
        create,
        at,
        ports,
        protocol,
        subscriber,
        private_last,
    };
    vec![
        b(
            1,
            false,
            T0 + H,
            (1024, 2047),
            Protocol::Unspecified,
            "user.Example01",
            34,
        ),
        b(
            0,
            true,
            T0 - H,
            (1024, 2047),
            Protocol::Unspecified,
            "user.Example01",
            34,
        ),
        b(
            2,
            true,
            T0 - 600,
            (2048, 3071),
            Protocol::Tcp,
            "user.Example02",
            35,
        ),
        b(
            4,
            false,
            T0 - 5_400,
            (1024, 2047),
            Protocol::Unspecified,
            "user.Example03",
            36,
        ),
        b(
            3,
            true,
            T0 - 2 * H,
            (1024, 2047),
            Protocol::Unspecified,
            "user.Example03",
            36,
        ),
        b(
            6,
            false,
            T0 + 60,
            (3072, 4095),
            Protocol::Udp,
            "user.Example04",
            37,
        ),
        b(
            5,
            true,
            T0 - 60,
            (3072, 4095),
            Protocol::Udp,
            "user.Example04",
            37,
        ),
    ]
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn port_ranges_port_blocks_icmp_and_filters_in_ipv4_and_ipv6() {
    let db = TestDb::new("blocks");
    db.tenants(&["tenant-a"]);
    let t = "tenant-a";
    let mut events = translations(t);
    events.extend(translations_v6(t));
    events.extend(icmp_translations(t));
    events.extend(icmp_session(t));
    let mut all_blocks = Vec::new();
    for public in [BLOCK_V4, BLOCK_V6] {
        all_blocks.extend(blocks().iter().map(|b| block(t, public, b)));
    }
    events.extend(all_blocks.iter().cloned());
    db.write("w1", events.clone(), true);
    let mut reader = db.reader();
    let search = searcher(&db, SearchLimits::default());
    let tcp = Protocol::Tcp as i32;
    let udp = Protocol::Udp as i32;
    let icmp = Protocol::Icmp as i32;

    // Translations in IPv4 and IPv6: one port, a port range, and each filter set to the event's own value, every
    // answer equal to what the events themselves hold.
    let mut checked = 0;
    for e in events
        .iter()
        .filter(|e| e.event_type == EventType::NatTranslation as i32 && e.public_port.is_some())
        .step_by(53)
    {
        let port = u16::try_from(e.public_port.expect("port")).expect("port");
        let one = exact(e, &[t], Some(300));
        let own = |f: Filters| ExactLookup {
            filters: f,
            ..one.clone()
        };
        let ip = |s: &str| s.parse::<std::net::IpAddr>().ok();
        let narrow = |p: Option<u32>| p.map(|p| u16::try_from(p).expect("port"));
        for q in [
            one.clone(),
            ExactLookup {
                public_ports: Some((port & !15, port | 15)),
                ..one.clone()
            },
            own(Filters {
                destination_ip: ip(&e.destination_ip),
                destination_port: narrow(e.destination_port),
                ..Filters::default()
            }),
            own(Filters {
                private_ip: ip(&e.private_ip),
                private_port: narrow(e.private_port),
                ..Filters::default()
            }),
            own(Filters {
                subscriber_ref: Some(e.subscriber_ref.clone()),
                device_id: Some(e.device_id.clone()),
                ..Filters::default()
            }),
            own(Filters {
                destination_port: Some(1),
                ..Filters::default()
            }),
        ] {
            let answer = search.exact(&mut reader, &q).expect("search");
            let (rows, excluded) = oracle(&events, &q, &answer);
            assert_eq!(answer.rows, rows, "{q:?}");
            assert_eq!(answer.excluded_rows, excluded, "{q:?}");
            assert!(answer.complete, "{q:?}");
            let own_row = q.filters.destination_port != Some(1) && !e.validation_flags.contains(&9);
            assert_eq!(
                answer.rows.iter().any(|r| r.row_id == e.event_id),
                own_row,
                "the event is found by its own lookup unless a filter excludes it: {q:?}"
            );
            checked += 1;
        }
    }
    assert!(checked >= 60, "{checked} lookups");

    // ICMP and ICMPv6 have no ports: rows by address and time, and the ICMP session told apart by its query ids.
    for (address, protocol) in [
        ("203.0.113.7", icmp),
        ("2001:db8::7", Protocol::Icmpv6 as i32),
    ] {
        let q = ExactLookup {
            tenants: vec![t.to_owned()],
            public_ip: address.parse().expect("address"),
            public_ports: None,
            protocol,
            time_ns: (T0 + 150) * NS,
            tolerance_seconds: Some(200),
            max_rows: None,
            filters: Filters::default(),
        };
        let answer = search.exact(&mut reader, &q).expect("search");
        let (rows, _) = oracle(&events, &q, &answer);
        assert_eq!(answer.rows, rows);
        assert_eq!(
            answer.rows.len(),
            30,
            "{address}: every ICMP row of the window"
        );
        assert!(answer.port_blocks.is_empty() && answer.port_block_records == 0);
        if protocol == icmp {
            assert_eq!(answer.sessions.len(), 1, "{answer:?}");
            let s = &answer.sessions[0];
            assert_eq!(
                (s.start_ns, s.end_ns, s.public_port),
                (Some((T0 - 30) * NS), Some((T0 + 30) * NS), None)
            );
            assert_eq!(
                s.query_ids,
                [
                    ("bng.icmp_inside_id".to_owned(), "512".to_owned()),
                    ("bng.icmp_outside_id".to_owned(), "3072".to_owned())
                ]
            );
        } else {
            assert!(answer.sessions.is_empty());
        }
    }

    // Port blocks: the asked port within the block while it is allocated, in IPv4 and IPv6.
    let at_block = |public: &str, protocol: i32, ports: (u16, u16), filters: Filters| ExactLookup {
        tenants: vec![t.to_owned()],
        public_ip: public.parse().expect("address"),
        public_ports: Some(ports),
        protocol,
        time_ns: T0 * NS,
        tolerance_seconds: Some(60),
        max_rows: None,
        filters,
    };
    for public in [BLOCK_V4, BLOCK_V6] {
        let stream = if public == BLOCK_V4 {
            "block-tenant-a"
        } else {
            "block6-tenant-a"
        };
        let id = |position: u64| format!("{stream}@{position}");
        let mut found = |q: &ExactLookup| {
            let answer = search.exact(&mut reader, q).expect("search");
            assert!(answer.complete, "{answer:?}");
            assert!(answer.rows.is_empty() && answer.sessions.is_empty());
            let blocks: Vec<_> = answer
                .port_blocks
                .iter()
                .map(|b| (b.create_ids.clone(), b.delete_ids.clone()))
                .collect();
            (blocks, answer)
        };
        let b1 = (vec![id(0)], vec![id(1)]);
        let b2 = (vec![id(2)], vec![]);
        let b4 = (vec![id(5)], vec![id(6)]);
        let none = Filters::default;

        let (got, answer) = found(&at_block(public, tcp, (1500, 1500), none()));
        assert_eq!(
            got,
            std::slice::from_ref(&b1),
            "b3 was released before the window"
        );
        assert_eq!(answer.port_block_records, 4, "b1 and b3 hold port 1500");
        let b = &answer.port_blocks[0];
        assert_eq!(
            (
                b.public_port,
                b.public_port_start,
                b.public_port_end,
                b.protocol
            ),
            (None, Some(1024), Some(2047), 0)
        );
        assert_eq!(
            (b.start_ns, b.end_ns),
            (Some((T0 - 3_600) * NS), Some((T0 + 3_600) * NS))
        );
        assert_eq!(b.subscriber_ref.as_deref(), Some("user.Example01"));
        assert_eq!(b.raw_archive_refs.len(), 2);

        assert_eq!(
            found(&at_block(public, tcp, (2000, 2100), none())).0,
            [b1.clone(), b2.clone()],
            "a range overlapping two blocks; b2 is open"
        );
        assert_eq!(
            found(&at_block(public, udp, (1500, 1500), none())).0,
            std::slice::from_ref(&b1),
            "a block without a protocol holds UDP too"
        );
        assert_eq!(found(&at_block(public, udp, (3500, 3500), none())).0, [b4]);
        assert!(
            found(&at_block(public, tcp, (3500, 3500), none()))
                .0
                .is_empty(),
            "b4 is UDP"
        );
        assert!(
            found(&at_block(public, tcp, (5000, 6000), none()))
                .0
                .is_empty()
        );
        assert_eq!(
            found(&at_block(
                public,
                tcp,
                (0, u16::MAX),
                Filters {
                    subscriber_ref: Some("user.Example02".to_owned()),
                    ..Filters::default()
                }
            ))
            .0,
            [b2]
        );
        let private = if public == BLOCK_V4 {
            "100.64.12.34"
        } else {
            "fd00::34"
        };
        assert_eq!(
            found(&at_block(
                public,
                tcp,
                (0, u16::MAX),
                Filters {
                    private_ip: private.parse().ok(),
                    device_id: Some(all_blocks[0].device_id.clone()),
                    ..Filters::default()
                }
            ))
            .0,
            [b1]
        );
        for excluding in [
            Filters {
                destination_ip: "198.51.100.20".parse().ok(),
                ..Filters::default()
            },
            Filters {
                device_id: Some("dev-other".to_owned()),
                ..Filters::default()
            },
        ] {
            assert!(
                found(&at_block(public, tcp, (1500, 1500), excluding))
                    .0
                    .is_empty(),
                "a block logs no destination, and is of one router"
            );
        }
    }

    // ICMP never reads port blocks: no block segment is even considered.
    let icmp_answer = search
        .exact(
            &mut reader,
            &ExactLookup {
                public_ports: None,
                protocol: icmp,
                ..at_block(BLOCK_V4, tcp, (1, 1), Filters::default())
            },
        )
        .expect("search");
    let tcp_answer = search
        .exact(
            &mut reader,
            &at_block(BLOCK_V4, tcp, (1, 1), Filters::default()),
        )
        .expect("search");
    assert!(tcp_answer.segments_considered > icmp_answer.segments_considered);
    // Segments holding both IPv4 and IPv6 addresses have a wide address range, so the catalog keeps some; they are
    // read and give nothing.
    assert!(icmp_answer.complete && icmp_answer.rows.is_empty() && icmp_answer.sessions.is_empty());
    assert!(icmp_answer.port_blocks.is_empty() && icmp_answer.port_block_records == 0);
}
