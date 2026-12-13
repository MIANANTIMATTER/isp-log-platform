//! `isp-search` end to end against a real PostgreSQL (part 2.3a2): segments written by the real segment writer and
//! registered by the real catalog code, searched over the Unix socket as the `search_reader` role. Run with
//! `make test-integration`. Each test has its own database and sandbox.

use std::fs;
use std::os::unix::fs::{FileExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod support;

use catalog::{CatalogConfig, CatalogSink, migrate};
use common::canonical::v1::{CanonicalEvent, IngestRef};
use pbjson_types::Timestamp;
use postgres::Client;
use search_core::{CacheLimits, ScrubLimits, SearchLimits};
use search_service::settings::SearchSettings;
use segment_writer::{SegmentConfig, SegmentWriter};
use serde_json::{Value, json};
use support::{Running, call, free_port, get, post, wait_ready};

const ADMIN: &str = "isp_dev_admin";
/// 2026-11-18T19:20:00Z, the fixture's own time, on a 5-minute boundary.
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
        let name = format!("it_svc_{test}_{}", std::process::id());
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

    /// The settings of a login holding only the given group role.
    fn login(&self, group: &str) -> CatalogConfig {
        let user = format!("it_svc_{group}");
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
        self.config_for(&self.name, &user)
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

    fn write(&self, events: Vec<CanonicalEvent>) {
        let mut config = SegmentConfig::new(self.root());
        config.writer_id = "w1".to_owned();
        config.allowed_lateness_seconds = 0;
        let sink = CatalogSink::new(
            self.login("catalog_writer").connect().expect("writer"),
            self.root(),
        );
        let mut writer = SegmentWriter::new(config)
            .expect("writer")
            .with_sink(Box::new(sink));
        for event in events {
            writer.push(event).expect("push");
        }
        writer.finish().expect("finish");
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

/// The fixture's UDP translation (public 203.0.113.197:57144), as `tenant`'s event at `at`.
fn event(tenant: &str, position: u64, at: i64) -> CanonicalEvent {
    let text = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
    let v: Value = serde_json::from_str(text).expect("fixture");
    let mut e: CanonicalEvent = serde_json::from_value(v["events"][0].clone()).expect("event");
    e.tenant_id = tenant.to_owned();
    e.event_time_utc = Some(Timestamp {
        seconds: at,
        nanos: 0,
    });
    e.receive_time_utc = e.event_time_utc;
    e.ingest_ref = Some(IngestRef {
        stream: format!("test-{tenant}"),
        position,
    });
    e.event_id = format!("test-{tenant}@{position}");
    e.validation_flags.retain(|f| *f < 5);
    e
}

fn settings(db: &TestDb) -> SearchSettings {
    SearchSettings {
        socket_path: db.dir.join("search.sock"),
        allowed_uids: vec![fs::metadata(&db.dir).expect("dir").uid()],
        catalog: db.login("search_reader"),
        max_concurrent_searches: 2,
        queue_wait: Duration::from_secs(2),
        max_connections: 8,
        max_request_bytes: 64 * 1024,
        limits: SearchLimits::default(),
        cache: CacheLimits::default(),
        metrics_listen: free_port(),
        scrub_pause: Duration::from_secs(1),
        scrub: ScrubLimits::default(),
    }
}

/// Changes one byte halfway through the part of a segment file before its footer: the size and the footer still
/// check out, so only the whole-file SHA-256 sees it.
fn change_a_data_byte(path: &Path) {
    let contents = fs::read(path).expect("read");
    let tail = contents.len() - 8;
    let footer_len = u32::from_le_bytes(contents[tail..tail + 4].try_into().expect("four bytes"));
    let middle = (4 + u64::try_from(tail).expect("small") - u64::from(footer_len)) / 2;
    let handle = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .expect("open");
    let mut byte = [0u8; 1];
    handle.read_exact_at(&mut byte, middle).expect("read");
    handle
        .write_all_at(&[byte[0] ^ 0x5a], middle)
        .expect("write");
}

fn search(socket: &Path, id: &str, body: &Value) -> Value {
    let (status, head, text) = call(socket, &post(id, &body.to_string()));
    assert_eq!(status, 200, "{text}");
    assert!(head.contains(&format!("X-Request-Id: {id}\r\n")), "{head}");
    let answer: Value = serde_json::from_str(&text).expect("json");
    assert_eq!(answer["request_id"], id);
    answer
}

fn row_ids(answer: &Value) -> Vec<&str> {
    answer["rows"]
        .as_array()
        .expect("rows")
        .iter()
        .map(|r| r["row_id"].as_str().expect("row id"))
        .collect()
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn lookups_over_the_socket_return_the_callers_rows_with_their_ids_and_window() {
    let db = TestDb::new("lookup");
    db.tenants(&["tenant-a", "tenant-b"]);
    let mut events: Vec<_> = (0..3u64)
        .map(|p| event("tenant-a", p, T0 + i64::try_from(p).expect("small")))
        .collect();
    events.push(event("tenant-a", 3, T0 + 600));
    events.push(event("tenant-b", 0, T0 + 1));
    db.write(events);
    let settings = settings(&db);
    let metrics = settings.metrics_listen;
    let server = Running::start(settings);
    wait_ready(&server.socket);

    let lookup = |tenants: &[&str]| {
        json!({"tenants": tenants, "public_ip": "203.0.113.197", "public_port": 57144, "protocol": "udp",
               "time": "2026-11-18T19:20:01Z", "tolerance_seconds": 5})
    };
    let a = search(&server.socket, "it-a", &lookup(&["tenant-a"]));
    assert_eq!(
        row_ids(&a),
        ["test-tenant-a@0", "test-tenant-a@1", "test-tenant-a@2"]
    );
    assert_eq!(a["window"]["from"], "2026-11-18T19:19:56.000000000Z");
    assert_eq!(a["window"]["to"], "2026-11-18T19:20:06.000000000Z");
    assert_eq!(a["window"]["tolerance_seconds"], 5);
    assert_eq!(
        (a["complete"].as_bool(), a["index_fallback"].as_bool()),
        (Some(true), Some(false))
    );
    assert_eq!(a["incomplete"], json!([]));
    // No session records were written: none read, none found, and the wider window they would be read from is stated.
    assert_eq!(
        (a["session_count"].as_u64(), a["session_records"].as_u64()),
        (Some(0), Some(0))
    );
    assert_eq!(
        a["session_window"]["from"],
        "2026-11-17T19:14:56.000000000Z"
    );
    assert_eq!(a["session_window"]["to"], "2026-11-19T19:25:06.000000000Z");
    assert_eq!(
        (
            a["segments_considered"].as_u64(),
            a["segments_read"].as_u64()
        ),
        (Some(1), Some(1))
    );
    assert!(a["bytes_read"].as_u64() > Some(0) && a["row_groups_read"].as_u64() == Some(1));
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json"
    ))
    .expect("fixture");
    let want = &fixture["events"][0];
    for (row, second) in a["rows"].as_array().expect("rows").iter().zip(0..) {
        assert_eq!(
            row["time"],
            format!("2026-11-18T19:20:0{second}.000000000Z")
        );
        assert_eq!(row["tenant_id"], "tenant-a");
        assert_eq!(
            (row["protocol"].as_str(), row["event_type"].as_str()),
            (Some("udp"), Some("nat_translation"))
        );
        assert_eq!(
            (row["public_ip"].as_str(), row["public_port"].as_u64()),
            (Some("203.0.113.197"), Some(57144))
        );
        for field in [
            "device_id",
            "device_hostname",
            "subscriber_ref",
            "private_ip",
            "destination_ip",
            "raw_archive_ref",
        ] {
            assert_eq!(row[field], want[field], "{field}");
        }
    }

    // Only the tenants asked for, never another's; a tenant without data gives a complete, empty answer.
    let both = search(&server.socket, "it-ab", &lookup(&["tenant-a", "tenant-b"]));
    assert_eq!(both["row_count"], 4);
    let b = search(&server.socket, "it-b", &lookup(&["tenant-b"]));
    assert_eq!(row_ids(&b), ["test-tenant-b@0"]);
    let none = search(&server.socket, "it-c", &lookup(&["tenant-c"]));
    assert_eq!(
        (none["row_count"].as_u64(), none["complete"].as_bool()),
        (Some(0), Some(true))
    );
    let mut tcp = lookup(&["tenant-a"]);
    tcp["protocol"] = json!("tcp");
    assert_eq!(search(&server.socket, "it-tcp", &tcp)["row_count"], 0);

    // A row cap below the matches cuts the answer short and says so.
    let mut capped = lookup(&["tenant-a"]);
    capped["max_rows"] = json!(2);
    let cut = search(&server.socket, "it-cap", &capped);
    assert_eq!(
        (cut["row_count"].as_u64(), cut["complete"].as_bool()),
        (Some(2), Some(false))
    );
    assert_eq!(cut["incomplete"], json!(["row_cap"]));

    // Part 2.3b2 over the socket: a port range, filters, ICMP without a port; a TCP lookup without one is refused.
    let mut range = lookup(&["tenant-a"]);
    range.as_object_mut().expect("object").remove("public_port");
    range["public_port_range"] = json!({"from": 57_000, "to": 57_200});
    assert_eq!(
        row_ids(&search(&server.socket, "it-range", &range)),
        row_ids(&a)
    );
    for (filters, rows) in [
        (
            json!({"private_ip": "198.18.173.17", "private_port": 57144}),
            3,
        ),
        (
            json!({"destination_ip": "198.51.100.1", "destination_port": 443}),
            3,
        ),
        (json!({"device_id": "dev-bras-r6"}), 3),
        (json!({"device_id": "dev-other"}), 0),
        (json!({"destination_port": 80}), 0),
    ] {
        let mut filtered = range.clone();
        filtered["filters"] = filters;
        let answer = search(&server.socket, "it-filter", &filtered);
        assert_eq!(answer["row_count"], rows, "{filtered}");
        assert_eq!(answer["port_block_count"], 0);
    }
    let mut icmp = lookup(&["tenant-a"]);
    icmp.as_object_mut().expect("object").remove("public_port");
    icmp["protocol"] = json!("icmp");
    let answer = search(&server.socket, "it-icmp", &icmp);
    assert_eq!(
        (answer["row_count"].as_u64(), answer["complete"].as_bool()),
        (Some(0), Some(true))
    );
    icmp["protocol"] = json!("tcp");
    let (status, _, text) = call(&server.socket, &post("it-noport", &icmp.to_string()));
    assert_eq!(status, 400, "{text}");
    assert!(text.contains("TCP and UDP need a public port"), "{text}");

    // A missing segment is listed by reason, and the answer is not complete.
    let path: String = db
        .admin()
        .query_one(
            "SELECT relative_path FROM isp_catalog.segments WHERE tenant_id = 'tenant-a' AND event_time_min_ns = $1",
            &[&(T0 * 1_000_000_000)],
        )
        .expect("tenant-a's first window")
        .get(0);
    fs::remove_file(db.root().join(path)).expect("remove");
    let gone = search(&server.socket, "it-gone", &lookup(&["tenant-a"]));
    assert_eq!(
        (gone["row_count"].as_u64(), gone["complete"].as_bool()),
        (Some(0), Some(false))
    );
    assert_eq!(gone["incomplete"], json!(["segment_unavailable"]));
    assert_eq!(gone["segments_unavailable"][0]["reason"], "missing");

    // Part 2.3b3: the scrub, on its timer, finds tenant-b's segment changed (size and footer unchanged), and search
    // stops reading it at once: the answer lists it as checksum_differs and is not complete (owner decision 5).
    let b_path: String = db
        .admin()
        .query_one(
            "SELECT relative_path FROM isp_catalog.segments WHERE tenant_id = 'tenant-b'",
            &[],
        )
        .expect("tenant-b's segment")
        .get(0);
    change_a_data_byte(&db.root().join(b_path));
    // A pass marks the segment changed as soon as it finds it, and adds its counts when it ends: wait for both, or
    // a scrape in between sees the segment changed and the counts still 0 (CI run 49133799430).
    let counted = |text: &str| {
        [
            "isp_search_scrub_failures_total{reason=\"checksum_differs\"} ",
            "isp_search_scrub_failures_total{reason=\"missing\"} ",
        ]
        .iter()
        .all(|line| {
            text.lines()
                .any(|l| l.starts_with(line) && !l.ends_with(" 0"))
        })
    };
    let started = Instant::now();
    loop {
        let (status, text) = get(metrics, "GET /metrics HTTP/1.1\r\n\r\n");
        assert_eq!(status, 200);
        if text.contains("\nisp_search_segments_changed 1\n") && counted(&text) {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "the scrub never found and counted both: {text}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
    let changed = search(&server.socket, "it-changed", &lookup(&["tenant-b"]));
    assert_eq!(
        (changed["row_count"].as_u64(), changed["complete"].as_bool()),
        (Some(0), Some(false))
    );
    assert_eq!(changed["incomplete"], json!(["segment_unavailable"]));
    assert_eq!(
        changed["segments_unavailable"][0]["reason"],
        "checksum_differs"
    );
    let (_, after) = get(metrics, "GET /metrics HTTP/1.1\r\n\r\n");
    assert!(
        after.contains("isp_search_segments_unavailable_total{reason=\"checksum_differs\"} 1\n"),
        "{after}"
    );
    assert!(after.contains("isp_search_ready 1\n"), "{after}");
    assert_eq!(get(metrics, "GET /ready HTTP/1.1\r\n\r\n").0, 200);

    let (status, _, _) = call(&server.socket, "GET /ready HTTP/1.1\r\n\r\n");
    assert_eq!(status, 200);
    server.stop().expect("stopped");
}
