//! Integration tests against a real PostgreSQL. Run with `make test-integration` (ADR 0015).
//! Every test gets its own database and sandbox, and uses anonymized fixtures only.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Command;

use catalog::{
    CatalogConfig, CatalogError, CatalogSink, Published, ReconcileOptions, RegisterOutcome,
    migrate, reconcile, register_batch, sync_inventory,
};
use common::canonical::v1::{CanonicalEvent, QuarantineRecord};
use postgres::Client;
use segment_writer::manifest::{INPROGRESS_DIR, MANIFEST_SUFFIX, read_manifest};
use segment_writer::schema::to_nanos;
use segment_writer::{
    SegmentConfig, SegmentError, SegmentWriter, list_manifests, read_events, verify_segment,
};
use serde::Deserialize;

const ADMIN: &str = "isp_dev_admin";
const TENANT: &str = "tenant-example";

#[derive(Deserialize)]
struct Expected {
    events: Vec<CanonicalEvent>,
    #[allow(dead_code)]
    quarantined: Vec<QuarantineRecord>,
}

fn fixture_events() -> Vec<CanonicalEvent> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).expect("list") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else if path.to_string_lossy().ends_with(".expected.json") {
                out.push(path);
            }
        }
    }
    let mut files = Vec::new();
    walk(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures"),
        &mut files,
    );
    files.sort();
    files
        .iter()
        .flat_map(|f| {
            serde_json::from_str::<Expected>(&fs::read_to_string(f).expect("read"))
                .expect("parse")
                .events
        })
        .collect()
}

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
        let name = format!("it_{test}_{}", std::process::id());
        let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(&name);
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        fs::create_dir_all(&dir).expect("sandbox");
        let password_file = dir.join("password");
        fs::write(&password_file, format!("{}\n", pg_password())).expect("password");
        fs::set_permissions(&password_file, fs::Permissions::from_mode(0o600)).expect("chmod");
        let db = Self {
            name,
            dir,
            password_file,
        };
        let mut admin = db
            .config_for("isp_log_catalog", ADMIN)
            .connect()
            .expect("admin");
        admin
            .batch_execute(&format!("CREATE DATABASE {}", db.name))
            .expect("create database");
        let mut client = db.admin();
        migrate(&mut client).expect("migrate");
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

    /// A login that holds only the given group role.
    fn login(&self, group: &str) -> Client {
        self.login_as(&format!("it_{group}"), &[group])
    }

    /// The login `user`, a member of the given group roles, as the deploy creates each service's login.
    fn login_as(&self, user: &str, groups: &[&str]) -> Client {
        let mut admin = self.admin();
        admin
            .batch_execute(&format!(
                "DO $$ BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{user}') THEN
                        CREATE ROLE {user} LOGIN;
                    END IF;
                 END $$;
                 ALTER ROLE {user} PASSWORD '{}';
                 GRANT {} TO {user};",
                pg_password(),
                groups.join(", ")
            ))
            .expect("login role");
        self.config_for(&self.name, user).connect().expect("login")
    }

    fn add_tenant(&self) {
        self.admin()
            .execute(
                "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ($1)",
                &[&TENANT],
            )
            .expect("tenant");
    }

    fn writer_config(&self, root: PathBuf) -> SegmentConfig {
        let mut config = SegmentConfig::new(root);
        config.allowed_lateness_seconds = 86_400;
        config
    }

    fn publish(&self, root: PathBuf) {
        let mut writer = SegmentWriter::new(self.writer_config(root)).expect("writer");
        for event in fixture_events() {
            writer.push(event).expect("push");
        }
        writer.finish().expect("finish");
    }

    fn publish_registered(&self) {
        let sink = CatalogSink::new(self.login("catalog_writer"), self.root());
        let mut writer = SegmentWriter::new(self.writer_config(self.root()))
            .expect("writer")
            .with_sink(Box::new(sink));
        for event in fixture_events() {
            writer.push(event).expect("push");
        }
        writer.finish().expect("finish");
    }

    fn count(&self, sql: &str) -> i64 {
        self.admin().query_one(sql, &[]).expect("count").get(0)
    }

    fn files(&self) -> BTreeSet<PathBuf> {
        fn walk(dir: &Path, out: &mut BTreeSet<PathBuf>) {
            for entry in fs::read_dir(dir).expect("list") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    out.insert(path);
                }
            }
        }
        let mut out = BTreeSet::new();
        walk(&self.root(), &mut out);
        out
    }

    fn first_parquet(&self) -> PathBuf {
        let manifest = list_manifests(&self.root()).expect("list").remove(0);
        let name = read_manifest(&manifest).expect("manifest").file;
        manifest.with_file_name(name)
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

fn denied(client: &mut Client, sql: &str) {
    let error = client.batch_execute(sql).expect_err(sql);
    let code = error.code().expect("database error").code();
    assert_eq!(code, "42501", "{sql}: {error}");
}

fn apply() -> ReconcileOptions {
    ReconcileOptions {
        apply: true,
        ..ReconcileOptions::default()
    }
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn migrations_are_idempotent_and_detect_tampering() {
    let db = TestDb::new("migrate");
    let mut admin = db.admin();
    let again = migrate(&mut admin).expect("second run");
    assert_eq!((again.applied, again.version), (0, 20));

    admin
        .batch_execute("UPDATE isp_catalog.schema_migrations SET sha256 = repeat('0', 64)")
        .expect("tamper");
    assert!(matches!(migrate(&mut admin), Err(CatalogError::Refused(_))));
    admin
        .batch_execute(
            "DELETE FROM isp_catalog.schema_migrations;
             INSERT INTO isp_catalog.schema_migrations (version, name, sha256) VALUES (99, 'x', 'y')",
        )
        .expect("future version");
    assert!(matches!(migrate(&mut admin), Err(CatalogError::Refused(_))));
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn migrations_run_as_a_non_superuser_database_owner() {
    let db = TestDb::new("owner");
    let name = format!("{}_owned", db.name);
    let mut admin = db.admin();
    admin
        .batch_execute(&format!(
            "DO $$ BEGIN
                IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'it_migrator') THEN
                    CREATE ROLE it_migrator LOGIN NOSUPERUSER CREATEROLE;
                END IF;
             END $$;
             ALTER ROLE it_migrator PASSWORD '{}';",
            pg_password()
        ))
        .expect("owner role");
    admin
        .batch_execute(&format!("CREATE DATABASE {name} OWNER it_migrator"))
        .expect("owner database");
    let result = db
        .config_for(&name, "it_migrator")
        .connect()
        .and_then(|mut owner| migrate(&mut owner));
    // Migrations 18 and 20's functions run with their owner's rights: here a non-superuser, as the deploy's
    // migrator is. Called by a login holding api_identity, the first makes the first admin and refuses a second, and
    // the audit's appends two linked rows.
    let calls = result.as_ref().ok().map(|_| {
        admin
            .batch_execute(&format!(
                "DO $$ BEGIN
                    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'it_owned_api') THEN
                        CREATE ROLE it_owned_api LOGIN;
                    END IF;
                 END $$;
                 ALTER ROLE it_owned_api PASSWORD '{}';
                 GRANT api_identity TO it_owned_api;",
                pg_password()
            ))
            .expect("api login");
        let mut api = db
            .config_for(&name, "it_owned_api")
            .connect()
            .expect("api login");
        let first = api
            .query_one(
                "SELECT isp_auth.bootstrap_admin('fictional.admin', sha256('fictional'))::text",
                &[],
            )
            .map(|row| row.get::<_, String>(0));
        let second =
            api.batch_execute("SELECT isp_auth.bootstrap_admin('second.admin', sha256('other'))");
        let appended = api.batch_execute(
            "SELECT isp_audit.append('bootstrap', 'created', NULL, 'fictional.admin', NULL, NULL, NULL, NULL,
                 NULL, NULL, NULL, NULL);
             SELECT isp_audit.append('login', 'ok', NULL, 'fictional.admin', NULL, 'api-1', NULL, NULL, NULL,
                 NULL, NULL, '192.0.2.10');",
        );
        let mut owner = db
            .config_for(&name, "it_migrator")
            .connect()
            .expect("owner login");
        let chain = owner
            .query_one(
                "SELECT count(*), bool_and(linked AND hashed) FROM (
                     SELECT prev_hash = coalesce(lag(hash) OVER (ORDER BY seq), decode(repeat('00', 32), 'hex'))
                                AS linked,
                            hash = sha256(prev_hash || isp_audit.encode(e)) AS hashed
                     FROM isp_audit.events AS e) AS rows",
                &[],
            )
            .map(|row| (row.get::<_, i64>(0), row.get::<_, bool>(1)));
        let changed = owner.batch_execute("UPDATE isp_audit.events SET outcome = 'changed'");
        (first, second, appended, chain, changed)
    });
    admin
        .batch_execute(&format!("DROP DATABASE {name} WITH (FORCE)"))
        .expect("drop");
    let report = result.expect("migrate as owner");
    assert_eq!((report.applied, report.version), (20, 20));
    let (first, second, appended, chain, changed) = calls.expect("migrated");
    assert_eq!(first.expect("the first admin").len(), 36, "a user id");
    let error = second.expect_err("a second admin");
    assert_eq!(
        error.code().expect("database error").code(),
        "ISA01",
        "{error}"
    );
    appended.expect("the audit's appends");
    assert_eq!(
        chain.expect("the chain"),
        (2, true),
        "two rows, each linked and hashed"
    );
    let error = changed.expect_err("the owner changing a row");
    assert_eq!(
        error.code().expect("database error").code(),
        "ISA02",
        "{error}"
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn monitor_history_is_append_only_and_its_role_sees_nothing_else() {
    // Migration 4 (ADR 0022): isp-monitor's alert history.
    let db = TestDb::new("monitor");
    db.add_tenant();
    let mut monitor = db.login("monitor_writer");
    monitor
        .batch_execute(
            "INSERT INTO isp_monitor.alert_events (occurred_at, kind, announced, rule_id, alert, subject,
                 severity, summary)
             VALUES (now(), 'fired', true, 'pipeline_down', 'PipelineDown', 'isp-forward', 'critical',
                 'isp-forward is not ready: no answer');
             INSERT INTO isp_monitor.open_alerts (rule_id, subject, alert, state, severity, notify, summary,
                 since_at, announced_at)
             VALUES ('pipeline_down', 'isp-forward', 'PipelineDown', 'firing', 'critical', '{noc}', 'x', now(),
                 now());
             UPDATE isp_monitor.open_alerts SET summary = 'y';
             DELETE FROM isp_monitor.open_alerts;",
        )
        .expect("the monitor writes events and its open alerts");
    for sql in [
        "UPDATE isp_monitor.alert_events SET summary = 'changed'",
        "DELETE FROM isp_monitor.alert_events",
        "TRUNCATE isp_monitor.alert_events",
        "SELECT * FROM isp_monitor.alert_events",
        "SELECT * FROM isp_catalog.segments",
        "SELECT * FROM isp_catalog.tenants",
        "CREATE TABLE isp_monitor.x (id int)",
    ] {
        denied(&mut monitor, sql);
    }
    let bad = monitor
        .batch_execute(
            "INSERT INTO isp_monitor.alert_events (occurred_at, kind, announced, rule_id, alert, subject,
                 severity, summary) VALUES (now(), 'deleted', true, 'r1', 'Alert', 's', 'critical', '')",
        )
        .expect_err("an unknown kind");
    assert_eq!(bad.code().expect("database error").code(), "23514");
    // Even the owner cannot rewrite history.
    let mut admin = db.admin();
    for sql in [
        "UPDATE isp_monitor.alert_events SET summary = 'changed'",
        "DELETE FROM isp_monitor.alert_events",
    ] {
        assert!(admin.batch_execute(sql).is_err(), "{sql}");
    }
    let mut auditor = db.login("catalog_auditor");
    let events: i64 = auditor
        .query_one("SELECT count(*) FROM isp_monitor.alert_events", &[])
        .expect("auditor reads history")
        .get(0);
    assert_eq!(events, 1);
    denied(&mut auditor, "DELETE FROM isp_monitor.open_alerts");
    let mut writer = db.login("catalog_writer");
    denied(&mut writer, "SELECT * FROM isp_monitor.alert_events");

    // Migration 5: samples, which the monitor adds and removes in batches, and a series it can only add to.
    monitor
        .batch_execute(
            "INSERT INTO isp_monitor.series (target, name, labels)
                 VALUES ('isp-ingest-worker', 'isp_worker_records_total', '');
             INSERT INTO isp_monitor.samples (series_id, at, value)
                 SELECT series_id, now() - interval '49 hours', 1 FROM isp_monitor.series;
             INSERT INTO isp_monitor.samples (series_id, at, value)
                 SELECT series_id, now(), 2 FROM isp_monitor.series;
             DELETE FROM isp_monitor.samples WHERE ctid IN (
                 SELECT ctid FROM isp_monitor.samples WHERE at < now() - interval '48 hours' LIMIT 20000);",
        )
        .expect("the monitor adds samples and removes expired ones");
    let left: i64 = auditor
        .query_one("SELECT count(*) FROM isp_monitor.samples", &[])
        .expect("auditor reads samples")
        .get(0);
    assert_eq!(left, 1);
    for sql in [
        "UPDATE isp_monitor.samples SET value = 0",
        "UPDATE isp_monitor.series SET name = 'x'",
        "DELETE FROM isp_monitor.series",
    ] {
        denied(&mut monitor, sql);
    }
    denied(&mut writer, "SELECT * FROM isp_monitor.samples");

    // Migration 6: one-minute summaries, which the monitor merges after a restart and removes in batches.
    monitor
        .batch_execute(
            "INSERT INTO isp_monitor.minute_summaries AS m
                 (series_id, minute, min_value, max_value, last_value, samples)
                 SELECT series_id, date_trunc('minute', now()), 1, 5, 3, 2 FROM isp_monitor.series
             ON CONFLICT (series_id, minute) DO UPDATE SET samples = m.samples + EXCLUDED.samples;
             INSERT INTO isp_monitor.minute_summaries AS m
                 (series_id, minute, min_value, max_value, last_value, samples)
                 SELECT series_id, date_trunc('minute', now()), 0, 9, 4, 2 FROM isp_monitor.series
             ON CONFLICT (series_id, minute) DO UPDATE SET
                 min_value = least(m.min_value, EXCLUDED.min_value),
                 max_value = greatest(m.max_value, EXCLUDED.max_value),
                 last_value = EXCLUDED.last_value, samples = m.samples + EXCLUDED.samples;
             INSERT INTO isp_monitor.minute_summaries (series_id, minute, min_value, max_value, last_value, samples)
                 SELECT series_id, date_trunc('minute', now()) - interval '31 days', 1, 1, 1, 1
                 FROM isp_monitor.series;
             DELETE FROM isp_monitor.minute_summaries WHERE ctid IN (
                 SELECT ctid FROM isp_monitor.minute_summaries
                 WHERE minute < now() - interval '30 days' LIMIT 20000);",
        )
        .expect("the monitor merges summaries and removes expired ones");
    let merged = auditor
        .query_one(
            "SELECT count(*), min(min_value), max(max_value), max(samples) FROM isp_monitor.minute_summaries",
            &[],
        )
        .expect("auditor reads summaries");
    let (rows, low, high, samples): (i64, f64, f64, i32) =
        (merged.get(0), merged.get(1), merged.get(2), merged.get(3));
    assert_eq!((rows, low, high, samples), (1, 0.0, 9.0, 4));
    denied(&mut writer, "SELECT * FROM isp_monitor.minute_summaries");
    let bad = monitor
        .batch_execute(
            "INSERT INTO isp_monitor.minute_summaries (series_id, minute, min_value, max_value, last_value, samples)
             SELECT series_id, now() + interval '1 minute', 1, 1, 1, 0 FROM isp_monitor.series",
        )
        .expect_err("a summary of no samples");
    assert_eq!(bad.code().expect("database error").code(), "23514");

    // Migration 7: the audit of rules reloads, append-only.
    monitor
        .batch_execute(
            "INSERT INTO isp_monitor.rules_reloads (occurred_at, actor, result, rules_sha256, rules,
                 alerts_kept, alerts_dropped)
             VALUES (now(), 'noc1 (uid 1001)', 'applied', repeat('a', 64), 11, 2, 0);
             INSERT INTO isp_monitor.rules_reloads (occurred_at, actor, result, error)
             VALUES (now(), 'SIGHUP', 'refused', 'alert rules: unknown check');",
        )
        .expect("the monitor records reloads");
    let reloads: i64 = auditor
        .query_one("SELECT count(*) FROM isp_monitor.rules_reloads", &[])
        .expect("auditor reads reloads")
        .get(0);
    assert_eq!(reloads, 2);
    for sql in [
        "UPDATE isp_monitor.rules_reloads SET result = 'applied'",
        "DELETE FROM isp_monitor.rules_reloads",
        "SELECT * FROM isp_monitor.rules_reloads",
    ] {
        denied(&mut monitor, sql);
    }
    assert!(
        admin
            .batch_execute("DELETE FROM isp_monitor.rules_reloads")
            .is_err()
    );
    let unexplained = monitor
        .batch_execute(
            "INSERT INTO isp_monitor.rules_reloads (occurred_at, actor, result) VALUES (now(), 'x', 'refused')",
        )
        .expect_err("a refusal without its reason");
    assert_eq!(unexplained.code().expect("database error").code(), "23514");
}

fn quarantined(
    n: u64,
    reason: common::canonical::v1::QuarantineReason,
) -> segment_writer::quarantine::StoredRecord {
    use common::canonical::v1::{IngestRef, QuarantineRecord};
    segment_writer::quarantine::StoredRecord {
        record: QuarantineRecord {
            quarantine_id: format!("kafka:raw.syslog:topic-id/0@{n}"),
            tenant_id: TENANT.to_owned(),
            schema_version: 1,
            receive_time_utc: Some(pbjson_types::Timestamp {
                seconds: 1_800_000_000 + i64::try_from(n).expect("small"),
                nanos: 0,
            }),
            device_id: "dev-e2e-r1".to_owned(),
            source_address: "192.0.2.10".to_owned(),
            reason: reason as i32,
            raw_payload: b"<134>fictional line".to_vec(),
            raw_length: 19,
            raw_archive_ref: format!("archive-ref-{n}"),
            ingest_ref: Some(IngestRef {
                stream: "kafka:raw.syslog:topic-id/0".to_owned(),
                position: n,
            }),
            ingest_id: format!("{n:032x}"),
            ..QuarantineRecord::default()
        },
        topic: "quarantine.events".to_owned(),
        partition: 0,
        offset: i64::try_from(n).expect("small"),
    }
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn every_quarantine_reason_can_be_stored() {
    // Step 1.11a1: migration 8 refused reason names with digits (INVALID_UTF8), which stopped the store.
    use common::canonical::v1::QuarantineReason;
    use segment_writer::quarantine::write_file;
    let db = TestDb::new("reasons");
    let root = db.dir.join("quarantine");
    let records: Vec<_> = (1..)
        .map_while(|v| QuarantineReason::try_from(v).ok())
        .zip(100u64..)
        .map(|(reason, n)| quarantined(n, reason))
        .collect();
    assert!(records.len() >= 21, "{}", records.len());
    let file = write_file(&root, "2027/01/16", "qs0-1-0", "qs0", &records).expect("write");
    let mut writer = db.login("catalog_writer");
    let mut tx = writer.transaction().expect("begin");
    catalog::quarantine::register(&mut tx, &file, "qs0").expect("every reason registers");
    tx.commit().expect("commit");
    assert_eq!(
        db.count("SELECT count(DISTINCT reason) FROM isp_catalog.quarantined_records"),
        records.len() as i64
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn quarantine_files_register_once_and_only_admins_read_them() {
    use common::canonical::v1::QuarantineReason;
    use segment_writer::quarantine::write_file;
    let db = TestDb::new("quarantine");
    let root = db.dir.join("quarantine");
    let first: Vec<_> = (0..3)
        .map(|n| {
            quarantined(
                n,
                if n == 2 {
                    QuarantineReason::UnknownDevice
                } else {
                    QuarantineReason::NoParser
                },
            )
        })
        .collect();
    let file = write_file(&root, "2027/01/15", "qs0-0-0", "qs0", &first).expect("write");
    let mut writer = db.login("catalog_writer");
    let mut tx = writer.transaction().expect("begin");
    catalog::quarantine::register(&mut tx, &file, "qs0").expect("register");
    tx.commit().expect("commit");
    let ids: Vec<String> = first
        .iter()
        .map(|r| r.record.quarantine_id.clone())
        .collect();
    assert_eq!(
        catalog::quarantine::known_ids(&mut writer, &ids)
            .expect("known")
            .len(),
        3
    );

    // A file that repeats one stored record is refused, and nothing of it stays.
    let second: Vec<_> = (2..5)
        .map(|n| quarantined(n, QuarantineReason::NoParser))
        .collect();
    let again = write_file(&root, "2027/01/15", "qs0-0-2", "qs0", &second).expect("write");
    let mut tx = writer.transaction().expect("begin");
    assert!(catalog::quarantine::register(&mut tx, &again, "qs0").is_err());
    drop(tx);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.quarantine_files"),
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.quarantined_records"),
        3
    );
    let mut empty = again.clone();
    empty.records.clear();
    assert!(matches!(
        catalog::quarantine::register(&mut writer, &empty, "qs0"),
        Err(CatalogError::Invalid(_))
    ));

    // Admins and auditors read counts by reason; normal users see nothing; nobody deletes.
    let mut admin = db.login("catalog_admin");
    let rows = admin
        .query(
            "SELECT reason, count(*) FROM isp_catalog.quarantined_records GROUP BY reason ORDER BY reason",
            &[],
        )
        .expect("admin reads");
    let counts: Vec<(String, i64)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        counts,
        [
            ("NO_PARSER".to_owned(), 2),
            ("UNKNOWN_DEVICE".to_owned(), 1)
        ]
    );
    let mut reader = db.login("catalog_reader");
    for sql in [
        "SELECT * FROM isp_catalog.quarantined_records",
        "SELECT * FROM isp_catalog.quarantine_files",
    ] {
        denied(&mut reader, sql);
    }
    for sql in [
        "DELETE FROM isp_catalog.quarantined_records",
        "UPDATE isp_catalog.quarantined_records SET reason = 'NO_PARSER'",
        "DELETE FROM isp_catalog.quarantine_files",
    ] {
        denied(&mut writer, sql);
    }
    denied(&mut admin, "DELETE FROM isp_catalog.quarantined_records");
    let mut auditor = db.login("catalog_auditor");
    let stored: i64 = auditor
        .query_one("SELECT count(*) FROM isp_catalog.quarantined_records", &[])
        .expect("auditor reads")
        .get(0);
    assert_eq!(stored, 3);

    // Step 1.10c3: the admin listing and the sample export; normal users get neither.
    let listing = catalog::quarantine::list(&mut admin).expect("listing");
    assert_eq!((listing.records, listing.files), (3, 1));
    assert_eq!(
        listing.by_reason,
        [
            ("NO_PARSER".to_owned(), 2),
            ("UNKNOWN_DEVICE".to_owned(), 1)
        ]
    );
    assert_eq!(listing.by_device, [("dev-e2e-r1".to_owned(), 3)]);
    assert!(listing.text().contains("reason=NO_PARSER records=2"));
    assert!(catalog::quarantine::list(&mut reader).is_err());
    let out = db.dir.join("sample.jsonl");
    let written = catalog::quarantine::export(&mut admin, &root, "NO_PARSER", None, 10, &out)
        .expect("export");
    assert_eq!(written, 2);
    let text = fs::read_to_string(&out).expect("sample");
    let first: serde_json::Value =
        serde_json::from_str(text.lines().next().expect("line")).expect("json");
    // "<134>fictional line" in base64: the exact bytes come back.
    assert_eq!(first["raw_payload_base64"], "PDEzND5maWN0aW9uYWwgbGluZQ==");
    assert_eq!(first["ingest_id"], format!("{:032x}", 0));
    assert_eq!(
        fs::metadata(&out).expect("mode").permissions().mode() & 0o777,
        0o600
    );
    assert!(
        catalog::quarantine::export(&mut admin, &root, "NO_PARSER", None, 10, &out).is_err(),
        "never overwritten"
    );
    let other = db.dir.join("other.jsonl");
    assert!(
        catalog::quarantine::export(&mut admin, &root, "NO_PARSER", None, 5000, &other).is_err()
    );
    assert!(catalog::quarantine::export(&mut reader, &root, "NO_PARSER", None, 1, &other).is_err());

    // Step 1.10c4 (migration 9): replay claims, exactly once and resumable.
    let mut first_run =
        catalog::quarantine::claim(&mut writer, "NO_PARSER", None, "run1", "e2e", 1)
            .expect("claim");
    assert_eq!(first_run.len(), 1);
    assert_eq!(first_run[0].generation, 1);
    assert_eq!(
        first_run[0].file.relative_path,
        "2027/01/15/qs0-0-0.parquet"
    );
    let more = catalog::quarantine::claim(&mut writer, "NO_PARSER", None, "run2", "e2e", 10)
        .expect("claim more");
    assert_eq!(more.len(), 1, "only the other NO_PARSER record was left");
    assert!(
        catalog::quarantine::claim(&mut writer, "NO_PARSER", None, "run3", "e2e", 10)
            .expect("none")
            .is_empty()
    );
    assert!(matches!(
        catalog::quarantine::claim(&mut writer, "INVALID_UTF8", None, "run4", "e2e", 10),
        Err(CatalogError::Usage(_))
    ));
    // Nothing is marked sent yet: both are waiting to be sent again.
    assert_eq!(
        catalog::quarantine::unsent_claims(&mut writer, 10)
            .expect("unsent")
            .len(),
        2
    );
    let sent = vec![first_run.remove(0).quarantine_id];
    assert_eq!(
        catalog::quarantine::mark_sent(&mut writer, &sent).expect("sent"),
        1
    );
    assert_eq!(
        catalog::quarantine::mark_sent(&mut writer, &sent).expect("again"),
        0
    );
    assert_eq!(
        catalog::quarantine::unsent_claims(&mut writer, 10)
            .expect("unsent")
            .len(),
        1
    );
    assert_eq!(
        catalog::quarantine::unreplayable(&mut writer, "UNKNOWN_DEVICE", None).expect("skipped"),
        (0, 0)
    );
    for sql in [
        "DELETE FROM isp_catalog.quarantine_replays",
        "UPDATE isp_catalog.quarantine_replays SET generation = 9",
    ] {
        denied(&mut writer, sql);
    }
    denied(&mut reader, "SELECT * FROM isp_catalog.quarantine_replays");
    let replays: i64 = admin
        .query_one("SELECT count(*) FROM isp_catalog.quarantine_replays", &[])
        .expect("admin reads replays")
        .get(0);
    assert_eq!(replays, 2);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_catalog_has_no_place_for_log_events() {
    let db = TestDb::new("noevents");
    let found = db.count(
        "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'isp_catalog'
         AND column_name IN ('raw_message', 'raw_payload', 'subscriber_ref', 'private_ip', 'public_ip',
                             'source_ip', 'destination_ip', 'source_mac', 'input_interface')",
    );
    assert_eq!(found, 0);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn roles_have_least_privilege() {
    let db = TestDb::new("roles");
    db.add_tenant();
    db.publish_registered();

    let mut writer = db.login("catalog_writer");
    for sql in [
        "DELETE FROM isp_catalog.segments",
        "TRUNCATE isp_catalog.segments",
        "UPDATE isp_catalog.segments SET sha256 = repeat('0', 64)",
        "UPDATE isp_catalog.segments SET relative_path = 'x.parquet'",
        "SELECT * FROM isp_catalog.search_audit",
        "SELECT * FROM isp_catalog.schema_migrations",
        "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('other')",
        "CREATE TABLE isp_catalog.x (id int)",
        "CREATE TABLE public.x (id int)",
    ] {
        denied(&mut writer, sql);
    }

    let mut reader = db.login("catalog_reader");
    for sql in [
        "SELECT * FROM isp_catalog.segments",
        "SELECT * FROM isp_catalog.segment_ip_ranges",
        "SELECT * FROM isp_catalog.search_audit",
        "SELECT * FROM isp_catalog.users",
        "DELETE FROM isp_catalog.search_audit",
        // Migration 20 took its INSERT away: the audit is isp-api's (isp_audit.events).
        "INSERT INTO isp_catalog.search_audit (actor_user_id, tenant_id, request_id, criteria, outcome)
             VALUES (gen_random_uuid(), 'other', gen_random_uuid(), '{}', 'success')",
        "SELECT * FROM isp_audit.events",
    ] {
        denied(&mut reader, sql);
    }
    let visible: i64 = reader
        .query_one("SELECT count(*) FROM isp_catalog.searchable_segments", &[])
        .expect("view")
        .get(0);
    assert!(visible > 0);

    let mut inventory = db.login("catalog_admin");
    for sql in [
        "SELECT * FROM isp_catalog.search_audit",
        "DELETE FROM isp_catalog.tenants",
        "UPDATE isp_catalog.segments SET status = 'quarantined'",
    ] {
        denied(&mut inventory, sql);
    }

    let mut auditor = db.login("catalog_auditor");
    for sql in [
        "SELECT * FROM isp_catalog.segments",
        "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('other')",
        // Migration 20: the old audit table is nobody's now, and the new one is audit_reader's.
        "SELECT * FROM isp_catalog.search_audit",
        "SELECT * FROM isp_audit.events",
    ] {
        denied(&mut auditor, sql);
    }
}

/// Every privilege `role` holds in this database: on the database, the five schemas, each table, view and
/// sequence in them (whole-table, then any column privilege beyond it), and each function, plus its role
/// attributes and the groups it is a member of. Through PUBLIC and membership too, as PostgreSQL checks them.
fn privileges(db: &TestDb, role: &str) -> BTreeSet<String> {
    let sql = "
        SELECT 'database:' || p FROM unnest(ARRAY['CONNECT', 'CREATE', 'TEMPORARY']) AS p
            WHERE has_database_privilege($1, current_database(), p)
        UNION ALL
        SELECT 'schema ' || n || ':' || p
            FROM unnest(ARRAY['isp_audit', 'isp_auth', 'isp_catalog', 'isp_monitor', 'public']) AS n,
                 unnest(ARRAY['USAGE', 'CREATE']) AS p
            WHERE has_schema_privilege($1, n, p)
        UNION ALL
        SELECT ns.nspname || '.' || c.relname || ':' || p
            FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace,
                 unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE', 'TRUNCATE', 'REFERENCES', 'TRIGGER']) AS p
            WHERE ns.nspname IN ('isp_audit', 'isp_auth', 'isp_catalog', 'isp_monitor', 'public')
              AND c.relkind IN ('r', 'v', 'm', 'p', 'f')
              AND has_table_privilege($1, c.oid, p)
        UNION ALL
        SELECT ns.nspname || '.' || c.relname || '.' || a.attname || ':' || p
            FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace
                 JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped,
                 unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'REFERENCES']) AS p
            WHERE ns.nspname IN ('isp_audit', 'isp_auth', 'isp_catalog', 'isp_monitor', 'public')
              AND c.relkind IN ('r', 'v', 'm', 'p', 'f')
              AND has_column_privilege($1, c.oid, a.attnum, p) AND NOT has_table_privilege($1, c.oid, p)
        UNION ALL
        SELECT ns.nspname || '.' || c.relname || ':' || p
            FROM pg_class c JOIN pg_namespace ns ON ns.oid = c.relnamespace,
                 unnest(ARRAY['USAGE', 'SELECT', 'UPDATE']) AS p
            WHERE ns.nspname IN ('isp_audit', 'isp_auth', 'isp_catalog', 'isp_monitor', 'public')
              AND c.relkind = 'S'
              AND has_sequence_privilege($1, c.oid, p)
        UNION ALL
        SELECT ns.nspname || '.' || f.proname || '():EXECUTE'
            FROM pg_proc f JOIN pg_namespace ns ON ns.oid = f.pronamespace
            WHERE ns.nspname IN ('isp_audit', 'isp_auth', 'isp_catalog', 'isp_monitor', 'public')
              AND has_function_privilege($1, f.oid, 'EXECUTE')
        UNION ALL
        SELECT 'attribute:' || a FROM pg_roles r,
            LATERAL (VALUES ('login', r.rolcanlogin), ('superuser', r.rolsuper), ('createdb', r.rolcreatedb),
                            ('createrole', r.rolcreaterole), ('replication', r.rolreplication),
                            ('bypassrls', r.rolbypassrls)) AS v(a, held)
            WHERE r.rolname = $1 AND held
        UNION ALL
        SELECT 'member of:' || g.rolname FROM pg_auth_members m
            JOIN pg_roles g ON g.oid = m.roleid JOIN pg_roles r ON r.oid = m.member
            WHERE r.rolname = $1";
    db.admin()
        .query(sql, &[&role])
        .expect("privileges")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|&s| s.to_owned()).collect()
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_api_roles_hold_exactly_their_privileges() {
    // Parts 2.4a2a, 2.4b2, 2.4b3a and 2.5a (ADR 0031, decisions 11 and 12): migrations 17 to 20. Any later grant to
    // these roles must change this test.
    let db = TestDb::new("apigrants");
    assert_eq!(
        privileges(&db, "api_reader"),
        set(&[
            "database:CONNECT",
            "schema isp_catalog:USAGE",
            "schema isp_monitor:USAGE",
            "isp_catalog.device_audit:SELECT",
            "isp_catalog.devices:SELECT",
            "isp_catalog.inventory_versions:SELECT",
            "isp_catalog.searchable_segment_ip_ranges:SELECT",
            "isp_catalog.searchable_segments:SELECT",
            "isp_catalog.tenants:SELECT",
            "isp_monitor.alert_events:SELECT",
            "isp_monitor.minute_summaries:SELECT",
            "isp_monitor.open_alerts:SELECT",
            "isp_monitor.rules_reloads:SELECT",
            "isp_monitor.samples:SELECT",
            "isp_monitor.series:SELECT",
        ])
    );
    assert_eq!(
        privileges(&db, "api_identity"),
        set(&[
            "database:CONNECT",
            "schema isp_catalog:USAGE",
            "isp_catalog.roles:SELECT",
            "isp_catalog.user_roles:SELECT",
            "isp_catalog.users:INSERT",
            "isp_catalog.users:SELECT",
            "isp_catalog.users.status:UPDATE",
            // Migration 18: credentials and one-time tokens, never deleted, and the first admin's function.
            "schema isp_auth:USAGE",
            "isp_auth.credentials:INSERT",
            "isp_auth.credentials:SELECT",
            "isp_auth.credentials.must_change_password:UPDATE",
            "isp_auth.credentials.password_changed_at:UPDATE",
            "isp_auth.credentials.password_hash:UPDATE",
            "isp_auth.credentials.updated_at:UPDATE",
            "isp_auth.one_time_tokens:INSERT",
            "isp_auth.one_time_tokens:SELECT",
            "isp_auth.one_time_tokens.ended_at:UPDATE",
            "isp_auth.bootstrap_admin():EXECUTE",
            // Migration 19: sessions, deleted when old; only their use, idle expiry and end change.
            "isp_auth.sessions:DELETE",
            "isp_auth.sessions:INSERT",
            "isp_auth.sessions:SELECT",
            "isp_auth.sessions.end_reason:UPDATE",
            "isp_auth.sessions.ended_at:UPDATE",
            "isp_auth.sessions.idle_expires_at:UPDATE",
            "isp_auth.sessions.last_seen_at:UPDATE",
            // Migration 20: the audit's one way in, and nothing else of it.
            "schema isp_audit:USAGE",
            "isp_audit.append():EXECUTE",
        ])
    );
    // Migration 20: the audit, read and nothing more.
    assert_eq!(
        privileges(&db, "audit_reader"),
        set(&[
            "database:CONNECT",
            "schema isp_audit:USAGE",
            "isp_audit.events:SELECT",
        ])
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_api_login_reads_the_pages_data_and_changes_only_accounts() {
    // Part 2.4a2a (ADR 0031, decision 11), on a catalog with Phase 1 data: a registered segment, a loaded
    // inventory and alert history. isp-api's login is a member of both roles, as the deploy creates it (2.10).
    let db = TestDb::new("apiroles");
    db.add_tenant();
    db.publish_registered();
    let file = InventoryFile::new(&db);
    sync_inventory(&mut db.login("catalog_admin"), &file.load(), "alice", false)
        .expect("inventory");
    db.login("monitor_writer")
        .batch_execute(
            "INSERT INTO isp_monitor.alert_events (occurred_at, kind, announced, rule_id, alert, subject,
                 severity, summary)
             VALUES (now(), 'fired', true, 'pipeline_down', 'PipelineDown', 'isp-forward', 'critical',
                 'isp-forward is not ready: no answer');
             INSERT INTO isp_monitor.open_alerts (rule_id, subject, alert, state, severity, notify, summary,
                 since_at, announced_at)
             VALUES ('pipeline_down', 'isp-forward', 'PipelineDown', 'firing', 'critical', '{noc}', 'x', now(),
                 now());",
        )
        .expect("alert history");

    let mut api = db.login_as("it_isp_api", &["api_reader", "api_identity"]);
    let mut both = set(&[
        "attribute:login",
        "member of:api_identity",
        "member of:api_reader",
    ]);
    both.extend(privileges(&db, "api_reader"));
    both.extend(privileges(&db, "api_identity"));
    assert_eq!(
        privileges(&db, "it_isp_api"),
        both,
        "the login holds what its two groups hold, and nothing of its own"
    );
    // It reads what the owner reads, and there is something to read.
    for (relation, has_rows) in [
        ("isp_catalog.searchable_segments", true),
        ("isp_catalog.searchable_segment_ip_ranges", true),
        ("isp_catalog.tenants", true),
        ("isp_catalog.devices", true),
        ("isp_catalog.inventory_versions", true),
        ("isp_catalog.device_audit", true),
        ("isp_catalog.roles", true),
        ("isp_catalog.users", false),
        ("isp_catalog.user_roles", false),
        ("isp_auth.credentials", false),
        ("isp_auth.one_time_tokens", false),
        ("isp_auth.sessions", false),
        ("isp_monitor.alert_events", true),
        ("isp_monitor.open_alerts", true),
        ("isp_monitor.series", false),
        ("isp_monitor.samples", false),
        ("isp_monitor.minute_summaries", false),
        ("isp_monitor.rules_reloads", false),
    ] {
        let sql = format!("SELECT count(*) FROM {relation}");
        let seen: i64 = api.query_one(&sql, &[]).expect(relation).get(0);
        assert_eq!(seen, db.count(&sql), "{relation}");
        assert_eq!(seen > 0, has_rows, "{relation}");
    }
    // Accounts: it creates a user and disables and enables it.
    api.batch_execute(
        "INSERT INTO isp_catalog.users (username) VALUES ('ex-operator');
         UPDATE isp_catalog.users SET status = 'disabled' WHERE username = 'ex-operator';
         UPDATE isp_catalog.users SET status = 'active' WHERE username = 'ex-operator';",
    )
    .expect("accounts");
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.users WHERE username = 'ex-operator' AND status = 'active'"),
        1
    );
    for sql in [
        // Accounts beyond status, role assignments and the role list.
        "UPDATE isp_catalog.users SET username = 'renamed'",
        "UPDATE isp_catalog.users SET user_id = gen_random_uuid()",
        "DELETE FROM isp_catalog.users",
        "TRUNCATE isp_catalog.users CASCADE",
        "INSERT INTO isp_catalog.user_roles (user_id, role_name)
             SELECT user_id, 'platform_admin' FROM isp_catalog.users",
        "DELETE FROM isp_catalog.user_roles",
        "INSERT INTO isp_catalog.roles (role_name, description) VALUES ('owner', 'x')",
        // Credentials, tokens and sessions beyond the columns the accounts change; no credential or token is
        // deleted, and the function is only called.
        "UPDATE isp_auth.credentials SET totp_secret = NULL",
        "UPDATE isp_auth.credentials SET user_id = gen_random_uuid()",
        "DELETE FROM isp_auth.credentials",
        "TRUNCATE isp_auth.credentials",
        "UPDATE isp_auth.one_time_tokens SET expires_at = now()",
        "UPDATE isp_auth.one_time_tokens SET token_sha256 = sha256('x')",
        "DELETE FROM isp_auth.one_time_tokens",
        "ALTER FUNCTION isp_auth.bootstrap_admin(text, bytea) SECURITY INVOKER",
        "UPDATE isp_auth.sessions SET state = 'active'",
        "UPDATE isp_auth.sessions SET absolute_expires_at = now()",
        "UPDATE isp_auth.sessions SET user_id = gen_random_uuid()",
        "TRUNCATE isp_auth.sessions",
        // Segment rows, quarantine contents, checkpoints, the old audit table and the migrations.
        "SELECT * FROM isp_catalog.segments",
        "SELECT * FROM isp_catalog.segment_ip_ranges",
        "SELECT * FROM isp_catalog.segment_input_ranges",
        "SELECT * FROM isp_catalog.quarantine_files",
        "SELECT * FROM isp_catalog.quarantined_records",
        "SELECT * FROM isp_catalog.quarantine_replays",
        "SELECT * FROM isp_catalog.writer_checkpoints",
        "SELECT * FROM isp_catalog.writer_stream_positions",
        "SELECT * FROM isp_catalog.parser_versions",
        "SELECT * FROM isp_catalog.search_audit",
        "INSERT INTO isp_catalog.search_audit (actor_user_id, tenant_id, request_id, criteria, outcome)
             SELECT user_id, 'tenant-example', gen_random_uuid(), '{}', 'success' FROM isp_catalog.users",
        "SELECT * FROM isp_catalog.schema_migrations",
        // The audit (migration 20): only isp_audit.append, which neither reads nor changes a row.
        "SELECT * FROM isp_audit.events",
        "INSERT INTO isp_audit.events (occurred_at, action, outcome, prev_hash, hash)
             VALUES (now(), 'login', 'ok', sha256('a'), sha256('b'))",
        "UPDATE isp_audit.events SET outcome = 'changed'",
        "DELETE FROM isp_audit.events",
        "TRUNCATE isp_audit.events",
        "ALTER FUNCTION isp_audit.append(text, text, uuid, text, text, text, text, text, text, jsonb, bigint, inet)
             SECURITY INVOKER",
        // The inventory and the monitor's history, which it only reads.
        "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('other')",
        "UPDATE isp_catalog.tenants SET status = 'disabled'",
        "UPDATE isp_catalog.devices SET enabled = false",
        "DELETE FROM isp_catalog.devices",
        "INSERT INTO isp_monitor.alert_events (occurred_at, kind, announced, rule_id, alert, subject, severity,
             summary) VALUES (now(), 'fired', true, 'r1', 'Alert', 's', 'critical', '')",
        "UPDATE isp_monitor.open_alerts SET ack_by = 'ex-operator', ack_at = now()",
        "DELETE FROM isp_monitor.open_alerts",
        "DELETE FROM isp_monitor.samples",
        // No new objects anywhere.
        "CREATE TABLE isp_audit.x (id int)",
        "CREATE TABLE isp_auth.x (id int)",
        "CREATE TABLE isp_catalog.x (id int)",
        "CREATE TABLE isp_monitor.x (id int)",
        "CREATE TABLE public.x (id int)",
        "CREATE TEMP TABLE x (id int)",
    ] {
        denied(&mut api, sql);
    }

    // Each role alone has only its half.
    let mut reader = db.login("api_reader");
    for sql in [
        "SELECT * FROM isp_catalog.users",
        "SELECT * FROM isp_catalog.user_roles",
        "INSERT INTO isp_catalog.users (username) VALUES ('ex-reader')",
        "SELECT * FROM isp_auth.credentials",
        "SELECT * FROM isp_auth.one_time_tokens",
        "SELECT * FROM isp_auth.sessions",
        "SELECT isp_auth.bootstrap_admin('ex-reader', sha256('x'))",
        "SELECT isp_audit.append('login', 'ok', NULL, 'ex-reader', NULL, NULL, NULL, NULL, NULL, NULL, NULL,
             NULL)",
    ] {
        denied(&mut reader, sql);
    }
    let mut identity = db.login("api_identity");
    for sql in [
        "SELECT * FROM isp_catalog.searchable_segments",
        "SELECT * FROM isp_catalog.devices",
        "SELECT * FROM isp_monitor.alert_events",
    ] {
        denied(&mut identity, sql);
    }
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn audit_records_cannot_be_changed_even_by_the_owner() {
    let db = TestDb::new("audit");
    db.add_tenant();
    let mut admin = db.admin();
    admin
        .batch_execute(&format!(
            "INSERT INTO isp_catalog.users (username) VALUES ('investigator1');
             INSERT INTO isp_catalog.search_audit (actor_user_id, tenant_id, request_id, criteria, outcome)
             SELECT user_id, '{TENANT}', gen_random_uuid(), '{{}}', 'success' FROM isp_catalog.users"
        ))
        .expect("audit row");
    for sql in [
        "UPDATE isp_catalog.search_audit SET outcome = 'failed'",
        "DELETE FROM isp_catalog.search_audit",
        "TRUNCATE isp_catalog.search_audit",
    ] {
        let error = admin.batch_execute(sql).expect_err(sql);
        assert!(error.to_string().contains("db error"), "{sql}");
    }
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.search_audit"), 1);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn writer_registers_every_segment_after_publication() {
    let db = TestDb::new("register");
    db.add_tenant();
    db.publish_registered();

    let manifests = list_manifests(&db.root()).expect("list");
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.segments"),
        manifests.len() as i64
    );
    assert_eq!(
        db.count("SELECT sum(row_count)::bigint FROM isp_catalog.segments"),
        51 // 41 MikroTik and malformed events, 10 BNG session events (ADR 0033)
    );
    assert_eq!(
        db.count("SELECT sum(row_count)::bigint FROM isp_catalog.segment_input_ranges"),
        51
    );
    let mut admin = db.admin();
    for path in manifests {
        let manifest = verify_segment(&path).expect("verify");
        let parquet = path.with_file_name(&manifest.file);
        let relative = parquet
            .strip_prefix(db.root())
            .expect("relative")
            .to_str()
            .expect("utf8");
        let row = admin
            .query_one(
                "SELECT sha256, row_count, size_bytes, segment_id::text FROM isp_catalog.segments
                 WHERE relative_path = $1",
                &[&relative],
            )
            .expect("row");
        assert_eq!(row.get::<_, String>(0), manifest.sha256);
        assert_eq!(row.get::<_, i64>(1), manifest.row_count as i64);
        assert_eq!(row.get::<_, i64>(2), manifest.size_bytes as i64);

        let events = read_events(&parquet).expect("events");
        let bytes = |text: &str| match text.parse::<IpAddr>().expect("ip") {
            IpAddr::V4(v4) => v4.to_ipv6_mapped().octets().to_vec(),
            IpAddr::V6(v6) => v6.octets().to_vec(),
        };
        let publics: Vec<Vec<u8>> = events.iter().map(|e| bytes(&e.public_ip)).collect();
        let id: String = row.get(3);
        let range = admin
            .query_one(
                "SELECT min_ip, max_ip FROM isp_catalog.segment_ip_ranges
                 WHERE segment_id = $1::text::uuid AND ip_column = 'public_ip'",
                &[&id],
            )
            .expect("public_ip range");
        assert_eq!(
            &range.get::<_, Vec<u8>>(0),
            publics.iter().min().expect("min")
        );
        assert_eq!(
            &range.get::<_, Vec<u8>>(1),
            publics.iter().max().expect("max")
        );

        // ADR 0024: the receive-time bounds that range reconciliation selects files by are exact.
        let receive: Vec<i64> = events
            .iter()
            .map(|e| to_nanos(e.receive_time_utc.as_ref().expect("receive time")))
            .collect();
        let bounds = admin
            .query_one(
                "SELECT receive_time_min_ns, receive_time_max_ns FROM isp_catalog.segments
                 WHERE segment_id = $1::text::uuid",
                &[&id],
            )
            .expect("bounds");
        assert_eq!(
            bounds.get::<_, Option<i64>>(0),
            receive.iter().min().copied()
        );
        assert_eq!(
            bounds.get::<_, Option<i64>>(1),
            receive.iter().max().copied()
        );

        // ADR 0012, step 5: the page-index region and its hash, exactly as in the manifest.
        let region = manifest
            .page_index
            .clone()
            .expect("the writer records a region");
        let stored = admin
            .query_one(
                "SELECT page_index_offset, page_index_length, page_index_sha256 FROM isp_catalog.segments
                 WHERE segment_id = $1::text::uuid",
                &[&id],
            )
            .expect("region");
        assert_eq!(stored.get::<_, Option<i64>>(0), Some(region.offset as i64));
        assert_eq!(stored.get::<_, Option<i64>>(1), Some(region.length as i64));
        assert_eq!(stored.get::<_, Option<String>>(2), Some(region.sha256));
    }
    // A region is all three values or none, inside the file, with a hex hash.
    for sql in [
        "UPDATE isp_catalog.segments SET page_index_sha256 = NULL",
        "UPDATE isp_catalog.segments SET page_index_offset = NULL",
        "UPDATE isp_catalog.segments SET page_index_offset = size_bytes",
        "UPDATE isp_catalog.segments SET page_index_sha256 = 'not-hex'",
    ] {
        let refused = admin.batch_execute(&format!(
            "{sql} WHERE segment_id = (SELECT segment_id FROM isp_catalog.segments LIMIT 1)"
        ));
        assert_eq!(
            refused
                .expect_err(sql)
                .code()
                .expect("database error")
                .code(),
            "23514",
            "{sql}"
        );
    }
    // The writer cannot change recorded bounds, and bounds are both set or both absent.
    let mut writer = db.login("catalog_writer");
    denied(
        &mut writer,
        "UPDATE isp_catalog.segments SET receive_time_min_ns = 0",
    );
    let half = admin.batch_execute(
        "UPDATE isp_catalog.segments SET receive_time_max_ns = NULL
         WHERE segment_id = (SELECT segment_id FROM isp_catalog.segments LIMIT 1)",
    );
    assert_eq!(
        half.expect_err("half-set bounds")
            .code()
            .expect("database error")
            .code(),
        "23514"
    );
    let clean = reconcile(&mut admin, &db.root(), &ReconcileOptions::default()).expect("reconcile");
    assert!(!clean.needs_attention(), "{}", clean.text());
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn replays_never_double_count() {
    let db = TestDb::new("replay");
    db.add_tenant();
    db.publish_registered();
    let before = db.count("SELECT count(*) FROM isp_catalog.segments");
    let load = |root: &Path| -> Vec<Published> {
        list_manifests(root)
            .expect("list")
            .iter()
            .map(|p| {
                let m = verify_segment(p).expect("verify");
                Published::load(root, p, &m).expect("load")
            })
            .collect()
    };
    let mut writer = db.login("catalog_writer");
    let same = load(&db.root());
    for outcome in register_batch(&mut writer, &same).expect("again") {
        assert_eq!(outcome, RegisterOutcome::AlreadyRegistered);
    }

    // The same input published again into other files is a replay, not new data.
    let replay_root = db.dir.join("replay");
    db.publish(replay_root.clone());
    let mut replayed = load(&replay_root);
    for item in &mut replayed {
        item.relative_path = item
            .relative_path
            .replacen(".parquet", "-replay.parquet", 1);
    }
    for outcome in register_batch(&mut writer, &replayed).expect("replay") {
        assert_eq!(outcome, RegisterOutcome::DuplicateInputRange);
    }
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.segments"),
        before
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_failed_registration_stops_the_writer_and_keeps_the_segment() {
    let db = TestDb::new("sinkfail");
    let sink = CatalogSink::new(db.login("catalog_writer"), db.root());
    let mut writer = SegmentWriter::new(db.writer_config(db.root()))
        .expect("writer")
        .with_sink(Box::new(sink));
    writer.push(fixture_events().remove(0)).expect("push");
    assert!(matches!(writer.finish(), Err(SegmentError::Catalog(_))));
    assert_eq!(list_manifests(&db.root()).expect("list").len(), 1);
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.segments"), 0);

    db.add_tenant();
    let mut client = db.login("catalog_writer");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("reconcile");
    assert_eq!(report.registered, 1);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.searchable_segments"),
        1
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_crash_before_registration_is_recovered() {
    let db = TestDb::new("crash");
    db.add_tenant();
    db.publish(db.root());
    let expected = list_manifests(&db.root()).expect("list").len() as u64;
    let mut client = db.login("catalog_writer");

    let report = reconcile(&mut client, &db.root(), &ReconcileOptions::default()).expect("report");
    assert_eq!(report.count("unregistered"), expected);
    assert!(report.needs_attention());
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.segments"),
        0,
        "report-only"
    );

    let report = reconcile(&mut client, &db.root(), &apply()).expect("apply");
    assert_eq!(report.registered, expected);
    assert!(!report.needs_attention(), "{}", report.text());
    let again = reconcile(&mut client, &db.root(), &apply()).expect("again");
    assert!(again.counts.is_empty(), "{}", again.text());
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn reconciliation_reports_temp_and_orphan_files_and_never_deletes() {
    let db = TestDb::new("orphans");
    db.add_tenant();
    db.publish_registered();
    fs::write(
        db.root()
            .join(INPROGRESS_DIR)
            .join("w1-1-000001.parquet.tmp"),
        b"partial",
    )
    .expect("temp");
    let orphan = db.first_parquet().with_file_name("part-w9-000001.parquet");
    fs::copy(db.first_parquet(), &orphan).expect("orphan");
    let lonely = db
        .first_parquet()
        .with_file_name(format!("part-w8-000001{MANIFEST_SUFFIX}"));
    fs::write(&lonely, b"{}").expect("manifest");

    let before = db.files();
    let mut client = db.login("catalog_writer");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("reconcile");
    assert_eq!(report.count("temp_file"), 1);
    assert_eq!(report.count("orphan_parquet"), 1);
    assert_eq!(report.count("manifest_without_file"), 1);
    assert_eq!(report.registered, 0);
    assert!(report.needs_attention());
    assert_eq!(db.files(), before, "evidence must never be deleted");
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_segment_from_before_2_2b_registers_without_a_page_index_region() {
    let db = TestDb::new("noregion");
    db.add_tenant();
    db.publish(db.root());
    let manifests = list_manifests(&db.root()).expect("list");
    for path in &manifests {
        let mut json: serde_json::Value =
            serde_json::from_slice(&fs::read(path).expect("read")).expect("json");
        json.as_object_mut()
            .expect("object")
            .remove("page_index")
            .expect("the writer records a region");
        fs::write(path, serde_json::to_vec_pretty(&json).expect("json")).expect("write");
    }
    let mut client = db.login("catalog_writer");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("reconcile");
    assert_eq!(report.registered, manifests.len() as u64);
    assert_eq!(
        db.count(
            "SELECT count(*) FROM isp_catalog.segments
             WHERE page_index_offset IS NULL AND page_index_length IS NULL AND page_index_sha256 IS NULL"
        ),
        manifests.len() as i64
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_missing_file_leaves_search_and_returns_when_restored() {
    let db = TestDb::new("missing");
    db.add_tenant();
    db.publish_registered();
    let total = db.count("SELECT count(*) FROM isp_catalog.segments");
    let parquet = db.first_parquet();
    let moved = db.dir.join("moved.parquet");
    fs::rename(&parquet, &moved).expect("move");
    let mut client = db.login("catalog_writer");

    let report = reconcile(&mut client, &db.root(), &ReconcileOptions::default()).expect("report");
    assert_eq!(report.count("missing_file"), 1);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.searchable_segments"),
        total
    );

    let report = reconcile(&mut client, &db.root(), &apply()).expect("apply");
    assert_eq!(report.quarantined, 1);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.searchable_segments"),
        total - 1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.segments"),
        total,
        "row is kept"
    );

    fs::rename(&moved, &parquet).expect("restore");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("restore");
    assert_eq!(report.restored, 1);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.searchable_segments"),
        total
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_corrupt_file_is_caught_by_checksum_verification() {
    let db = TestDb::new("corrupt");
    db.add_tenant();
    db.publish_registered();
    let parquet = db.first_parquet();
    let original = fs::read(&parquet).expect("read");
    let mut damaged = original.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0xff;
    fs::set_permissions(&parquet, fs::Permissions::from_mode(0o600)).expect("chmod");
    fs::write(&parquet, &damaged).expect("damage");
    let mut client = db.login("catalog_writer");

    let quick = reconcile(&mut client, &db.root(), &ReconcileOptions::default()).expect("quick");
    assert_eq!(quick.count("checksum_mismatch"), 0, "size is unchanged");
    let deep = ReconcileOptions {
        apply: true,
        verify_checksums: true,
        ..ReconcileOptions::default()
    };
    let report = reconcile(&mut client, &db.root(), &deep).expect("deep");
    assert_eq!(report.count("checksum_mismatch"), 1);
    assert_eq!(report.quarantined, 1);
    assert_eq!(
        db.count(
            "SELECT count(*) FROM isp_catalog.segments WHERE status_reason = 'checksum_mismatch'"
        ),
        1
    );

    let still = reconcile(&mut client, &db.root(), &apply()).expect("still bad");
    assert_eq!(still.count("still_quarantined"), 1);
    assert_eq!(still.restored, 0);

    fs::write(&parquet, &original).expect("repair");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("repaired");
    assert_eq!(report.restored, 1);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_corrupt_unregistered_segment_is_never_registered() {
    let db = TestDb::new("badnew");
    db.add_tenant();
    db.publish(db.root());
    let parquet = db.first_parquet();
    let mut data = fs::read(&parquet).expect("read");
    let middle = data.len() / 2;
    data[middle] ^= 0xff;
    fs::write(&parquet, &data).expect("damage");
    let expected = list_manifests(&db.root()).expect("list").len() as u64 - 1;
    let mut client = db.login("catalog_writer");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("apply");
    assert_eq!(report.count("invalid_segment"), 1);
    assert_eq!(report.registered, expected);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn an_unmounted_volume_cannot_empty_search() {
    let db = TestDb::new("unmounted");
    db.add_tenant();
    db.publish_registered();
    let total = db.count("SELECT count(*) FROM isp_catalog.searchable_segments");
    assert!(total >= 2, "the test needs at least two segments");
    let empty = db.dir.join("empty-mountpoint");
    fs::create_dir_all(&empty).expect("dir");
    let mut client = db.login("catalog_writer");

    let refused = reconcile(&mut client, &empty, &apply());
    assert!(
        matches!(refused, Err(CatalogError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.searchable_segments"),
        total
    );

    let missing_root = reconcile(&mut client, &db.dir.join("no-such-dir"), &apply());
    assert!(
        matches!(missing_root, Err(CatalogError::Io(_))),
        "{missing_root:?}"
    );

    // Partial loss above the limit also changes nothing.
    let manifests = list_manifests(&db.root()).expect("list");
    for path in manifests.iter().take(2) {
        let m = read_manifest(path).expect("manifest");
        let source = path.with_file_name(&m.file);
        fs::rename(&source, source.with_extension("hidden")).expect("hide");
    }
    let limited = ReconcileOptions {
        apply: true,
        max_quarantine: 1,
        ..ReconcileOptions::default()
    };
    let refused = reconcile(&mut client, &db.root(), &limited);
    assert!(
        matches!(refused, Err(CatalogError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.searchable_segments"),
        total
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_cli_runs_the_whole_flow() {
    let db = TestDb::new("cli");
    db.publish(db.root());
    let config = db.dir.join("platform.yaml");
    fs::write(
        &config,
        format!(
            "storage:\n  data_root: {}\ncatalog:\n  host: 127.0.0.1\n  port: {}\n  database: {}\n  user: {ADMIN}\n  password_file: {}\n  sslmode: disable\n  max_connections: 2\n",
            db.root().display(),
            pg_port(),
            db.name,
            db.password_file.display()
        ),
    )
    .expect("config");
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_isp-catalog"))
            .args(args)
            .args(["--config", config.to_str().expect("utf8")])
            .output()
            .expect("run")
    };
    let migrated = run(&["migrate"]);
    assert!(migrated.status.success(), "{migrated:?}");
    assert!(String::from_utf8_lossy(&migrated.stdout).contains("schema_version=20 applied=0"));
    assert!(run(&["add-tenant", "--tenant", TENANT]).status.success());

    let report = run(&["reconcile"]);
    assert_eq!(report.status.code(), Some(3), "findings need attention");
    let text = String::from_utf8_lossy(&report.stdout);
    assert!(text.contains("mode=report-only") && text.contains("unregistered="));
    assert!(!text.contains(&pg_password()));

    assert!(run(&["reconcile", "--apply"]).status.success());
    let clean = run(&["reconcile"]);
    assert_eq!(clean.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&clean.stdout).contains("no findings"));
}

struct InventoryFile {
    path: PathBuf,
    text: String,
    version: u32,
    settings: inventory::PlatformSettings,
}

impl InventoryFile {
    fn new(db: &TestDb) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let text = fs::read_to_string(root.join("tests/fixtures/admission/devices.yaml"))
            .expect("inventory");
        let path = db.dir.join("devices.yaml");
        fs::write(&path, &text).expect("write");
        let settings =
            inventory::PlatformSettings::load(&root.join("configs/platform.example.yaml"))
                .expect("platform");
        Self {
            path,
            text,
            version: 1,
            settings,
        }
    }

    fn change(&mut self, from: &str, to: &str) {
        assert!(self.text.contains(from), "{from}");
        self.text = self.text.replacen(from, to, 1);
        let old = format!("config_version: {}\n\ntenants", self.version);
        self.version += 1;
        self.text = self.text.replacen(
            &old,
            &format!("config_version: {}\n\ntenants", self.version),
            1,
        );
        fs::write(&self.path, &self.text).expect("write");
    }

    fn load(&self) -> inventory::Inventory {
        inventory::load_inventory(&self.path, &self.settings).expect("valid inventory")
    }
}

const ACTIVE_ENABLED: &str = "expected_subscribers: 100\n    enabled: true";
const ACTIVE_DISABLED: &str = "expected_subscribers: 100\n    enabled: false";

fn audit(db: &TestDb, device: &str) -> Vec<(i32, String, Vec<String>, String)> {
    db.admin()
        .query(
            "SELECT config_version, action, changed_fields, actor FROM isp_catalog.device_audit
             WHERE device_id = $1 ORDER BY audit_id",
            &[&device],
        )
        .expect("audit")
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
        .collect()
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn at01_inventory_changes_need_no_code_and_are_audited() {
    let db = TestDb::new("at01");
    let mut file = InventoryFile::new(&db);
    let mut client = db.login("catalog_admin");

    let first = sync_inventory(&mut client, &file.load(), "alice", false).expect("load");
    assert!(first.applied);
    assert_eq!(
        (first.devices, first.enabled, first.changes.len()),
        (5, 4, 5)
    );
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.devices"), 5);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.inventory_versions"),
        1
    );
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.device_audit"), 5);

    // The same file again changes nothing.
    let again = sync_inventory(&mut client, &file.load(), "alice", false).expect("again");
    assert!(!again.applied && again.changes.is_empty());
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.device_audit"), 5);

    // Add a device.
    let new_device = file
        .text
        .split("  - device_id: ")
        .nth(1)
        .expect("device")
        .replace("dev-adm-active", "dev-adm-added")
        .replace("EXAMPLE-ADM-R1", "EXAMPLE-ADM-ADDED")
        .replace("192.0.2.12", "192.0.2.77")
        .replace("203.0.113.192/28", "203.0.113.0/28");
    let appended = format!("{}\n  - device_id: {new_device}", file.text.trim_end());
    let tail = file.text.clone();
    file.change(&tail, &appended);
    let added = sync_inventory(&mut client, &file.load(), "alice", false).expect("add");
    assert_eq!(added.changes.len(), 1);
    assert_eq!(audit(&db, "dev-adm-added")[0].1, "added");

    // Preview writes nothing.
    file.change(ACTIVE_ENABLED, ACTIVE_DISABLED);
    let preview = sync_inventory(&mut client, &file.load(), "alice", true).expect("preview");
    assert!(preview.applied && preview.dry_run);
    assert_eq!(preview.changes[0].action.as_str(), "disabled");
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.devices WHERE device_id = 'dev-adm-active' AND enabled"),
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.inventory_versions"),
        2
    );

    // Disable it for real.
    sync_inventory(&mut client, &file.load(), "bob", false).expect("disable");
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.devices WHERE device_id = 'dev-adm-active' AND enabled"),
        0
    );
    let history = audit(&db, "dev-adm-active");
    assert_eq!(
        (history[1].1.as_str(), history[1].3.as_str()),
        ("disabled", "bob")
    );

    // Change a NAT pool and a silence threshold.
    file.change(ACTIVE_DISABLED, ACTIVE_ENABLED);
    file.change(
        "nat_pools: [203.0.113.192/28]",
        "nat_pools: [203.0.113.192/29]",
    );
    sync_inventory(&mut client, &file.load(), "carol", false).expect("pool");
    let row = client
        .query_one(
            "SELECT nat_pools::text[], enabled FROM isp_catalog.devices WHERE device_id = 'dev-adm-active'",
            &[],
        )
        .expect("row");
    assert_eq!(row.get::<_, Vec<String>>(0), ["203.0.113.192/29"]);
    assert!(row.get::<_, bool>(1));
    assert_eq!(audit(&db, "dev-adm-active")[2].1, "enabled");
    assert!(
        audit(&db, "dev-adm-active")[2]
            .2
            .contains(&"admission.nat_pools".to_owned())
    );

    file.change("silence_alert_minutes: 5", "silence_alert_minutes: 2");
    let changed = sync_inventory(&mut client, &file.load(), "carol", false).expect("threshold");
    assert_eq!(
        changed.changes[0].fields,
        ["monitoring.silence_alert_minutes"]
    );
    assert_eq!(
        db.count("SELECT silence_alert_minutes::bigint FROM isp_catalog.devices WHERE device_id = 'dev-adm-active'"),
        2
    );

    // A changed file with no new version is refused and changes nothing.
    let refused_text =
        file.text
            .replacen("silence_alert_minutes: 2", "silence_alert_minutes: 3", 1);
    fs::write(&file.path, &refused_text).expect("write");
    let refused = sync_inventory(&mut client, &file.load(), "carol", false);
    assert!(
        matches!(refused, Err(CatalogError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(
        db.count("SELECT silence_alert_minutes::bigint FROM isp_catalog.devices WHERE device_id = 'dev-adm-active'"),
        2
    );
    fs::write(&file.path, &file.text).expect("restore");

    // A removed device is retired and keeps its history.
    let start = file
        .text
        .find("  - device_id: dev-adm-off")
        .expect("device");
    let end = file
        .text
        .find("  - device_id: dev-adm-noparser")
        .expect("device");
    let block = file.text[start..end].to_owned();
    file.change(&block, "");
    let removed = sync_inventory(&mut client, &file.load(), "dave", false).expect("remove");
    assert_eq!(removed.changes[0].action.as_str(), "removed");
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.devices WHERE device_id = 'dev-adm-off' AND retired_at IS NOT NULL AND NOT enabled"),
        1
    );

    assert!(matches!(
        sync_inventory(&mut client, &file.load(), "not a valid actor!", false),
        Err(CatalogError::Usage(_))
    ));
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn inventory_history_is_append_only_and_least_privilege() {
    let db = TestDb::new("invroles");
    let file = InventoryFile::new(&db);
    let mut admin_login = db.login("catalog_admin");
    sync_inventory(&mut admin_login, &file.load(), "alice", false).expect("load");

    let mut owner = db.admin();
    for sql in [
        "UPDATE isp_catalog.inventory_versions SET loaded_by = 'mallory'",
        "DELETE FROM isp_catalog.inventory_versions",
        "TRUNCATE isp_catalog.inventory_versions CASCADE",
        "UPDATE isp_catalog.device_audit SET actor = 'mallory'",
        "DELETE FROM isp_catalog.device_audit",
        "TRUNCATE isp_catalog.device_audit",
    ] {
        assert!(owner.batch_execute(sql).is_err(), "{sql}");
    }
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.device_audit"), 5);

    denied(&mut admin_login, "DELETE FROM isp_catalog.devices");
    denied(&mut admin_login, "DELETE FROM isp_catalog.device_audit");
    let mut writer = db.login("catalog_writer");
    for sql in [
        "SELECT * FROM isp_catalog.devices",
        "UPDATE isp_catalog.devices SET enabled = false",
        "SELECT * FROM isp_catalog.device_audit",
    ] {
        denied(&mut writer, sql);
    }
    let mut reader = db.login("catalog_reader");
    denied(&mut reader, "SELECT * FROM isp_catalog.devices");
    denied(&mut reader, "SELECT * FROM isp_catalog.inventory_versions");
    let mut auditor = db.login("catalog_auditor");
    auditor
        .batch_execute("SELECT * FROM isp_catalog.device_audit; SELECT * FROM isp_catalog.devices")
        .expect("auditor reads history");
    denied(
        &mut auditor,
        "UPDATE isp_catalog.devices SET enabled = false",
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_cli_loads_an_inventory_and_refuses_a_bad_one() {
    let db = TestDb::new("invcli");
    let file = InventoryFile::new(&db);
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example = fs::read_to_string(root.join("configs/platform.example.yaml")).expect("platform");
    let platform = example
        .replacen("  port: 5432\n", &format!("  port: {}\n", pg_port()), 1)
        .replacen(
            "database: isp_log_catalog",
            &format!("database: {}", db.name),
            1,
        )
        .replacen("user: isp_log_writer", &format!("user: {ADMIN}"), 1)
        .replacen(
            "/etc/isp-log-platform/secrets/catalog-password",
            db.password_file.to_str().expect("utf8"),
            1,
        );
    let config = db.dir.join("platform.yaml");
    fs::write(&config, platform).expect("config");
    let run = |inventory: &Path, extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_isp-catalog"))
            .args(["load-inventory", "--actor", "alice", "--config"])
            .arg(&config)
            .arg("--inventory")
            .arg(inventory)
            .args(extra)
            .output()
            .expect("run")
    };
    let preview = run(&file.path, &["--dry-run"]);
    assert!(preview.status.success(), "{preview:?}");
    assert!(String::from_utf8_lossy(&preview.stdout).contains("status=dry-run"));
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.devices"), 0);

    let applied = run(&file.path, &[]);
    assert!(applied.status.success(), "{applied:?}");
    assert!(String::from_utf8_lossy(&applied.stdout).contains("status=applied devices=5"));
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.devices"), 5);

    let bad = db.dir.join("bad.yaml");
    fs::write(
        &bad,
        file.text
            .replacen("203.0.113.192/28", "203.0.113.193/28", 1),
    )
    .expect("bad");
    let refused = run(&bad, &[]);
    assert_eq!(refused.status.code(), Some(2), "{refused:?}");
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.inventory_versions"),
        1
    );
}

/// Publishes fixture events as a checkpointed writer, without registering them.
fn checkpointed_items(db: &TestDb) -> Vec<catalog::Published> {
    let mut config = db.writer_config(db.root());
    config.checkpointed = true;
    let mut writer = SegmentWriter::new(config).expect("writer");
    for event in fixture_events() {
        writer.push(event).expect("push");
    }
    writer.finish().expect("finish");
    list_manifests(&db.root())
        .expect("list")
        .iter()
        .map(|path| {
            let manifest = read_manifest(path).expect("manifest");
            catalog::Published::load(&db.root(), path, &manifest).expect("load")
        })
        .collect()
}

fn progress(next_offset: i64, position: u64) -> BTreeMap<i32, catalog::PartitionProgress> {
    BTreeMap::from([(
        3,
        catalog::PartitionProgress {
            next_offset,
            streams: BTreeMap::from([("kafka:raw.syslog:id/3".to_owned(), position)]),
        },
    )])
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_checkpoint_commits_segments_and_offsets_together() {
    let db = TestDb::new("checkpoint_commit");
    db.add_tenant();
    let items = checkpointed_items(&db);
    let mut client = db.login("catalog_writer");
    let outcome = catalog::commit_checkpoint(
        &mut client,
        "group",
        "topic:id",
        &items,
        &BTreeMap::new(),
        &progress(100, 99),
    )
    .expect("commit");
    assert_eq!(outcome, catalog::CommitOutcome::Committed);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.segments"),
        items.len() as i64
    );
    let loaded = catalog::load_progress(&mut client, "group", "topic:id", &[3, 4]).expect("load");
    assert_eq!(loaded[&3].next_offset, 100);
    assert_eq!(loaded[&3].streams["kafka:raw.syslog:id/3"], 99);
    assert_eq!(loaded[&4], catalog::PartitionProgress::default());

    // The answer to the first attempt was lost, so the writer sends the same commit again.
    let retry = catalog::commit_checkpoint(
        &mut client,
        "group",
        "topic:id",
        &items,
        &BTreeMap::new(),
        &progress(100, 99),
    )
    .expect("retry");
    assert_eq!(retry, catalog::CommitOutcome::AlreadyCommitted);
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.segments"),
        items.len() as i64
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_refused_checkpoint_changes_nothing() {
    let db = TestDb::new("checkpoint_refused");
    db.add_tenant();
    let items = checkpointed_items(&db);
    let mut client = db.login("catalog_writer");
    catalog::commit_checkpoint(
        &mut client,
        "group",
        "topic:id",
        &[],
        &BTreeMap::new(),
        &progress(50, 49),
    )
    .expect("first");
    // This writer believes the partition is still at 0, so another writer must have moved it.
    let refused = catalog::commit_checkpoint(
        &mut client,
        "group",
        "topic:id",
        &items,
        &BTreeMap::from([(3, 0)]),
        &progress(100, 99),
    );
    assert!(
        matches!(refused, Err(CatalogError::Refused(_))),
        "{refused:?}"
    );
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.segments"), 0);
    let loaded = catalog::load_progress(&mut client, "group", "topic:id", &[3]).expect("load");
    assert_eq!(loaded[&3].next_offset, 50);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn reconciliation_never_registers_an_uncommitted_checkpoint() {
    let db = TestDb::new("checkpoint_reconcile");
    db.add_tenant();
    let items = checkpointed_items(&db);
    let mut client = db.login("catalog_writer");
    let report = reconcile(&mut client, &db.root(), &apply()).expect("reconcile");
    assert_eq!(report.count("uncommitted_checkpoint"), items.len() as u64);
    assert_eq!(report.registered, 0);
    assert_eq!(db.count("SELECT count(*) FROM isp_catalog.segments"), 0);
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn each_shard_can_be_locked_by_only_one_writer() {
    let db = TestDb::new("checkpoint_lock");
    let mut first = db.login("catalog_writer");
    let mut second = db.login("catalog_writer");
    assert!(catalog::checkpoint::try_lock_shard(&mut first, "g", "t", 0).expect("lock"));
    assert!(!catalog::checkpoint::try_lock_shard(&mut second, "g", "t", 0).expect("lock"));
    assert!(catalog::checkpoint::try_lock_shard(&mut second, "g", "t", 1).expect("lock"));
    drop(first);
    // PostgreSQL releases the lock when the session ends, as it does after a crash.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !catalog::checkpoint::try_lock_shard(&mut second, "g", "t", 0).expect("lock") {
        assert!(
            std::time::Instant::now() < deadline,
            "lock was not released"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

// Step 1.12c3b (owner, 3 Dec 2026): the deployment self-test.
const SELFTEST_INVENTORY: &str =
    include_str!("../../../deploy/ansible/roles/configure_host/files/selftest.yaml");

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn the_selftest_reaches_the_catalog_without_an_operator_version_and_stays_out_of_counts() {
    let db = TestDb::new("selftest_sync");
    let file = InventoryFile::new(&db);
    let mut client = db.login("catalog_admin");
    let first = sync_inventory(&mut client, &file.load(), "alice", false).expect("load");
    assert!(first.applied);
    // The deployment adds selftest.yaml; the operator's file and its version stay as they are.
    fs::write(db.dir.join(inventory::SELFTEST_FILE), SELFTEST_INVENTORY).expect("write");
    let again = sync_inventory(&mut client, &file.load(), "alice", false).expect("again");
    assert!(!again.applied, "the operator's file is unchanged");
    assert_eq!(
        again.devices, first.devices,
        "the self-test is not one of the operator's devices"
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.tenants WHERE tenant_id = '_selftest'"),
        1
    );
    assert_eq!(
        db.count(
            "SELECT count(*) FROM isp_catalog.devices WHERE device_id = '_selftest' AND enabled"
        ),
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.inventory_versions"),
        1
    );
    assert_eq!(
        db.count("SELECT count(*) FROM isp_catalog.device_audit WHERE device_id = '_selftest'"),
        0
    );
    // The catalog's own checks admit exactly _selftest, no other id starting with "_".
    let mut admin = db.admin();
    assert!(
        admin
            .execute(
                "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('_other')",
                &[]
            )
            .is_err()
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn search_never_returns_selftest_segments() {
    let db = TestDb::new("selftest_search");
    db.add_tenant();
    db.publish_registered();
    let total = db.count("SELECT count(*) FROM isp_catalog.segments WHERE status = 'published'");
    assert!(total > 1);
    let mut admin = db.admin();
    admin
        .execute(
            "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ('_selftest')",
            &[],
        )
        .expect("tenant");
    admin
        .execute(
            "UPDATE isp_catalog.segments SET tenant_id = '_selftest'
             WHERE segment_id = (SELECT segment_id FROM isp_catalog.segments ORDER BY relative_path LIMIT 1)",
            &[],
        )
        .expect("one segment becomes the self-test's");
    let mut reader = db.login("catalog_reader");
    let count = |reader: &mut Client, sql: &str| -> i64 {
        reader.query_one(sql, &[]).expect("count").get(0)
    };
    assert_eq!(
        count(
            &mut reader,
            "SELECT count(*) FROM isp_catalog.searchable_segments"
        ),
        total - 1
    );
    assert_eq!(
        count(
            &mut reader,
            "SELECT count(*) FROM isp_catalog.searchable_segments WHERE tenant_id = '_selftest'"
        ),
        0
    );
    assert_eq!(
        count(
            &mut reader,
            "SELECT count(*) FROM isp_catalog.searchable_segment_ip_ranges WHERE tenant_id = '_selftest'"
        ),
        0
    );
}

#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn quarantine_listing_export_and_replay_leave_out_the_selftest() {
    use common::canonical::v1::QuarantineReason;
    use segment_writer::quarantine::write_file;
    let db = TestDb::new("selftest_quarantine");
    let root = db.dir.join("quarantine");
    let records: Vec<_> = (0..3)
        .map(|n| quarantined(n, QuarantineReason::NoParser))
        .collect();
    let file = write_file(&root, "2027/01/15", "qs0-0-0", "qs0", &records).expect("write");
    let mut writer = db.login("catalog_writer");
    let mut tx = writer.transaction().expect("begin");
    catalog::quarantine::register(&mut tx, &file, "qs0").expect("register");
    tx.commit().expect("commit");
    db.admin()
        .execute(
            "UPDATE isp_catalog.quarantined_records SET tenant_id = '_selftest' WHERE quarantine_id = $1",
            &[&records[0].record.quarantine_id],
        )
        .expect("one record becomes the self-test's");

    let mut admin = db.login("catalog_admin");
    let listing = catalog::quarantine::list(&mut admin).expect("listing");
    assert_eq!(listing.records, 2);
    let out = db.dir.join("export.jsonl");
    let written = catalog::quarantine::export(&mut admin, &root, "NO_PARSER", None, 10, &out)
        .expect("export");
    assert_eq!(written, 2);
    assert!(
        !fs::read_to_string(&out)
            .expect("read")
            .contains(&records[0].record.quarantine_id)
    );
    let claimed = catalog::quarantine::claim(&mut writer, "NO_PARSER", None, "run1", "e2e", 10)
        .expect("claim");
    assert_eq!(claimed.len(), 2);
}

/// Migration 13 (part 2.1a): search bounds its index scan by the longest window, so a segment whose events span
/// its window or more must never be in the catalog.
#[test]
#[ignore = "needs PostgreSQL: make test-integration"]
fn a_segment_whose_events_outlast_its_window_is_refused() {
    const MIGRATION: &str = include_str!("../../../migrations/0013_segment_event_span.sql");
    let db = TestDb::new("span");
    db.add_tenant();
    db.publish_registered();
    let segments = db.count("SELECT count(*) FROM isp_catalog.segments");
    assert!(segments > 0);

    // Applied to a catalog that already holds segments from the writer (as on the pilot): it passes.
    let mut admin = db.admin();
    admin
        .batch_execute("ALTER TABLE isp_catalog.segments DROP CONSTRAINT segments_event_span_check")
        .expect("drop to replay");
    admin
        .batch_execute(MIGRATION)
        .expect("existing segments hold");

    // A row that breaks it, added while the constraint is absent: the migration fails and changes nothing.
    admin
        .batch_execute(
            "ALTER TABLE isp_catalog.segments DROP CONSTRAINT segments_event_span_check;
             UPDATE isp_catalog.segments SET event_time_max_ns = event_time_min_ns + 300000000000
             WHERE segment_id = (SELECT min(segment_id::text)::uuid FROM isp_catalog.segments)",
        )
        .expect("break one row");
    let mut tx = admin.transaction().expect("tx");
    let error = tx.batch_execute(MIGRATION).expect_err("must refuse");
    assert_eq!(error.code().map(|c| c.code()), Some("23514"), "{error}");
    drop(tx);
    let constraints: i64 = admin
        .query_one(
            "SELECT count(*) FROM pg_constraint WHERE conname = 'segments_event_span_check'",
            &[],
        )
        .expect("constraints")
        .get(0);
    assert_eq!(constraints, 0, "the failed migration left nothing behind");
    admin
        .batch_execute(
            "UPDATE isp_catalog.segments SET event_time_max_ns = event_time_min_ns WHERE event_time_max_ns - event_time_min_ns >= 300000000000",
        )
        .expect("repair");
    admin.batch_execute(MIGRATION).expect("re-add");

    // The writer's role cannot register such a segment.
    let mut writer = db.login("catalog_writer");
    let error = writer
        .batch_execute(&format!(
            "INSERT INTO isp_catalog.segments (tenant_id, event_type, schema_version, segment_format_version,
                window_start, window_minutes, is_late, event_time_min_ns, event_time_max_ns, relative_path, size_bytes,
                row_count, row_groups, raw_log_bytes, sha256, codec, zstd_level, writer_id, writer_sequence,
                parser_versions, idempotency_key)
             VALUES ('{TENANT}', 'nat_translation', 1, 2, to_timestamp(0), 5, false, 0, 300000000000, 'x/a.parquet',
                1, 1, 1, 0, repeat('a', 64), 'zstd', 3, 'w9', 1, ARRAY['p@1.0.0'], repeat('b', 64))"
        ))
        .expect_err("refused");
    assert_eq!(error.code().map(|c| c.code()), Some("23514"), "{error}");
}
