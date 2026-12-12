//! The test database and data root shared by the PostgreSQL tests (`postgres.rs`) and the oracle tests (`oracle.rs`,
//! part 2.3c). Every test has its own database and sandbox; segments are written by the real segment writer and
//! registered by the real catalog code.

#![allow(dead_code)] // each test file uses part of it

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use catalog::{CatalogConfig, CatalogSink, migrate};
use common::canonical::v1::CanonicalEvent;
use postgres::Client;
use segment_writer::{SegmentConfig, SegmentWriter};

/// The development administrator role.
pub const ADMIN: &str = "isp_dev_admin";

pub fn pg_password() -> String {
    std::env::var("ISP_DEV_PG_PASSWORD").expect("run through make test-integration")
}

pub fn pg_port() -> u16 {
    std::env::var("ISP_TEST_PG_PORT").map_or(55432, |p| p.parse().expect("port"))
}

pub struct TestDb {
    pub name: String,
    pub dir: PathBuf,
    pub password_file: PathBuf,
}

impl TestDb {
    pub fn new(test: &str) -> Self {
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

    pub fn config_for(&self, database: &str, user: &str) -> CatalogConfig {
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

    pub fn root(&self) -> PathBuf {
        self.dir.join("data")
    }

    pub fn admin(&self) -> Client {
        self.config_for(&self.name, ADMIN).connect().expect("admin")
    }

    /// A login holding only the given group role.
    pub fn login(&self, group: &str) -> Client {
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
    pub fn reader(&self) -> Client {
        self.login("search_reader")
    }

    pub fn tenants(&self, ids: &[&str]) {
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
    pub fn write(&self, writer_id: &str, events: Vec<CanonicalEvent>, registered: bool) {
        self.write_with(writer_id, events, registered, |_| {});
    }

    /// As [`TestDb::write`], with the writer's settings changed first (row-group and page sizes, part 2.3c).
    pub fn write_with(
        &self,
        writer_id: &str,
        events: Vec<CanonicalEvent>,
        registered: bool,
        settings: impl FnOnce(&mut SegmentConfig),
    ) {
        let mut config = SegmentConfig::new(self.root());
        config.writer_id = writer_id.to_owned();
        config.allowed_lateness_seconds = 0;
        settings(&mut config);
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
    pub fn synthetic(&self, tenant: &str, event_type: &str, start: i64, count: i64, step: i64) {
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
