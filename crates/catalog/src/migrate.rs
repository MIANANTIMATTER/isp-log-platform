//! A small versioned migration runner (ADR 0017). All pending migrations apply in one transaction.

use postgres::Client;

use crate::{CatalogError, sha256_hex};

struct Migration {
    version: i32,
    name: &'static str,
    sql: &'static str,
}

const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "catalog",
        sql: include_str!("../../../migrations/0001_catalog.sql"),
    },
    Migration {
        version: 2,
        name: "inventory",
        sql: include_str!("../../../migrations/0002_inventory.sql"),
    },
    Migration {
        version: 3,
        name: "writer_checkpoints",
        sql: include_str!("../../../migrations/0003_writer_checkpoints.sql"),
    },
    Migration {
        version: 4,
        name: "monitor_history",
        sql: include_str!("../../../migrations/0004_monitor_history.sql"),
    },
    Migration {
        version: 5,
        name: "monitor_samples",
        sql: include_str!("../../../migrations/0005_monitor_samples.sql"),
    },
    Migration {
        version: 6,
        name: "monitor_summaries",
        sql: include_str!("../../../migrations/0006_monitor_summaries.sql"),
    },
    Migration {
        version: 7,
        name: "monitor_rules_reloads",
        sql: include_str!("../../../migrations/0007_monitor_rules_reloads.sql"),
    },
    Migration {
        version: 8,
        name: "quarantine_store",
        sql: include_str!("../../../migrations/0008_quarantine_store.sql"),
    },
    Migration {
        version: 9,
        name: "quarantine_replays",
        sql: include_str!("../../../migrations/0009_quarantine_replays.sql"),
    },
    Migration {
        version: 10,
        name: "segment_receive_bounds",
        sql: include_str!("../../../migrations/0010_segment_receive_bounds.sql"),
    },
    Migration {
        version: 11,
        name: "quarantine_reason_digits",
        sql: include_str!("../../../migrations/0011_quarantine_reason_digits.sql"),
    },
    Migration {
        version: 12,
        name: "selftest_tenant",
        sql: include_str!("../../../migrations/0012_selftest_tenant.sql"),
    },
    Migration {
        version: 13,
        name: "segment_event_span",
        sql: include_str!("../../../migrations/0013_segment_event_span.sql"),
    },
    Migration {
        version: 14,
        name: "segment_page_index",
        sql: include_str!("../../../migrations/0014_segment_page_index.sql"),
    },
    Migration {
        version: 15,
        name: "searchable_page_index",
        sql: include_str!("../../../migrations/0015_searchable_page_index.sql"),
    },
    Migration {
        version: 16,
        name: "search_reader",
        sql: include_str!("../../../migrations/0016_search_reader.sql"),
    },
    Migration {
        version: 17,
        name: "api_roles",
        sql: include_str!("../../../migrations/0017_api_roles.sql"),
    },
    Migration {
        version: 18,
        name: "auth_credentials",
        sql: include_str!("../../../migrations/0018_auth_credentials.sql"),
    },
    Migration {
        version: 19,
        name: "auth_sessions",
        sql: include_str!("../../../migrations/0019_auth_sessions.sql"),
    },
    Migration {
        version: 20,
        name: "audit",
        sql: include_str!("../../../migrations/0020_audit.sql"),
    },
];

const BOOTSTRAP: &str = "SELECT pg_advisory_xact_lock(7464321001);
    CREATE SCHEMA IF NOT EXISTS isp_catalog;
    CREATE TABLE IF NOT EXISTS isp_catalog.schema_migrations (
        version    integer PRIMARY KEY,
        name       text NOT NULL,
        sha256     text NOT NULL,
        applied_at timestamptz NOT NULL DEFAULT now()
    );";

/// What a migration run did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationReport {
    /// Migrations applied by this run.
    pub applied: usize,
    /// Latest schema version now in the database.
    pub version: i32,
}

/// Applies pending migrations.
///
/// # Errors
/// Refuses if an applied migration was changed or the database is newer than this binary.
pub fn migrate(client: &mut Client) -> Result<MigrationReport, CatalogError> {
    let mut tx = client.transaction()?;
    tx.batch_execute("SET LOCAL statement_timeout = 0;")?;
    tx.batch_execute(BOOTSTRAP)?;
    let rows = tx.query(
        "SELECT version, sha256 FROM isp_catalog.schema_migrations ORDER BY version",
        &[],
    )?;
    let mut version = 0;
    for row in &rows {
        let applied: i32 = row.try_get(0)?;
        let checksum: String = row.try_get(1)?;
        let Some(known) = MIGRATIONS.iter().find(|m| m.version == applied) else {
            return Err(CatalogError::Refused(format!(
                "database has migration {applied}, which this binary does not know"
            )));
        };
        if sha256_hex(known.sql.as_bytes()) != checksum {
            return Err(CatalogError::Refused(format!(
                "migration {applied} was changed after it was applied"
            )));
        }
        version = version.max(applied);
    }
    let mut applied = 0;
    let current = version;
    for migration in MIGRATIONS.iter().filter(|m| m.version > current) {
        tx.batch_execute(migration.sql)?;
        tx.execute(
            "INSERT INTO isp_catalog.schema_migrations (version, name, sha256) VALUES ($1, $2, $3)",
            &[
                &migration.version,
                &migration.name,
                &sha256_hex(migration.sql.as_bytes()),
            ],
        )?;
        version = migration.version;
        applied += 1;
    }
    tx.commit()?;
    Ok(MigrationReport { applied, version })
}
