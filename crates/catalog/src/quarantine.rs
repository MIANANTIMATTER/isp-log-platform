//! The durable quarantine store's catalog rows (ADR 0023, migration 8).
//!
//! A quarantine file is registered with one row per record, inside the caller's transaction, so the store
//! service (Step 1.10c2) can commit its Kafka offsets with it. `quarantine_id` is unique: a record can never
//! be stored twice. The rows hold metadata only; the original bytes stay in the file (ADR 0006).

use std::collections::{BTreeMap, BTreeSet};

use postgres::{Client, GenericClient};
use segment_writer::quarantine::{QUARANTINE_FORMAT_VERSION, QuarantineFile};

use crate::CatalogError;
use crate::checkpoint::{CommitOutcome, PartitionProgress, check_offsets};

fn invalid(message: impl Into<String>) -> CatalogError {
    CatalogError::Invalid(message.into())
}

/// The ids among `ids` that are already stored. A store reading Kafka again after a crash leaves these out
/// before it writes a file.
///
/// # Errors
/// Fails on a database error.
pub fn known_ids(
    client: &mut impl GenericClient,
    ids: &[String],
) -> Result<BTreeSet<String>, CatalogError> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let rows = client.query(
        "SELECT quarantine_id FROM isp_catalog.quarantined_records WHERE quarantine_id = ANY($1)",
        &[&ids],
    )?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// Registers one published quarantine file and all its records. Returns the file's id.
///
/// # Errors
/// `Invalid` if the description is inconsistent (no records, or rows not numbered 0..n). A database error,
/// for example a record that is already stored, fails the caller's transaction, so nothing of the file is
/// registered.
pub fn register(
    client: &mut impl GenericClient,
    file: &QuarantineFile,
    writer: &str,
) -> Result<i64, CatalogError> {
    if file.records.is_empty() {
        return Err(invalid(format!("{} has no records", file.relative_path)));
    }
    if file
        .records
        .iter()
        .zip(0u32..)
        .any(|(r, n)| r.row_number != n)
    {
        return Err(invalid(format!(
            "{}: rows are not numbered 0..{}",
            file.relative_path,
            file.records.len()
        )));
    }
    let count = i32::try_from(file.records.len())
        .map_err(|_| invalid(format!("{} has too many records", file.relative_path)))?;
    let size = i64::try_from(file.size_bytes)
        .map_err(|_| invalid(format!("{} is too large", file.relative_path)))?;
    let times: Vec<i64> = file
        .records
        .iter()
        .filter_map(|r| r.receive_time_nanos)
        .collect();
    let seconds = |nanos: Option<&i64>| nanos.map(|n| *n as f64 / 1e9);
    let row = client.query_one(
        "INSERT INTO isp_catalog.quarantine_files (relative_path, format_version, sha256, size_bytes,
             record_count, receive_time_min, receive_time_max, writer)
         VALUES ($1, $2, $3, $4, $5, to_timestamp($6), to_timestamp($7), $8)
         RETURNING file_id",
        &[
            &file.relative_path,
            &i32::try_from(QUARANTINE_FORMAT_VERSION).unwrap_or(1),
            &file.sha256,
            &size,
            &count,
            &seconds(times.iter().min()),
            &seconds(times.iter().max()),
            &writer,
        ],
    )?;
    let file_id: i64 = row.get(0);
    let column = |f: &dyn Fn(&segment_writer::quarantine::RecordMeta) -> String| -> Vec<String> {
        file.records.iter().map(f).collect()
    };
    let ids = column(&|r| r.quarantine_id.clone());
    let rows: Vec<i32> = file
        .records
        .iter()
        .map(|r| i32::try_from(r.row_number).unwrap_or(i32::MAX))
        .collect();
    let ingest: Vec<Option<String>> = file.records.iter().map(|r| r.ingest_id.clone()).collect();
    let reasons = column(&|r| r.reason.clone());
    let tenants = column(&|r| r.tenant_id.clone());
    let devices = column(&|r| r.device_id.clone());
    let received: Vec<Option<f64>> = file
        .records
        .iter()
        .map(|r| r.receive_time_nanos.map(|n| n as f64 / 1e9))
        .collect();
    let lengths: Vec<i64> = file
        .records
        .iter()
        .map(|r| i64::try_from(r.raw_length).unwrap_or(i64::MAX))
        .collect();
    let truncated: Vec<bool> = file.records.iter().map(|r| r.truncated).collect();
    let archive = column(&|r| r.raw_archive_ref.clone());
    let inserted = client.execute(
        "INSERT INTO isp_catalog.quarantined_records (quarantine_id, file_id, row_number, ingest_id, reason,
             tenant_id, device_id, receive_time, raw_length, truncated, raw_archive_ref)
         SELECT q, $2, n, i, r, t, d, to_timestamp(w), l, c, a
         FROM unnest($1::text[], $3::int[], $4::text[], $5::text[], $6::text[], $7::text[], $8::float8[],
                     $9::bigint[], $10::bool[], $11::text[])
             AS u (q, n, i, r, t, d, w, l, c, a)",
        &[
            &ids, &file_id, &rows, &ingest, &reasons, &tenants, &devices, &received, &lengths,
            &truncated, &archive,
        ],
    )?;
    if inserted != file.records.len() as u64 {
        return Err(invalid(format!(
            "{}: {inserted} of {} records registered",
            file.relative_path,
            file.records.len()
        )));
    }
    Ok(file_id)
}

/// The store's checkpoint: registers `file` (if any records were new) and moves the offsets from `before` to
/// `after`, in one transaction. A crash before the commit leaves the file unregistered, and its records are
/// read again from the old offsets.
///
/// # Errors
/// Fails on a database error, on a record already stored, or if another store moved the offsets. Nothing is
/// applied then.
pub fn commit(
    client: &mut Client,
    group: &str,
    topic: &str,
    file: Option<&QuarantineFile>,
    writer: &str,
    before: &BTreeMap<i32, i64>,
    after: &BTreeMap<i32, i64>,
) -> Result<CommitOutcome, CatalogError> {
    let mut tx = client.transaction()?;
    let progress: BTreeMap<i32, PartitionProgress> = after
        .iter()
        .map(|(p, next)| {
            (
                *p,
                PartitionProgress {
                    next_offset: *next,
                    streams: BTreeMap::new(),
                },
            )
        })
        .collect();
    if check_offsets(&mut tx, group, topic, before, &progress)?.is_none() {
        tx.rollback()?;
        return Ok(CommitOutcome::AlreadyCommitted);
    }
    if let Some(file) = file {
        register(&mut tx, file, writer)?;
    }
    for (partition, next) in after {
        tx.execute(
            "INSERT INTO isp_catalog.writer_checkpoints (consumer_group, topic, partition_id, next_offset)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (consumer_group, topic, partition_id)
             DO UPDATE SET next_offset = EXCLUDED.next_offset, updated_at = now()",
            &[&group, &topic, partition, next],
        )?;
    }
    tx.commit()?;
    Ok(CommitOutcome::Committed)
}

/// The files one store has registered, by path under the quarantine root.
///
/// # Errors
/// Returns database errors.
pub fn registered_paths(
    client: &mut Client,
    writer: &str,
) -> Result<BTreeSet<String>, CatalogError> {
    let rows = client.query(
        "SELECT relative_path FROM isp_catalog.quarantine_files WHERE writer = $1",
        &[&writer],
    )?;
    Ok(rows.iter().map(|r| r.get(0)).collect())
}

/// Counts of the durable store, for the admin listing. Counts only, never log content.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Listing {
    /// Records stored.
    pub records: i64,
    /// Files stored.
    pub files: i64,
    /// Earliest and latest receive time, RFC 3339.
    pub oldest: Option<String>,
    /// Latest receive time.
    pub newest: Option<String>,
    /// Records per reason.
    pub by_reason: Vec<(String, i64)>,
    /// Records per device; an empty device is shown as `(none)`.
    pub by_device: Vec<(String, i64)>,
    /// Records per reason and device.
    pub by_reason_and_device: Vec<(String, String, i64)>,
}

impl Listing {
    /// As `key=value` lines, like the other catalog reports.
    #[must_use]
    pub fn text(&self) -> String {
        let mut out = format!(
            "quarantine records={} files={} oldest={} newest={}\n",
            self.records,
            self.files,
            self.oldest.as_deref().unwrap_or("-"),
            self.newest.as_deref().unwrap_or("-")
        );
        for (reason, n) in &self.by_reason {
            out.push_str(&format!("reason={reason} records={n}\n"));
        }
        for (device, n) in &self.by_device {
            out.push_str(&format!("device={device} records={n}\n"));
        }
        for (reason, device, n) in &self.by_reason_and_device {
            out.push_str(&format!("reason={reason} device={device} records={n}\n"));
        }
        out
    }
}

/// The deployment self-test's quarantined line (owner, 3 Dec 2026) is never listed, exported or replayed. It
/// stays in the store and in the reconciliation counts.
/// The admin listing: counts by reason and by device. Normal users' role cannot read the tables.
///
/// # Errors
/// Fails on a database error, for example a role without access.
pub fn list(client: &mut impl GenericClient) -> Result<Listing, CatalogError> {
    let totals = client.query_one(
        "SELECT count(*),
                (SELECT count(*) FROM isp_catalog.quarantine_files),
                to_char(min(receive_time) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'),
                to_char(max(receive_time) AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
         FROM isp_catalog.quarantined_records WHERE tenant_id <> '_selftest'",
        &[],
    )?;
    let named = |device: String| {
        if device.is_empty() {
            "(none)".to_owned()
        } else {
            device
        }
    };
    let by_reason = client
        .query(
            "SELECT reason, count(*) FROM isp_catalog.quarantined_records WHERE tenant_id <> '_selftest'
             GROUP BY reason ORDER BY 2 DESC, 1",
            &[],
        )?
        .iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let by_device = client
        .query(
            "SELECT device_id, count(*) FROM isp_catalog.quarantined_records WHERE tenant_id <> '_selftest'
             GROUP BY device_id ORDER BY 2 DESC, 1",
            &[],
        )?
        .iter()
        .map(|r| (named(r.get(0)), r.get(1)))
        .collect();
    let by_reason_and_device = client
        .query(
            "SELECT reason, device_id, count(*) FROM isp_catalog.quarantined_records
             WHERE tenant_id <> '_selftest' GROUP BY reason, device_id ORDER BY 1, 3 DESC, 2",
            &[],
        )?
        .iter()
        .map(|r| (r.get(0), named(r.get(1)), r.get(2)))
        .collect();
    Ok(Listing {
        records: totals.get(0),
        files: totals.get(1),
        oldest: totals.get(2),
        newest: totals.get(3),
        by_reason,
        by_device,
        by_reason_and_device,
    })
}

/// Most records in one sample export.
pub const MAX_EXPORT: i64 = 1000;

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (i, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            out.push(if i <= chunk.len() {
                char::from(BASE64[((n >> shift) & 63) as usize])
            } else {
                '='
            });
        }
    }
    out
}

/// Exports a sample of stored records to `out`, a new file of mode 0600, as JSON lines with the exact original
/// bytes in base64. Each quarantine file is verified against the catalog first. Returns how many were
/// written. Real log lines: the file must never leave the server or enter a repository or a report.
///
/// # Errors
/// Fails if `out` exists, the limit is out of range, a file fails verification, or on a database error.
pub fn export(
    client: &mut impl GenericClient,
    root: &std::path::Path,
    reason: &str,
    device: Option<&str>,
    limit: i64,
    out: &std::path::Path,
) -> Result<u64, CatalogError> {
    use std::io::Write as _;
    use std::os::unix::fs::OpenOptionsExt as _;
    if !(1..=MAX_EXPORT).contains(&limit) {
        return Err(CatalogError::Usage(format!(
            "--limit must be 1 to {MAX_EXPORT}"
        )));
    }
    let rows = client.query(
        "SELECT r.quarantine_id, f.relative_path, f.sha256, f.size_bytes, f.record_count, r.row_number
         FROM isp_catalog.quarantined_records r JOIN isp_catalog.quarantine_files f USING (file_id)
         WHERE r.reason = $1 AND ($2::text IS NULL OR r.device_id = $2) AND r.tenant_id <> '_selftest'
         ORDER BY r.receive_time NULLS LAST, r.quarantine_id LIMIT $3",
        &[&reason, &device, &limit],
    )?;
    let mut by_file: BTreeMap<String, (QuarantineFile, Vec<u32>)> = BTreeMap::new();
    for row in &rows {
        let path: String = row.get(1);
        let count: i32 = row.get(4);
        let size: i64 = row.get(3);
        let entry = by_file.entry(path.clone()).or_insert_with(|| {
            let records = (0..u32::try_from(count).unwrap_or(0))
                .map(|n| segment_writer::quarantine::RecordMeta {
                    quarantine_id: String::new(),
                    row_number: n,
                    ingest_id: None,
                    reason: String::new(),
                    tenant_id: String::new(),
                    device_id: String::new(),
                    receive_time_nanos: None,
                    raw_length: 0,
                    truncated: false,
                    raw_archive_ref: String::new(),
                })
                .collect();
            (
                QuarantineFile {
                    relative_path: path,
                    sha256: row.get(2),
                    size_bytes: u64::try_from(size).unwrap_or(0),
                    records,
                },
                Vec::new(),
            )
        });
        entry
            .1
            .push(u32::try_from(row.get::<_, i32>(5)).unwrap_or(u32::MAX));
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(out)
        .map_err(|e| CatalogError::Io(format!("cannot create {}: {e}", out.display())))?;
    let mut written = 0u64;
    for (stored, wanted) in by_file.values() {
        segment_writer::quarantine::verify_file(root, stored)
            .map_err(|e| CatalogError::Invalid(e.to_string()))?;
        let records = segment_writer::quarantine::read_file(&root.join(&stored.relative_path))
            .map_err(|e| CatalogError::Invalid(e.to_string()))?;
        for row in wanted {
            let Some(item) = records.get(*row as usize) else {
                return Err(CatalogError::Invalid(format!(
                    "{} has no row {row}",
                    stored.relative_path
                )));
            };
            let r = &item.record;
            let line = serde_json::json!({
                "quarantine_id": r.quarantine_id,
                "ingest_id": r.ingest_id,
                "reason": segment_writer::quarantine::reason_name(r.reason),
                "reason_detail": r.reason_detail,
                "tenant_id": r.tenant_id,
                "device_id": r.device_id,
                "source_address": r.source_address,
                "receive_time_utc": r.receive_time_utc.as_ref().map(|t| format!("{}.{:09}", t.seconds, t.nanos)),
                "raw_length": r.raw_length,
                "truncated": r.raw_payload_truncated,
                "raw_archive_ref": r.raw_archive_ref,
                "raw_payload_base64": base64(&r.raw_payload),
            });
            writeln!(file, "{line}")
                .map_err(|e| CatalogError::Io(format!("cannot write {}: {e}", out.display())))?;
            written += 1;
        }
    }
    file.sync_all()
        .map_err(|e| CatalogError::Io(format!("cannot sync {}: {e}", out.display())))?;
    Ok(written)
}

/// The reasons a configuration or parser change can fix, so replaying them can help (ADR 0023 decision 7).
pub const REPLAYABLE: [&str; 8] = [
    "NO_PARSER",
    "UNKNOWN_DEVICE",
    "DEVICE_DISABLED",
    "DEVICE_IDENTITY_MISMATCH",
    "UNSUPPORTED_FORMAT",
    "AMBIGUOUS_TIMESTAMP",
    "NAT_POOL_MISMATCH",
    "CLOCK_SKEW",
];

/// One claimed original and where its bytes are.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Claim {
    /// The stored original.
    pub quarantine_id: String,
    /// Its ingest id.
    pub ingest_id: String,
    /// Replay generation, from 1.
    pub generation: u32,
    /// The file that holds it, as the catalog describes it.
    pub file: QuarantineFile,
    /// Its row in that file.
    pub row_number: u32,
}

const CLAIM_COLUMNS: &str =
    "c.quarantine_id, c.ingest_id, c.generation, f.relative_path, f.sha256, f.size_bytes,
     f.record_count, r.row_number";

fn claims_from(rows: &[postgres::Row]) -> Vec<Claim> {
    rows.iter()
        .map(|row| {
            let count: i32 = row.get(6);
            let size: i64 = row.get(5);
            let records = (0..u32::try_from(count).unwrap_or(0))
                .map(|n| segment_writer::quarantine::RecordMeta {
                    quarantine_id: String::new(),
                    row_number: n,
                    ingest_id: None,
                    reason: String::new(),
                    tenant_id: String::new(),
                    device_id: String::new(),
                    receive_time_nanos: None,
                    raw_length: 0,
                    truncated: false,
                    raw_archive_ref: String::new(),
                })
                .collect();
            Claim {
                quarantine_id: row.get(0),
                ingest_id: row.get(1),
                generation: u32::try_from(row.get::<_, i32>(2)).unwrap_or(1),
                file: QuarantineFile {
                    relative_path: row.get(3),
                    sha256: row.get(4),
                    size_bytes: u64::try_from(size).unwrap_or(0),
                    records,
                },
                row_number: u32::try_from(row.get::<_, i32>(7)).unwrap_or(u32::MAX),
            }
        })
        .collect()
}

/// Claims that were made but never marked sent: a run stopped between writing to Kafka and recording it.
/// They are sent again with the same generation, which the worker recognises as the same receipt.
///
/// # Errors
/// Fails on a database error.
pub fn unsent_claims(
    client: &mut impl GenericClient,
    limit: i64,
) -> Result<Vec<Claim>, CatalogError> {
    let rows = client.query(
        &format!(
            "SELECT {CLAIM_COLUMNS} FROM isp_catalog.quarantine_replays c
             JOIN isp_catalog.quarantined_records r USING (quarantine_id)
             JOIN isp_catalog.quarantine_files f USING (file_id)
             WHERE c.sent_at IS NULL ORDER BY c.claimed_at, c.quarantine_id LIMIT $1"
        ),
        &[&limit],
    )?;
    Ok(claims_from(&rows))
}

/// Claims at most `limit` stored originals of `reason` that were never replayed, have their complete bytes
/// and an ingest id. Each gets the next generation for its ingest id. One transaction.
///
/// # Errors
/// `Usage` for a reason that is not replayable; otherwise database errors.
pub fn claim(
    client: &mut Client,
    reason: &str,
    device: Option<&str>,
    run_id: &str,
    actor: &str,
    limit: i64,
) -> Result<Vec<Claim>, CatalogError> {
    if !REPLAYABLE.contains(&reason) {
        return Err(CatalogError::Usage(format!(
            "{reason} is not replayable; the replayable reasons are {}",
            REPLAYABLE.join(", ")
        )));
    }
    let mut tx = client.transaction()?;
    tx.execute(
        "WITH picked AS (
             SELECT r.quarantine_id, r.ingest_id FROM isp_catalog.quarantined_records r
             WHERE r.reason = $1 AND ($2::text IS NULL OR r.device_id = $2) AND r.tenant_id <> '_selftest'
               AND NOT r.truncated AND r.ingest_id IS NOT NULL
               AND NOT EXISTS (SELECT 1 FROM isp_catalog.quarantine_replays c
                               WHERE c.quarantine_id = r.quarantine_id)
             ORDER BY r.receive_time NULLS LAST, r.quarantine_id LIMIT $3)
         INSERT INTO isp_catalog.quarantine_replays (quarantine_id, ingest_id, generation, run_id, actor)
         SELECT p.quarantine_id, p.ingest_id,
                1 + (SELECT count(*) FROM isp_catalog.quarantine_replays q WHERE q.ingest_id = p.ingest_id),
                $4, $5
         FROM picked p",
        &[&reason, &device, &limit, &run_id, &actor],
    )?;
    let rows = tx.query(
        &format!(
            "SELECT {CLAIM_COLUMNS} FROM isp_catalog.quarantine_replays c
             JOIN isp_catalog.quarantined_records r USING (quarantine_id)
             JOIN isp_catalog.quarantine_files f USING (file_id)
             WHERE c.run_id = $1 AND c.sent_at IS NULL ORDER BY c.quarantine_id"
        ),
        &[&run_id],
    )?;
    tx.commit()?;
    Ok(claims_from(&rows))
}

/// Records that Kafka acknowledged these replays.
///
/// # Errors
/// Fails on a database error.
pub fn mark_sent(client: &mut impl GenericClient, ids: &[String]) -> Result<u64, CatalogError> {
    Ok(client.execute(
        "UPDATE isp_catalog.quarantine_replays SET sent_at = now()
         WHERE quarantine_id = ANY($1) AND sent_at IS NULL",
        &[&ids],
    )?)
}

/// Stored originals of `reason` that replay must skip: a cut payload (until D-08), or no ingest id.
///
/// # Errors
/// Fails on a database error.
pub fn unreplayable(
    client: &mut impl GenericClient,
    reason: &str,
    device: Option<&str>,
) -> Result<(i64, i64), CatalogError> {
    let row = client.query_one(
        "SELECT count(*) FILTER (WHERE truncated), count(*) FILTER (WHERE NOT truncated AND ingest_id IS NULL)
         FROM isp_catalog.quarantined_records r
         WHERE r.reason = $1 AND ($2::text IS NULL OR r.device_id = $2) AND r.tenant_id <> '_selftest'
           AND NOT EXISTS (SELECT 1 FROM isp_catalog.quarantine_replays c WHERE c.quarantine_id = r.quarantine_id)",
        &[&reason, &device],
    )?;
    Ok((row.get(0), row.get(1)))
}

/// `storage.quarantine_root` from the platform configuration.
///
/// # Errors
/// Fails if the file is unreadable or has no such setting.
pub fn root_from_config(config: &std::path::Path) -> Result<std::path::PathBuf, CatalogError> {
    #[derive(serde::Deserialize)]
    struct Doc {
        storage: Storage,
    }
    #[derive(serde::Deserialize)]
    struct Storage {
        quarantine_root: std::path::PathBuf,
    }
    let text = std::fs::read_to_string(config)
        .map_err(|e| CatalogError::Config(format!("cannot read {}: {e}", config.display())))?;
    let doc: Doc = serde_yaml_ng::from_str(&text)
        .map_err(|e| CatalogError::Config(format!("invalid {}: {e}", config.display())))?;
    Ok(doc.storage.quarantine_root)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {

    #[test]
    fn every_reason_name_fits_the_catalog_pattern() {
        // Step 1.11a1: a name the catalog refuses would stop the store, so every reason must fit
        // ^[A-Z][A-Z0-9_]{1,62}$ (migration 11).
        let migration = include_str!("../../../migrations/0011_quarantine_reason_digits.sql");
        assert!(migration.contains("'^[A-Z][A-Z0-9_]{1,62}$'"));
        let fits = |name: &str| {
            let bytes = name.as_bytes();
            (2..=63).contains(&bytes.len())
                && bytes[0].is_ascii_uppercase()
                && bytes[1..]
                    .iter()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || *b == b'_')
        };
        let mut seen = 0;
        for value in 1.. {
            let Ok(reason) = common::canonical::v1::QuarantineReason::try_from(value) else {
                break;
            };
            let name = reason
                .as_str_name()
                .trim_start_matches("QUARANTINE_REASON_");
            assert!(
                fits(name),
                "{name} does not fit the catalog's reason pattern"
            );
            seen += 1;
        }
        assert!(seen >= 21, "{seen}");
        assert!(fits("INVALID_UTF8"));
    }
}
