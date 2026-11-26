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
