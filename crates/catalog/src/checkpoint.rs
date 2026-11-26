//! Segment registration and consumer position in one transaction (ADR 0021).
//!
//! The segment writer's position lives in the catalog, next to the segments it covers. A crash
//! either leaves both unchanged, and the input is replayed, or leaves both applied.

use std::collections::{BTreeMap, HashSet};

use postgres::{Client, Transaction};

use crate::register::{Published, RegisterOutcome, insert};
use crate::{CatalogError, sha256_hex};

/// One partition's committed position.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PartitionProgress {
    /// Next offset to read.
    pub next_offset: i64,
    /// Highest committed ingest position per input stream.
    pub streams: BTreeMap<String, u64>,
}

/// What a checkpoint commit did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    /// The segments and offsets were applied by this call.
    Committed,
    /// An earlier attempt had already applied them, and only its answer was lost.
    AlreadyCommitted,
}

fn lock_key(group: &str, topic: &str, shard: u32) -> i64 {
    let digest = sha256_hex(format!("{group}\u{1f}{topic}\u{1f}{shard}").as_bytes());
    // 15 hex digits always fit in a positive i64.
    digest
        .get(..15)
        .and_then(|h| i64::from_str_radix(h, 16).ok())
        .unwrap_or(0)
}

/// Takes the session lock that makes this process the only writer of a shard.
///
/// # Errors
/// Returns database errors.
pub fn try_lock_shard(
    client: &mut Client,
    group: &str,
    topic: &str,
    shard: u32,
) -> Result<bool, CatalogError> {
    let key = lock_key(group, topic, shard);
    Ok(client
        .query_one("SELECT pg_try_advisory_lock($1)", &[&key])?
        .try_get(0)?)
}

/// Loads the committed position of the given partitions. A partition with no row starts at 0.
///
/// # Errors
/// Returns database errors.
pub fn load_progress(
    client: &mut Client,
    group: &str,
    topic: &str,
    partitions: &[i32],
) -> Result<BTreeMap<i32, PartitionProgress>, CatalogError> {
    let mut out: BTreeMap<i32, PartitionProgress> = partitions
        .iter()
        .map(|p| (*p, PartitionProgress::default()))
        .collect();
    for row in client.query(
        "SELECT partition_id, next_offset FROM isp_catalog.writer_checkpoints
         WHERE consumer_group = $1 AND topic = $2 AND partition_id = ANY($3)",
        &[&group, &topic, &partitions],
    )? {
        let partition: i32 = row.try_get(0)?;
        if let Some(entry) = out.get_mut(&partition) {
            entry.next_offset = row.try_get(1)?;
        }
    }
    for row in client.query(
        "SELECT partition_id, stream, max_position FROM isp_catalog.writer_stream_positions
         WHERE consumer_group = $1 AND topic = $2 AND partition_id = ANY($3)",
        &[&group, &topic, &partitions],
    )? {
        let partition: i32 = row.try_get(0)?;
        let position: i64 = row.try_get(2)?;
        if let Some(entry) = out.get_mut(&partition) {
            entry.streams.insert(
                row.try_get(1)?,
                u64::try_from(position)
                    .map_err(|_| CatalogError::Invalid("negative stream position".to_owned()))?,
            );
        }
    }
    Ok(out)
}

/// Compares the stored offsets with the expected ones. `None` means this update already applied.
pub(crate) fn check_offsets(
    tx: &mut Transaction<'_>,
    group: &str,
    topic: &str,
    before: &BTreeMap<i32, i64>,
    after: &BTreeMap<i32, PartitionProgress>,
) -> Result<Option<()>, CatalogError> {
    let (mut applied, mut unchanged) = (0usize, 0usize);
    for (partition, next) in after {
        let stored: i64 = tx
            .query_opt(
                "SELECT next_offset FROM isp_catalog.writer_checkpoints
                 WHERE consumer_group = $1 AND topic = $2 AND partition_id = $3 FOR UPDATE",
                &[&group, &topic, partition],
            )?
            .map(|row| row.try_get(0))
            .transpose()?
            .unwrap_or(0);
        let expected = before.get(partition).copied().unwrap_or(0);
        if stored == expected {
            unchanged += 1;
        } else if stored == next.next_offset {
            applied += 1;
        } else {
            return Err(CatalogError::Refused(format!(
                "partition {partition} is at offset {stored}, expected {expected}: another writer moved it"
            )));
        }
    }
    match (applied, unchanged) {
        (0, _) => Ok(Some(())),
        (_, 0) => Ok(None),
        _ => Err(CatalogError::Refused(
            "a checkpoint is only partly applied, which one transaction cannot produce".to_owned(),
        )),
    }
}

/// Registers `items` and advances the offsets from `before` to `after` in one transaction.
///
/// # Errors
/// Fails on a database error, or if another writer moved the offsets. Nothing is applied then.
pub fn commit_checkpoint(
    client: &mut Client,
    group: &str,
    topic: &str,
    items: &[Published],
    before: &BTreeMap<i32, i64>,
    after: &BTreeMap<i32, PartitionProgress>,
) -> Result<CommitOutcome, CatalogError> {
    let mut tx = client.transaction()?;
    if check_offsets(&mut tx, group, topic, before, after)?.is_none() {
        tx.rollback()?;
        return Ok(CommitOutcome::AlreadyCommitted);
    }
    for item in items {
        if insert(&mut tx, item)? == RegisterOutcome::DuplicateInputRange {
            return Err(CatalogError::Refused(format!(
                "{} repeats the input of a registered segment",
                item.relative_path
            )));
        }
    }
    for (partition, progress) in after {
        tx.execute(
            "INSERT INTO isp_catalog.writer_checkpoints
                (consumer_group, topic, partition_id, next_offset)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (consumer_group, topic, partition_id)
             DO UPDATE SET next_offset = EXCLUDED.next_offset, updated_at = now()",
            &[&group, &topic, partition, &progress.next_offset],
        )?;
        for (stream, position) in &progress.streams {
            let position = i64::try_from(*position)
                .map_err(|_| CatalogError::Invalid("stream position out of range".to_owned()))?;
            tx.execute(
                "INSERT INTO isp_catalog.writer_stream_positions
                    (consumer_group, topic, partition_id, stream, max_position)
                 VALUES ($1, $2, $3, $4, $5)
                 ON CONFLICT (consumer_group, topic, partition_id, stream)
                 DO UPDATE SET max_position =
                    GREATEST(isp_catalog.writer_stream_positions.max_position, EXCLUDED.max_position)",
                &[&group, &topic, partition, stream, &position],
            )?;
        }
    }
    tx.commit()?;
    Ok(CommitOutcome::Committed)
}

/// The registered segment paths of one writer.
///
/// # Errors
/// Returns database errors.
pub fn registered_paths(
    client: &mut Client,
    writer_id: &str,
) -> Result<HashSet<String>, CatalogError> {
    let rows = client.query(
        "SELECT relative_path FROM isp_catalog.segments WHERE writer_id = $1",
        &[&writer_id],
    )?;
    let mut out = HashSet::with_capacity(rows.len());
    for row in rows {
        out.insert(row.try_get(0)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::lock_key;

    #[test]
    fn each_shard_has_its_own_lock() {
        let a = lock_key("g", "t", 0);
        assert!(a > 0);
        assert_ne!(a, lock_key("g", "t", 1));
        assert_ne!(a, lock_key("h", "t", 0));
    }
}
