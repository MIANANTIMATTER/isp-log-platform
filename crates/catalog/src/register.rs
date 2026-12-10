//! Registers published segments, one batch per transaction and never one write per event.

use std::path::{Component, Path, PathBuf};

use postgres::{Client, Transaction};
use segment_writer::manifest::{IpRange, ip_ranges, receive_time_range};
use segment_writer::{Manifest, PublishSink, SegmentError};

use crate::{CatalogError, sha256_hex};

/// Most segments registered in one transaction.
pub const MAX_BATCH: usize = 256;

/// A published segment, ready to register.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Published {
    /// Parquet path relative to the data root.
    pub relative_path: String,
    /// Its manifest.
    pub manifest: Manifest,
    /// Exact address ranges from the Parquet footer.
    pub ip_ranges: Vec<IpRange>,
    /// Smallest and largest receive time in nanoseconds, from the footer. `None` when not exact (ADR 0024).
    pub receive_time: Option<(i64, i64)>,
}

/// What happened to one segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegisterOutcome {
    /// A new catalog row was committed.
    Registered,
    /// This exact segment was already registered.
    AlreadyRegistered,
    /// Another segment already covers the same input (ADR 0008). This file stays unregistered.
    DuplicateInputRange,
}

fn to_i64(value: u64, field: &str) -> Result<i64, CatalogError> {
    i64::try_from(value).map_err(|_| CatalogError::Invalid(format!("{field} is out of range")))
}

/// The publication identity of ADR 0008: tenant, window, writer and input offsets.
fn idempotency_key(m: &Manifest) -> String {
    let mut ranges: Vec<String> = m
        .input_ranges
        .iter()
        .map(|r| {
            format!(
                "{}\u{1f}{}\u{1f}{}\u{1f}{}",
                r.stream, r.first_position, r.last_position, r.rows
            )
        })
        .collect();
    ranges.sort();
    let text = format!(
        "{}\u{1e}{}\u{1e}{}\u{1e}{}\u{1e}{}\u{1e}{}\u{1e}{}",
        m.tenant_id,
        m.event_type,
        m.window_start_seconds,
        m.window_minutes,
        m.late,
        m.writer_id,
        ranges.join("\u{1e}")
    );
    sha256_hex(text.as_bytes())
}

impl Published {
    /// Builds the registration from a verified manifest.
    ///
    /// # Errors
    /// Fails if the path is outside the data root or disagrees with the manifest.
    pub fn load(
        root: &Path,
        manifest_path: &Path,
        manifest: &Manifest,
    ) -> Result<Self, CatalogError> {
        let parquet = manifest_path.with_file_name(&manifest.file);
        let relative = parquet.strip_prefix(root).map_err(|_| {
            CatalogError::Invalid(format!("{} is outside the data root", parquet.display()))
        })?;
        if !relative
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
        {
            return Err(CatalogError::Invalid(format!(
                "unsafe segment path {}",
                relative.display()
            )));
        }
        let relative_path = relative
            .to_str()
            .ok_or_else(|| CatalogError::Invalid("segment path is not UTF-8".to_owned()))?
            .to_owned();
        if !relative_path.starts_with(&format!("tenant={}/", manifest.tenant_id)) {
            return Err(CatalogError::Invalid(format!(
                "{relative_path} is not under its tenant's directory"
            )));
        }
        if manifest.input_ranges.is_empty() {
            return Err(CatalogError::Invalid(format!(
                "{relative_path} has no input ranges"
            )));
        }
        let ranges = ip_ranges(&parquet).map_err(|e| CatalogError::Invalid(e.to_string()))?;
        let receive_time =
            receive_time_range(&parquet).map_err(|e| CatalogError::Invalid(e.to_string()))?;
        Ok(Self {
            relative_path,
            manifest: manifest.clone(),
            ip_ranges: ranges,
            receive_time,
        })
    }
}

pub(crate) fn insert(
    tx: &mut Transaction<'_>,
    item: &Published,
) -> Result<RegisterOutcome, CatalogError> {
    let m = &item.manifest;
    if tx
        .query_opt(
            "SELECT 1 FROM isp_catalog.tenants WHERE tenant_id = $1",
            &[&m.tenant_id],
        )?
        .is_none()
    {
        return Err(CatalogError::Refused(format!(
            "tenant {} is not in the catalog; {} stays unregistered",
            m.tenant_id, item.relative_path
        )));
    }
    for parser in &m.parser_versions {
        let (id, version) = parser
            .rsplit_once('@')
            .ok_or_else(|| CatalogError::Invalid(format!("invalid parser version {parser}")))?;
        tx.execute(
            "INSERT INTO isp_catalog.parser_versions (parser_id, parser_version) VALUES ($1, $2)
             ON CONFLICT DO NOTHING",
            &[&id, &version],
        )?;
    }
    let key = idempotency_key(m);
    let schema = i32::try_from(m.schema_version)
        .map_err(|_| CatalogError::Invalid("schema version is out of range".to_owned()))?;
    let format = i32::try_from(m.segment_format_version)
        .map_err(|_| CatalogError::Invalid("format version is out of range".to_owned()))?;
    let minutes = i16::try_from(m.window_minutes)
        .map_err(|_| CatalogError::Invalid("window is out of range".to_owned()))?;
    let groups = i32::try_from(m.row_groups)
        .map_err(|_| CatalogError::Invalid("row groups are out of range".to_owned()))?;
    let size = to_i64(m.size_bytes, "size")?;
    let rows = to_i64(m.row_count, "row count")?;
    let raw = to_i64(m.raw_log_bytes, "raw bytes")?;
    let sequence = to_i64(m.sequence, "sequence")?;
    let page_index_offset = m
        .page_index
        .as_ref()
        .map(|r| to_i64(r.offset, "page index offset"))
        .transpose()?;
    let page_index_length = m
        .page_index
        .as_ref()
        .map(|r| to_i64(r.length, "page index length"))
        .transpose()?;
    let page_index_sha256 = m.page_index.as_ref().map(|r| r.sha256.as_str());
    let inserted = tx.query_opt(
        "INSERT INTO isp_catalog.segments (
            tenant_id, event_type, schema_version, segment_format_version, window_start,
            window_minutes, is_late, event_time_min_ns, event_time_max_ns, relative_path,
            size_bytes, row_count, row_groups, raw_log_bytes, sha256, codec, zstd_level,
            writer_id, writer_sequence, parser_versions, idempotency_key,
            receive_time_min_ns, receive_time_max_ns, page_index_offset, page_index_length,
            page_index_sha256
         ) VALUES (
            $1, $2, $3, $4, to_timestamp($5::bigint), $6, $7, $8, $9, $10, $11, $12, $13, $14,
            $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26
         ) ON CONFLICT DO NOTHING RETURNING segment_id::text",
        &[
            &m.tenant_id,
            &m.event_type,
            &schema,
            &format,
            &m.window_start_seconds,
            &minutes,
            &m.late,
            &m.event_time_min_nanos,
            &m.event_time_max_nanos,
            &item.relative_path,
            &size,
            &rows,
            &groups,
            &raw,
            &m.sha256,
            &m.codec,
            &m.zstd_level,
            &m.writer_id,
            &sequence,
            &m.parser_versions,
            &key,
            &item.receive_time.map(|(low, _)| low),
            &item.receive_time.map(|(_, high)| high),
            &page_index_offset,
            &page_index_length,
            &page_index_sha256,
        ],
    )?;
    let Some(row) = inserted else {
        let existing = tx.query_opt(
            "SELECT sha256 FROM isp_catalog.segments WHERE relative_path = $1",
            &[&item.relative_path],
        )?;
        return match existing {
            Some(row) if row.try_get::<_, String>(0)? == m.sha256 => {
                Ok(RegisterOutcome::AlreadyRegistered)
            }
            Some(_) => Err(CatalogError::Invalid(format!(
                "{} is registered with a different checksum",
                item.relative_path
            ))),
            None => Ok(RegisterOutcome::DuplicateInputRange),
        };
    };
    let id: String = row.try_get(0)?;
    for range in &item.ip_ranges {
        tx.execute(
            "INSERT INTO isp_catalog.segment_ip_ranges (segment_id, ip_column, min_ip, max_ip)
             VALUES ($1::text::uuid, $2, $3, $4)",
            &[&id, &range.column, &range.min, &range.max],
        )?;
    }
    for range in &m.input_ranges {
        let first = to_i64(range.first_position, "input position")?;
        let last = to_i64(range.last_position, "input position")?;
        let count = to_i64(range.rows, "input rows")?;
        tx.execute(
            "INSERT INTO isp_catalog.segment_input_ranges
                (segment_id, stream, first_position, last_position, row_count)
             VALUES ($1::text::uuid, $2, $3, $4, $5)",
            &[&id, &range.stream, &first, &last, &count],
        )?;
    }
    Ok(RegisterOutcome::Registered)
}

/// Registers segments in transactions of at most [`MAX_BATCH`]. A failure rolls back its batch.
///
/// # Errors
/// Fails on a database error, an unknown tenant or a conflicting checksum.
pub fn register_batch(
    client: &mut Client,
    items: &[Published],
) -> Result<Vec<RegisterOutcome>, CatalogError> {
    let mut outcomes = Vec::with_capacity(items.len());
    for chunk in items.chunks(MAX_BATCH) {
        let mut tx = client.transaction()?;
        let mut done = Vec::with_capacity(chunk.len());
        for item in chunk {
            done.push(insert(&mut tx, item)?);
        }
        tx.commit()?;
        outcomes.append(&mut done);
    }
    Ok(outcomes)
}

/// Registers each segment right after the writer publishes it.
pub struct CatalogSink {
    client: Client,
    root: PathBuf,
}

impl CatalogSink {
    /// Creates a sink for segments under `root`.
    #[must_use]
    pub fn new(client: Client, root: PathBuf) -> Self {
        Self { client, root }
    }
}

impl PublishSink for CatalogSink {
    fn published(&mut self, manifest_path: &Path, manifest: &Manifest) -> Result<(), SegmentError> {
        let item = Published::load(&self.root, manifest_path, manifest)
            .map_err(|e| SegmentError::Catalog(e.to_string()))?;
        register_batch(&mut self.client, std::slice::from_ref(&item))
            .map_err(|e| SegmentError::Catalog(e.to_string()))?;
        Ok(())
    }
}
