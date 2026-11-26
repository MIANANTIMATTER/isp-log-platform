//! Quarantine files (ADR 0023): the durable copy of `quarantine.events`, beyond Kafka retention.
//!
//! - **One Parquet file per batch,** in arrival order, holding every field of each `QuarantineRecord` (the
//!   original bytes included) and the Kafka position it was read from.
//! - **Written safely:** to `.inprogress/` under the root, synced, renamed into `YYYY/MM/DD/`, and the
//!   directory synced. Files are mode 0600 and directories 0700.
//! - **Verified:** the catalog keeps each file's SHA-256, size and row count, and [`verify_file`] checks all
//!   three before a file is trusted.
//! - **Never deleted** by this code. Removal needs an owner decision.
//!
//! The catalog gets only metadata ([`RecordMeta`]): no payload, and no reason detail, which can quote field
//! values (ADR 0006).

use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use common::canonical::v1::{IngestRef, QuarantineReason, QuarantineRecord};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::WriterProperties;

use crate::SegmentError;
use crate::manifest::{INPROGRESS_DIR, sha256_file};
use crate::schema::to_nanos;

/// Version of the quarantine file layout.
pub const QUARANTINE_FORMAT_VERSION: u32 = 1;
const NANOS: i64 = 1_000_000_000;
const ROW_GROUP_ROWS: usize = 65_536;

/// One record and where it was read from.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredRecord {
    /// The record, exactly as the worker wrote it.
    pub record: QuarantineRecord,
    /// Kafka topic it was read from.
    pub topic: String,
    /// Kafka partition.
    pub partition: i32,
    /// Kafka offset.
    pub offset: i64,
}

/// What the catalog keeps of one record. No payload and no reason detail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMeta {
    /// `<stream>@<position>`, unique.
    pub quarantine_id: String,
    /// Row in the file, from 0.
    pub row_number: u32,
    /// The forward's receipt id, if known.
    pub ingest_id: Option<String>,
    /// Reason name without the `QUARANTINE_REASON_` prefix, for example `NO_PARSER`.
    pub reason: String,
    /// Tenant, possibly empty.
    pub tenant_id: String,
    /// Device, possibly empty.
    pub device_id: String,
    /// Receive time in nanoseconds since the epoch, if valid.
    pub receive_time_nanos: Option<i64>,
    /// Length of the complete original line.
    pub raw_length: u64,
    /// True if the file holds only the first bytes of the line.
    pub truncated: bool,
    /// Where the complete line can be found.
    pub raw_archive_ref: String,
}

/// One written and published quarantine file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantineFile {
    /// Path under the quarantine root, `YYYY/MM/DD/<name>.parquet`.
    pub relative_path: String,
    /// SHA-256 of the file.
    pub sha256: String,
    /// Size in bytes.
    pub size_bytes: u64,
    /// Every record, in file order.
    pub records: Vec<RecordMeta>,
}

fn io(context: &str, path: &Path, e: impl std::fmt::Display) -> SegmentError {
    SegmentError::Io(format!("{context} {}: {e}", path.display()))
}

fn format_error(message: impl Into<String>) -> SegmentError {
    SegmentError::Format(message.into())
}

/// The reason's name, for example `NO_PARSER`.
#[must_use]
pub fn reason_name(code: i32) -> String {
    QuarantineReason::try_from(code).map_or_else(
        |_| format!("UNKNOWN_{code}"),
        |r| {
            r.as_str_name()
                .trim_start_matches("QUARANTINE_REASON_")
                .to_owned()
        },
    )
}

fn schema() -> SchemaRef {
    let text = |name: &str| Field::new(name, DataType::Utf8, false);
    Arc::new(Schema::new(vec![
        text("quarantine_id"),
        text("ingest_id"),
        text("tenant_id"),
        Field::new("schema_version", DataType::UInt32, false),
        Field::new(
            "receive_time_utc",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            true,
        ),
        text("device_id"),
        text("source_address"),
        text("collector_id"),
        Field::new("vendor", DataType::Int32, false),
        text("parser_id"),
        text("parser_version"),
        Field::new("reason_code", DataType::Int32, false),
        text("reason"),
        text("reason_detail"),
        Field::new("raw_payload", DataType::Binary, false),
        Field::new("raw_payload_truncated", DataType::Boolean, false),
        Field::new("raw_length", DataType::UInt64, false),
        text("raw_archive_ref"),
        text("ingest_stream"),
        Field::new("ingest_position", DataType::UInt64, false),
        text("kafka_topic"),
        Field::new("kafka_partition", DataType::Int32, false),
        Field::new("kafka_offset", DataType::Int64, false),
    ]))
}

fn batch(records: &[StoredRecord]) -> Result<RecordBatch, SegmentError> {
    let strings = |f: &dyn Fn(&StoredRecord) -> &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(records.iter().map(f)))
    };
    let reference = |r: &StoredRecord| r.record.ingest_ref.clone().unwrap_or_default();
    let columns: Vec<ArrayRef> = vec![
        strings(&|r| &r.record.quarantine_id),
        strings(&|r| &r.record.ingest_id),
        strings(&|r| &r.record.tenant_id),
        Arc::new(UInt32Array::from_iter_values(
            records.iter().map(|r| r.record.schema_version),
        )),
        Arc::new(
            TimestampNanosecondArray::from(
                records
                    .iter()
                    .map(|r| r.record.receive_time_utc.as_ref().map(to_nanos))
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        strings(&|r| &r.record.device_id),
        strings(&|r| &r.record.source_address),
        strings(&|r| &r.record.collector_id),
        Arc::new(Int32Array::from_iter_values(
            records.iter().map(|r| r.record.vendor),
        )),
        strings(&|r| &r.record.parser_id),
        strings(&|r| &r.record.parser_version),
        Arc::new(Int32Array::from_iter_values(
            records.iter().map(|r| r.record.reason),
        )),
        Arc::new(StringArray::from_iter_values(
            records.iter().map(|r| reason_name(r.record.reason)),
        )),
        strings(&|r| &r.record.reason_detail),
        Arc::new(BinaryArray::from_iter_values(
            records.iter().map(|r| r.record.raw_payload.as_slice()),
        )),
        Arc::new(BooleanArray::from(
            records
                .iter()
                .map(|r| r.record.raw_payload_truncated)
                .collect::<Vec<_>>(),
        )),
        Arc::new(UInt64Array::from_iter_values(
            records.iter().map(|r| r.record.raw_length),
        )),
        strings(&|r| &r.record.raw_archive_ref),
        Arc::new(StringArray::from_iter_values(
            records.iter().map(|r| reference(r).stream),
        )),
        Arc::new(UInt64Array::from_iter_values(
            records.iter().map(|r| reference(r).position),
        )),
        strings(&|r| &r.topic),
        Arc::new(Int32Array::from_iter_values(
            records.iter().map(|r| r.partition),
        )),
        Arc::new(Int64Array::from_iter_values(
            records.iter().map(|r| r.offset),
        )),
    ];
    RecordBatch::try_new(schema(), columns)
        .map_err(|e| format_error(format!("quarantine batch: {e}")))
}

fn meta(record: &StoredRecord, row_number: u32) -> RecordMeta {
    let r = &record.record;
    RecordMeta {
        quarantine_id: r.quarantine_id.clone(),
        row_number,
        ingest_id: (!r.ingest_id.is_empty()).then(|| r.ingest_id.clone()),
        reason: reason_name(r.reason),
        tenant_id: r.tenant_id.clone(),
        device_id: r.device_id.clone(),
        receive_time_nanos: r.receive_time_utc.as_ref().map(to_nanos),
        raw_length: r.raw_length,
        truncated: r.raw_payload_truncated,
        raw_archive_ref: r.raw_archive_ref.clone(),
    }
}

fn private_dir(path: &Path) -> Result<(), SegmentError> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)
        .map_err(|e| io("cannot create", path, e))
}

fn sync_dir(dir: &Path) -> Result<(), SegmentError> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| io("cannot sync directory", dir, e))
}

/// Writes `records` as one quarantine file under `root` and publishes it. `name` must be unique, for example
/// the writer id and the first Kafka position. `day` is `YYYY/MM/DD`, normally the UTC date of the write.
/// The file is fully written and synced before it appears under its final name.
///
/// # Errors
/// Fails on an empty batch, an invalid name, or any write or sync failure. A failure leaves at most a file in
/// `.inprogress/`, which is never read.
pub fn write_file(
    root: &Path,
    day: &str,
    name: &str,
    writer_id: &str,
    records: &[StoredRecord],
) -> Result<QuarantineFile, SegmentError> {
    if records.is_empty() {
        return Err(SegmentError::Usage("an empty quarantine batch".to_owned()));
    }
    let valid_day = day.len() == 10
        && day.bytes().enumerate().all(|(i, b)| {
            if i == 4 || i == 7 {
                b == b'/'
            } else {
                b.is_ascii_digit()
            }
        });
    let valid_name = !name.is_empty()
        && name.len() <= 190
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b));
    if !valid_day || !valid_name {
        return Err(SegmentError::Usage(format!(
            "invalid quarantine file name {day}/{name}"
        )));
    }
    let temp_dir = root.join(INPROGRESS_DIR);
    let final_dir = root.join(day);
    private_dir(&temp_dir)?;
    private_dir(&final_dir)?;
    let file_name = format!("{name}.parquet");
    let temp_path = temp_dir.join(&file_name);
    let final_path = final_dir.join(&file_name);
    if final_path.exists() {
        return Err(SegmentError::Usage(format!(
            "{} already exists",
            final_path.display()
        )));
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temp_path)
        .map_err(|e| io("cannot create", &temp_path, e))?;
    let sync_handle = file
        .try_clone()
        .map_err(|e| io("cannot open", &temp_path, e))?;
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(3).map_err(|e| format_error(e.to_string()))?,
        ))
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .set_key_value_metadata(Some(vec![
            KeyValue::new(
                "isp.quarantine_format_version".to_owned(),
                QUARANTINE_FORMAT_VERSION.to_string(),
            ),
            KeyValue::new("isp.writer_id".to_owned(), writer_id.to_owned()),
            KeyValue::new("isp.record_count".to_owned(), records.len().to_string()),
        ]))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema(), Some(properties))
        .map_err(|e| format_error(format!("cannot start {}: {e}", temp_path.display())))?;
    for chunk in records.chunks(ROW_GROUP_ROWS) {
        writer
            .write(&batch(chunk)?)
            .map_err(|e| io("cannot write", &temp_path, e))?;
    }
    writer
        .close()
        .map_err(|e| io("cannot finish", &temp_path, e))?;
    sync_handle
        .sync_all()
        .map_err(|e| io("cannot sync", &temp_path, e))?;
    fs::rename(&temp_path, &final_path).map_err(|e| io("cannot publish", &final_path, e))?;
    sync_dir(&final_dir)?;
    sync_dir(&temp_dir)?;
    let size_bytes = fs::metadata(&final_path)
        .map_err(|e| io("cannot stat", &final_path, e))?
        .len();
    Ok(QuarantineFile {
        relative_path: format!("{day}/{file_name}"),
        sha256: sha256_file(&final_path)?,
        size_bytes,
        records: records
            .iter()
            .zip(0u32..)
            .map(|(r, row)| meta(r, row))
            .collect(),
    })
}

fn column<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T, SegmentError> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| format_error(format!("quarantine file lacks column {name}")))
}

fn timestamp(nanos: i64) -> pbjson_types::Timestamp {
    pbjson_types::Timestamp {
        seconds: nanos.div_euclid(NANOS),
        nanos: i32::try_from(nanos.rem_euclid(NANOS)).unwrap_or(0),
    }
}

/// Reads every record of a quarantine file, in file order.
///
/// # Errors
/// Fails if the file cannot be read or is not a quarantine file of a known version.
pub fn read_file(path: &Path) -> Result<Vec<StoredRecord>, SegmentError> {
    let file = File::open(path).map_err(|e| io("cannot open", path, e))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|e| format_error(format!("{} is not a quarantine file: {e}", path.display())))?;
    let version = builder
        .metadata()
        .file_metadata()
        .key_value_metadata()
        .and_then(|kv| {
            kv.iter()
                .find(|k| k.key == "isp.quarantine_format_version")
                .and_then(|k| k.value.clone())
        });
    if version.as_deref() != Some("1") {
        return Err(format_error(format!(
            "{} has quarantine format version {version:?}, expected 1",
            path.display()
        )));
    }
    let reader = builder
        .build()
        .map_err(|e| format_error(format!("cannot read {}: {e}", path.display())))?;
    let mut out = Vec::new();
    for batch in reader {
        let batch =
            batch.map_err(|e| format_error(format!("cannot read {}: {e}", path.display())))?;
        let text = |name| column::<StringArray>(&batch, name);
        let (id, ingest, tenant) = (
            text("quarantine_id")?,
            text("ingest_id")?,
            text("tenant_id")?,
        );
        let (device, source, collector) = (
            text("device_id")?,
            text("source_address")?,
            text("collector_id")?,
        );
        let (parser, version, detail) = (
            text("parser_id")?,
            text("parser_version")?,
            text("reason_detail")?,
        );
        let (archive, stream, topic) = (
            text("raw_archive_ref")?,
            text("ingest_stream")?,
            text("kafka_topic")?,
        );
        let schema_version = column::<UInt32Array>(&batch, "schema_version")?;
        let receive = column::<TimestampNanosecondArray>(&batch, "receive_time_utc")?;
        let vendor = column::<Int32Array>(&batch, "vendor")?;
        let reason = column::<Int32Array>(&batch, "reason_code")?;
        let payload = column::<BinaryArray>(&batch, "raw_payload")?;
        let truncated = column::<BooleanArray>(&batch, "raw_payload_truncated")?;
        let length = column::<UInt64Array>(&batch, "raw_length")?;
        let position = column::<UInt64Array>(&batch, "ingest_position")?;
        let partition = column::<Int32Array>(&batch, "kafka_partition")?;
        let offset = column::<Int64Array>(&batch, "kafka_offset")?;
        for i in 0..batch.num_rows() {
            out.push(StoredRecord {
                record: QuarantineRecord {
                    quarantine_id: id.value(i).to_owned(),
                    tenant_id: tenant.value(i).to_owned(),
                    schema_version: schema_version.value(i),
                    receive_time_utc: (!receive.is_null(i)).then(|| timestamp(receive.value(i))),
                    device_id: device.value(i).to_owned(),
                    source_address: source.value(i).to_owned(),
                    collector_id: collector.value(i).to_owned(),
                    vendor: vendor.value(i),
                    parser_id: parser.value(i).to_owned(),
                    parser_version: version.value(i).to_owned(),
                    reason: reason.value(i),
                    reason_detail: detail.value(i).to_owned(),
                    raw_payload: payload.value(i).to_vec(),
                    raw_payload_truncated: truncated.value(i),
                    raw_length: length.value(i),
                    raw_archive_ref: archive.value(i).to_owned(),
                    ingest_ref: Some(IngestRef {
                        stream: stream.value(i).to_owned(),
                        position: position.value(i),
                    }),
                    ingest_id: ingest.value(i).to_owned(),
                },
                topic: topic.value(i).to_owned(),
                partition: partition.value(i),
                offset: offset.value(i),
            });
        }
    }
    Ok(out)
}

/// Checks a stored file against its catalog row: size, SHA-256 and row count.
///
/// # Errors
/// `Verification` if anything differs, so the file is not trusted.
pub fn verify_file(root: &Path, file: &QuarantineFile) -> Result<(), SegmentError> {
    let path: PathBuf = root.join(&file.relative_path);
    let fail = |what: String| SegmentError::Verification(format!("{}: {what}", path.display()));
    let size = fs::metadata(&path)
        .map_err(|e| fail(format!("missing: {e}")))?
        .len();
    if size != file.size_bytes {
        return Err(fail(format!(
            "{size} bytes, the catalog says {}",
            file.size_bytes
        )));
    }
    let sha256 = sha256_file(&path)?;
    if sha256 != file.sha256 {
        return Err(fail("checksum differs from the catalog".to_owned()));
    }
    let rows = read_file(&path)?.len();
    if rows != file.records.len() {
        return Err(fail(format!(
            "{rows} rows, the catalog says {}",
            file.records.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    fn record(n: u64, reason: QuarantineReason) -> StoredRecord {
        StoredRecord {
            record: QuarantineRecord {
                quarantine_id: format!("kafka:raw.syslog:topic-id/3@{n}"),
                tenant_id: "tenant-example".to_owned(),
                schema_version: 1,
                receive_time_utc: Some(pbjson_types::Timestamp {
                    seconds: 1_800_000_000 + i64::try_from(n).expect("small"),
                    nanos: 123_456_789,
                }),
                device_id: "dev-e2e-r1".to_owned(),
                source_address: "192.0.2.10".to_owned(),
                collector_id: "collector-1".to_owned(),
                vendor: 1,
                parser_id: String::new(),
                parser_version: String::new(),
                reason: reason as i32,
                reason_detail: "fictional detail".to_owned(),
                // Not valid UTF-8 on purpose: the bytes must come back exactly.
                raw_payload: vec![b'<', b'1', b'3', b'4', b'>', 0xff, 0xfe, b'x'],
                raw_payload_truncated: n.is_multiple_of(2),
                raw_length: 8 + n,
                raw_archive_ref: format!("archive/2027/01/15/08/00@{n}"),
                ingest_ref: Some(IngestRef {
                    stream: "kafka:raw.syslog:topic-id/3".to_owned(),
                    position: n,
                }),
                ingest_id: format!("{n:032x}"),
            },
            topic: "quarantine.events".to_owned(),
            partition: 3,
            offset: i64::try_from(n).expect("small") * 10,
        }
    }

    fn root(test: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("isp-quarantine-{test}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn a_file_keeps_every_field_and_the_exact_bytes() {
        let dir = root("roundtrip");
        let records: Vec<StoredRecord> = (0..5)
            .map(|n| {
                record(
                    n,
                    if n == 4 {
                        QuarantineReason::UnknownDevice
                    } else {
                        QuarantineReason::NoParser
                    },
                )
            })
            .collect();
        let stored = write_file(&dir, "2027/01/15", "qs0-3-0", "qs0", &records).expect("write");
        assert_eq!(stored.relative_path, "2027/01/15/qs0-3-0.parquet");
        assert_eq!(stored.records.len(), 5);
        assert_eq!(stored.records[0].reason, "NO_PARSER");
        assert_eq!(stored.records[4].reason, "UNKNOWN_DEVICE");
        assert_eq!(
            stored.records[2].ingest_id.as_deref(),
            Some("00000000000000000000000000000002")
        );
        let read = read_file(&dir.join(&stored.relative_path)).expect("read");
        assert_eq!(read, records);
        verify_file(&dir, &stored).expect("verified");
        let mode = |p: &Path| fs::metadata(p).expect("stat").permissions().mode() & 0o777;
        assert_eq!(mode(&dir.join(&stored.relative_path)), 0o600);
        assert_eq!(mode(&dir.join("2027/01/15")), 0o700);
        assert!(
            fs::read_dir(dir.join(INPROGRESS_DIR))
                .expect("inprogress")
                .next()
                .is_none()
        );
        fs::remove_dir_all(&dir).expect("clean");
    }

    #[test]
    fn a_damaged_or_mismatched_file_is_never_trusted() {
        let dir = root("damaged");
        let records: Vec<StoredRecord> = (0..3)
            .map(|n| record(n, QuarantineReason::NoParser))
            .collect();
        let stored = write_file(&dir, "2027/01/15", "qs0-3-0", "qs0", &records).expect("write");
        let path = dir.join(&stored.relative_path);
        let mut wrong_rows = stored.clone();
        wrong_rows.records.pop();
        assert!(matches!(
            verify_file(&dir, &wrong_rows),
            Err(SegmentError::Verification(_))
        ));
        let mut bytes = fs::read(&path).expect("read");
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xff;
        fs::write(&path, &bytes).expect("damage");
        assert!(matches!(
            verify_file(&dir, &stored),
            Err(SegmentError::Verification(_))
        ));
        fs::write(&path, &bytes[..middle]).expect("cut");
        assert!(verify_file(&dir, &stored).is_err());
        assert!(read_file(&path).is_err());
        fs::remove_dir_all(&dir).expect("clean");
    }

    #[test]
    fn names_and_batches_are_checked_and_nothing_is_overwritten() {
        let dir = root("names");
        let one = vec![record(1, QuarantineReason::NoParser)];
        assert!(write_file(&dir, "2027/01/15", "qs0-1", "qs0", &[]).is_err());
        assert!(write_file(&dir, "2027-01-15", "qs0-1", "qs0", &one).is_err());
        assert!(write_file(&dir, "2027/01/15", "../escape", "qs0", &one).is_err());
        write_file(&dir, "2027/01/15", "qs0-1", "qs0", &one).expect("first");
        assert!(
            write_file(&dir, "2027/01/15", "qs0-1", "qs0", &one).is_err(),
            "never overwritten"
        );
        fs::remove_dir_all(&dir).expect("clean");
    }
}
