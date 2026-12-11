//! The windowing segment writer.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use arrow_schema::SchemaRef;
use common::SCHEMA_VERSION;
use common::canonical::v1::{CanonicalEvent, EventType};
use common::validation::{ValidationLimits, validate_event};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::{KeyValue, SortingColumn};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use serde::Serialize;

use crate::SegmentError;
use crate::manifest::{
    INPROGRESS_DIR, InputRange, MANIFEST_SUFFIX, Manifest, inspect_parquet, page_index_region,
    sha256_file,
};
use crate::schema::{self, SEGMENT_FORMAT_VERSION, SORT_COLUMNS, segment_schema, to_nanos};

const NANOS: i64 = 1_000_000_000;
/// Rough per-row overhead of the non-raw fields, for the memory bound.
const ROW_OVERHEAD_BYTES: usize = 900;
const MAX_INPUT_RANGES: usize = 4096;
const MAX_SEQUENCE_RETRIES: u64 = 1_000_000;

/// Mode of a published segment file: the shared read group may read it (ADR 0030, decision 6).
/// Manifests, temporary directories and the root stay private.
pub const SEGMENT_FILE_MODE: u32 = 0o640;
/// Mode of the partition directories that hold published segments.
pub const PARTITION_DIR_MODE: u32 = 0o750;

/// Writer settings (`segments` and `ingest` sections of the platform config).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentConfig {
    /// Root directory for published segments.
    pub out_dir: PathBuf,
    /// Writer id used in file names.
    pub writer_id: String,
    /// Event-time window: 1, 5 or 15 minutes.
    pub window_minutes: u32,
    /// Rotate a file at this compressed size.
    pub target_file_bytes: u64,
    /// Files never exceed this compressed size.
    pub max_file_bytes: u64,
    /// Zstd level.
    pub zstd_level: i32,
    /// Row-group limit in rows.
    pub max_batch_events: usize,
    /// Row-group limit in approximate memory.
    pub max_batch_bytes: usize,
    /// Limit on all buffered rows, in approximate memory.
    pub max_buffered_bytes: usize,
    /// Limit on windows held open at once.
    pub max_open_windows: usize,
    /// How long a window stays open past its end (ADR 0011).
    pub allowed_lateness_seconds: i64,
    /// Limit on all output bytes.
    pub max_total_bytes: u64,
    /// Limit on message size, for validation.
    pub max_message_bytes: usize,
    /// Mark segments so that only a checkpoint transaction may register them (ADR 0021).
    pub checkpointed: bool,
    /// Rows per data page at most (ADR 0012): small pages let a lookup decode few rows through the page index.
    pub data_page_rows: usize,
}

/// Bounds of [`SegmentConfig::data_page_rows`].
pub const DATA_PAGE_ROWS: std::ops::RangeInclusive<usize> = 128..=100_000;
/// Default of [`SegmentConfig::data_page_rows`] (ADR 0012, measured in part 2.2a2b).
pub const DEFAULT_DATA_PAGE_ROWS: usize = 1_024;
/// Rows the Parquet writer takes at a time; a page can end only between such batches.
const WRITE_BATCH_ROWS: usize = 1_024;

impl SegmentConfig {
    /// Defaults from `configs/platform.example.yaml`.
    #[must_use]
    pub fn new(out_dir: PathBuf) -> Self {
        Self {
            out_dir,
            writer_id: "w1".to_owned(),
            window_minutes: 5,
            target_file_bytes: 384 * 1024 * 1024,
            max_file_bytes: 512 * 1024 * 1024,
            zstd_level: 3,
            max_batch_events: 50_000,
            max_batch_bytes: 64 * 1024 * 1024,
            max_buffered_bytes: 256 * 1024 * 1024,
            max_open_windows: 64,
            allowed_lateness_seconds: 300,
            max_total_bytes: 100 * 1024 * 1024 * 1024,
            max_message_bytes: 8192,
            checkpointed: false,
            data_page_rows: DEFAULT_DATA_PAGE_ROWS,
        }
    }

    fn validate(&self) -> Result<(), SegmentError> {
        let usage = |m: &str| Err(SegmentError::Usage(m.to_owned()));
        if ![1, 5, 15].contains(&self.window_minutes) {
            return usage("window must be 1, 5 or 15 minutes");
        }
        let id = self.writer_id.as_bytes();
        if id.is_empty()
            || id.len() > 32
            || !id
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        {
            return usage("writer id must be 1-32 lowercase letters or digits");
        }
        if !(1..=22).contains(&self.zstd_level) {
            return usage("zstd level must be between 1 and 22");
        }
        if self.target_file_bytes == 0 || self.target_file_bytes > self.max_file_bytes {
            return usage("target file size must be positive and at most the maximum");
        }
        if self.target_file_bytes + self.max_batch_bytes as u64 > self.max_file_bytes {
            return usage("target file size plus one batch must fit in the maximum file size");
        }
        if self.max_batch_events == 0 || self.max_batch_bytes == 0 {
            return usage("batch limits must be positive");
        }
        if self.max_buffered_bytes < self.max_batch_bytes {
            return usage("buffer limit must be at least one batch");
        }
        if self.max_open_windows == 0 {
            return usage("at least one open window is required");
        }
        if !(0..=86_400).contains(&self.allowed_lateness_seconds) {
            return usage("allowed lateness must be between 0 and 86400 seconds");
        }
        if !DATA_PAGE_ROWS.contains(&self.data_page_rows) {
            return usage("data page rows must be between 128 and 100000");
        }
        Ok(())
    }
}

/// What a writer run produced.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct WriteSummary {
    /// Events accepted by `push`.
    pub rows_received: u64,
    /// Rows in published segments.
    pub rows_written: u64,
    /// Rows in late-data segments.
    pub late_rows: u64,
    /// Published segments.
    pub segments: u64,
    /// Published late-data segments.
    pub late_segments: u64,
    /// Row groups written.
    pub row_groups: u64,
    /// Total Parquet bytes.
    pub parquet_bytes: u64,
    /// Original log bytes in those rows, including one newline per line.
    pub raw_log_bytes: u64,
    /// Smallest file.
    pub file_bytes_min: u64,
    /// Largest file.
    pub file_bytes_max: u64,
    /// Compressed bytes per column.
    pub column_bytes: BTreeMap<String, u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WindowKey {
    window_start: i64,
    tenant_id: String,
    event_type: i32,
    late: bool,
}

struct OpenFile {
    writer: ArrowWriter<File>,
    sync_handle: File,
    temp_path: PathBuf,
    rows: u64,
    time_min: i64,
    time_max: i64,
    raw_log_bytes: u64,
    parsers: BTreeSet<String>,
    ranges: BTreeMap<String, InputRange>,
}

#[derive(Default)]
struct OpenSegment {
    buffer: Vec<CanonicalEvent>,
    buffered_bytes: usize,
    file: Option<OpenFile>,
    last_watermark: i64,
}

/// A point in the publication protocol where a test can simulate a crash.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FailPoint {
    AfterRowGroup,
    AfterSync,
    AfterChecksum,
    AfterParquetLinked,
    BeforeManifestLink,
}

/// Told about each segment right after it is durably published, for example to register it in
/// the catalog. A failure stops the writer, and the segment stays on disk for reconciliation.
pub trait PublishSink: Send {
    /// Handles one published segment.
    ///
    /// # Errors
    /// Returns [`SegmentError::Catalog`] if the segment could not be recorded.
    fn published(&mut self, manifest_path: &Path, manifest: &Manifest) -> Result<(), SegmentError>;
}

/// Writes events into windowed, crash-safe Parquet segments.
pub struct SegmentWriter {
    config: SegmentConfig,
    limits: ValidationLimits,
    schema: SchemaRef,
    inprogress: PathBuf,
    open: BTreeMap<WindowKey, OpenSegment>,
    buffered_bytes: usize,
    watermark: i64,
    next_sequence: u64,
    temp_counter: u64,
    summary: WriteSummary,
    sink: Option<Box<dyn PublishSink>>,
    #[cfg(test)]
    pub(crate) failpoint: Option<FailPoint>,
}

fn io(context: &str, path: &Path, e: impl std::fmt::Display) -> SegmentError {
    SegmentError::Io(format!("{context} {}: {e}", path.display()))
}

fn sync_dir(dir: &Path) -> Result<(), SegmentError> {
    File::open(dir)
        .and_then(|d| d.sync_all())
        .map_err(|e| io("cannot sync directory", dir, e))
}

fn event_type_name(value: i32) -> String {
    EventType::try_from(value).map_or_else(
        |_| format!("type_{value}"),
        |t| {
            t.as_str_name()
                .trim_start_matches("EVENT_TYPE_")
                .to_ascii_lowercase()
        },
    )
}

fn estimated_bytes(e: &CanonicalEvent) -> usize {
    ROW_OVERHEAD_BYTES + e.raw_message.len() + e.input_interface.len() + e.subscriber_ref.len()
}

fn seconds(t: Option<&pbjson_types::Timestamp>) -> Result<i64, SegmentError> {
    t.map(|t| t.seconds)
        .ok_or_else(|| SegmentError::InvalidEvent("event has no timestamp".to_owned()))
}

impl SegmentWriter {
    /// Creates a writer and its `.inprogress` directory.
    ///
    /// # Errors
    /// Fails on an invalid configuration or unusable output directory.
    pub fn new(config: SegmentConfig) -> Result<Self, SegmentError> {
        config.validate()?;
        // A missing root is created private. Who else may read it is the operator's choice: on
        // the server Ansible makes it group `isp-data-read`, mode 2750 (ADR 0030, decision 6).
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&config.out_dir)
            .map_err(|e| io("cannot create", &config.out_dir, e))?;
        let inprogress = config.out_dir.join(INPROGRESS_DIR);
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&inprogress)
            .map_err(|e| io("cannot create", &inprogress, e))?;
        let limits = ValidationLimits {
            max_message_bytes: config.max_message_bytes,
            quarantine_payload_limit_bytes: config.max_message_bytes,
        };
        Ok(Self {
            config,
            limits,
            schema: segment_schema()?,
            inprogress,
            open: BTreeMap::new(),
            buffered_bytes: 0,
            watermark: i64::MIN,
            next_sequence: 1,
            temp_counter: 0,
            summary: WriteSummary::default(),
            sink: None,
            #[cfg(test)]
            failpoint: None,
        })
    }

    /// Notifies `sink` after each publication.
    #[must_use]
    pub fn with_sink(mut self, sink: Box<dyn PublishSink>) -> Self {
        self.sink = Some(sink);
        self
    }

    fn window_seconds(&self) -> i64 {
        i64::from(self.config.window_minutes) * 60
    }

    fn is_closed(&self, window_start: i64) -> bool {
        window_start + self.window_seconds() + self.config.allowed_lateness_seconds
            <= self.watermark
    }

    #[cfg(test)]
    fn crash_at(&self, point: FailPoint) -> Result<(), SegmentError> {
        if self.failpoint == Some(point) {
            return Err(SegmentError::InjectedCrash(format!("{point:?}")));
        }
        Ok(())
    }

    /// Adds one event. It is never dropped: an event for a closed window goes to a late segment.
    ///
    /// # Errors
    /// Fails on an invalid event, an I/O error, or when the output limit is reached.
    pub fn push(&mut self, event: CanonicalEvent) -> Result<(), SegmentError> {
        if let Err(violations) = validate_event(&event, &self.limits) {
            let first = violations
                .first()
                .map_or_else(String::new, ToString::to_string);
            return Err(SegmentError::InvalidEvent(format!(
                "invalid event ({first})"
            )));
        }
        let event_time = seconds(event.event_time_utc.as_ref())?;
        let receive_time = seconds(event.receive_time_utc.as_ref())?;

        // A router with a fast clock must not close windows for everyone else.
        let previous = self.watermark;
        self.watermark = self.watermark.max(event_time.min(receive_time));

        let window_start = event_time.div_euclid(self.window_seconds()) * self.window_seconds();
        let key = WindowKey {
            window_start,
            tenant_id: event.tenant_id.clone(),
            event_type: event.event_type,
            late: self.is_closed(window_start),
        };
        let size = estimated_bytes(&event);
        let watermark = self.watermark;
        let segment = self.open.entry(key.clone()).or_default();
        segment.buffer.push(event);
        segment.buffered_bytes += size;
        segment.last_watermark = watermark;
        let flush_now = segment.buffer.len() >= self.config.max_batch_events
            || segment.buffered_bytes >= self.config.max_batch_bytes;
        self.buffered_bytes += size;
        self.summary.rows_received += 1;

        if flush_now {
            self.flush_buffer(&key)?;
        }
        while self.buffered_bytes > self.config.max_buffered_bytes {
            let Some(largest) = self
                .open
                .iter()
                .max_by_key(|(_, s)| s.buffered_bytes)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            self.flush_buffer(&largest)?;
        }
        if self.watermark != previous {
            self.close_expired()?;
        }
        while self.open.len() > self.config.max_open_windows {
            let Some(oldest) = self.open.keys().next().cloned() else {
                break;
            };
            self.close_segment(&oldest)?;
        }
        Ok(())
    }

    fn close_expired(&mut self) -> Result<(), SegmentError> {
        let expired: Vec<WindowKey> = self
            .open
            .iter()
            .filter(|(key, segment)| {
                if key.late {
                    segment.last_watermark + self.config.allowed_lateness_seconds <= self.watermark
                } else {
                    self.is_closed(key.window_start)
                }
            })
            .map(|(key, _)| key.clone())
            .collect();
        for key in expired {
            self.close_segment(&key)?;
        }
        Ok(())
    }

    fn close_segment(&mut self, key: &WindowKey) -> Result<(), SegmentError> {
        self.flush_buffer(key)?;
        if let Some(mut segment) = self.open.remove(key)
            && let Some(file) = segment.file.take()
        {
            self.publish(key, file)?;
        }
        Ok(())
    }

    fn writer_properties(&self, key: &WindowKey) -> Result<WriterProperties, SegmentError> {
        let level = ZstdLevel::try_new(self.config.zstd_level)
            .map_err(|e| SegmentError::Usage(format!("invalid zstd level: {e}")))?;
        let mut sorting = Vec::with_capacity(SORT_COLUMNS.len());
        for name in SORT_COLUMNS {
            let index = self
                .schema
                .index_of(name)
                .map_err(|e| SegmentError::Format(e.to_string()))?;
            sorting.push(SortingColumn {
                column_idx: i32::try_from(index)
                    .map_err(|_| SegmentError::Format("too many columns".to_owned()))?,
                descending: false,
                nulls_first: false,
            });
        }
        let metadata = vec![
            KeyValue::new(
                "isp.segment_format_version".to_owned(),
                SEGMENT_FORMAT_VERSION.to_string(),
            ),
            KeyValue::new("isp.schema_version".to_owned(), SCHEMA_VERSION.to_string()),
            KeyValue::new("isp.tenant_id".to_owned(), key.tenant_id.clone()),
            KeyValue::new("isp.event_type".to_owned(), event_type_name(key.event_type)),
            KeyValue::new(
                "isp.window_start_seconds".to_owned(),
                key.window_start.to_string(),
            ),
            KeyValue::new(
                "isp.window_minutes".to_owned(),
                self.config.window_minutes.to_string(),
            ),
            KeyValue::new("isp.late".to_owned(), key.late.to_string()),
            KeyValue::new("isp.writer_id".to_owned(), self.config.writer_id.clone()),
        ];
        Ok(WriterProperties::builder()
            .set_compression(Compression::ZSTD(level))
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_max_row_group_row_count(Some(self.config.max_batch_events.max(1)))
            .set_sorting_columns(Some(sorting))
            .set_column_dictionary_enabled(ColumnPath::from("raw_message"), false)
            .set_column_dictionary_enabled(ColumnPath::from("ingest_position"), false)
            .set_column_encoding(
                ColumnPath::from("ingest_position"),
                Encoding::DELTA_BINARY_PACKED,
            )
            // ADR 0012: a lookup reads `public_port` page by page; a dictionary page would be read with each.
            .set_column_dictionary_enabled(ColumnPath::from("public_port"), false)
            .set_column_encoding(
                ColumnPath::from("public_port"),
                Encoding::DELTA_BINARY_PACKED,
            )
            .set_data_page_row_count_limit(self.config.data_page_rows)
            .set_write_batch_size(self.config.data_page_rows.min(WRITE_BATCH_ROWS))
            .set_key_value_metadata(Some(metadata))
            .build())
    }

    fn open_file(&mut self, key: &WindowKey) -> Result<OpenFile, SegmentError> {
        self.temp_counter += 1;
        let temp_path = self.inprogress.join(format!(
            "{}-{}-{:06}.parquet.tmp",
            self.config.writer_id,
            std::process::id(),
            self.temp_counter
        ));
        // Group-readable so `isp-search` can read the published file through the shared read
        // group (ADR 0030, decision 6). Until then it sits in `.inprogress`, which is private.
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(SEGMENT_FILE_MODE)
            .open(&temp_path)
            .map_err(|e| io("cannot create", &temp_path, e))?;
        let sync_handle = file
            .try_clone()
            .map_err(|e| io("cannot open", &temp_path, e))?;
        let properties = self.writer_properties(key)?;
        let writer = ArrowWriter::try_new(file, self.schema.clone(), Some(properties))
            .map_err(|e| SegmentError::Format(format!("cannot start Parquet file: {e}")))?;
        Ok(OpenFile {
            writer,
            sync_handle,
            temp_path,
            rows: 0,
            time_min: i64::MAX,
            time_max: i64::MIN,
            raw_log_bytes: 0,
            parsers: BTreeSet::new(),
            ranges: BTreeMap::new(),
        })
    }

    fn open_file_bytes(&self) -> u64 {
        self.open
            .values()
            .filter_map(|s| s.file.as_ref())
            .map(|f| f.writer.bytes_written() as u64)
            .sum()
    }

    /// Sorts the buffered rows by the v2 key and writes them as one row group.
    fn flush_buffer(&mut self, key: &WindowKey) -> Result<(), SegmentError> {
        let Some(mut segment) = self.open.remove(key) else {
            return Ok(());
        };
        let result = self.flush_segment(key, &mut segment);
        self.open.insert(key.clone(), segment);
        result
    }

    fn flush_segment(
        &mut self,
        key: &WindowKey,
        segment: &mut OpenSegment,
    ) -> Result<(), SegmentError> {
        if segment.buffer.is_empty() {
            return Ok(());
        }
        let mut rows = std::mem::take(&mut segment.buffer);
        self.buffered_bytes = self.buffered_bytes.saturating_sub(segment.buffered_bytes);
        segment.buffered_bytes = 0;
        // Stable: equal keys keep their arrival order.
        rows.sort_by_cached_key(schema::sort_key);

        let batch = schema::encode(&rows)?;
        if segment.file.is_none() {
            segment.file = Some(self.open_file(key)?);
        }
        let Some(file) = segment.file.as_mut() else {
            return Err(SegmentError::Format("no open file".to_owned()));
        };
        file.writer
            .write(&batch)
            .and_then(|()| file.writer.flush())
            .map_err(|e| SegmentError::Format(format!("cannot write row group: {e}")))?;
        for event in &rows {
            let time = event.event_time_utc.as_ref().map_or(0, to_nanos);
            file.time_min = file.time_min.min(time);
            file.time_max = file.time_max.max(time);
            file.rows += 1;
            file.raw_log_bytes += event.raw_message.len() as u64 + 1;
            if !file
                .parsers
                .iter()
                .any(|p| is_parser(p, &event.parser_id, &event.parser_version))
            {
                file.parsers
                    .insert(format!("{}@{}", event.parser_id, event.parser_version));
            }
            if let Some(reference) = &event.ingest_ref {
                if let Some(range) = file.ranges.get_mut(&reference.stream) {
                    range.first_position = range.first_position.min(reference.position);
                    range.last_position = range.last_position.max(reference.position);
                    range.rows += 1;
                } else if file.ranges.len() < MAX_INPUT_RANGES {
                    file.ranges.insert(
                        reference.stream.clone(),
                        InputRange {
                            stream: reference.stream.clone(),
                            first_position: reference.position,
                            last_position: reference.position,
                            rows: 1,
                        },
                    );
                }
            }
        }
        let file_bytes = file.writer.bytes_written() as u64;

        #[cfg(test)]
        self.crash_at(FailPoint::AfterRowGroup)?;

        let others = self.open_file_bytes();
        if self.summary.parquet_bytes + others + file_bytes > self.config.max_total_bytes {
            return Err(SegmentError::OutputLimit("output limit reached".to_owned()));
        }
        if file_bytes >= self.config.target_file_bytes
            && let Some(full) = segment.file.take()
        {
            self.publish(key, full)?;
        }
        Ok(())
    }

    fn final_dir(&self, key: &WindowKey) -> Result<PathBuf, SegmentError> {
        let t = jiff::Timestamp::from_second(key.window_start)
            .map_err(|e| SegmentError::Format(format!("invalid window: {e}")))?;
        let d = jiff::tz::Offset::UTC.to_datetime(t);
        Ok(self
            .config
            .out_dir
            .join(format!("tenant={}", key.tenant_id))
            .join(format!("event_type={}", event_type_name(key.event_type)))
            .join(format!("year={:04}", d.year()))
            .join(format!("month={:02}", d.month()))
            .join(format!("day={:02}", d.day()))
            .join(format!("hour={:02}", d.hour()))
            .join(format!(
                "window_start={:04}{:02}{:02}T{:02}{:02}",
                d.year(),
                d.month(),
                d.day(),
                d.hour(),
                d.minute()
            )))
    }

    /// Creates the partition directories and makes them durable. They are group-readable so
    /// `isp-search` can reach the segments (ADR 0030, decision 6). Their group comes from the
    /// root's set-group-ID bit; they are never `chmod`ed, which would clear that bit.
    fn create_final_dir(&self, dir: &Path) -> Result<(), SegmentError> {
        fs::DirBuilder::new()
            .recursive(true)
            .mode(PARTITION_DIR_MODE)
            .create(dir)
            .map_err(|e| io("cannot create", dir, e))?;
        for ancestor in dir.ancestors() {
            sync_dir(ancestor)?;
            if ancestor == self.config.out_dir {
                break;
            }
        }
        Ok(())
    }

    /// The publication protocol of spec 6.4. The manifest is the commit point.
    fn publish(&mut self, key: &WindowKey, file: OpenFile) -> Result<(), SegmentError> {
        let OpenFile {
            writer,
            sync_handle,
            temp_path,
            rows,
            time_min,
            time_max,
            raw_log_bytes,
            parsers,
            ranges,
        } = file;

        // 1. Finish the file and force it to stable storage.
        writer
            .close()
            .map_err(|e| SegmentError::Format(format!("cannot finish Parquet file: {e}")))?;
        sync_handle
            .sync_all()
            .map_err(|e| io("cannot sync", &temp_path, e))?;
        drop(sync_handle);
        #[cfg(test)]
        self.crash_at(FailPoint::AfterSync)?;

        // 2. Re-open and validate what is actually on disk.
        let facts = inspect_parquet(&temp_path)?;
        if facts.rows != rows || facts.time_min != time_min || facts.time_max != time_max {
            return Err(SegmentError::Verification(format!(
                "{}: file does not match what was written",
                temp_path.display()
            )));
        }
        let window_nanos = key.window_start.saturating_mul(NANOS);
        if time_min < window_nanos
            || time_max >= window_nanos.saturating_add(self.window_seconds() * NANOS)
        {
            return Err(SegmentError::Verification(format!(
                "{}: rows fall outside the window",
                temp_path.display()
            )));
        }

        // 3. Checksums: the whole file, and its page-index region (ADR 0012).
        let sha256 = sha256_file(&temp_path)?;
        let page_index = page_index_region(&temp_path)?;
        let size_bytes = fs::metadata(&temp_path)
            .map_err(|e| io("cannot read", &temp_path, e))?
            .len();
        #[cfg(test)]
        self.crash_at(FailPoint::AfterChecksum)?;

        // 4. Link the data file into place. A link never replaces an existing file.
        let dir = self.final_dir(key)?;
        self.create_final_dir(&dir)?;
        let prefix = if key.late { "late" } else { "part" };
        let mut attempts = 0;
        let (sequence, name) = loop {
            let sequence = self.next_sequence;
            self.next_sequence += 1;
            let name = format!("{prefix}-{}-{sequence:06}", self.config.writer_id);
            match fs::hard_link(&temp_path, dir.join(format!("{name}.parquet"))) {
                Ok(()) => break (sequence, name),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                    attempts += 1;
                    if attempts > MAX_SEQUENCE_RETRIES {
                        return Err(io("no free segment name in", &dir, e));
                    }
                }
                Err(e) => return Err(io("cannot publish into", &dir, e)),
            }
        };
        sync_dir(&dir)?;
        fs::remove_file(&temp_path).map_err(|e| io("cannot remove", &temp_path, e))?;
        sync_dir(&self.inprogress)?;
        #[cfg(test)]
        self.crash_at(FailPoint::AfterParquetLinked)?;

        // 5. Write the manifest. Its appearance is what publishes the segment.
        let start = jiff::Timestamp::from_second(key.window_start)
            .map_err(|e| SegmentError::Format(format!("invalid window: {e}")))?;
        let manifest = Manifest {
            segment_format_version: SEGMENT_FORMAT_VERSION,
            schema_version: SCHEMA_VERSION,
            file: format!("{name}.parquet"),
            sha256,
            size_bytes,
            row_count: rows,
            row_groups: facts.row_groups,
            tenant_id: key.tenant_id.clone(),
            event_type: event_type_name(key.event_type),
            window_start: start.to_string(),
            window_start_seconds: key.window_start,
            window_minutes: self.config.window_minutes,
            late: key.late,
            event_time_min_nanos: time_min,
            event_time_max_nanos: time_max,
            codec: "zstd".to_owned(),
            zstd_level: self.config.zstd_level,
            writer_id: self.config.writer_id.clone(),
            sequence,
            parser_versions: parsers.into_iter().collect(),
            input_ranges: ranges.into_values().collect(),
            raw_log_bytes,
            column_bytes: facts.column_bytes.clone(),
            checkpointed: self.config.checkpointed,
            page_index,
        };
        let manifest_temp = self.inprogress.join(format!("{name}{MANIFEST_SUFFIX}.tmp"));
        let json = serde_json::to_vec_pretty(&manifest)
            .map_err(|e| SegmentError::Format(format!("cannot serialize manifest: {e}")))?;
        let mut handle = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&manifest_temp)
            .map_err(|e| io("cannot create", &manifest_temp, e))?;
        handle
            .write_all(&json)
            .and_then(|()| handle.write_all(b"\n"))
            .and_then(|()| handle.sync_all())
            .map_err(|e| io("cannot write", &manifest_temp, e))?;
        drop(handle);
        #[cfg(test)]
        self.crash_at(FailPoint::BeforeManifestLink)?;

        let manifest_path = dir.join(format!("{name}{MANIFEST_SUFFIX}"));
        fs::hard_link(&manifest_temp, &manifest_path)
            .map_err(|e| io("cannot publish", &manifest_path, e))?;
        sync_dir(&dir)?;
        fs::remove_file(&manifest_temp).map_err(|e| io("cannot remove", &manifest_temp, e))?;
        sync_dir(&self.inprogress)?;

        let summary = &mut self.summary;
        summary.file_bytes_min = if summary.segments == 0 {
            size_bytes
        } else {
            summary.file_bytes_min.min(size_bytes)
        };
        summary.file_bytes_max = summary.file_bytes_max.max(size_bytes);
        summary.segments += 1;
        summary.rows_written += rows;
        summary.row_groups += facts.row_groups;
        summary.parquet_bytes += size_bytes;
        summary.raw_log_bytes += raw_log_bytes;
        if key.late {
            summary.late_segments += 1;
            summary.late_rows += rows;
        }
        for (column, bytes) in facts.column_bytes {
            *summary.column_bytes.entry(column).or_default() += bytes;
        }
        if let Some(sink) = self.sink.as_mut() {
            sink.published(&manifest_path, &manifest)?;
        }
        Ok(())
    }

    /// Publishes every open window now, so that all rows pushed so far are in published files.
    ///
    /// # Errors
    /// Fails on I/O or verification errors.
    pub fn checkpoint(&mut self) -> Result<(), SegmentError> {
        let keys: Vec<WindowKey> = self.open.keys().cloned().collect();
        for key in keys {
            self.close_segment(&key)?;
        }
        Ok(())
    }

    /// Rows accepted but not yet in a published file.
    #[must_use]
    pub fn unpublished_rows(&self) -> u64 {
        self.summary.rows_received - self.summary.rows_written
    }

    /// Totals so far.
    #[must_use]
    pub fn summary(&self) -> &WriteSummary {
        &self.summary
    }

    /// Flushes and publishes everything still open.
    ///
    /// # Errors
    /// Fails on I/O or verification errors.
    pub fn finish(mut self) -> Result<WriteSummary, SegmentError> {
        let keys: Vec<WindowKey> = self.open.keys().cloned().collect();
        for key in keys {
            self.close_segment(&key)?;
        }
        if self.summary.rows_written != self.summary.rows_received {
            return Err(SegmentError::Verification(format!(
                "received {} rows but published {}",
                self.summary.rows_received, self.summary.rows_written
            )));
        }
        Ok(self.summary)
    }

    /// Removes this writer's unpublished temp files after a handled error.
    pub fn abort(mut self) {
        for segment in self.open.values_mut() {
            if let Some(file) = segment.file.take() {
                let OpenFile {
                    writer, temp_path, ..
                } = file;
                drop(writer);
                let _ = fs::remove_file(temp_path);
            }
        }
    }
}

fn is_parser(entry: &str, id: &str, version: &str) -> bool {
    entry
        .split_once('@')
        .is_some_and(|(i, v)| i == id && v == version)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::manifest::{list_manifests, read_events, verify_segment};
    use common::canonical::v1::IngestRef;
    use pbjson_types::Timestamp;

    fn sandbox(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("segment-writer-{}-{name}", std::process::id()));
        if dir.exists() {
            fs::remove_dir_all(&dir).expect("clean");
        }
        dir
    }

    fn base_event() -> CanonicalEvent {
        let text = include_str!("../../../tests/fixtures/mikrotik/udp-snat-basic.expected.json");
        let v: serde_json::Value = serde_json::from_str(text).expect("fixture");
        serde_json::from_value(v["events"][0].clone()).expect("event")
    }

    /// 2026-11-18T19:20:00Z is on a 5-minute boundary.
    const T0: i64 = 1_795_029_600;

    fn event(position: u64, event_time: i64, receive_time: i64) -> CanonicalEvent {
        let mut e = base_event();
        e.event_time_utc = Some(Timestamp {
            seconds: event_time,
            nanos: 0,
        });
        e.receive_time_utc = Some(Timestamp {
            seconds: receive_time,
            nanos: 0,
        });
        e.ingest_ref = Some(IngestRef {
            stream: "test".to_owned(),
            position,
        });
        e.event_id = format!("test@{position}");
        e.validation_flags.retain(|f| *f < 5);
        e
    }

    fn inprogress_files(dir: &Path) -> usize {
        fs::read_dir(dir.join(INPROGRESS_DIR))
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    fn parquet_files(dir: &Path) -> Vec<PathBuf> {
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            for entry in fs::read_dir(dir).expect("list") {
                let path = entry.expect("entry").path();
                if path.is_dir() {
                    if !path.ends_with(INPROGRESS_DIR) {
                        walk(&path, out);
                    }
                } else if path.extension().is_some_and(|x| x == "parquet") {
                    out.push(path);
                }
            }
        }
        let mut out = Vec::new();
        walk(dir, &mut out);
        out
    }

    #[test]
    fn windows_paths_and_sort_order() {
        let dir = sandbox("windows");
        let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
        for (i, offset) in [10, 5, 20, 305, 299].iter().enumerate() {
            w.push(event(i as u64, T0 + offset, T0 + 310))
                .expect("push");
        }
        let s = w.finish().expect("finish");
        assert_eq!((s.rows_received, s.rows_written, s.segments), (5, 5, 2));

        let manifests = list_manifests(&dir).expect("list");
        assert_eq!(manifests.len(), 2);
        let first = verify_segment(&manifests[0]).expect("verify");
        assert_eq!(first.row_count, 4);
        assert_eq!(first.window_start, "2026-11-18T19:20:00Z");
        assert!(manifests[0].to_string_lossy().contains(
            "tenant=tenant-example/event_type=nat_translation/year=2026/month=11/day=18/hour=19/window_start=20261118T1920"
        ));
        let events = read_events(&manifests[0].with_file_name(&first.file)).expect("read");
        let times: Vec<i64> = events
            .iter()
            .map(|e| e.event_time_utc.expect("time").seconds)
            .collect();
        assert_eq!(times, vec![T0 + 5, T0 + 10, T0 + 20, T0 + 299]);
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn rows_sort_by_nat_ip_then_port_then_time_with_the_key_in_the_footer() {
        let dir = sandbox("nat-sort");
        let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
        let rows = [
            ("203.0.113.9", 100, 1),
            ("203.0.113.2", 900, 2),
            ("203.0.113.2", 100, 9),
            ("203.0.113.2", 100, 3),
        ];
        for (i, (ip, port, offset)) in rows.iter().enumerate() {
            let mut e = event(i as u64, T0 + offset, T0 + 10);
            e.public_ip = (*ip).to_owned();
            e.public_port = Some(*port);
            w.push(e).expect("push");
        }
        w.finish().expect("finish");

        let manifest = list_manifests(&dir).expect("list").remove(0);
        let facts = verify_segment(&manifest).expect("verify");
        assert_eq!(facts.segment_format_version, SEGMENT_FORMAT_VERSION);
        let path = manifest.with_file_name(&facts.file);
        let got: Vec<(String, u32, i64)> = read_events(&path)
            .expect("read")
            .iter()
            .map(|e| {
                (
                    e.public_ip.clone(),
                    e.public_port.expect("port"),
                    e.event_time_utc.expect("time").seconds - T0,
                )
            })
            .collect();
        let want = [
            ("203.0.113.2", 100, 3),
            ("203.0.113.2", 100, 9),
            ("203.0.113.2", 900, 2),
            ("203.0.113.9", 100, 1),
        ]
        .map(|(ip, port, time)| (ip.to_owned(), port, time));
        assert_eq!(got, want);

        let reader =
            parquet::file::reader::SerializedFileReader::new(File::open(&path).expect("open"))
                .expect("footer");
        let metadata = parquet::file::reader::FileReader::metadata(&reader);
        let sorting = metadata.row_group(0).sorting_columns().expect("sorting");
        let schema = segment_schema().expect("schema");
        let names: Vec<&str> = sorting
            .iter()
            .map(|c| schema.field(c.column_idx as usize).name().as_str())
            .collect();
        assert_eq!(names, SORT_COLUMNS);
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn a_checkpoint_publishes_open_windows_and_later_rows_open_a_new_file() {
        let dir = sandbox("checkpoint");
        let mut config = SegmentConfig::new(dir.clone());
        config.checkpointed = true;
        let mut w = SegmentWriter::new(config).expect("writer");
        w.push(event(1, T0 + 1, T0 + 2)).expect("push");
        assert_eq!(w.unpublished_rows(), 1);
        w.checkpoint().expect("checkpoint");
        assert_eq!(w.unpublished_rows(), 0);
        assert_eq!(list_manifests(&dir).expect("list").len(), 1);
        w.push(event(2, T0 + 3, T0 + 4)).expect("push");
        let summary = w.finish().expect("finish");
        assert_eq!((summary.segments, summary.rows_written), (2, 2));
        for manifest in list_manifests(&dir).expect("list") {
            assert!(verify_segment(&manifest).expect("verify").checkpointed);
        }
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn window_sizes() {
        for minutes in [1, 5, 15] {
            let dir = sandbox(&format!("size-{minutes}"));
            let mut config = SegmentConfig::new(dir.clone());
            config.window_minutes = minutes;
            let mut w = SegmentWriter::new(config).expect("writer");
            for i in 0..31u64 {
                let t = T0 + i as i64 * 60;
                w.push(event(i, t, t)).expect("push");
            }
            let s = w.finish().expect("finish");
            assert_eq!(s.rows_written, 31);
            let expected = 30 / u64::from(minutes) + 1;
            assert_eq!(s.segments, expected, "{minutes}-minute window");
            for m in list_manifests(&dir).expect("list") {
                verify_segment(&m).expect("verify");
            }
            fs::remove_dir_all(dir).expect("clean");
        }
        let mut bad = SegmentConfig::new(sandbox("bad-window"));
        bad.window_minutes = 10;
        assert!(matches!(
            SegmentWriter::new(bad),
            Err(SegmentError::Usage(_))
        ));
    }

    #[test]
    fn late_events_go_to_late_segments_and_are_never_lost() {
        let dir = sandbox("late");
        let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
        w.push(event(0, T0 + 10, T0 + 11)).expect("on time");
        // Watermark moves past window end + lateness, closing the first window.
        let later = T0 + 300 + 300 + 1;
        w.push(event(1, later, later)).expect("advance");
        assert_eq!(list_manifests(&dir).expect("list").len(), 1);
        w.push(event(2, T0 + 20, later)).expect("late");
        w.push(event(3, T0 + 15, later)).expect("late");
        let s = w.finish().expect("finish");
        assert_eq!(s.rows_written, 4);
        assert_eq!((s.late_rows, s.late_segments), (2, 1));

        let mut late = 0;
        for m in list_manifests(&dir).expect("list") {
            let manifest = verify_segment(&m).expect("verify");
            if manifest.late {
                late += 1;
                assert!(manifest.file.starts_with("late-w1-"));
                assert_eq!(manifest.window_start_seconds, T0);
                assert_eq!(manifest.row_count, 2);
            }
        }
        assert_eq!(late, 1);
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn a_fast_router_clock_does_not_close_windows() {
        let dir = sandbox("fast-clock");
        let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
        w.push(event(0, T0 + 10, T0 + 11)).expect("normal");
        // Event time is hours ahead of its receive time.
        w.push(event(1, T0 + 7200, T0 + 12)).expect("fast clock");
        w.push(event(2, T0 + 20, T0 + 21)).expect("normal");
        let s = w.finish().expect("finish");
        assert_eq!((s.late_rows, s.rows_written), (0, 3));
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn size_rotation_splits_a_window_into_files() {
        let dir = sandbox("rotation");
        let mut config = SegmentConfig::new(dir.clone());
        config.max_batch_events = 500;
        config.max_batch_bytes = 4096 * 1024;
        config.target_file_bytes = 20 * 1024;
        config.max_file_bytes = 8 * 1024 * 1024;
        let mut w = SegmentWriter::new(config).expect("writer");
        for i in 0..5000u64 {
            let mut e = event(i, T0 + (i % 200) as i64, T0 + 250);
            e.raw_message = format!("{} {i:x}", e.raw_message);
            e.source_port = Some((i % 60_000) as u32);
            e.private_port = e.source_port;
            w.push(e).expect("push");
        }
        let s = w.finish().expect("finish");
        assert_eq!(s.rows_written, 5000);
        assert!(s.segments > 1, "expected rotation, got {}", s.segments);
        let mut rows = 0;
        for m in list_manifests(&dir).expect("list") {
            rows += verify_segment(&m).expect("verify").row_count;
        }
        assert_eq!(rows, 5000);
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn buffered_memory_stays_bounded() {
        let dir = sandbox("bounded");
        let mut config = SegmentConfig::new(dir.clone());
        config.max_batch_bytes = 256 * 1024;
        config.max_buffered_bytes = 512 * 1024;
        config.target_file_bytes = 1024;
        config.max_file_bytes = 1024 * 1024;
        let limit = config.max_buffered_bytes;
        let mut w = SegmentWriter::new(config).expect("writer");
        for i in 0..3000u64 {
            let t = T0 + (i % 280) as i64;
            w.push(event(i, t, T0 + 281)).expect("push");
            assert!(w.buffered_bytes <= limit);
        }
        assert_eq!(w.finish().expect("finish").rows_written, 3000);
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn too_many_open_windows_are_closed_without_loss() {
        let dir = sandbox("open-windows");
        let mut config = SegmentConfig::new(dir.clone());
        config.max_open_windows = 2;
        let mut w = SegmentWriter::new(config).expect("writer");
        for i in 0..20u64 {
            let t = T0 + i as i64 * 300;
            w.push(event(i, t, T0)).expect("push");
            assert!(w.open.len() <= 2);
        }
        assert_eq!(w.finish().expect("finish").rows_written, 20);
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn a_crash_at_any_point_never_exposes_a_partial_segment() {
        for point in [
            FailPoint::AfterRowGroup,
            FailPoint::AfterSync,
            FailPoint::AfterChecksum,
            FailPoint::AfterParquetLinked,
            FailPoint::BeforeManifestLink,
        ] {
            let dir = sandbox(&format!("crash-{point:?}"));
            let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
            w.push(event(0, T0 + 1, T0 + 2)).expect("push");
            w.failpoint = Some(point);
            let result = w.finish();
            assert!(
                matches!(result, Err(SegmentError::InjectedCrash(_))),
                "{point:?}: {result:?}"
            );
            assert!(
                list_manifests(&dir).expect("list").is_empty(),
                "{point:?}: nothing may be published"
            );
            match point {
                FailPoint::AfterRowGroup | FailPoint::AfterSync | FailPoint::AfterChecksum => {
                    assert_eq!(inprogress_files(&dir), 1, "{point:?}");
                    assert!(parquet_files(&dir).is_empty(), "{point:?}");
                }
                FailPoint::AfterParquetLinked => {
                    // An orphan data file with no manifest: unpublished, found by reconciliation.
                    assert_eq!(parquet_files(&dir).len(), 1);
                    assert_eq!(inprogress_files(&dir), 0);
                }
                FailPoint::BeforeManifestLink => {
                    assert_eq!(parquet_files(&dir).len(), 1);
                    assert_eq!(inprogress_files(&dir), 1);
                }
            }
            fs::remove_dir_all(dir).expect("clean");
        }
    }

    #[test]
    fn verification_detects_tampering() {
        let dir = sandbox("tamper");
        let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
        w.push(event(0, T0 + 1, T0 + 2)).expect("push");
        w.finish().expect("finish");
        let manifest_path = list_manifests(&dir).expect("list").remove(0);
        let manifest = verify_segment(&manifest_path).expect("verify");
        let data = manifest_path.with_file_name(&manifest.file);
        let mut bytes = fs::read(&data).expect("read");
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0xFF;
        fs::write(&data, bytes).expect("tamper");
        assert!(matches!(
            verify_segment(&manifest_path),
            Err(SegmentError::Verification(_))
        ));
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn an_existing_segment_is_never_replaced() {
        let dir = sandbox("no-replace");
        for _ in 0..2 {
            let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
            w.push(event(0, T0 + 1, T0 + 2)).expect("push");
            w.finish().expect("finish");
        }
        let manifests = list_manifests(&dir).expect("list");
        assert_eq!(manifests.len(), 2);
        for m in manifests {
            verify_segment(&m).expect("verify");
        }
        fs::remove_dir_all(dir).expect("clean");
    }

    #[test]
    fn invalid_events_are_rejected() {
        let dir = sandbox("invalid");
        let mut w = SegmentWriter::new(SegmentConfig::new(dir.clone())).expect("writer");
        let mut e = event(0, T0, T0);
        e.public_port = Some(70_000);
        assert!(matches!(w.push(e), Err(SegmentError::InvalidEvent(_))));
        w.abort();
        fs::remove_dir_all(dir).expect("clean");
    }
}
