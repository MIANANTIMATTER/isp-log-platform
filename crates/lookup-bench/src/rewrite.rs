//! Part 2.2a2b: a copy of a dataset with other Parquet writer settings, the rows and row groups unchanged.
//!
//! Every segment is read row group by row group and written again with the segment writer's production settings
//! (`segment_writer::writer`: zstd at the manifest's level, page statistics, the four sorting columns, no dictionary
//! for `raw_message` and `ingest_position`, delta encoding for `ingest_position`), changed only by:
//! - **bloom filters** on `public_ip` and `public_port`, sized for the rows of a row group and folded to the
//!   distinct values found;
//! - **a smaller data page**, in rows;
//! - **`public_port` without a dictionary,** delta-encoded: its dictionary page is read with every page of the
//!   column chunk (part 2.2a3).
//!
//! Each row group of the copy holds the same rows in the same order as the original, which is checked, so a lookup
//! on the copy must find the same rows. The copy gets new manifests and must pass `verify_segment`.

use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::Instant;

use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::{KeyValue, PageIndexPolicy};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use segment_writer::manifest::{inspect_parquet, read_manifest, sha256_file};
use segment_writer::{list_manifests, verify_segment};
use serde::{Deserialize, Serialize};

/// The columns that get bloom filters.
pub const BLOOM_COLUMNS: [&str; 2] = ["public_ip", "public_port"];
/// Files copied unchanged next to `data/`.
const DATASET_FILES: [&str; 3] = ["report.json", "probes.jsonl", "devices.yaml"];
const BATCH_ROWS: usize = 8_192;
/// The writer's write batch, which bounds how exactly the page row limit is kept.
const WRITE_BATCH: usize = 1_024;

/// What changes in the copy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RewriteOptions {
    /// Bloom filters on [`BLOOM_COLUMNS`] with this false-positive probability; `None` writes none.
    pub bloom_fpp: Option<f64>,
    /// At most this many rows per data page; `None` keeps the library default (20,000).
    pub page_rows: Option<usize>,
    /// `public_port` without a dictionary, delta-encoded.
    #[serde(default)]
    pub port_delta: bool,
}

/// What the copy is.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RewriteReport {
    /// What changed.
    pub options: Option<RewriteOptions>,
    /// Files.
    pub files: u64,
    /// Row groups, the same as the original's.
    pub row_groups: u64,
    /// Rows, the same as the original's.
    pub rows: u64,
    /// Bytes of the original files.
    pub bytes_before: u64,
    /// Bytes of the copy.
    pub bytes_after: u64,
    /// Bytes of the bloom filters in the copy.
    pub bloom_bytes: u64,
    /// Bytes of the column and offset indexes of all columns, before.
    pub page_index_bytes_before: u64,
    /// Bytes of the column and offset indexes of all columns, in the copy.
    pub page_index_bytes_after: u64,
    /// Seconds for the whole copy, files in parallel.
    pub seconds: f64,
    /// Seconds of the slowest file: one segment's rebuild.
    pub slowest_file_seconds: f64,
}

/// The name of the report written next to the copy.
pub const REWRITE_REPORT_FILE: &str = "rewrite-report.json";

fn page_index_bytes(metadata: &parquet::file::metadata::ParquetMetaData) -> u64 {
    metadata
        .row_groups()
        .iter()
        .flat_map(|rg| rg.columns())
        .map(|c| {
            u64::try_from(
                c.column_index_length().unwrap_or(0) + c.offset_index_length().unwrap_or(0),
            )
            .unwrap_or(0)
        })
        .sum()
}

fn properties(
    metadata: &parquet::file::metadata::ParquetMetaData,
    zstd_level: i32,
    rows_per_group: usize,
    options: &RewriteOptions,
) -> Result<WriterProperties, String> {
    let level = ZstdLevel::try_new(zstd_level).map_err(|e| e.to_string())?;
    let file = metadata.file_metadata();
    let kv: Vec<KeyValue> = file
        .key_value_metadata()
        .map(|list| {
            list.iter()
                .filter(|kv| kv.key != "ARROW:schema")
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let sorting = metadata
        .row_groups()
        .first()
        .and_then(|rg| rg.sorting_columns().cloned());
    let mut builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(rows_per_group.max(1)))
        .set_sorting_columns(sorting)
        .set_column_dictionary_enabled(ColumnPath::from("raw_message"), false)
        .set_column_dictionary_enabled(ColumnPath::from("ingest_position"), false)
        .set_column_encoding(
            ColumnPath::from("ingest_position"),
            Encoding::DELTA_BINARY_PACKED,
        )
        .set_key_value_metadata(Some(kv));
    if let Some(fpp) = options.bloom_fpp {
        for column in BLOOM_COLUMNS {
            builder = builder
                .set_column_bloom_filter_enabled(ColumnPath::from(column), true)
                .set_column_bloom_filter_fpp(ColumnPath::from(column), fpp);
        }
    }
    if options.port_delta {
        builder = builder
            .set_column_dictionary_enabled(ColumnPath::from("public_port"), false)
            .set_column_encoding(
                ColumnPath::from("public_port"),
                Encoding::DELTA_BINARY_PACKED,
            );
    }
    if let Some(rows) = options.page_rows {
        builder = builder
            .set_data_page_row_count_limit(rows.max(1))
            .set_write_batch_size(rows.clamp(1, WRITE_BATCH));
    }
    Ok(builder.build())
}

/// One file's copy: (row groups, rows, bytes before, bytes after, bloom bytes, page index before and after, s).
type FileCopy = (u64, u64, u64, u64, u64, u64, u64, f64);

fn rewrite_one(
    manifest_path: &Path,
    from: &Path,
    to: &Path,
    options: &RewriteOptions,
) -> Result<FileCopy, String> {
    let started = Instant::now();
    let fail = |e: &dyn std::fmt::Display| format!("{}: {e}", manifest_path.display());
    let m = read_manifest(manifest_path).map_err(|e| fail(&e))?;
    let dir = manifest_path
        .parent()
        .ok_or("a manifest has no directory")?;
    let source = dir.join(&m.file);
    let out_dir = to.join(dir.strip_prefix(from).map_err(|e| fail(&e))?);
    fs::create_dir_all(&out_dir).map_err(|e| fail(&e))?;
    let target = out_dir.join(&m.file);

    let file = File::open(&source).map_err(|e| fail(&e))?;
    let before = ArrowReaderMetadata::load(
        &file,
        ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Required),
    )
    .map_err(|e| fail(&e))?;
    let footer = before.metadata();
    let largest = footer
        .row_groups()
        .iter()
        .map(|rg| usize::try_from(rg.num_rows()).unwrap_or(0))
        .max()
        .unwrap_or(1);
    let props = properties(footer, m.zstd_level, largest, options)?;
    let out = File::create(&target).map_err(|e| fail(&e))?;
    let mut writer =
        ArrowWriter::try_new(out, before.schema().clone(), Some(props)).map_err(|e| fail(&e))?;
    for rg in 0..footer.num_row_groups() {
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            file.try_clone().map_err(|e| fail(&e))?,
            before.clone(),
        )
        .with_row_groups(vec![rg])
        .with_batch_size(BATCH_ROWS)
        .build()
        .map_err(|e| fail(&e))?;
        for batch in reader {
            writer
                .write(&batch.map_err(|e| fail(&e))?)
                .map_err(|e| fail(&e))?;
        }
        // Ends the row group here, so the copy's row groups are the original's.
        writer.flush().map_err(|e| fail(&e))?;
    }
    let after = writer.close().map_err(|e| fail(&e))?;
    let rows_before: Vec<i64> = footer.row_groups().iter().map(|rg| rg.num_rows()).collect();
    let rows_after: Vec<i64> = after.row_groups().iter().map(|rg| rg.num_rows()).collect();
    if rows_before != rows_after {
        return Err(fail(&"the copy's row groups differ from the original's"));
    }
    for (a, b) in footer.row_groups().iter().zip(after.row_groups()) {
        for (x, y) in a.columns().iter().zip(b.columns()) {
            if x.compression() != y.compression() || x.column_type() != y.column_type() {
                return Err(fail(&format!(
                    "column {} changed its codec or type",
                    x.column_path()
                )));
            }
        }
    }
    let bloom_bytes = after
        .row_groups()
        .iter()
        .flat_map(|rg| rg.columns())
        .filter(|c| BLOOM_COLUMNS.contains(&c.column_path().string().as_str()))
        .map(|c| u64::try_from(c.bloom_filter_length().unwrap_or(0)).unwrap_or(0))
        .sum();

    let facts = inspect_parquet(&target).map_err(|e| fail(&e))?;
    let size_after = fs::metadata(&target).map_err(|e| fail(&e))?.len();
    let manifest = segment_writer::Manifest {
        sha256: sha256_file(&target).map_err(|e| fail(&e))?,
        page_index: segment_writer::page_index_region(&target).map_err(|e| fail(&e))?,
        size_bytes: size_after,
        column_bytes: facts.column_bytes,
        ..m.clone()
    };
    let name = manifest_path.file_name().ok_or("a manifest has no name")?;
    let out_manifest = out_dir.join(name);
    let json = serde_json::to_vec_pretty(&manifest).map_err(|e| fail(&e))?;
    fs::write(&out_manifest, json).map_err(|e| fail(&e))?;
    // The copy must pass the production checks of a published segment.
    verify_segment(&out_manifest).map_err(|e| fail(&e))?;
    Ok((
        rows_after.len() as u64,
        m.row_count,
        m.size_bytes,
        size_after,
        bloom_bytes,
        page_index_bytes(footer),
        page_index_bytes(&after),
        started.elapsed().as_secs_f64(),
    ))
}

/// Writes a copy of the dataset in `from` to `to` with `options`, and [`REWRITE_REPORT_FILE`] there.
///
/// # Errors
/// If `to/data` already holds files, a file cannot be read or written, or a copy's row groups differ.
pub fn rewrite(from: &Path, to: &Path, options: &RewriteOptions) -> Result<RewriteReport, String> {
    let started = Instant::now();
    let (from_data, to_data) = (from.join("data"), to.join("data"));
    if to_data.exists()
        && fs::read_dir(&to_data)
            .map_err(|e| e.to_string())?
            .next()
            .is_some()
    {
        return Err(format!("{} already holds files", to_data.display()));
    }
    fs::create_dir_all(&to_data).map_err(|e| e.to_string())?;
    for name in DATASET_FILES {
        let source = from.join(name);
        if source.is_file() {
            fs::copy(&source, to.join(name)).map_err(|e| format!("{name}: {e}"))?;
        }
    }
    let manifests: Vec<PathBuf> = list_manifests(&from_data).map_err(|e| e.to_string())?;
    if manifests.is_empty() {
        return Err(format!("no segments in {}", from_data.display()));
    }
    let threads = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
    let mut copies = Vec::new();
    for chunk in manifests.chunks(threads) {
        let done: Vec<Result<FileCopy, String>> = std::thread::scope(|scope| {
            let handles: Vec<_> = chunk
                .iter()
                .map(|m| scope.spawn(|| rewrite_one(m, &from_data, &to_data, options)))
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err("a rewrite thread panicked".to_owned()))
                })
                .collect()
        });
        for d in done {
            copies.push(d?);
        }
    }
    let mut report = RewriteReport {
        options: Some(options.clone()),
        ..RewriteReport::default()
    };
    for (row_groups, rows, before, after, bloom, index_before, index_after, seconds) in copies {
        report.files += 1;
        report.row_groups += row_groups;
        report.rows += rows;
        report.bytes_before += before;
        report.bytes_after += after;
        report.bloom_bytes += bloom;
        report.page_index_bytes_before += index_before;
        report.page_index_bytes_after += index_after;
        report.slowest_file_seconds = report.slowest_file_seconds.max(seconds);
    }
    report.seconds = started.elapsed().as_secs_f64();
    let text = serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?;
    fs::write(to.join(REWRITE_REPORT_FILE), text + "\n").map_err(|e| e.to_string())?;
    Ok(report)
}
