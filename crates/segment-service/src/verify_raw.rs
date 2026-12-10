//! D-20: proves that a sample of rows can be retrieved byte for byte from the rsyslog archive.
//!
//! For each sampled row it follows `raw_archive_ref` to the archive, finds a line with that exact
//! hash, and compares the bytes with `raw_message`. The report holds counts only. It also counts every row (not
//! only the sample) by event type, and the rows that carry a session start or end (ADR 0033), so a test can
//! check what reached the segments.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::File;
use std::io::{BufRead, BufReader, ErrorKind};
use std::path::Path;

use arrow_array::{Array, StringArray};
use catalog::CatalogConfig;
use kafka_io::archive_ref::{candidate_files, line_hash, parse};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Serialize;

use crate::ServiceError;

/// Largest sample of one run.
pub const MAX_SAMPLE: u64 = 100_000;
const MAX_LINE_BYTES: usize = 1024 * 1024;

/// The result. Counts only, never log content.
#[derive(Debug, Clone, Default, Serialize, PartialEq, Eq)]
pub struct VerifyReport {
    /// Searchable rows.
    pub rows_total: u64,
    /// Published rows per event type, from the catalog.
    pub rows_by_event_type: BTreeMap<String, u64>,
    /// Rows, of all of them, with `session_start_utc`.
    pub rows_with_session_start: u64,
    /// Rows, of all of them, with `session_end_utc`.
    pub rows_with_session_end: u64,
    /// Only rows of this event type were sampled (`--event-type`); `None` samples every row.
    pub sampled_event_type: Option<String>,
    /// Rows the sample was drawn from: all rows, or those of `sampled_event_type`.
    pub rows_eligible: u64,
    /// Rows checked.
    pub sampled: u64,
    /// Rows whose exact bytes were found in the archive.
    pub exact_matches: u64,
    /// Of those, found in the named minute file.
    pub in_named_file: u64,
    /// Of those, found in the minute before or after.
    pub in_neighbour_file: u64,
    /// Rows with no line of that hash in the three candidate files.
    pub not_found: u64,
    /// Rows with no usable reference.
    pub invalid_reference: u64,
    /// Rows without `raw_message` to compare with.
    pub without_raw_message: u64,
    /// Archive files read.
    pub files_read: u64,
    /// Archive lines hashed.
    pub lines_scanned: u64,
    /// True if every sampled row matched.
    pub passed: bool,
}

struct Sample {
    file: String,
    candidates: Vec<String>,
    raw: String,
    found: Option<bool>,
}

/// Reads one line into `buffer`, keeping at most `MAX_LINE_BYTES`. Returns false at end of file.
fn next_line(reader: &mut impl BufRead, buffer: &mut Vec<u8>) -> std::io::Result<bool> {
    buffer.clear();
    let mut any = false;
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            return Ok(any);
        }
        any = true;
        let (take, done) = match chunk.iter().position(|b| *b == b'\n') {
            Some(index) => (index, true),
            None => (chunk.len(), false),
        };
        let room = MAX_LINE_BYTES.saturating_sub(buffer.len()).min(take);
        buffer.extend_from_slice(chunk.get(..room).unwrap_or_default());
        reader.consume(take + usize::from(done));
        if done {
            return Ok(true);
        }
    }
}

fn collect(
    catalog: &CatalogConfig,
    sample: u64,
    event_type: Option<&str>,
    report: &mut VerifyReport,
) -> Result<Vec<Sample>, ServiceError> {
    let mut client = catalog.connect()?;
    let rows = client
        .query(
            "SELECT relative_path, row_count, event_type FROM isp_catalog.segments
             WHERE status = 'published' ORDER BY relative_path",
            &[],
        )
        .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
    let mut total = 0u64;
    let mut eligible = 0u64;
    let wanted = event_type;
    for row in &rows {
        let count: i64 = row
            .try_get(1)
            .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
        let row_type: String = row
            .try_get(2)
            .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
        let count = u64::try_from(count).unwrap_or(0);
        total += count;
        if wanted.is_none_or(|w| w == row_type) {
            eligible += count;
        }
        *report.rows_by_event_type.entry(row_type).or_default() += count;
    }
    report.rows_total = total;
    report.rows_eligible = eligible;
    report.sampled_event_type = wanted.map(str::to_owned);
    let sample = sample.clamp(1, MAX_SAMPLE);
    let step = (eligible / sample).max(1);
    let mut out = Vec::new();
    let mut seen = 0u64;
    for row in &rows {
        let relative: String = row
            .try_get(0)
            .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
        let row_type: String = row
            .try_get(2)
            .map_err(|e| ServiceError::Io(format!("catalog: {e}")))?;
        let eligible = wanted.is_none_or(|w| w == row_type);
        let bad = |e: &dyn std::fmt::Display| {
            ServiceError::Io(format!("cannot read segment {relative}: {e}"))
        };
        let file = File::open(catalog.data_root.join(&relative)).map_err(|e| bad(&e))?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|e| bad(&e))?;
        let mask = ProjectionMask::columns(
            builder.parquet_schema(),
            [
                "raw_message",
                "raw_archive_ref",
                "session_start_utc",
                "session_end_utc",
            ],
        );
        for batch in builder.with_projection(mask).build().map_err(|e| bad(&e))? {
            let batch = batch.map_err(|e| bad(&e))?;
            let text = |name: &str| {
                batch
                    .column_by_name(name)
                    .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            };
            let (Some(raw), Some(references)) = (text("raw_message"), text("raw_archive_ref"))
            else {
                return Err(bad(&"archive columns are missing"));
            };
            let set = |name: &str| {
                batch
                    .column_by_name(name)
                    .map_or(0, |c| (c.len() - c.null_count()) as u64)
            };
            report.rows_with_session_start += set("session_start_utc");
            report.rows_with_session_end += set("session_end_utc");
            for i in 0..batch.num_rows() {
                if !eligible {
                    continue;
                }
                let chosen = seen.is_multiple_of(step) && report.sampled < sample;
                seen += 1;
                if !chosen {
                    continue;
                }
                report.sampled += 1;
                if raw.is_null(i) {
                    report.without_raw_message += 1;
                    continue;
                }
                let reference = (!references.is_null(i))
                    .then(|| parse(references.value(i)))
                    .flatten();
                let Some(reference) = reference else {
                    report.invalid_reference += 1;
                    continue;
                };
                if line_hash(raw.value(i).as_bytes()) != reference.sha256 {
                    report.invalid_reference += 1;
                    continue;
                }
                out.push(Sample {
                    candidates: candidate_files(&reference.file),
                    file: reference.file,
                    raw: raw.value(i).to_owned(),
                    found: None,
                });
            }
        }
    }
    Ok(out)
}

/// Checks a sample of rows against the archive: of every row, or only of `event_type` (for example
/// `nat_session`, to prove the BNG lines' forwarded copies on the pilot, ADR 0020 decision 11).
///
/// # Errors
/// Fails on a database or file error.
pub fn verify_raw(
    config: &Path,
    archive_root: &Path,
    sample: u64,
    event_type: Option<&str>,
) -> Result<VerifyReport, ServiceError> {
    let catalog = CatalogConfig::load(config)?;
    let mut report = VerifyReport::default();
    let mut samples = collect(&catalog, sample, event_type, &mut report)?;

    let mut by_hash: HashMap<String, Vec<usize>> = HashMap::with_capacity(samples.len());
    let mut files: BTreeSet<String> = BTreeSet::new();
    for (index, item) in samples.iter().enumerate() {
        by_hash
            .entry(line_hash(item.raw.as_bytes()))
            .or_default()
            .push(index);
        files.extend(item.candidates.iter().cloned());
    }

    let mut line = Vec::with_capacity(16 * 1024);
    for name in &files {
        let path = archive_root.join(name);
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(ServiceError::Io(format!(
                    "cannot open {}: {e}",
                    path.display()
                )));
            }
        };
        report.files_read += 1;
        let mut reader = BufReader::with_capacity(1 << 20, file);
        while next_line(&mut reader, &mut line)
            .map_err(|e| ServiceError::Io(format!("cannot read {}: {e}", path.display())))?
        {
            report.lines_scanned += 1;
            let Some(indexes) = by_hash.get(&line_hash(&line)) else {
                continue;
            };
            for index in indexes {
                if let Some(item) = samples.get_mut(*index)
                    && item.raw.as_bytes() == line.as_slice()
                    && item.candidates.contains(name)
                {
                    let named = item.file == *name;
                    item.found = Some(item.found.unwrap_or(false) || named);
                }
            }
        }
    }
    for item in &samples {
        match item.found {
            Some(true) => {
                report.exact_matches += 1;
                report.in_named_file += 1;
            }
            Some(false) => {
                report.exact_matches += 1;
                report.in_neighbour_file += 1;
            }
            None => report.not_found += 1,
        }
    }
    report.passed = report.sampled > 0 && report.exact_matches == report.sampled;
    Ok(report)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_split_without_their_newline_and_bounded() {
        let long = vec![b'x'; MAX_LINE_BYTES + 10];
        let mut input = b"one\n\ntwo".to_vec();
        input.push(b'\n');
        input.extend_from_slice(&long);
        let mut reader = std::io::Cursor::new(input);
        let mut line = Vec::new();
        let mut out = Vec::new();
        while next_line(&mut reader, &mut line).expect("read") {
            out.push(line.clone());
        }
        assert_eq!(out.len(), 4);
        assert_eq!(out[0], b"one");
        assert_eq!(out[1], b"");
        assert_eq!(out[2], b"two");
        assert_eq!(out[3].len(), MAX_LINE_BYTES);
    }
}
