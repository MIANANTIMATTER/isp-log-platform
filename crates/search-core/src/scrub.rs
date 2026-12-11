//! The periodic whole-file SHA-256 check, the "scrub" (Phase 2 part 2.2b3, ADR 0012 step 5, ADR 0030 item 4).
//!
//! A lookup checks a segment's size and footer (part 2.1b) and its page-index region (part 2.2b2a), never its whole
//! file: that would hash about 530 MB per lookup. A change inside the data that keeps the size and footer is caught
//! only by the whole-file SHA-256, so the scrub hashes every searchable segment in turn and compares it with the
//! catalog:
//!
//! - **Segments** come from `isp_catalog.searchable_segments` in pages ordered by segment id, so a pass can stop
//!   and the next one resumes after the last segment checked. A pass that reaches the end completes a cycle; the
//!   next pass starts again from the beginning, and segments registered meanwhile are found then.
//! - **Within limits:** a pass stops after [`ScrubLimits::max_segments`] segments or [`ScrubLimits::max_bytes`]
//!   bytes, and hashing keeps to [`ScrubLimits::bytes_per_second`], so the scrub never takes the disk that
//!   ingestion needs. A pass always checks at least one segment.
//! - **It only reports:** each failure is listed with its segment and reason (a fixed number of them; the rest are
//!   counted), and counted in the metrics. It changes nothing in the catalog or on disk.
//! - **Changed segments are reported at once** (part 2.3b3): `changed` is called for each segment whose contents
//!   differ, listed or not, so `isp-search` stops reading it before the pass ends (ADR 0030, owner decision 5).
//! - **It can stop at any chunk** (part 2.3b3): `stop` is asked before each segment and after each hashed chunk. A
//!   segment cut short is not counted, and the next pass resumes before it.
//!
//! `isp-search` runs passes on a timer and serves their metrics (part 2.3b3).

use std::time::{Duration, Instant};

use postgres::Client;

use crate::prune::{SegmentRef, segment_columns, segment_ref};
use crate::segment_file::{DataRoot, Reason};

const SCRUB_SQL: &str = concat!(
    "SELECT ",
    segment_columns!(),
    "
    FROM isp_catalog.searchable_segments
    WHERE ($1::text IS NULL OR segment_id > $1::text::uuid)
    ORDER BY segment_id
    LIMIT $2"
);

/// Failures listed in one pass; the rest are only counted.
pub const MAX_LISTED_FAILURES: usize = 1_000;

/// Limits of one pass. The defaults are placeholders until the pilot's disks are measured (part 2.10d).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScrubLimits {
    /// Segments listed per catalog query.
    pub page_segments: u32,
    /// Most segments checked in one pass.
    pub max_segments: u64,
    /// Most bytes hashed in one pass; a pass that has checked a segment stops before one that would pass it.
    pub max_bytes: u64,
    /// Hashing rate, in bytes per second; 0 means no limit.
    pub bytes_per_second: u64,
}

impl Default for ScrubLimits {
    fn default() -> Self {
        Self {
            page_segments: 500,
            max_segments: u64::MAX,
            max_bytes: 64 * 1024 * 1024 * 1024,
            bytes_per_second: 32 * 1024 * 1024,
        }
    }
}

/// A segment the scrub could not confirm.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScrubFailure {
    /// Catalog id.
    pub segment_id: String,
    /// Path below the data root.
    pub relative_path: String,
    /// Why: `ChecksumDiffers` for changed contents, or why the file could not be opened or read.
    pub reason: Reason,
}

/// What one pass did.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScrubPass {
    /// Segments checked: confirmed or failed.
    pub checked: u64,
    /// Segments whose whole file matches the catalog's SHA-256.
    pub confirmed: u64,
    /// Bytes hashed.
    pub bytes_hashed: u64,
    /// Failures, at most [`MAX_LISTED_FAILURES`], in segment-id order.
    pub failures: Vec<ScrubFailure>,
    /// Failures beyond the list.
    pub failures_not_listed: u64,
    /// Failures by reason name ([`Reason::NAMES`]), listed or not.
    pub failures_by_reason: [u64; Reason::NAMES.len()],
    /// Where the next pass resumes: after this segment id. `None` when this pass completed a cycle.
    pub resume_after: Option<String>,
    /// Whether this pass reached the last segment.
    pub cycle_completed: bool,
    /// Seconds the pass took.
    pub seconds: f64,
}

impl ScrubPass {
    fn fail(&mut self, segment: &SegmentRef, reason: Reason) {
        if let Some(slot) = Reason::NAMES
            .iter()
            .position(|n| *n == reason.name())
            .and_then(|i| self.failures_by_reason.get_mut(i))
        {
            *slot += 1;
        }
        if self.failures.len() < MAX_LISTED_FAILURES {
            self.failures.push(ScrubFailure {
                segment_id: segment.segment_id.clone(),
                relative_path: segment.relative_path.clone(),
                reason,
            });
        } else {
            self.failures_not_listed += 1;
        }
    }

    /// Failures because the file's contents differ from the catalog's SHA-256.
    #[must_use]
    pub fn checksum_failures(&self) -> u64 {
        Reason::NAMES
            .iter()
            .position(|n| *n == Reason::ChecksumDiffers.name())
            .and_then(|i| self.failures_by_reason.get(i))
            .copied()
            .unwrap_or(0)
    }
}

/// Keeps hashing to a rate: after each chunk, sleeps until the bytes so far are due.
struct Pacer {
    bytes_per_second: u64,
    started: Instant,
    bytes: u64,
}

impl Pacer {
    fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second,
            started: Instant::now(),
            bytes: 0,
        }
    }

    fn pace(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
        if self.bytes_per_second == 0 {
            return;
        }
        #[allow(clippy::cast_precision_loss)]
        let due = Duration::from_secs_f64(self.bytes as f64 / self.bytes_per_second as f64);
        if let Some(wait) = due.checked_sub(self.started.elapsed()) {
            std::thread::sleep(wait);
        }
    }
}

/// Runs one pass, resuming after `resume_after` (or from the start). `stop` ends it early (see the module docs);
/// `changed` is called at once for each segment whose contents differ from the catalog.
///
/// # Errors
/// The catalog query failed. Segments that cannot be read are failures in the pass, not errors.
pub fn scrub_pass(
    client: &mut Client,
    root: &DataRoot,
    resume_after: Option<&str>,
    limits: &ScrubLimits,
    stop: &dyn Fn() -> bool,
    changed: &dyn Fn(&SegmentRef),
) -> Result<ScrubPass, postgres::Error> {
    let started = Instant::now();
    let mut pass = ScrubPass::default();
    let mut pacer = Pacer::new(limits.bytes_per_second);
    let mut cursor = resume_after.map(str::to_owned);
    let page = i64::from(limits.page_segments.max(1));
    'pages: loop {
        let rows = client.query(SCRUB_SQL, &[&cursor, &page])?;
        if rows.is_empty() {
            pass.cycle_completed = true;
            break;
        }
        for row in &rows {
            let segment = segment_ref(row);
            let size = segment.size_bytes.unsigned_abs();
            let over = pass.checked >= limits.max_segments
                || pass.bytes_hashed.saturating_add(size) > limits.max_bytes;
            if (pass.checked > 0 && over) || stop() {
                break 'pages;
            }
            match root.open_segment(&segment) {
                Err(e) => pass.fail(&segment, e.reason),
                Ok(file) => {
                    let mut hashed = 0u64;
                    let result = file.verify_sha256_paced(&mut |n| {
                        hashed += n;
                        pacer.pace(n);
                        !stop()
                    });
                    pass.bytes_hashed += hashed;
                    match result {
                        Ok(true) => pass.confirmed += 1,
                        // Stopped inside the file: not counted, and the next pass resumes before it.
                        Ok(false) => break 'pages,
                        Err(e) => {
                            if e.reason == Reason::ChecksumDiffers {
                                changed(&segment);
                            }
                            pass.fail(&segment, e.reason);
                        }
                    }
                }
            }
            pass.checked += 1;
            cursor = Some(segment.segment_id);
        }
        if rows.len() < usize::try_from(page).unwrap_or(usize::MAX) {
            pass.cycle_completed = true;
            break;
        }
    }
    pass.resume_after = if pass.cycle_completed { None } else { cursor };
    pass.seconds = started.elapsed().as_secs_f64();
    Ok(pass)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pacer_keeps_to_its_rate() {
        let started = Instant::now();
        let mut pacer = Pacer::new(4 * 1024 * 1024);
        for _ in 0..4 {
            pacer.pace(256 * 1024);
        }
        assert!(started.elapsed() >= Duration::from_millis(250));
        let started = Instant::now();
        let mut unlimited = Pacer::new(0);
        unlimited.pace(u64::MAX);
        assert!(started.elapsed() < Duration::from_millis(250));
    }
}
