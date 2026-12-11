//! Search metrics in the Prometheus text format of Step 1.10a (part 2.2b3, ADR 0012 "Metrics").
//!
//! `isp-search` keeps one [`SearchMetrics`], records every search, every segment it reads or finds unavailable and
//! every scrub pass, and serves [`SearchMetrics::render`] on its loopback `/metrics` (part 2.3b), read by
//! `isp-monitor`. Every label value comes from a fixed list (paths, fallback reasons, unavailable reasons), never
//! from a segment, tenant or query, so the series are bounded; each is written even at zero.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use crate::lookup::{ReadWith, SegmentLookup};
use crate::page_index::{CacheLimits, CacheStats, Fallback};
use crate::scrub::ScrubPass;
use crate::segment_file::Reason;

const REASONS: usize = Reason::NAMES.len();
const FALLBACKS: usize = Fallback::ALL.len();

/// Counters of one `isp-search` process.
#[derive(Debug, Default)]
pub struct SearchMetrics {
    searches: AtomicU64,
    /// Segments read through the checked page index.
    read_page_index: AtomicU64,
    /// Segments read with row-group statistics, by fallback reason ([`Fallback::ALL`] order).
    read_statistics: [AtomicU64; FALLBACKS],
    unavailable: [AtomicU64; REASONS],
    row_groups_kept: AtomicU64,
    row_groups_read: AtomicU64,
    pages_read: AtomicU64,
    rows_decoded: AtomicU64,
    rows_matched: AtomicU64,
    bytes_read: AtomicU64,
    read_requests: AtomicU64,
    unplanned_requests: AtomicU64,
    scrub_passes: AtomicU64,
    scrub_cycles: AtomicU64,
    scrub_checked: AtomicU64,
    scrub_confirmed: AtomicU64,
    scrub_bytes: AtomicU64,
    scrub_failures: [AtomicU64; REASONS],
    scrub_last_pass_end: AtomicI64,
}

fn add(counter: &AtomicU64, value: u64) {
    counter.fetch_add(value, Ordering::Relaxed);
}

fn get(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

fn fallback_slot(reason: Fallback) -> usize {
    Fallback::ALL
        .iter()
        .position(|r| *r == reason)
        .unwrap_or_default()
}

fn reason_slot(name: &str) -> Option<usize> {
    Reason::NAMES.iter().position(|n| *n == name)
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

fn single(out: &mut String, name: &str, kind: &str, help: &str, value: impl std::fmt::Display) {
    header(out, name, kind, help);
    let _ = writeln!(out, "{name} {value}");
}

impl SearchMetrics {
    /// One search, whatever its outcome.
    pub fn record_search(&self) {
        add(&self.searches, 1);
    }

    /// One segment's lookup.
    pub fn record_segment(&self, lookup: &SegmentLookup) {
        match lookup.read_with {
            ReadWith::PageIndex => add(&self.read_page_index, 1),
            ReadWith::Statistics(reason) => {
                if let Some(slot) = self.read_statistics.get(fallback_slot(reason)) {
                    add(slot, 1);
                }
            }
        }
        let cost = &lookup.cost;
        add(&self.row_groups_kept, cost.row_groups_kept);
        add(&self.row_groups_read, cost.row_groups_read);
        add(&self.pages_read, cost.pages_read);
        add(&self.rows_decoded, cost.rows_decoded);
        add(&self.rows_matched, lookup.rows.len() as u64);
        add(&self.bytes_read, cost.bytes_read);
        add(&self.read_requests, cost.read_requests);
        add(&self.unplanned_requests, cost.unplanned_requests);
    }

    /// A segment a search could not read.
    pub fn record_unavailable(&self, reason: &Reason) {
        if let Some(slot) = reason_slot(reason.name()).and_then(|i| self.unavailable.get(i)) {
            add(slot, 1);
        }
    }

    /// One scrub pass, ended at `ended_seconds` (Unix time).
    pub fn record_scrub(&self, pass: &ScrubPass, ended_seconds: i64) {
        add(&self.scrub_passes, 1);
        add(&self.scrub_cycles, u64::from(pass.cycle_completed));
        add(&self.scrub_checked, pass.checked);
        add(&self.scrub_confirmed, pass.confirmed);
        add(&self.scrub_bytes, pass.bytes_hashed);
        for (slot, count) in self.scrub_failures.iter().zip(pass.failures_by_reason) {
            add(slot, count);
        }
        self.scrub_last_pass_end
            .store(ended_seconds, Ordering::Relaxed);
    }

    /// The metrics, with the page-index cache's counters and limit.
    #[must_use]
    pub fn render(&self, cache: &CacheStats, limits: &CacheLimits) -> String {
        let mut out = String::new();
        single(
            &mut out,
            "isp_search_searches_total",
            "counter",
            "Searches run.",
            get(&self.searches),
        );

        let name = "isp_search_segment_reads_total";
        header(
            &mut out,
            name,
            "counter",
            "Segments read, by how: the checked page index, or row-group statistics and why.",
        );
        let _ = writeln!(
            out,
            "{name}{{path=\"page_index\",reason=\"none\"}} {}",
            get(&self.read_page_index)
        );
        for (reason, count) in Fallback::ALL.iter().zip(&self.read_statistics) {
            let _ = writeln!(
                out,
                "{name}{{path=\"statistics\",reason=\"{}\"}} {}",
                reason.name(),
                get(count)
            );
        }

        let name = "isp_search_segments_unavailable_total";
        header(
            &mut out,
            name,
            "counter",
            "Segments a search could not read, by reason.",
        );
        for (reason, count) in Reason::NAMES.iter().zip(&self.unavailable) {
            let _ = writeln!(out, "{name}{{reason=\"{reason}\"}} {}", get(count));
        }

        for (name, help, counter) in [
            (
                "isp_search_row_groups_kept_total",
                "Row groups kept by footer statistics.",
                &self.row_groups_kept,
            ),
            (
                "isp_search_row_groups_read_total",
                "Row groups read.",
                &self.row_groups_read,
            ),
            (
                "isp_search_pages_read_total",
                "Sort-column data pages read through the page index.",
                &self.pages_read,
            ),
            (
                "isp_search_rows_decoded_total",
                "Rows decoded and tested.",
                &self.rows_decoded,
            ),
            (
                "isp_search_rows_matched_total",
                "Rows that matched a lookup.",
                &self.rows_matched,
            ),
            (
                "isp_search_read_bytes_total",
                "Bytes read from segment files.",
                &self.bytes_read,
            ),
            (
                "isp_search_read_requests_total",
                "Read requests to segment files, after merging.",
                &self.read_requests,
            ),
            (
                "isp_search_unplanned_read_requests_total",
                "Read requests outside the planned reads (expected 0).",
                &self.unplanned_requests,
            ),
        ] {
            single(&mut out, name, "counter", help, get(counter));
        }

        single(
            &mut out,
            "isp_search_page_index_cache_hits_total",
            "counter",
            "Page-index lookups answered from the cache.",
            cache.hits,
        );
        let name = "isp_search_page_index_loads_total";
        header(
            &mut out,
            name,
            "counter",
            "Page indexes loaded, by result: checked, or the fallback reason.",
        );
        let _ = writeln!(out, "{name}{{result=\"checked\"}} {}", cache.checked);
        for reason in Fallback::ALL {
            let count = cache.fallbacks.get(&reason).copied().unwrap_or(0);
            let _ = writeln!(out, "{name}{{result=\"{}\"}} {count}", reason.name());
        }
        single(
            &mut out,
            "isp_search_page_index_checksum_failures_total",
            "counter",
            "Page-index regions whose SHA-256 differed from the catalog's.",
            cache
                .fallbacks
                .get(&Fallback::ChecksumDiffers)
                .copied()
                .unwrap_or(0),
        );
        for (name, kind, help, value) in [
            (
                "isp_search_page_index_cache_evictions_total",
                "counter",
                "Cache entries removed to stay within the limit.",
                cache.evictions,
            ),
            (
                "isp_search_page_index_cache_too_large_total",
                "counter",
                "Page indexes not kept because one alone exceeds the limit.",
                cache.too_large,
            ),
            (
                "isp_search_page_index_cache_entries",
                "gauge",
                "Segments in the cache.",
                cache.entries,
            ),
            (
                "isp_search_page_index_cache_bytes",
                "gauge",
                "Bytes held by the cache.",
                cache.bytes,
            ),
            (
                "isp_search_page_index_cache_limit_bytes",
                "gauge",
                "The cache's byte limit.",
                limits.max_bytes,
            ),
        ] {
            single(&mut out, name, kind, help, value);
        }

        for (name, help, counter) in [
            (
                "isp_search_scrub_passes_total",
                "Scrub passes run.",
                &self.scrub_passes,
            ),
            (
                "isp_search_scrub_cycles_total",
                "Scrub passes that reached the last segment.",
                &self.scrub_cycles,
            ),
            (
                "isp_search_scrub_segments_checked_total",
                "Segments the scrub checked.",
                &self.scrub_checked,
            ),
            (
                "isp_search_scrub_segments_confirmed_total",
                "Segments whose whole-file SHA-256 matched the catalog's.",
                &self.scrub_confirmed,
            ),
            (
                "isp_search_scrub_bytes_hashed_total",
                "Bytes the scrub hashed.",
                &self.scrub_bytes,
            ),
        ] {
            single(&mut out, name, "counter", help, get(counter));
        }
        let name = "isp_search_scrub_failures_total";
        header(
            &mut out,
            name,
            "counter",
            "Segments the scrub could not confirm, by reason; checksum_differs is changed contents.",
        );
        for (reason, count) in Reason::NAMES.iter().zip(&self.scrub_failures) {
            let _ = writeln!(out, "{name}{{reason=\"{reason}\"}} {}", get(count));
        }
        single(
            &mut out,
            "isp_search_scrub_last_pass_end_seconds",
            "gauge",
            "Unix time the last scrub pass ended; 0 before the first.",
            self.scrub_last_pass_end.load(Ordering::Relaxed),
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_reason_has_its_own_name() {
        let reasons = [
            Reason::UnsafePath("x"),
            Reason::OutsideRoot,
            Reason::Missing,
            Reason::NotAFile,
            Reason::Io(String::new()),
            Reason::SizeDiffers {
                catalog: 0,
                file: 0,
            },
            Reason::NotParquet,
            Reason::FooterTooLarge { bytes: 0, limit: 0 },
            Reason::BadFooter(String::new()),
            Reason::FooterDiffers {
                field: "x",
                catalog: String::new(),
                footer: String::new(),
            },
            Reason::ChecksumDiffers,
            Reason::BadData(String::new()),
        ];
        let names: Vec<_> = reasons.iter().map(Reason::name).collect();
        assert_eq!(names, Reason::NAMES);
    }
}
