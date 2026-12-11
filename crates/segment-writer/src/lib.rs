//! Writes canonical events to time-windowed Parquet + Zstd segments.
//!
//! Publication is crash-safe (spec 6.4): a file is written in `.inprogress/`, synced, re-opened and
//! validated, checksummed, and only then linked into place. A segment is **published** only when
//! its manifest exists, so a partial file is never visible to a reader.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod cli;
pub mod manifest;
pub mod quarantine;
pub mod schema;
pub mod writer;

use std::fmt;

pub use manifest::{
    Manifest, PageIndexRegion, list_manifests, page_index_region, read_events, verify_segment,
};
pub use writer::{
    PARTITION_DIR_MODE, PublishSink, SEGMENT_FILE_MODE, SegmentConfig, SegmentWriter, WriteSummary,
};

/// A segment-writing failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentError {
    /// Invalid arguments or configuration.
    Usage(String),
    /// The input contains an invalid event.
    InvalidEvent(String),
    /// I/O failure.
    Io(String),
    /// Parquet or column-format failure.
    Format(String),
    /// A written file failed verification.
    Verification(String),
    /// The output budget is exhausted.
    OutputLimit(String),
    /// The segment is on disk, but registering it failed. Reconciliation can finish the job.
    Catalog(String),
    /// Injected by a crash test.
    InjectedCrash(String),
}

impl SegmentError {
    /// Process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) | Self::Format(_) | Self::InjectedCrash(_) => 1,
            Self::Usage(_) => 2,
            Self::OutputLimit(_) => 3,
            Self::Verification(_) => 4,
            Self::InvalidEvent(_) => 5,
            Self::Catalog(_) => 6,
        }
    }
}

impl fmt::Display for SegmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(m)
            | Self::InvalidEvent(m)
            | Self::Io(m)
            | Self::Format(m)
            | Self::Verification(m)
            | Self::OutputLimit(m)
            | Self::Catalog(m)
            | Self::InjectedCrash(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for SegmentError {}
