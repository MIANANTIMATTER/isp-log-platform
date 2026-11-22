//! Test traffic for the forward path (ADR 0020): replays archive files to a syslog port at a chosen
//! speed, and generates deterministic synthetic logs for several routers.
//!
//! This tool only reads its input files. It is for local test systems: real logs must only be sent
//! to throwaway containers (ADR 0015).

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod cli;
pub mod pace;
pub mod send;
pub mod synth;

use std::fmt;

/// A replay tool failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplayError {
    /// Invalid command line.
    Usage(String),
    /// Invalid inventory or settings.
    Config(String),
    /// A file or network error.
    Io(String),
    /// The tool refused to overwrite something.
    Refused(String),
}

impl ReplayError {
    /// The process exit code.
    #[must_use]
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Io(_) => 1,
            Self::Usage(_) | Self::Config(_) => 2,
            Self::Refused(_) => 4,
        }
    }
}

impl fmt::Display for ReplayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(m) | Self::Config(m) | Self::Io(m) | Self::Refused(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for ReplayError {}
