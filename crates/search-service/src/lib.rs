//! `isp-search` (ADR 0030): the read-only search service. It answers `isp-api` only, over HTTP/1.1 with JSON on a
//! Unix socket, and checks the caller's uid from the kernel (`SO_PEERCRED`) before it parses anything of the request.
//!
//! - [`settings`]: the `search` section of `platform.yaml`, with its login role and limits.
//! - [`http`]: the hand-written, bounded HTTP/1.1 (owner, 11 Dec 2026): one request per connection, size and time
//!   limits, a request id on every call.
//! - [`api`]: the JSON of `POST /v1/lookup` and of errors.
//! - [`server`]: the socket, the caller check, the connection cap, the catalog connections, `/health`, `/ready` and
//!   the scrub's thread (part 2.3b3).
//! - [`monitoring`]: `/metrics`, `/health` and `/ready` on a loopback port for `isp-monitor` (part 2.3b3).
//!
//! Search itself is `search-core`. Nothing here writes to the catalog or to a segment.

#![deny(unsafe_code, clippy::unwrap_used, clippy::expect_used, clippy::panic)]

pub mod api;
pub mod http;
pub mod monitoring;
pub mod server;
pub mod settings;

use std::fmt;

/// A service failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServiceError {
    /// Invalid arguments or configuration.
    Config(String),
    /// Socket, file or database failure.
    Io(String),
}

impl fmt::Display for ServiceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(message) => write!(f, "config error: {message}"),
            Self::Io(message) => write!(f, "{message}"),
        }
    }
}

impl std::error::Error for ServiceError {}
