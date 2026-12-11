//! `isp-search`'s loopback monitoring port (part 2.3b3): `/metrics`, `/health` and `/ready` on
//! `search.metrics_listen`, read by `isp-monitor` like every pipeline service's (Step 1.10a). It is its own small
//! server so `isp-search` does not link the Kafka client that the pipeline services' endpoint lives with.
//!
//! - **`/metrics`:** answers by HTTP status and `busy` answers by limit (`queue_wait`, `connections`), the search
//!   slots and connections in use and their limits, readiness, and everything `search-core` counts: searches,
//!   answers and why they were incomplete, answer times, segment reads, the page-index cache, the scrub and the
//!   segments it found changed. Every label value comes from a fixed list.
//! - **`/health`** answers 200 while the process serves; **`/ready`** repeats the socket's readiness.
//! - **Bounds:** loopback only, one request at a time, an 8 KiB request head, 2 s to read it and 5 s to answer.

use std::fmt::Write as _;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use serde_json::json;

use crate::ServiceError;
use crate::server::Server;

const MAX_HEAD_BYTES: usize = 8 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(2);
const WRITE_TIMEOUT: Duration = Duration::from_secs(5);
const IDLE_ACCEPT: Duration = Duration::from_millis(50);
const TEXT: &str = "text/plain; charset=utf-8";

/// The HTTP statuses `isp-search` answers with on its socket, in metrics order; anything else counts as `other`.
pub const STATUSES: [u16; 13] = [
    200, 400, 403, 404, 405, 408, 411, 413, 415, 422, 431, 501, 503,
];

/// Why a request was answered `busy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Busy {
    /// No search slot came free within `search.queue_wait_ms`.
    QueueWait,
    /// `search.max_connections` were already open.
    Connections,
}

/// What the socket server counts.
#[derive(Debug, Default)]
pub struct Counters {
    answered: [AtomicU64; STATUSES.len() + 1],
    busy_queue_wait: AtomicU64,
    busy_connections: AtomicU64,
}

impl Counters {
    /// One answer on the socket, refusals included.
    pub fn answered(&self, status: u16) {
        let slot = STATUSES
            .iter()
            .position(|s| *s == status)
            .unwrap_or(STATUSES.len());
        if let Some(count) = self.answered.get(slot) {
            count.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// One `busy` answer, by the limit that was hit.
    pub fn busy(&self, why: Busy) {
        let count = match why {
            Busy::QueueWait => &self.busy_queue_wait,
            Busy::Connections => &self.busy_connections,
        };
        count.fetch_add(1, Ordering::Relaxed);
    }

    /// Answers with `status` so far.
    #[must_use]
    pub fn answers(&self, status: u16) -> u64 {
        STATUSES
            .iter()
            .position(|s| *s == status)
            .and_then(|slot| self.answered.get(slot))
            .map_or(0, |count| count.load(Ordering::Relaxed))
    }
}

fn header(out: &mut String, name: &str, kind: &str, help: &str) {
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
}

/// The whole `/metrics` text: the service's own series, then `search-core`'s.
#[must_use]
pub fn render(server: &Server) -> String {
    let counters = server.counters();
    let settings = server.settings();
    let mut out = String::new();
    let name = "isp_search_requests_total";
    header(
        &mut out,
        name,
        "counter",
        "Answers on the socket by HTTP status, refusals included.",
    );
    for (status, count) in STATUSES.iter().zip(&counters.answered) {
        let _ = writeln!(
            out,
            "{name}{{status=\"{status}\"}} {}",
            count.load(Ordering::Relaxed)
        );
    }
    let other = counters
        .answered
        .last()
        .map_or(0, |c| c.load(Ordering::Relaxed));
    let _ = writeln!(out, "{name}{{status=\"other\"}} {other}");
    let name = "isp_search_busy_total";
    header(
        &mut out,
        name,
        "counter",
        "Requests answered busy, by the limit hit: queue_wait (search.queue_wait_ms) or connections \
         (search.max_connections).",
    );
    let _ = writeln!(
        out,
        "{name}{{reason=\"queue_wait\"}} {}\n{name}{{reason=\"connections\"}} {}",
        counters.busy_queue_wait.load(Ordering::Relaxed),
        counters.busy_connections.load(Ordering::Relaxed)
    );
    for (name, help, value) in [
        (
            "isp_search_slots",
            "Search slots: search.max_concurrent_searches.",
            settings.max_concurrent_searches,
        ),
        (
            "isp_search_slots_in_use",
            "Search slots taken now.",
            server.slots_in_use(),
        ),
        (
            "isp_search_connections_limit",
            "Open connections allowed: search.max_connections.",
            settings.max_connections,
        ),
        (
            "isp_search_connections_open",
            "Connections open now.",
            server.connections_open(),
        ),
        (
            "isp_search_ready",
            "1 while the catalog's searchable view can be read and the data root is a directory.",
            usize::from(server.readiness().is_ok()),
        ),
    ] {
        header(&mut out, name, "gauge", help);
        let _ = writeln!(out, "{name} {value}");
    }
    header(
        &mut out,
        "isp_search_build_info",
        "gauge",
        "The running version.",
    );
    let _ = writeln!(
        out,
        "isp_search_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    let searcher = server.searcher();
    out.push_str(
        &searcher
            .metrics()
            .render(&searcher.cache().stats(), &settings.cache),
    );
    out
}

/// The answer to one request head: status and body. Pure, so it is tested without sockets.
#[must_use]
pub fn answer(head: &[u8], server: &Server) -> (u16, String) {
    let line = head
        .split(|b| *b == b'\n')
        .next()
        .and_then(|l| std::str::from_utf8(l).ok())
        .unwrap_or("")
        .trim_end();
    let mut parts = line.split(' ');
    let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    if method != "GET" && method != "HEAD" {
        return (405, "only GET is supported\n".to_owned());
    }
    match target.split('?').next().unwrap_or("") {
        "/metrics" => (200, render(server)),
        "/health" => (200, "ok\n".to_owned()),
        "/ready" => match server.readiness() {
            Ok(()) => (200, "ready\n".to_owned()),
            Err(why) => (503, format!("{why}\n")),
        },
        _ => (
            404,
            "not found: use /metrics, /health or /ready\n".to_owned(),
        ),
    }
}

fn read_head(stream: &mut TcpStream) -> Vec<u8> {
    let mut seen = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while seen.len() < MAX_HEAD_BYTES && !seen.windows(4).any(|w| w == b"\r\n\r\n") {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => seen.extend_from_slice(chunk.get(..read).unwrap_or_default()),
        }
    }
    seen
}

const fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Service Unavailable",
    }
}

/// Binds the monitoring port, loopback only.
///
/// # Errors
/// The address is not loopback, or it cannot be bound.
pub fn bind(address: SocketAddr) -> Result<TcpListener, ServiceError> {
    if !address.ip().is_loopback() {
        return Err(ServiceError::Config(format!(
            "search.metrics_listen {address} is not loopback"
        )));
    }
    let listener = TcpListener::bind(address)
        .map_err(|e| ServiceError::Io(format!("cannot listen on {address}: {e}")))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| ServiceError::Io(format!("cannot configure {address}: {e}")))?;
    Ok(listener)
}

/// Serves the monitoring port, one request at a time, until `stop` is set.
pub fn serve(listener: &TcpListener, server: &Arc<Server>, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        let mut stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(IDLE_ACCEPT);
                continue;
            }
            Err(e) => {
                eprintln!("{}", json!({"metrics_accept_error": e.to_string()}));
                std::thread::sleep(IDLE_ACCEPT);
                continue;
            }
        };
        let configured = stream.set_nonblocking(false).is_ok()
            && stream.set_read_timeout(Some(READ_TIMEOUT)).is_ok()
            && stream.set_write_timeout(Some(WRITE_TIMEOUT)).is_ok();
        if !configured {
            continue;
        }
        let head = read_head(&mut stream);
        let (status, body) = answer(&head, server);
        let response = format!(
            "HTTP/1.1 {status} {}\r\nContent-Type: {TEXT}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            reason_phrase(status),
            body.len(),
            if head.starts_with(b"HEAD ") {
                ""
            } else {
                body.as_str()
            }
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.shutdown(Shutdown::Write);
    }
}
