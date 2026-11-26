//! A small, bounded HTTP endpoint on a loopback socket: `/metrics`, `/health` and `/ready`.
//!
//! - `/metrics`: plain text for our own `isp-monitor`: one `name{labels} value` line per series, plus
//!   `#` comment lines. No external monitoring server reads it (owner decision, 2026-11-25).
//! - `/health`: liveness. 200 while the process serves and its main loop is not wedged.
//! - `/ready`: readiness. 200 only while the service can do its work right now. 503 says why not.
//!
//! Any other path is 404. Only `GET` and `HEAD` are answered.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::KafkaIoError;

const TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HEAD_BYTES: usize = 8192;

type Check = Box<dyn Fn() -> Result<(), String> + Send + Sync>;

/// A read-only document served at one path.
pub type Document = Box<dyn Fn() -> String + Send + Sync>;

/// What the endpoint serves.
pub struct Endpoints {
    /// The plain text for `/metrics`.
    pub metrics: Box<dyn Fn() -> String + Send + Sync>,
    /// Liveness for `/health`.
    pub health: Check,
    /// Readiness for `/ready`.
    pub ready: Check,
    /// Further read-only JSON documents, by path, for example `isp-monitor`'s `/api/alerts`.
    pub json: Vec<(&'static str, Document)>,
}

/// A service's own view of its state, shared with the endpoint.
pub struct Status {
    started: Instant,
    beat_ms: AtomicU64,
    ready: AtomicBool,
    reason: Mutex<String>,
}

impl Default for Status {
    fn default() -> Self {
        Self {
            started: Instant::now(),
            beat_ms: AtomicU64::new(0),
            ready: AtomicBool::new(false),
            reason: Mutex::new("starting".to_owned()),
        }
    }
}

impl Status {
    fn now_ms(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// The main loop is alive.
    pub fn beat(&self) {
        self.beat_ms.store(self.now_ms(), Ordering::Relaxed);
    }

    /// The service can do its work.
    pub fn set_ready(&self) {
        self.beat();
        self.ready.store(true, Ordering::Relaxed);
    }

    /// The service cannot do its work, and why.
    pub fn set_not_ready(&self, reason: &str) {
        let mut slot = self.reason.lock().unwrap_or_else(PoisonError::into_inner);
        reason.clone_into(&mut slot);
        self.ready.store(false, Ordering::Relaxed);
    }

    /// True while ready.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }

    fn stale(&self, limit: Duration) -> bool {
        let limit = u64::try_from(limit.as_millis()).unwrap_or(u64::MAX);
        self.now_ms()
            .saturating_sub(self.beat_ms.load(Ordering::Relaxed))
            > limit
    }

    /// Liveness: the main loop beat within `limit`.
    ///
    /// # Errors
    /// Says how long the loop has been silent.
    pub fn health(&self, limit: Duration) -> Result<(), String> {
        if self.stale(limit) {
            return Err(format!(
                "main loop silent for more than {} s",
                limit.as_secs()
            ));
        }
        Ok(())
    }

    /// Readiness: ready, and the main loop beat within `limit`.
    ///
    /// # Errors
    /// Says why the service is not ready.
    pub fn readiness(&self, limit: Duration) -> Result<(), String> {
        if !self.is_ready() {
            let reason = self.reason.lock().unwrap_or_else(PoisonError::into_inner);
            return Err(reason.clone());
        }
        if self.stale(limit) {
            return Err(format!("no progress for more than {} s", limit.as_secs()));
        }
        Ok(())
    }
}

/// The answer to one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    /// HTTP status.
    pub status: u16,
    /// Body.
    pub body: String,
    /// Media type of the body.
    pub content_type: &'static str,
}

const TEXT: &str = "text/plain; charset=utf-8";
const JSON: &str = "application/json";

/// Answers one request head. Pure, so it is tested without sockets.
#[must_use]
pub fn answer(head: &[u8], endpoints: &Endpoints) -> Reply {
    let line = head
        .split(|b| *b == b'\n')
        .next()
        .and_then(|l| std::str::from_utf8(l).ok())
        .unwrap_or("")
        .trim_end();
    let mut parts = line.split(' ');
    let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or(""));
    if method != "GET" && method != "HEAD" {
        return Reply {
            status: 405,
            body: "only GET is supported\n".to_owned(),
            content_type: TEXT,
        };
    }
    let path = target.split('?').next().unwrap_or("");
    let check = |result: Result<(), String>, good: &str| match result {
        Ok(()) => Reply {
            status: 200,
            body: format!("{good}\n"),
            content_type: TEXT,
        },
        Err(reason) => Reply {
            status: 503,
            body: format!("{reason}\n"),
            content_type: TEXT,
        },
    };
    match path {
        "/metrics" => Reply {
            status: 200,
            body: (endpoints.metrics)(),
            content_type: TEXT,
        },
        "/health" => check((endpoints.health)(), "ok"),
        "/ready" => check((endpoints.ready)(), "ready"),
        _ => match endpoints.json.iter().find(|(route, _)| *route == path) {
            Some((_, document)) => Reply {
                status: 200,
                body: document(),
                content_type: JSON,
            },
            None => Reply {
                status: 404,
                body: "not found: use /metrics, /health or /ready\n".to_owned(),
                content_type: TEXT,
            },
        },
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

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        404 => "Not Found",
        405 => "Method Not Allowed",
        _ => "Service Unavailable",
    }
}

/// Serves the endpoints on an already bound listener, one request at a time.
pub fn serve_listener(listener: &TcpListener, endpoints: &Endpoints) {
    for stream in listener.incoming().flatten() {
        let mut stream = stream;
        let _ = stream.set_read_timeout(Some(TIMEOUT));
        let _ = stream.set_write_timeout(Some(TIMEOUT));
        let head = read_head(&mut stream);
        let reply = answer(&head, endpoints);
        let response = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            reply.status,
            reason_phrase(reply.status),
            reply.content_type,
            reply.body.len(),
            if head.starts_with(b"HEAD ") {
                ""
            } else {
                reply.body.as_str()
            }
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.shutdown(Shutdown::Write);
    }
}

/// Binds `address` and serves the endpoints from a background thread.
///
/// # Errors
/// Fails if the address is not loopback or cannot be bound.
pub fn serve(address: SocketAddr, endpoints: Endpoints) -> Result<(), KafkaIoError> {
    if !address.ip().is_loopback() {
        return Err(KafkaIoError::Config(format!(
            "metrics address {address} is not loopback"
        )));
    }
    let listener = TcpListener::bind(address)
        .map_err(|e| KafkaIoError::Io(format!("cannot listen on {address}: {e}")))?;
    std::thread::spawn(move || serve_listener(&listener, &endpoints));
    Ok(())
}

/// The sum of the known per-partition lags. librdkafka reports -1 for a partition it cannot measure yet.
#[must_use]
pub fn sum_lag(lags: impl IntoIterator<Item = i64>) -> i64 {
    lags.into_iter().filter(|lag| *lag >= 0).sum()
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn endpoints(status: &Arc<Status>) -> Endpoints {
        let (health, ready) = (status.clone(), status.clone());
        Endpoints {
            metrics: Box::new(|| "isp_test_total 1\n".to_owned()),
            health: Box::new(move || health.health(Duration::from_secs(60))),
            ready: Box::new(move || ready.readiness(Duration::from_secs(60))),
            json: Vec::new(),
        }
    }

    #[test]
    fn each_path_has_its_answer() {
        let status = Arc::new(Status::default());
        let e = endpoints(&status);
        status.beat();
        assert_eq!(
            answer(b"GET /metrics HTTP/1.1\r\n\r\n", &e).body,
            "isp_test_total 1\n"
        );
        assert_eq!(answer(b"GET /health HTTP/1.0\r\n\r\n", &e).status, 200);
        let not_ready = answer(b"GET /ready HTTP/1.0\r\n\r\n", &e);
        assert_eq!(
            (not_ready.status, not_ready.body.as_str()),
            (503, "starting\n")
        );
        status.set_ready();
        assert_eq!(answer(b"GET /ready?x=1 HTTP/1.0\r\n\r\n", &e).status, 200);
        status.set_not_ready("catalog unreachable");
        assert_eq!(
            answer(b"GET /ready HTTP/1.0\r\n\r\n", &e).body,
            "catalog unreachable\n"
        );
        assert_eq!(answer(b"GET / HTTP/1.0\r\n\r\n", &e).status, 404);
        assert_eq!(answer(b"POST /ready HTTP/1.0\r\n\r\n", &e).status, 405);
        assert_eq!(answer(b"", &e).status, 405);
    }

    #[test]
    fn a_json_route_answers_as_json_and_others_stay_404() {
        let status = Arc::new(Status::default());
        let mut e = endpoints(&status);
        e.json
            .push(("/api/alerts", Box::new(|| "{\"alerts\":[]}".to_owned())));
        let reply = answer(b"GET /api/alerts HTTP/1.1\r\n\r\n", &e);
        assert_eq!(
            (reply.status, reply.body.as_str(), reply.content_type),
            (200, "{\"alerts\":[]}", "application/json")
        );
        assert_eq!(answer(b"GET /api/other HTTP/1.1\r\n\r\n", &e).status, 404);
        assert_eq!(
            answer(b"GET /metrics HTTP/1.1\r\n\r\n", &e).content_type,
            TEXT
        );
    }

    #[test]
    fn a_wedged_loop_fails_both_checks() {
        let status = Status::default();
        status.set_ready();
        assert_eq!(status.health(Duration::from_secs(60)), Ok(()));
        std::thread::sleep(Duration::from_millis(30));
        assert!(status.health(Duration::from_millis(10)).is_err());
        assert!(status.readiness(Duration::from_millis(10)).is_err());
    }

    #[test]
    fn unknown_lags_are_ignored() {
        assert_eq!(sum_lag([5, -1, 7, 0]), 12);
        assert_eq!(sum_lag([]), 0);
    }

    #[test]
    fn the_socket_serves_real_requests() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let status = Arc::new(Status::default());
        status.set_ready();
        let e = endpoints(&status);
        std::thread::spawn(move || serve_listener(&listener, &e));
        for (path, want) in [("/ready", "200 OK"), ("/nope", "404 Not Found")] {
            let mut stream = TcpStream::connect(address).expect("connect");
            stream
                .write_all(format!("GET {path} HTTP/1.0\r\n\r\n").as_bytes())
                .expect("write");
            let mut text = String::new();
            stream.read_to_string(&mut text).expect("read");
            assert!(
                text.starts_with(&format!("HTTP/1.1 {want}")),
                "{path}: {text}"
            );
        }
    }
}
