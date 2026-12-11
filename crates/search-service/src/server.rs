//! The socket server of `isp-search` (ADR 0030, decision 2).
//!
//! 1. **The socket** is created at `search.socket_path` with mode 0660. A file already there is replaced only when
//!    it is a socket that nobody answers on; anything else stops the start.
//! 2. **The caller** is checked first: its uid, from the kernel (`SO_PEERCRED`), must be in `search.allowed_uids`.
//!    Anyone else gets 403; their request is never parsed.
//! 3. **Connections** are capped at `search.max_connections`; one more gets `busy` at once. Each connection has its
//!    own thread, one request, socket timeouts, and closes after the answer.
//! 4. **Searches** take one of `search.max_concurrent_searches` slots, each with its own catalog connection as
//!    `search.user`. A search waits at most `search.queue_wait_ms` for a slot, then gets `busy` with
//!    `Retry-After`, never an empty answer. A request is checked before it waits.
//! 5. **`/health`** answers while the process serves. **`/ready`** answers 200 only while the catalog's searchable
//!    view can be read and the data root is a directory, checked every [`READY_EVERY`].
//! 6. **Monitoring** (part 2.3b3): `/metrics`, `/health` and `/ready` are also served on `search.metrics_listen`, a
//!    loopback TCP port, for `isp-monitor` ([`crate::monitoring`]).
//! 7. **The scrub** (part 2.3b3): one thread runs scrub passes with its own catalog connection, pausing
//!    `search.scrub.pause_seconds` between them, resuming each where the last stopped. A segment it finds changed is
//!    not read again by this process (ADR 0030, owner decision 5), and one line of JSON says so at once.
//!
//! One line of JSON per request goes to stderr: request id, caller uid, path, status, rows and time. The lookup's
//! values are never logged; `isp-api` audits them (ADR 0031).

use std::fs;
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use catalog::CatalogConfig;
use postgres::Client;
use search_core::{
    DEFAULT_MAX_FOOTER_BYTES, DataRoot, PruneError, SearchError, Searcher, SegmentRef,
};
use serde_json::json;

use crate::ServiceError;
use crate::api::{answer_json, error_json, parse_lookup};
use crate::http::{self, HttpError, Request};
use crate::monitoring::{self, Busy, Counters};
use crate::settings::SearchSettings;

/// How often readiness is checked.
pub const READY_EVERY: Duration = Duration::from_secs(2);
const READ_TIMEOUT: Duration = Duration::from_secs(5);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const IDLE_ACCEPT: Duration = Duration::from_millis(25);
const RETRY_AFTER_SECONDS: u64 = 1;
const DRAIN_TIMEOUT: Duration = Duration::from_millis(20);
const DRAIN_BYTES: usize = 128 * 1024;

/// One catalog connection per search slot, made when first needed and made again after it failed.
struct Slots {
    count: usize,
    free: Mutex<Vec<Option<Client>>>,
    returned: Condvar,
}

impl Slots {
    fn new(count: usize) -> Self {
        Self {
            count,
            free: Mutex::new((0..count).map(|_| None).collect()),
            returned: Condvar::new(),
        }
    }

    /// Slots taken by searches now.
    fn in_use(&self) -> usize {
        let free = self
            .free
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len();
        self.count.saturating_sub(free)
    }

    /// A free slot, waiting at most `wait`.
    fn take(&self, wait: Duration) -> Option<Slot<'_>> {
        let deadline = Instant::now() + wait;
        let mut free = self.free.lock().unwrap_or_else(PoisonError::into_inner);
        loop {
            if let Some(client) = free.pop() {
                return Some(Slot {
                    slots: self,
                    client,
                });
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return None;
            }
            free = self
                .returned
                .wait_timeout(free, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}

/// A taken slot; it goes back on drop.
struct Slot<'a> {
    slots: &'a Slots,
    client: Option<Client>,
}

impl Slot<'_> {
    fn client(&mut self, config: &CatalogConfig) -> Result<&mut Client, String> {
        if self.client.as_ref().is_none_or(Client::is_closed) {
            self.client = Some(config.connect().map_err(|e| e.to_string())?);
        }
        self.client
            .as_mut()
            .ok_or_else(|| "no catalog connection".to_owned())
    }

    /// Drops a connection that failed, so the next search connects again.
    fn discard(&mut self) {
        self.client = None;
    }
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.slots
            .free
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(self.client.take());
        self.slots.returned.notify_one();
    }
}

/// Everything a request needs, shared by every connection.
pub struct Server {
    settings: SearchSettings,
    searcher: Searcher,
    slots: Slots,
    ready: Mutex<Result<(), String>>,
    active: AtomicUsize,
    next_id: AtomicU64,
    counters: Counters,
}

/// One answer.
struct Reply {
    status: u16,
    body: String,
    retry_after: Option<u64>,
    rows: Option<usize>,
}

impl Reply {
    fn ok(body: String) -> Self {
        Self {
            status: 200,
            body,
            retry_after: None,
            rows: None,
        }
    }

    fn error(status: u16, request_id: &str, code: &str, message: &str) -> Self {
        Self {
            status,
            body: error_json(request_id, code, message),
            retry_after: (status == 503).then_some(RETRY_AFTER_SECONDS),
            rows: None,
        }
    }
}

impl Server {
    /// A server over the settings' data root.
    ///
    /// # Errors
    /// The data root cannot be opened or a limit is out of range.
    pub fn new(settings: SearchSettings) -> Result<Self, ServiceError> {
        settings.validate()?;
        let root =
            DataRoot::open(&settings.catalog.data_root, DEFAULT_MAX_FOOTER_BYTES).map_err(|e| {
                ServiceError::Io(format!(
                    "cannot open the data root {}: {e}",
                    settings.catalog.data_root.display()
                ))
            })?;
        let searcher = Searcher::new(root, settings.cache, settings.limits)
            .map_err(|e| ServiceError::Config(e.to_string()))?;
        Ok(Self {
            slots: Slots::new(settings.max_concurrent_searches),
            settings,
            searcher,
            ready: Mutex::new(Err("starting".to_owned())),
            active: AtomicUsize::new(0),
            next_id: AtomicU64::new(1),
            counters: Counters::default(),
        })
    }

    /// The searcher, for its metrics and cache.
    #[must_use]
    pub const fn searcher(&self) -> &Searcher {
        &self.searcher
    }

    /// The settings.
    #[must_use]
    pub const fn settings(&self) -> &SearchSettings {
        &self.settings
    }

    /// Answers by status and `busy` answers by limit.
    #[must_use]
    pub const fn counters(&self) -> &Counters {
        &self.counters
    }

    /// Search slots taken now.
    #[must_use]
    pub fn slots_in_use(&self) -> usize {
        self.slots.in_use()
    }

    /// Connections open now.
    #[must_use]
    pub fn connections_open(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    fn generated_id(&self) -> String {
        format!(
            "isp-search-{}-{}",
            std::process::id(),
            self.next_id.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// Checks readiness once: the searchable view can be read and the data root is a directory.
    pub fn check_ready(&self, probe: &mut Option<Client>) {
        let result = (|| {
            if !fs::metadata(&self.settings.catalog.data_root).is_ok_and(|m| m.is_dir()) {
                return Err("the data root is not a readable directory".to_owned());
            }
            if probe.as_ref().is_none_or(Client::is_closed) {
                *probe = Some(
                    self.settings
                        .catalog
                        .connect()
                        .map_err(|e| format!("catalog unreachable: {e}"))?,
                );
            }
            let client = probe
                .as_mut()
                .ok_or_else(|| "catalog unreachable".to_owned())?;
            client
                .query("SELECT 1 FROM isp_catalog.searchable_segments LIMIT 1", &[])
                .map_err(|e| format!("cannot read the searchable view: {e}"))?;
            Ok(())
        })();
        if result.is_err() {
            *probe = None;
        }
        *self.ready.lock().unwrap_or_else(PoisonError::into_inner) = result;
    }

    /// The last readiness check: `Ok` or why not.
    ///
    /// # Errors
    /// Why `isp-search` is not ready.
    pub fn readiness(&self) -> Result<(), String> {
        self.ready
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn lookup(&self, request: &Request, request_id: &str) -> Reply {
        let invalid = |message: &str| Reply::error(400, request_id, "invalid_request", message);
        if request.content_type.as_deref() != Some("application/json") {
            return Reply::error(
                415,
                request_id,
                "unsupported_media_type",
                "send Content-Type: application/json",
            );
        }
        let lookup = match parse_lookup(&request.body) {
            Ok(lookup) => lookup,
            Err(why) => return invalid(&why),
        };
        // Checked before it waits for a slot, so a bad request never queues.
        if let Err(e) = self.searcher.window(&lookup) {
            return invalid(&e.to_string());
        }
        let Some(mut slot) = self.slots.take(self.settings.queue_wait) else {
            self.counters.busy(Busy::QueueWait);
            return Reply::error(
                503,
                request_id,
                "busy",
                "every search slot is taken; try again shortly",
            );
        };
        let client = match slot.client(&self.settings.catalog) {
            Ok(client) => client,
            Err(why) => {
                eprintln!("{}", json!({"request_id": request_id, "catalog": why}));
                return Reply::error(
                    503,
                    request_id,
                    "catalog_unavailable",
                    "the catalog cannot be reached",
                );
            }
        };
        match self.searcher.exact(client, &lookup) {
            Ok(answer) => {
                let mut reply = Reply::ok(answer_json(request_id, &answer));
                reply.rows = Some(answer.rows.len());
                reply
            }
            Err(SearchError::Invalid(why) | SearchError::Prune(PruneError::Invalid(why))) => {
                invalid(&why)
            }
            Err(SearchError::Prune(e @ PruneError::TooManySegments { .. })) => {
                Reply::error(422, request_id, "too_many_segments", &e.to_string())
            }
            Err(SearchError::Prune(PruneError::Database(e))) => {
                slot.discard();
                eprintln!(
                    "{}",
                    json!({"request_id": request_id, "catalog": e.to_string()})
                );
                Reply::error(
                    503,
                    request_id,
                    "catalog_unavailable",
                    "the catalog could not be read",
                )
            }
        }
    }

    fn route(&self, request: &Request, request_id: &str) -> Reply {
        let method = request.method.as_str();
        let wrong_method = |allowed: &str| {
            Reply::error(
                405,
                request_id,
                "method_not_allowed",
                &format!("use {allowed}"),
            )
        };
        match request.path.as_str() {
            "/health" if matches!(method, "GET" | "HEAD") => {
                Reply::ok(json!({"request_id": request_id, "status": "ok"}).to_string())
            }
            "/ready" if matches!(method, "GET" | "HEAD") => match self.readiness() {
                Ok(()) => {
                    Reply::ok(json!({"request_id": request_id, "status": "ready"}).to_string())
                }
                Err(why) => Reply::error(503, request_id, "not_ready", &why),
            },
            "/health" | "/ready" => wrong_method("GET"),
            "/v1/lookup" if method == "POST" => self.lookup(request, request_id),
            "/v1/lookup" => wrong_method("POST"),
            _ => Reply::error(
                404,
                request_id,
                "not_found",
                "use POST /v1/lookup, GET /health or GET /ready",
            ),
        }
    }

    /// Answers one connection from an allowed caller.
    fn answer(&self, stream: &mut UnixStream, uid: u32) {
        let started = Instant::now();
        let request = http::read_request(stream, self.settings.max_request_bytes);
        let (request_id, path, head_only, reply) = match &request {
            Err(HttpError::Gone) => return,
            Err(e) => {
                let id = self.generated_id();
                let (status, code) = e.status();
                let reply = Reply::error(status, &id, code, &e.message());
                (id, String::new(), false, reply)
            }
            Ok(r) => {
                let id = r.request_id.clone().unwrap_or_else(|| self.generated_id());
                let reply = if r.request_id.is_none() && r.path.starts_with("/v1/") {
                    Reply::error(400, &id, "request_id_required", "send X-Request-Id")
                } else {
                    self.route(r, &id)
                };
                (id, r.path.clone(), r.method == "HEAD", reply)
            }
        };
        let mut bytes = http::response(reply.status, &request_id, &reply.body, reply.retry_after);
        if head_only {
            bytes.truncate(bytes.len() - reply.body.len());
        }
        let _ = stream.write_all(&bytes);
        let _ = stream.shutdown(std::net::Shutdown::Write);
        self.counters.answered(reply.status);
        eprintln!(
            "{}",
            json!({
                "request_id": request_id,
                "uid": uid,
                "path": path,
                "status": reply.status,
                "rows": reply.rows,
                "ms": started.elapsed().as_millis(),
            })
        );
    }
}

/// Replies at once and closes. The request is not parsed: what has already arrived is discarded, briefly and up to
/// a bound, only so that closing does not turn the answer into a reset (Linux resets a Unix socket closed with
/// unread data).
fn refuse(stream: &mut UnixStream, request_id: &str, status: u16, code: &str, message: &str) {
    let _ = stream.set_read_timeout(Some(DRAIN_TIMEOUT));
    let mut chunk = [0u8; 4096];
    let mut drained = 0;
    while drained < DRAIN_BYTES {
        match std::io::Read::read(stream, &mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => drained += read,
        }
    }
    let retry = (status == 503).then_some(RETRY_AFTER_SECONDS);
    let _ = stream.write_all(&http::response(
        status,
        request_id,
        &error_json(request_id, code, message),
        retry,
    ));
    let _ = stream.shutdown(std::net::Shutdown::Write);
}

/// Creates the socket, replacing only a stale socket file.
///
/// # Errors
/// Another process answers on the path, the path holds something else, or binding fails.
pub fn bind(path: &Path) -> Result<UnixListener, ServiceError> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_socket() => {
            if UnixStream::connect(path).is_ok() {
                return Err(ServiceError::Io(format!(
                    "another process answers on {}",
                    path.display()
                )));
            }
            fs::remove_file(path).map_err(|e| {
                ServiceError::Io(format!(
                    "cannot remove the stale socket {}: {e}",
                    path.display()
                ))
            })?;
        }
        Ok(_) => {
            return Err(ServiceError::Io(format!(
                "{} exists and is not a socket",
                path.display()
            )));
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {}
        Err(e) => {
            return Err(ServiceError::Io(format!(
                "cannot inspect {}: {e}",
                path.display()
            )));
        }
    }
    let listener = UnixListener::bind(path)
        .map_err(|e| ServiceError::Io(format!("cannot listen on {}: {e}", path.display())))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o660))
        .map_err(|e| ServiceError::Io(format!("cannot set the mode of {}: {e}", path.display())))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| ServiceError::Io(format!("cannot configure {}: {e}", path.display())))?;
    Ok(listener)
}

/// The caller's uid, from the kernel.
fn peer_uid(stream: &UnixStream) -> Option<u32> {
    rustix::net::sockopt::socket_peercred(stream)
        .ok()
        .map(|cred| cred.uid.as_raw())
}

/// Serves until `stop` is set.
pub fn serve(listener: &UnixListener, server: &Arc<Server>, stop: &AtomicBool) {
    while !stop.load(Ordering::Relaxed) {
        let mut stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(IDLE_ACCEPT);
                continue;
            }
            Err(e) => {
                eprintln!("{}", json!({"accept_error": e.to_string()}));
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
        let uid = peer_uid(&stream);
        let id = server.generated_id();
        let Some(uid) = uid.filter(|u| server.settings.allowed_uids.contains(u)) else {
            refuse(
                &mut stream,
                &id,
                403,
                "forbidden",
                "this caller may not use isp-search",
            );
            server.counters.answered(403);
            eprintln!("{}", json!({"request_id": id, "uid": uid, "status": 403}));
            continue;
        };
        if server.active.fetch_add(1, Ordering::AcqRel) >= server.settings.max_connections {
            server.active.fetch_sub(1, Ordering::AcqRel);
            server.counters.busy(Busy::Connections);
            server.counters.answered(503);
            refuse(
                &mut stream,
                &id,
                503,
                "busy",
                "too many open connections; try again shortly",
            );
            continue;
        }
        let server = Arc::clone(server);
        let spawned = std::thread::Builder::new()
            .name("isp-search-conn".to_owned())
            .spawn(move || {
                server.answer(&mut stream, uid);
                server.active.fetch_sub(1, Ordering::AcqRel);
            });
        if let Err(e) = spawned {
            eprintln!("{}", json!({"spawn_error": e.to_string()}));
        }
    }
}

/// Sleeps `length`, or less once `stop` is set.
fn pause(length: Duration, stop: &AtomicBool) {
    let until = Instant::now() + length;
    while Instant::now() < until && !stop.load(Ordering::Relaxed) {
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Runs scrub passes until `stop` is set, with their own catalog connection (part 2.3b3). Each pass resumes where
/// the last one stopped; a catalog failure is logged and the next pass starts after the pause.
fn scrub_loop(server: &Server, stop: &AtomicBool) {
    let stopped = || stop.load(Ordering::Relaxed);
    let newly_changed = |segment: &SegmentRef| {
        eprintln!(
            "{}",
            json!({
                "event": "segment_changed",
                "segment_id": segment.segment_id,
                "relative_path": segment.relative_path,
                "reason": "checksum_differs",
                "action": "not read again by this process; see docs/runbooks/search.md",
            })
        );
    };
    let mut client: Option<Client> = None;
    let mut resume: Option<String> = None;
    while !stopped() {
        if client.as_ref().is_none_or(Client::is_closed) {
            match server.settings.catalog.connect() {
                Ok(connected) => client = Some(connected),
                Err(e) => {
                    eprintln!(
                        "{}",
                        json!({"event": "scrub_catalog", "error": e.to_string()})
                    );
                    pause(server.settings.scrub_pause, stop);
                    continue;
                }
            }
        }
        let Some(connected) = client.as_mut() else {
            continue;
        };
        match server.searcher.scrub(
            connected,
            resume.as_deref(),
            &server.settings.scrub,
            &stopped,
            &newly_changed,
        ) {
            Ok(pass) => {
                for failure in &pass.failures {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "scrub_failure",
                            "segment_id": failure.segment_id,
                            "relative_path": failure.relative_path,
                            "reason": failure.reason.name(),
                            "detail": failure.reason.to_string(),
                        })
                    );
                }
                eprintln!(
                    "{}",
                    json!({
                        "event": "scrub_pass",
                        "checked": pass.checked,
                        "confirmed": pass.confirmed,
                        "failures": pass.failures.len() as u64 + pass.failures_not_listed,
                        "bytes_hashed": pass.bytes_hashed,
                        "cycle_completed": pass.cycle_completed,
                        "seconds": pass.seconds,
                    })
                );
                resume = pass.resume_after;
            }
            Err(e) => {
                eprintln!(
                    "{}",
                    json!({"event": "scrub_catalog", "error": e.to_string()})
                );
                client = None;
            }
        }
        pause(server.settings.scrub_pause, stop);
    }
}

/// Runs `isp-search` until `stop` is set: binds the socket and the loopback monitoring port, checks readiness and
/// runs the scrub in the background, serves, and removes the socket on the way out.
///
/// # Errors
/// The data root, the limits, the socket or the monitoring port.
pub fn run(settings: SearchSettings, stop: &Arc<AtomicBool>) -> Result<(), ServiceError> {
    let socket_path = settings.socket_path.clone();
    let server = Arc::new(Server::new(settings)?);
    let metrics = monitoring::bind(server.settings.metrics_listen)?;
    let listener = bind(&socket_path)?;
    let spawn = |name: &str, work: Box<dyn FnOnce() + Send>| {
        std::thread::Builder::new()
            .name(name.to_owned())
            .spawn(work)
            .map_err(|e| ServiceError::Io(format!("cannot start {name}: {e}")))
    };
    let (probe_server, probe_stop) = (Arc::clone(&server), Arc::clone(stop));
    let prober = spawn(
        "isp-search-ready",
        Box::new(move || {
            let mut probe = None;
            while !probe_stop.load(Ordering::Relaxed) {
                probe_server.check_ready(&mut probe);
                pause(READY_EVERY, &probe_stop);
            }
        }),
    )?;
    let (metrics_server, metrics_stop) = (Arc::clone(&server), Arc::clone(stop));
    let monitor = spawn(
        "isp-search-metrics",
        Box::new(move || monitoring::serve(&metrics, &metrics_server, &metrics_stop)),
    )?;
    let (scrub_server, scrub_stop) = (Arc::clone(&server), Arc::clone(stop));
    let scrubber = spawn(
        "isp-search-scrub",
        Box::new(move || scrub_loop(&scrub_server, &scrub_stop)),
    )?;
    eprintln!(
        "{}",
        json!({
            "event": "started",
            "socket": socket_path.display().to_string(),
            "metrics": server.settings.metrics_listen.to_string(),
            "max_concurrent_searches": server.settings.max_concurrent_searches,
            "max_connections": server.settings.max_connections,
        })
    );
    serve(&listener, &server, stop);
    let _ = fs::remove_file(&socket_path);
    for thread in [prober, monitor, scrubber] {
        let _ = thread.join();
    }
    eprintln!("{}", json!({"event": "stopped"}));
    Ok(())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn a_search_waits_for_a_slot_at_most_the_queue_wait() {
        let slots = Slots::new(2);
        let first = slots.take(Duration::ZERO).expect("first");
        let second = slots.take(Duration::ZERO).expect("second");
        let started = Instant::now();
        assert!(
            slots.take(Duration::from_millis(100)).is_none(),
            "all taken"
        );
        assert!(started.elapsed() >= Duration::from_millis(100));
        drop(first);
        assert!(slots.take(Duration::ZERO).is_some(), "returned on drop");
        // A slot given back while another search waits is taken at once.
        std::thread::scope(|scope| {
            let waiter = scope.spawn(|| slots.take(Duration::from_secs(10)).is_some());
            std::thread::sleep(Duration::from_millis(50));
            drop(second);
            assert!(waiter.join().expect("waiter"));
        });
        assert_eq!(
            slots.free.lock().expect("lock").len(),
            2,
            "every slot came back"
        );
    }
}
