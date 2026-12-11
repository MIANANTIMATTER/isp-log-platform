//! `isp-search`'s socket without a database (part 2.3a2): what `bind` accepts and replaces, the caller check, the
//! connection cap, and the answers that need no catalog. Runs in `make check`.

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

mod support;

use catalog::CatalogConfig;
use search_core::{CacheLimits, SearchLimits};
use search_service::server::bind;
use search_service::settings::SearchSettings;
use support::{BODY, Running, call, lookup, post};

fn sandbox(test: &str) -> PathBuf {
    let dir =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("sock-{test}-{}", std::process::id()));
    if dir.exists() {
        fs::remove_dir_all(&dir).expect("clean");
    }
    fs::create_dir_all(dir.join("data")).expect("sandbox");
    dir
}

fn my_uid(dir: &Path) -> u32 {
    fs::metadata(dir).expect("dir").uid()
}

/// Settings whose catalog cannot be reached: nothing listens on port 9 of loopback.
fn settings(dir: &Path, allowed: u32) -> SearchSettings {
    let password_file = dir.join("password");
    fs::write(&password_file, "unused\n").expect("password");
    fs::set_permissions(&password_file, fs::Permissions::from_mode(0o600)).expect("chmod");
    SearchSettings {
        socket_path: dir.join("search.sock"),
        allowed_uids: vec![allowed],
        catalog: CatalogConfig {
            host: "127.0.0.1".to_owned(),
            port: 9,
            database: "none".to_owned(),
            user: "none".to_owned(),
            password_file,
            sslmode: "disable".to_owned(),
            data_root: dir.join("data"),
        },
        max_concurrent_searches: 1,
        queue_wait: Duration::from_millis(100),
        max_connections: 1,
        max_request_bytes: 64 * 1024,
        limits: SearchLimits::default(),
        cache: CacheLimits::default(),
    }
}

#[test]
fn bind_replaces_only_a_stale_socket() {
    let dir = sandbox("bind");
    let path = dir.join("search.sock");
    let listener = bind(&path).expect("bind");
    assert_eq!(
        fs::metadata(&path).expect("socket").permissions().mode() & 0o777,
        0o660
    );
    // Somebody answers there: the start stops.
    let err = bind(&path).expect_err("live");
    assert!(err.to_string().contains("another process answers"), "{err}");
    // Nobody answers any more: the stale socket is replaced.
    drop(listener);
    bind(&path).expect("stale socket replaced");
    // A file that is not a socket is never removed.
    let file = dir.join("file.sock");
    fs::write(&file, "keep").expect("file");
    let err = bind(&file).expect_err("not a socket");
    assert!(err.to_string().contains("is not a socket"), "{err}");
    assert_eq!(fs::read_to_string(&file).expect("kept"), "keep");
    fs::remove_dir_all(&dir).expect("clean");
}

#[test]
fn only_allowed_uids_are_answered() {
    let dir = sandbox("uid");
    let me = my_uid(&dir);
    let server = Running::start(settings(&dir, me + 1));
    let (status, head, body) = call(&server.socket, &lookup("it-uid"));
    assert_eq!(status, 403, "{body}");
    assert!(body.contains("\"forbidden\""), "{body}");
    // The caller's request id is not read: the answer has the service's own.
    assert!(head.contains("X-Request-Id: isp-search-"), "{head}");
    assert!(!body.contains("it-uid"));
    server.stop().expect("stopped");
    fs::remove_dir_all(&dir).expect("clean");
}

#[test]
fn answers_without_a_catalog_are_clear_and_never_empty_results() {
    let dir = sandbox("nodb");
    let me = my_uid(&dir);
    let server = Running::start(settings(&dir, me));
    let socket = server.socket.clone();

    let (status, head, body) = call(&socket, "GET /health HTTP/1.1\r\n\r\n");
    assert_eq!(status, 200, "{body}");
    assert!(
        head.contains("X-Request-Id: isp-search-") && head.contains("Connection: close"),
        "{head}"
    );
    let (status, _, body) = call(
        &socket,
        "HEAD /health HTTP/1.1\r\nX-Request-Id: h-1\r\n\r\n",
    );
    assert_eq!((status, body.as_str()), (200, ""));

    // The catalog is unreachable: not ready, and a lookup says so instead of answering "no rows".
    let (status, head, body) = call(&socket, "GET /ready HTTP/1.1\r\nX-Request-Id: r-1\r\n\r\n");
    assert_eq!(status, 503, "{body}");
    assert!(
        head.contains("X-Request-Id: r-1") && head.contains("Retry-After: 1"),
        "{head}"
    );
    assert!(body.contains("\"not_ready\""), "{body}");
    let (status, head, body) = call(&socket, &lookup("l-1"));
    assert_eq!(status, 503, "{body}");
    assert!(head.contains("X-Request-Id: l-1"), "{head}");
    assert!(
        body.contains("\"catalog_unavailable\"") && !body.contains("rows"),
        "{body}"
    );

    // Requests refused before anything is read, each with its own code.
    for (raw, want, code) in [
        (
            lookup("x").replace("X-Request-Id: x\r\n", ""),
            400,
            "request_id_required",
        ),
        (
            lookup("x").replace("application/json", "text/plain"),
            415,
            "unsupported_media_type",
        ),
        (
            post("x", &BODY.replace("tcp", "icmp")),
            400,
            "invalid_request",
        ),
        (
            post(
                "x",
                &BODY.replace(r#""time""#, r#""tolerance_seconds":3601,"time""#),
            ),
            400,
            "invalid_request",
        ),
        (
            "GET /v1/lookup HTTP/1.1\r\nX-Request-Id: x\r\n\r\n".to_owned(),
            405,
            "method_not_allowed",
        ),
        (
            "POST /ready HTTP/1.1\r\nContent-Length: 0\r\n\r\n".to_owned(),
            405,
            "method_not_allowed",
        ),
        (
            "GET /v1/export HTTP/1.1\r\nX-Request-Id: x\r\n\r\n".to_owned(),
            404,
            "not_found",
        ),
        (
            "GET /health HTTP/1.1\r\nX-Request-Id: bad id\r\n\r\n".to_owned(),
            400,
            "bad_request",
        ),
        (
            "POST /v1/lookup HTTP/1.1\r\nX-Request-Id: x\r\nContent-Length: 70000\r\n\r\n"
                .to_owned(),
            413,
            "payload_too_large",
        ),
    ] {
        let (status, _, body) = call(&socket, &raw);
        assert_eq!(status, want, "{raw}: {body}");
        assert!(
            body.contains(&format!("\"code\":\"{code}\"")),
            "{raw}: {body}"
        );
    }

    // One connection at a time: a caller that sends nothing holds the only one; the next is told "busy" at once.
    let idle = UnixStream::connect(&socket).expect("idle");
    std::thread::sleep(Duration::from_millis(200));
    let started = Instant::now();
    let (status, head, body) = call(&socket, "GET /health HTTP/1.1\r\n\r\n");
    assert_eq!(status, 503, "{body}");
    assert!(
        body.contains("\"busy\"") && head.contains("Retry-After: 1"),
        "{head}{body}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(idle);

    server.stop().expect("stopped");
    assert!(!socket.exists(), "the socket is removed on the way out");
    fs::remove_dir_all(&dir).expect("clean");
}
