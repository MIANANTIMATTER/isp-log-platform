//! Helpers shared by the socket and PostgreSQL tests: a running service and a raw HTTP call.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use search_service::ServiceError;
use search_service::server::run;
use search_service::settings::SearchSettings;

pub struct Running {
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<Result<(), ServiceError>>>,
    pub socket: PathBuf,
}

impl Running {
    pub fn start(settings: SearchSettings) -> Self {
        let socket = settings.socket_path.clone();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let thread = std::thread::spawn(move || run(settings, &flag));
        let started = Instant::now();
        while !socket.exists() {
            assert!(
                started.elapsed() < Duration::from_secs(10),
                "the socket never appeared"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        Self {
            stop,
            thread: Some(thread),
            socket,
        }
    }

    pub fn stop(mut self) -> Result<(), ServiceError> {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().expect("thread").join().expect("join")
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// Sends raw bytes and returns the status, the head and the body.
pub fn call(socket: &Path, raw: &str) -> (u16, String, String) {
    let mut stream = UnixStream::connect(socket).expect("connect");
    stream.write_all(raw.as_bytes()).expect("write");
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => bytes.extend_from_slice(&chunk[..n]),
            // A reset after the whole answer arrived is still that answer.
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset && !bytes.is_empty() => break,
            Err(e) => panic!("read: {e}"),
        }
    }
    let text = String::from_utf8(bytes).expect("utf-8");
    let (head, body) = text.split_once("\r\n\r\n").expect("a head");
    let status = head[9..12].parse().expect("status");
    (status, head.to_owned(), body.to_owned())
}

/// A loopback address with a port nobody listens on now, for `search.metrics_listen`.
pub fn free_port() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .expect("a free port")
}

/// `GET path` on the monitoring port: the status and the body.
pub fn get(address: SocketAddr, raw: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).expect("connect");
    stream.write_all(raw.as_bytes()).expect("write");
    let mut text = String::new();
    stream.read_to_string(&mut text).expect("read");
    let (head, body) = text.split_once("\r\n\r\n").expect("a head");
    (head[9..12].parse().expect("status"), body.to_owned())
}

/// Waits until the monitoring port answers.
pub fn wait_listening(address: SocketAddr) {
    let started = Instant::now();
    while TcpStream::connect(address).is_err() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the monitoring port never opened"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

pub const BODY: &str = r#"{"tenants":["tenant-a"],"public_ip":"203.0.113.7","public_port":1,"protocol":"tcp","time":"2026-11-18T19:20:00Z"}"#;

pub fn post(id: &str, body: &str) -> String {
    format!(
        "POST /v1/lookup HTTP/1.1\r\nX-Request-Id: {id}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

pub fn lookup(id: &str) -> String {
    post(id, BODY)
}

/// Waits until `/ready` answers 200.
pub fn wait_ready(socket: &Path) {
    let started = Instant::now();
    loop {
        let (status, _, body) = call(socket, "GET /ready HTTP/1.1\r\n\r\n");
        if status == 200 {
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(20),
            "never ready: {body}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
