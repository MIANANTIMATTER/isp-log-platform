//! Startup, the bounded connection loop and the metrics endpoint.

use std::io::{BufReader, ErrorKind, Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use common::envelope::{decode_envelope, parse_ingest_id};
use inventory::{InventoryHandle, PlatformSettings, ReloadOutcome};
use kafka_io::KafkaSettings;
use kafka_io::consumer::read_topic_tail;

use crate::ForwardError;
use crate::ack::BatchProducer;
use crate::http::{self, ReadError};
use crate::metrics::Metrics;
use crate::pipeline::{Context, Outcome, process};
use crate::recent::RecentIds;
use crate::settings::{self, ForwardSettings};

const INGEST_PATH: &str = "/ingest";
const HEALTH_PATH: &str = "/health";
/// A connection with no request for this long is closed.
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const READ_BUFFER_BYTES: usize = 256 * 1024;
const RECOVERY_RETRY: Duration = Duration::from_secs(2);
const METRICS_TIMEOUT: Duration = Duration::from_secs(5);

/// Reads the end of each partition, so a batch retried after a crash is recognized. It repeats
/// until Kafka answers. The receiver does not listen until it has the answer.
fn recover(kafka: &KafkaSettings, settings: &ForwardSettings, context: &Context) {
    let limit = i64::try_from(settings.recovery_lines_per_partition()).unwrap_or(i64::MAX);
    loop {
        let mut ids: Vec<u128> = Vec::new();
        let result = read_topic_tail(kafka, &kafka.raw_topic, limit, |_, _, payload| {
            if let Ok(envelope) = decode_envelope(payload, kafka.max_message_bytes)
                && let Some(id) = parse_ingest_id(&envelope.ingest_id)
            {
                ids.push(id);
            }
            Ok(())
        });
        match result {
            Ok(_) => {
                context
                    .metrics
                    .ids_recovered
                    .store(ids.len() as u64, Ordering::Relaxed);
                context.recent.seed(ids);
                return;
            }
            Err(error) => {
                eprintln!("isp-forward: waiting for Kafka: {error}");
                std::thread::sleep(RECOVERY_RETRY);
            }
        }
    }
}

fn serve_connection(
    stream: TcpStream,
    context: &Context,
    max_body: usize,
) -> Result<(), ReadError> {
    stream.set_read_timeout(Some(IDLE_TIMEOUT))?;
    stream.set_nodelay(true)?;
    let mut writer = stream.try_clone()?;
    let mut reader = BufReader::with_capacity(READ_BUFFER_BYTES, stream);
    let mut body = Vec::new();
    loop {
        let head = match http::read_head(&mut reader) {
            Ok(head) => head,
            Err(ReadError::Closed) => return Ok(()),
            Err(ReadError::Bad(status)) => {
                http::respond(&mut writer, status, false)?;
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        // rsyslog calls this before it retries, so a receiver that is down costs no retry storm.
        if head.method == "GET" && head.path == HEALTH_PATH {
            http::respond(&mut writer, 200, head.keep_alive)?;
            if head.keep_alive {
                continue;
            }
            return Ok(());
        }
        if head.path != INGEST_PATH {
            http::respond(&mut writer, 404, false)?;
            return Ok(());
        }
        if head.method != "POST" {
            http::respond(&mut writer, 405, false)?;
            return Ok(());
        }
        if head.content_length > max_body as u64 {
            http::respond(&mut writer, 413, false)?;
            return Ok(());
        }
        if head.expects_continue {
            writer.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
            writer.flush()?;
        }
        http::read_body(&mut reader, head.content_length, &mut body)?;
        match process(context, &body) {
            Outcome::Delivered => http::respond(&mut writer, 200, head.keep_alive)?,
            Outcome::TooLarge => {
                http::respond(&mut writer, 413, false)?;
                return Ok(());
            }
            Outcome::Failed => {
                http::respond(&mut writer, 503, false)?;
                return Ok(());
            }
        }
        if !head.keep_alive {
            return Ok(());
        }
    }
}

/// Reads the request head, so closing the socket afterwards cannot reset the client's read.
fn drain_request_head(stream: &mut TcpStream) {
    let mut seen = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while seen.len() < http::MAX_HEAD_BYTES && !seen.windows(4).any(|w| w == b"\r\n\r\n") {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => seen.extend_from_slice(chunk.get(..read).unwrap_or_default()),
        }
    }
}

fn serve_metrics(listener: &TcpListener, context: &Context) {
    for stream in listener.incoming().flatten() {
        let mut stream = stream;
        let _ = stream.set_read_timeout(Some(METRICS_TIMEOUT));
        let _ = stream.set_write_timeout(Some(METRICS_TIMEOUT));
        drain_request_head(&mut stream);
        let text = context.metrics.render(&context.producer.counters);
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
            text.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.shutdown(Shutdown::Write);
    }
}

fn watch_inventory(context: &Context, every: Duration) {
    loop {
        std::thread::sleep(every);
        match context.inventory.reload() {
            Ok(ReloadOutcome::Unchanged) => {}
            Ok(ReloadOutcome::Applied { from, to, .. }) => {
                eprintln!("isp-forward: inventory config_version {from} -> {to}");
            }
            // The running version stays active.
            Err(error) => eprintln!("isp-forward: inventory reload refused: {error}"),
        }
    }
}

/// Runs the receiver until the process is stopped.
///
/// # Errors
/// Fails on invalid configuration or if a port cannot be opened.
pub fn run(config: &Path, inventory_path: &Path) -> Result<(), ForwardError> {
    let settings = settings::load(config)?;
    let kafka = KafkaSettings::load(config).map_err(|e| ForwardError::Config(e.to_string()))?;
    let platform =
        PlatformSettings::load(config).map_err(|e| ForwardError::Config(e.to_string()))?;
    let inventory = InventoryHandle::open(inventory_path, platform)
        .map_err(|e| ForwardError::Config(e.to_string()))?;
    let context = Arc::new(Context {
        collector_id: settings.collector_id.clone(),
        topic: kafka.raw_topic.clone(),
        max_message_bytes: kafka.max_message_bytes,
        max_batch_lines: settings.max_batch_lines,
        inventory,
        producer: BatchProducer::new(&kafka)?,
        recent: RecentIds::new(settings.recent_ids),
        metrics: Metrics::default(),
        sequence: AtomicU64::new(0),
    });

    let metrics_listener = TcpListener::bind(settings.metrics_listen)
        .map_err(|e| ForwardError::Io(format!("cannot bind {}: {e}", settings.metrics_listen)))?;
    let shared = context.clone();
    std::thread::spawn(move || serve_metrics(&metrics_listener, &shared));
    let shared = context.clone();
    let every = Duration::from_secs(settings.inventory_reload_seconds);
    std::thread::spawn(move || watch_inventory(&shared, every));

    // rsyslog keeps its queue until this port opens.
    recover(&kafka, &settings, &context);
    let listener = TcpListener::bind(settings.listen)
        .map_err(|e| ForwardError::Io(format!("cannot bind {}: {e}", settings.listen)))?;
    eprintln!(
        "isp-forward: listening on {} with {} recovered ids",
        settings.listen,
        context.recent.len()
    );

    let active = Arc::new(AtomicUsize::new(0));
    for stream in listener.incoming() {
        let mut stream = match stream {
            Ok(stream) => stream,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => {
                eprintln!("isp-forward: accept failed: {error}");
                std::thread::sleep(Duration::from_millis(50));
                continue;
            }
        };
        if active.fetch_add(1, Ordering::AcqRel) >= settings.max_connections {
            active.fetch_sub(1, Ordering::AcqRel);
            context
                .metrics
                .connections_refused
                .fetch_add(1, Ordering::Relaxed);
            let _ = http::respond(&mut stream, 503, false);
            continue;
        }
        let (shared, counter, max_body) =
            (context.clone(), active.clone(), settings.max_body_bytes);
        let spawned = std::thread::Builder::new()
            .name("isp-forward-conn".to_owned())
            .spawn(move || {
                let _ = serve_connection(stream, &shared, max_body);
                counter.fetch_sub(1, Ordering::AcqRel);
            });
        if spawned.is_err() {
            active.fetch_sub(1, Ordering::AcqRel);
            context
                .metrics
                .connections_refused
                .fetch_add(1, Ordering::Relaxed);
        }
    }
    Ok(())
}
