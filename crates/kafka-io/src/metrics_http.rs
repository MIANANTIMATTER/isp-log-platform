//! A minimal, bounded Prometheus text endpoint on a loopback socket.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::time::Duration;

use crate::KafkaIoError;

const TIMEOUT: Duration = Duration::from_secs(2);
const MAX_HEAD_BYTES: usize = 8192;

fn drain_head(stream: &mut TcpStream) {
    let mut seen = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    while seen.len() < MAX_HEAD_BYTES && !seen.windows(4).any(|w| w == b"\r\n\r\n") {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => break,
            Ok(read) => seen.extend_from_slice(chunk.get(..read).unwrap_or_default()),
        }
    }
}

/// Serves `render()` on `address` from a background thread.
///
/// # Errors
/// Fails if the address is not loopback or cannot be bound.
pub fn serve(
    address: SocketAddr,
    render: impl Fn() -> String + Send + 'static,
) -> Result<(), KafkaIoError> {
    if !address.ip().is_loopback() {
        return Err(KafkaIoError::Config(format!(
            "metrics address {address} is not loopback"
        )));
    }
    let listener = TcpListener::bind(address)
        .map_err(|e| KafkaIoError::Io(format!("cannot listen on {address}: {e}")))?;
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut stream = stream;
            let _ = stream.set_read_timeout(Some(TIMEOUT));
            let _ = stream.set_write_timeout(Some(TIMEOUT));
            drain_head(&mut stream);
            let text = render();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}",
                text.len()
            );
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.shutdown(Shutdown::Write);
        }
    });
    Ok(())
}
