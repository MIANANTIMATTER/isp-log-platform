//! One bounded HTTP/1.0 GET to a loopback service. No client library: the services answer plain HTTP on
//! `127.0.0.1`, and every read is limited in time and size.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// The answer to one request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// HTTP status.
    pub status: u16,
    /// Body, as text.
    pub body: String,
}

/// Why a request failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ScrapeError {
    /// No connection, or a read or write failed or timed out.
    Unreachable(String),
    /// The answer was not valid HTTP or not text.
    Invalid(String),
    /// The answer was larger than the limit.
    TooLarge,
}

impl std::fmt::Display for ScrapeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreachable(m) => write!(f, "unreachable: {m}"),
            Self::Invalid(m) => write!(f, "invalid answer: {m}"),
            Self::TooLarge => f.write_str("answer above the size limit"),
        }
    }
}

/// GETs `path` from `address`, waiting at most `timeout` for each step and reading at most `max_bytes`.
///
/// # Errors
/// Fails if the service is unreachable, slow, answers too much, or answers something that is not HTTP.
pub fn get(
    address: SocketAddr,
    path: &str,
    timeout: Duration,
    max_bytes: usize,
) -> Result<Response, ScrapeError> {
    let unreachable = |e: std::io::Error| ScrapeError::Unreachable(e.to_string());
    let mut stream = TcpStream::connect_timeout(&address, timeout).map_err(unreachable)?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(unreachable)?;
    stream
        .set_write_timeout(Some(timeout))
        .map_err(unreachable)?;
    stream
        .write_all(format!("GET {path} HTTP/1.0\r\nHost: {address}\r\n\r\n").as_bytes())
        .map_err(unreachable)?;
    let mut raw = Vec::with_capacity(8192);
    let limit = u64::try_from(max_bytes)
        .unwrap_or(u64::MAX)
        .saturating_add(1);
    stream
        .take(limit)
        .read_to_end(&mut raw)
        .map_err(unreachable)?;
    if raw.len() > max_bytes {
        return Err(ScrapeError::TooLarge);
    }
    let text = String::from_utf8(raw).map_err(|_| ScrapeError::Invalid("not UTF-8".to_owned()))?;
    let (head, body) = text
        .split_once("\r\n\r\n")
        .ok_or_else(|| ScrapeError::Invalid("no end of headers".to_owned()))?;
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split(' ').nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| ScrapeError::Invalid("no status line".to_owned()))?;
    Ok(Response {
        status,
        body: body.to_owned(),
    })
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::net::TcpListener;

    use super::*;

    fn serve_once(answer: &'static [u8]) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut head = [0u8; 512];
                let _ = stream.read(&mut head);
                let _ = stream.write_all(answer);
            }
        });
        address
    }

    const TIMEOUT: Duration = Duration::from_secs(2);

    #[test]
    fn a_normal_answer_is_read() {
        let address =
            serve_once(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 6\r\n\r\nwhy\nx\n");
        let response = get(address, "/ready", TIMEOUT, 1024).expect("response");
        assert_eq!(response.status, 503);
        assert_eq!(response.body, "why\nx\n");
    }

    #[test]
    fn an_answer_above_the_limit_is_refused() {
        let address =
            serve_once(b"HTTP/1.1 200 OK\r\n\r\n0123456789012345678901234567890123456789");
        assert_eq!(
            get(address, "/metrics", TIMEOUT, 30),
            Err(ScrapeError::TooLarge)
        );
    }

    #[test]
    fn garbage_and_closed_ports_are_errors_not_panics() {
        let address = serve_once(b"not http at all");
        assert!(matches!(
            get(address, "/metrics", TIMEOUT, 1024),
            Err(ScrapeError::Invalid(_))
        ));
        let closed = TcpListener::bind("127.0.0.1:0")
            .expect("bind")
            .local_addr()
            .expect("address");
        assert!(matches!(
            get(closed, "/metrics", TIMEOUT, 1024),
            Err(ScrapeError::Unreachable(_))
        ));
    }
}
