//! A small, bounded HTTP/1.1 request reader. It accepts only what rsyslog's `omhttp` sends.

use std::io::{self, BufRead, Read, Write};

/// The longest request head accepted.
pub const MAX_HEAD_BYTES: usize = 16 * 1024;

/// A parsed request head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head {
    /// Method, such as `POST`.
    pub method: String,
    /// Path without the query.
    pub path: String,
    /// `Content-Length`.
    pub content_length: u64,
    /// The client waits for `100 Continue` before sending the body.
    pub expects_continue: bool,
    /// The connection stays open after the response.
    pub keep_alive: bool,
}

/// Why a request cannot be read.
#[derive(Debug)]
pub enum ReadError {
    /// The client closed the connection between requests.
    Closed,
    /// A network failure or timeout.
    Io(io::Error),
    /// The request breaks a rule. Answer with this status and close.
    Bad(u16),
}

impl From<io::Error> for ReadError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

fn parse_head(text: &str) -> Result<Head, ReadError> {
    let mut lines = text.split("\r\n");
    let request = lines.next().ok_or(ReadError::Bad(400))?;
    let mut parts = request.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(ReadError::Bad(400));
    };
    if version != "HTTP/1.1" {
        return Err(ReadError::Bad(505));
    }
    let path = target.split('?').next().unwrap_or(target);
    let (mut length, mut expects_continue, mut keep_alive) = (None, false, true);
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let (name, value) = line.split_once(':').ok_or(ReadError::Bad(400))?;
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => {
                let parsed: u64 = value.parse().map_err(|_| ReadError::Bad(400))?;
                // Two different lengths would let a request hide inside another.
                if length.is_some_and(|known| known != parsed) {
                    return Err(ReadError::Bad(400));
                }
                length = Some(parsed);
            }
            "transfer-encoding" => return Err(ReadError::Bad(501)),
            "expect" => {
                if !value.eq_ignore_ascii_case("100-continue") {
                    return Err(ReadError::Bad(417));
                }
                expects_continue = true;
            }
            "connection" => keep_alive = !value.eq_ignore_ascii_case("close"),
            _ => {}
        }
    }
    Ok(Head {
        method: method.to_owned(),
        path: path.to_owned(),
        content_length: length.unwrap_or(0),
        expects_continue,
        keep_alive,
    })
}

/// Reads a request head, bounded by `MAX_HEAD_BYTES`.
///
/// # Errors
/// `Closed` at a clean end of stream, `Bad` for a request that breaks a rule.
pub fn read_head(reader: &mut impl BufRead) -> Result<Head, ReadError> {
    let mut head: Vec<u8> = Vec::with_capacity(512);
    loop {
        let before = head.len();
        let room = (MAX_HEAD_BYTES + 1 - before) as u64;
        let read = reader.by_ref().take(room).read_until(b'\n', &mut head)?;
        if read == 0 {
            return if before == 0 {
                Err(ReadError::Closed)
            } else {
                Err(ReadError::Bad(400))
            };
        }
        if head.len() > MAX_HEAD_BYTES {
            return Err(ReadError::Bad(431));
        }
        if head.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let text = std::str::from_utf8(&head).map_err(|_| ReadError::Bad(400))?;
    parse_head(text.trim_end_matches("\r\n"))
}

/// Reads exactly `length` body bytes into `body`.
///
/// # Errors
/// Fails on a network error or a short body.
pub fn read_body(reader: &mut impl Read, length: u64, body: &mut Vec<u8>) -> Result<(), ReadError> {
    body.clear();
    let read = reader.by_ref().take(length).read_to_end(body)?;
    if read as u64 != length {
        return Err(ReadError::Io(io::ErrorKind::UnexpectedEof.into()));
    }
    Ok(())
}

/// Writes a response with no body.
///
/// # Errors
/// Fails on a network error.
pub fn respond(writer: &mut impl Write, status: u16, keep_alive: bool) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        413 => "Content Too Large",
        417 => "Expectation Failed",
        431 => "Request Header Fields Too Large",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        _ => "Error",
    };
    let connection = if keep_alive { "keep-alive" } else { "close" };
    write!(
        writer,
        "HTTP/1.1 {status} {reason}\r\nContent-Length: 0\r\nConnection: {connection}\r\n\r\n"
    )?;
    writer.flush()
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::io::Cursor;

    use super::*;

    fn head(text: &str) -> Result<Head, ReadError> {
        read_head(&mut Cursor::new(text.as_bytes().to_vec()))
    }

    fn status(text: &str) -> Option<u16> {
        match head(text) {
            Err(ReadError::Bad(code)) => Some(code),
            _ => None,
        }
    }

    #[test]
    fn a_normal_post() {
        let h = head("POST /ingest HTTP/1.1\r\nHost: x\r\nContent-Length: 12\r\nExpect: 100-continue\r\n\r\n")
            .expect("head");
        assert_eq!(h.method, "POST");
        assert_eq!(h.path, "/ingest");
        assert_eq!(h.content_length, 12);
        assert!(h.expects_continue);
        assert!(h.keep_alive);
    }

    #[test]
    fn connection_close_is_honoured() {
        let h = head("POST /ingest HTTP/1.1\r\nConnection: close\r\nContent-Length: 0\r\n\r\n")
            .expect("head");
        assert!(!h.keep_alive);
    }

    #[test]
    fn rule_breaking_requests_are_refused() {
        assert_eq!(status("garbage\r\n\r\n"), Some(400));
        assert_eq!(status("POST /x HTTP/1.0\r\n\r\n"), Some(505));
        assert_eq!(status("POST /x HTTP/1.1\r\nno-colon\r\n\r\n"), Some(400));
        assert_eq!(
            status("POST /x HTTP/1.1\r\nContent-Length: x\r\n\r\n"),
            Some(400)
        );
        assert_eq!(
            status("POST /x HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n"),
            Some(400)
        );
        assert_eq!(
            status("POST /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"),
            Some(501)
        );
        assert_eq!(
            status("POST /x HTTP/1.1\r\nExpect: other\r\n\r\n"),
            Some(417)
        );
    }

    #[test]
    fn an_oversized_head_is_refused_without_reading_it_all() {
        let big = format!(
            "POST /x HTTP/1.1\r\nX: {}\r\n\r\n",
            "a".repeat(MAX_HEAD_BYTES * 2)
        );
        assert_eq!(status(&big), Some(431));
    }

    #[test]
    fn a_clean_close_is_not_an_error_response() {
        assert!(matches!(head(""), Err(ReadError::Closed)));
        assert!(matches!(head("POST /x"), Err(ReadError::Bad(400))));
    }

    #[test]
    fn a_short_body_fails() {
        let mut body = Vec::new();
        assert!(read_body(&mut Cursor::new(b"abc".to_vec()), 5, &mut body).is_err());
        read_body(&mut Cursor::new(b"abcdef".to_vec()), 3, &mut body).expect("body");
        assert_eq!(body, b"abc");
    }
}
