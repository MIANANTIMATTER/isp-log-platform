//! The hand-written HTTP/1.1 of `isp-search` (owner, 11 Dec 2026): one request per connection, then the connection
//! closes. Only what `isp-api` and `curl --unix-socket` need is accepted; everything else is refused with a clear
//! status, never guessed.
//!
//! - **Head:** at most [`MAX_HEAD_BYTES`] and [`MAX_HEADERS`] lines; no folded lines; `HTTP/1.1` or `HTTP/1.0`.
//! - **Body:** only with `Content-Length`, at most the configured size; `Transfer-Encoding` is refused (501).
//! - **Time:** the whole request must arrive within [`REQUEST_DEADLINE`]; the socket's own read timeout bounds each
//!   read.
//! - **Request id:** `X-Request-Id`, 1 to 64 characters of `A-Z a-z 0-9 . _ : -`. It is echoed on every answer.

use std::io::{ErrorKind, Read};
use std::time::{Duration, Instant};

/// Largest request head.
pub const MAX_HEAD_BYTES: usize = 8 * 1024;
/// Most header lines.
pub const MAX_HEADERS: usize = 64;
/// Time for a whole request to arrive.
pub const REQUEST_DEADLINE: Duration = Duration::from_secs(10);
/// Longest request id.
pub const MAX_REQUEST_ID_BYTES: usize = 64;

/// One parsed request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// `GET`, `POST`, ...
    pub method: String,
    /// The path, without a query string.
    pub path: String,
    /// The caller's request id, checked.
    pub request_id: Option<String>,
    /// The media type, without parameters, lower case.
    pub content_type: Option<String>,
    /// The body.
    pub body: Vec<u8>,
}

/// Why a request could not be read. Each has its status; [`HttpError::Gone`] gets no answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HttpError {
    /// Malformed: 400.
    BadRequest(String),
    /// A body without `Content-Length`: 411.
    LengthRequired,
    /// The body is above the limit: 413.
    TooLarge {
        /// The limit in bytes.
        limit: usize,
    },
    /// The head is above [`MAX_HEAD_BYTES`] or [`MAX_HEADERS`]: 431.
    HeadTooLarge,
    /// `Transfer-Encoding`: 501.
    NotImplemented(&'static str),
    /// The request did not arrive in time: 408.
    Timeout,
    /// The caller closed the connection or it failed; nothing can be answered.
    Gone,
}

impl HttpError {
    /// The HTTP status and the error code of the JSON answer.
    #[must_use]
    pub const fn status(&self) -> (u16, &'static str) {
        match self {
            Self::BadRequest(_) => (400, "bad_request"),
            Self::LengthRequired => (411, "length_required"),
            Self::TooLarge { .. } => (413, "payload_too_large"),
            Self::HeadTooLarge => (431, "head_too_large"),
            Self::NotImplemented(_) => (501, "not_implemented"),
            Self::Timeout => (408, "request_timeout"),
            Self::Gone => (400, "gone"),
        }
    }

    /// A message for the caller. It never repeats the request's content.
    #[must_use]
    pub fn message(&self) -> String {
        match self {
            Self::BadRequest(why) => why.clone(),
            Self::LengthRequired => "a body needs Content-Length".to_owned(),
            Self::TooLarge { limit } => format!("the body is larger than {limit} bytes"),
            Self::HeadTooLarge => format!(
                "the request head is larger than {MAX_HEAD_BYTES} bytes or {MAX_HEADERS} lines"
            ),
            Self::NotImplemented(what) => format!("{what} is not supported"),
            Self::Timeout => format!(
                "the request did not arrive within {} s",
                REQUEST_DEADLINE.as_secs()
            ),
            Self::Gone => "the connection closed".to_owned(),
        }
    }
}

fn bad(why: &str) -> HttpError {
    HttpError::BadRequest(why.to_owned())
}

/// Checks a request id.
///
/// # Errors
/// Why it is refused.
pub fn check_request_id(id: &str) -> Result<(), HttpError> {
    if id.is_empty() || id.len() > MAX_REQUEST_ID_BYTES {
        return Err(bad("X-Request-Id must be 1 to 64 characters"));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
    {
        return Err(bad("X-Request-Id may hold only A-Z, a-z, 0-9 and . _ : -"));
    }
    Ok(())
}

fn is_token(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

/// The parsed head, and how long the body is.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Head {
    request: Request,
    content_length: usize,
}

/// Parses a head (without the blank line that ends it).
fn parse_head(head: &[u8], max_body: usize) -> Result<Head, HttpError> {
    let text = std::str::from_utf8(head).map_err(|_| bad("the request head is not UTF-8"))?;
    let mut lines = text.split("\r\n");
    let line = lines.next().unwrap_or_default();
    let mut parts = line.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(bad("the request line must be: METHOD /path HTTP/1.1"));
    };
    if !is_token(method) {
        return Err(bad("invalid method"));
    }
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(bad("only HTTP/1.1 and HTTP/1.0 are supported"));
    }
    if !target.starts_with('/') || target.bytes().any(|b| b <= b' ' || b == 0x7f) {
        return Err(bad("the target must be a path"));
    }
    let path = target.split('?').next().unwrap_or_default().to_owned();
    let mut request = Request {
        method: method.to_owned(),
        path,
        request_id: None,
        content_type: None,
        body: Vec::new(),
    };
    let mut content_length: Option<usize> = None;
    for (count, line) in lines.enumerate() {
        if count >= MAX_HEADERS {
            return Err(HttpError::HeadTooLarge);
        }
        if line.starts_with([' ', '\t']) {
            return Err(bad("folded header lines are not supported"));
        }
        let Some((name, value)) = line.split_once(':') else {
            return Err(bad("a header line has no colon"));
        };
        if !is_token(name) {
            return Err(bad("invalid header name"));
        }
        let value = value.trim_matches([' ', '\t']);
        if value.bytes().any(|b| b < b' ' && b != b'\t' || b == 0x7f) {
            return Err(bad("a header value holds a control character"));
        }
        match name.to_ascii_lowercase().as_str() {
            "content-length" => {
                if content_length.is_some() {
                    return Err(bad("Content-Length is given twice"));
                }
                if value.is_empty() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(bad("Content-Length must be a number"));
                }
                let length = value
                    .parse::<usize>()
                    .map_err(|_| HttpError::TooLarge { limit: max_body })?;
                if length > max_body {
                    return Err(HttpError::TooLarge { limit: max_body });
                }
                content_length = Some(length);
            }
            "transfer-encoding" => return Err(HttpError::NotImplemented("Transfer-Encoding")),
            "x-request-id" => {
                if request.request_id.is_some() {
                    return Err(bad("X-Request-Id is given twice"));
                }
                check_request_id(value)?;
                request.request_id = Some(value.to_owned());
            }
            "content-type" => {
                let media = value.split(';').next().unwrap_or_default().trim();
                request.content_type = Some(media.to_ascii_lowercase());
            }
            _ => {}
        }
    }
    let content_length = match (content_length, request.method.as_str()) {
        (Some(length), _) => length,
        (None, "POST" | "PUT" | "PATCH") => return Err(HttpError::LengthRequired),
        (None, _) => 0,
    };
    Ok(Head {
        request,
        content_length,
    })
}

fn read_some(
    stream: &mut impl Read,
    chunk: &mut [u8],
    started: Instant,
) -> Result<usize, HttpError> {
    loop {
        if started.elapsed() > REQUEST_DEADLINE {
            return Err(HttpError::Timeout);
        }
        match stream.read(chunk) {
            Ok(0) => return Err(HttpError::Gone),
            Ok(read) => return Ok(read),
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                return Err(HttpError::Timeout);
            }
            Err(_) => return Err(HttpError::Gone),
        }
    }
}

/// Reads one request: the head, then exactly `Content-Length` bytes of body.
///
/// # Errors
/// [`HttpError`], with the status to answer.
pub fn read_request(stream: &mut impl Read, max_body: usize) -> Result<Request, HttpError> {
    let started = Instant::now();
    let mut seen: Vec<u8> = Vec::with_capacity(1024);
    let mut chunk = [0u8; 4096];
    let end = loop {
        if let Some(at) = seen.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        if seen.len() > MAX_HEAD_BYTES {
            return Err(HttpError::HeadTooLarge);
        }
        let read = read_some(stream, &mut chunk, started)?;
        seen.extend_from_slice(chunk.get(..read).unwrap_or_default());
    };
    if end > MAX_HEAD_BYTES {
        return Err(HttpError::HeadTooLarge);
    }
    let Head {
        mut request,
        content_length,
    } = parse_head(seen.get(..end).unwrap_or_default(), max_body)?;
    let mut body = seen.split_off(end + 4);
    if body.len() > content_length {
        return Err(bad("more bytes than Content-Length, or a second request"));
    }
    body.reserve_exact(content_length - body.len());
    while body.len() < content_length {
        let want = (content_length - body.len()).min(chunk.len());
        let read = read_some(stream, chunk.get_mut(..want).unwrap_or_default(), started)?;
        body.extend_from_slice(chunk.get(..read).unwrap_or_default());
    }
    request.body = body;
    Ok(request)
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        411 => "Length Required",
        413 => "Content Too Large",
        415 => "Unsupported Media Type",
        422 => "Unprocessable Content",
        431 => "Request Header Fields Too Large",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        _ => "Internal Server Error",
    }
}

/// One answer, as bytes: status, JSON body, the request id, `Connection: close`, and `Retry-After` when given.
#[must_use]
pub fn response(status: u16, request_id: &str, body: &str, retry_after: Option<u64>) -> Vec<u8> {
    let mut head = format!(
        "HTTP/1.1 {status} {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nX-Request-Id: {request_id}\r\n\
         Cache-Control: no-store\r\nConnection: close\r\n",
        reason_phrase(status),
        body.len()
    );
    if let Some(seconds) = retry_after {
        head.push_str(&format!("Retry-After: {seconds}\r\n"));
    }
    head.push_str("\r\n");
    let mut bytes = head.into_bytes();
    bytes.extend_from_slice(body.as_bytes());
    bytes
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn read(bytes: &[u8]) -> Result<Request, HttpError> {
        read_request(&mut &bytes[..], 1024)
    }

    /// A reader that gives one byte at a time, as a slow socket may.
    struct Trickle<'a>(&'a [u8]);

    impl Read for Trickle<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            match (self.0.split_first(), buf.first_mut()) {
                (Some((first, rest)), Some(slot)) => {
                    *slot = *first;
                    self.0 = rest;
                    Ok(1)
                }
                _ => Ok(0),
            }
        }
    }

    #[test]
    fn a_lookup_request_is_read_whole() {
        let body = br#"{"tenants":["tenant-a"]}"#;
        let text = format!(
            "POST /v1/lookup?x=1 HTTP/1.1\r\nHost: localhost\r\nX-Request-Id: req-1.a_b:c\r\n\
             Content-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let mut bytes = text.into_bytes();
        bytes.extend_from_slice(body);
        let want = Request {
            method: "POST".to_owned(),
            path: "/v1/lookup".to_owned(),
            request_id: Some("req-1.a_b:c".to_owned()),
            content_type: Some("application/json".to_owned()),
            body: body.to_vec(),
        };
        assert_eq!(read(&bytes), Ok(want.clone()));
        assert_eq!(read_request(&mut Trickle(&bytes), 1024), Ok(want));
        let get = read(b"GET /health HTTP/1.0\r\n\r\n").expect("get");
        assert_eq!(
            (get.path.as_str(), get.request_id, get.body.len()),
            ("/health", None, 0)
        );
    }

    #[test]
    fn malformed_and_oversized_requests_are_refused_with_their_status() {
        let status = |bytes: &[u8]| read(bytes).map(|_| 200).unwrap_or_else(|e| e.status().0);
        let long_head = format!(
            "GET / HTTP/1.1\r\nX-Pad: {}\r\n\r\n",
            "a".repeat(MAX_HEAD_BYTES)
        );
        let many = format!(
            "GET / HTTP/1.1\r\n{}\r\n",
            "A: b\r\n".repeat(MAX_HEADERS + 1)
        );
        for (bytes, want) in [
            (&b"GET /\r\n\r\n"[..], 400),
            (b"GET / HTTP/2\r\n\r\n", 400),
            (b"GET  / HTTP/1.1\r\n\r\n", 400),
            (b"GET http://x/ HTTP/1.1\r\n\r\n", 400),
            (b"G(T / HTTP/1.1\r\n\r\n", 400),
            (b"GET / HTTP/1.1\r\nNoColon\r\n\r\n", 400),
            (b"GET / HTTP/1.1\r\nA: b\r\n folded\r\n\r\n", 400),
            (b"GET / HTTP/1.1\r\nBad Name: b\r\n\r\n", 400),
            (b"GET / HTTP/1.1\r\nA: b\x01c\r\n\r\n", 400),
            (b"GET / HTTP/1.1\r\nX-Request-Id: a b\r\n\r\n", 400),
            (b"GET / HTTP/1.1\r\nX-Request-Id: \r\n\r\n", 400),
            (
                b"GET / HTTP/1.1\r\nX-Request-Id: a\r\nX-Request-Id: b\r\n\r\n",
                400,
            ),
            (
                b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx",
                400,
            ),
            (b"POST / HTTP/1.1\r\nContent-Length: -1\r\n\r\n", 400),
            (b"POST / HTTP/1.1\r\nContent-Length: 1\r\n\r\nxy", 400),
            (b"POST / HTTP/1.1\r\n\r\n", 411),
            (b"POST / HTTP/1.1\r\nContent-Length: 1025\r\n\r\n", 413),
            (
                b"POST / HTTP/1.1\r\nContent-Length: 99999999999999999999999\r\n\r\n",
                413,
            ),
            (
                b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n",
                501,
            ),
            (long_head.as_bytes(), 431),
            (many.as_bytes(), 431),
            (b"\xff / HTTP/1.1\r\n\r\n", 400),
        ] {
            assert_eq!(status(bytes), want, "{}", String::from_utf8_lossy(bytes));
        }
        // A caller that closes early gets no answer.
        assert_eq!(read(b"GET / HTTP/1.1\r\n"), Err(HttpError::Gone));
        assert_eq!(
            read(b"POST / HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc"),
            Err(HttpError::Gone)
        );
    }

    #[test]
    fn request_ids_are_checked() {
        for good in [
            "a",
            "0f8fad5b-d9cb-469f-a165-70867728950e",
            "api:42.x_y",
            &"x".repeat(64),
        ] {
            assert_eq!(check_request_id(good), Ok(()), "{good}");
        }
        for refused in ["", &"x".repeat(65), "a/b", "a\"b", "é", "a\r\nb"] {
            assert!(check_request_id(refused).is_err(), "{refused:?}");
        }
    }

    #[test]
    fn answers_carry_the_request_id_and_close() {
        let text = String::from_utf8(response(503, "r-1", "{}", Some(1))).expect("utf-8");
        assert!(
            text.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{text}"
        );
        for header in [
            "Content-Type: application/json\r\n",
            "Content-Length: 2\r\n",
            "X-Request-Id: r-1\r\n",
            "Connection: close\r\n",
            "Retry-After: 1\r\n",
        ] {
            assert!(text.contains(header), "{header}");
        }
        assert!(text.ends_with("\r\n\r\n{}"));
        assert!(
            !String::from_utf8(response(200, "r", "", None))
                .expect("utf-8")
                .contains("Retry-After")
        );
    }
}
