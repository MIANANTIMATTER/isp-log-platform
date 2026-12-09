//! RFC 3164 (archive file and `<PRI>` wire form) and RFC 5424 syslog headers.

use crate::cursor::Cursor;

/// The timestamp as written in the header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeaderTime<'a> {
    /// `Mmm D HH:MM:SS`: no year and no offset.
    Rfc3164 {
        /// Exact text.
        text: &'a str,
        /// Month 1-12, or `None` if the name is not a month.
        month: Option<u32>,
        /// Day of month as written.
        day: u32,
        /// Hour as written.
        hour: u32,
        /// Minute as written.
        minute: u32,
        /// Second as written.
        second: u32,
    },
    /// RFC 3339 text.
    Rfc5424 {
        /// Exact text.
        text: &'a str,
    },
}

impl<'a> HeaderTime<'a> {
    /// The exact timestamp text from the record.
    #[must_use]
    pub fn text(&self) -> &'a str {
        match self {
            Self::Rfc3164 { text, .. } | Self::Rfc5424 { text } => text,
        }
    }
}

/// A parsed syslog header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SyslogHeader<'a> {
    /// `<PRI>` if present (0-191).
    pub pri: Option<u8>,
    /// Header timestamp.
    pub time: HeaderTime<'a>,
    /// Hostname field, as reported.
    pub hostname: &'a str,
    /// RouterOS topics between the hostname and the tag (e.g. `firewall,info`), if present.
    pub topics: Option<&'a str>,
    /// Tag or RFC 5424 APP-NAME, as reported.
    pub tag: &'a str,
    /// RFC 5424 MSGID. `None` for RFC 3164 and for the nil value `-`.
    pub msgid: Option<&'a str>,
    /// RFC 5424 structured data exactly as written, brackets included. `None` for RFC 3164 and
    /// for the nil value `-`.
    pub structured_data: Option<&'a str>,
    /// True when the record ends inside its structured data (no closing `]`): it was cut short.
    /// `structured_data` then holds the unterminated rest and `body` is empty.
    pub truncated: bool,
    /// Message after the header.
    pub body: &'a str,
}

/// Parses a header, trying RFC 5424 and then RFC 3164. `None` if neither matches.
#[must_use]
pub fn parse_header(text: &str) -> Option<SyslogHeader<'_>> {
    parse_rfc5424(text).or_else(|| parse_rfc3164(text))
}

fn parse_pri(c: &mut Cursor<'_>) -> Option<u8> {
    if !c.eat("<") {
        return None;
    }
    let digits = c.take_while(|b| b.is_ascii_digit());
    if digits.is_empty() || digits.len() > 3 || !c.eat(">") {
        return None;
    }
    digits.parse::<u8>().ok().filter(|p| *p <= 191)
}

fn token<'a>(c: &mut Cursor<'a>) -> Option<&'a str> {
    let t = c.take_token();
    (!t.is_empty()).then_some(t)
}

fn parse_rfc5424<'a>(text: &'a str) -> Option<SyslogHeader<'a>> {
    let mut c = Cursor::new(text);
    let pri = parse_pri(&mut c)?;
    if !c.eat("1 ") {
        return None;
    }
    let time = token(&mut c)?;
    c.eat(" ").then_some(())?;
    let hostname = token(&mut c)?;
    c.eat(" ").then_some(())?;
    let tag = token(&mut c)?;
    c.eat(" ").then_some(())?;
    token(&mut c)?; // PROCID
    c.eat(" ").then_some(())?;
    let msgid = token(&mut c)?;
    c.eat(" ").then_some(())?;
    let header = |structured_data: Option<&'a str>, truncated: bool, body: &'a str| SyslogHeader {
        pri: Some(pri),
        time: HeaderTime::Rfc5424 { text: time },
        hostname,
        topics: None,
        tag,
        msgid: (msgid != "-").then_some(msgid),
        structured_data,
        truncated,
        body: body.strip_prefix('\u{feff}').unwrap_or(body),
    };
    let start = c.rest();
    match read_structured_data(&mut c)? {
        StructuredData::Nil => {
            c.eat(" ").then_some(())?;
            Some(header(None, false, c.rest()))
        }
        // RFC 5424 allows a record with structured data and no message.
        StructuredData::Elements(text) if c.rest().is_empty() => {
            Some(header(Some(text), false, ""))
        }
        StructuredData::Elements(text) => {
            c.eat(" ").then_some(())?;
            Some(header(Some(text), false, c.rest()))
        }
        StructuredData::Unterminated => Some(header(Some(start), true, "")),
    }
}

enum StructuredData<'a> {
    /// `-`.
    Nil,
    /// One or more complete `[...]` elements, exactly as written.
    Elements(&'a str),
    /// An element opened with `[` and never closed before the end of the record.
    Unterminated,
}

fn read_structured_data<'a>(c: &mut Cursor<'a>) -> Option<StructuredData<'a>> {
    if c.eat("-") {
        return Some(StructuredData::Nil);
    }
    let start = c.rest();
    let mut elements = 0;
    while c.rest().starts_with('[') {
        let bytes = c.rest().as_bytes();
        let mut i = 1;
        loop {
            match bytes.get(i) {
                None => return Some(StructuredData::Unterminated),
                Some(b'\\') => i += 2,
                Some(b']') => break,
                Some(_) => i += 1,
            }
        }
        c.advance(i + 1).then_some(())?;
        elements += 1;
    }
    if elements == 0 {
        return None;
    }
    let text = start.get(..start.len() - c.rest().len())?;
    Some(StructuredData::Elements(text))
}

fn month_number(name: &str) -> Option<u32> {
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let index = MONTHS.iter().position(|m| *m == name)?;
    u32::try_from(index + 1).ok()
}

fn two_digits(c: &mut Cursor<'_>) -> Option<u32> {
    let text = c.rest().get(..2)?;
    if !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    c.advance(2).then_some(())?;
    text.parse().ok()
}

fn spaces(c: &mut Cursor<'_>) -> usize {
    c.take_while(|b| b == b' ').len()
}

fn parse_rfc3164(text: &str) -> Option<SyslogHeader<'_>> {
    let mut c = Cursor::new(text);
    let pri = if c.rest().starts_with('<') {
        Some(parse_pri(&mut c)?)
    } else {
        None
    };

    let start = c.rest();
    let name = start.get(..3)?;
    let b = name.as_bytes();
    if !(b.first()?.is_ascii_uppercase()
        && b.get(1)?.is_ascii_lowercase()
        && b.get(2)?.is_ascii_lowercase())
    {
        return None;
    }
    c.advance(3).then_some(())?;
    if !(1..=2).contains(&spaces(&mut c)) {
        return None;
    }
    let day = c.take_while(|b| b.is_ascii_digit());
    if day.is_empty() || day.len() > 2 || !c.eat(" ") {
        return None;
    }
    let hour = two_digits(&mut c)?;
    c.eat(":").then_some(())?;
    let minute = two_digits(&mut c)?;
    c.eat(":").then_some(())?;
    let second = two_digits(&mut c)?;
    let time_text = start.get(..start.len() - c.rest().len())?;

    if spaces(&mut c) == 0 {
        return None;
    }
    let hostname = token(&mut c)?;
    if spaces(&mut c) == 0 {
        return None;
    }
    let first = c.take_while(is_tag_byte);
    if first.is_empty() {
        return None;
    }
    let (topics, tag, body) = if c.eat(": ") {
        (None, first, c.rest())
    } else if is_topics(first) && c.eat(" ") {
        let (tag, body) = read_after_topics(&mut c)?;
        (Some(first), tag, body)
    } else {
        return None;
    };
    Some(SyslogHeader {
        pri,
        time: HeaderTime::Rfc3164 {
            text: time_text,
            month: month_number(name),
            day: day.parse().ok()?,
            hour,
            minute,
            second,
        },
        hostname,
        topics,
        tag,
        msgid: None,
        structured_data: None,
        truncated: false,
        body,
    })
}

fn is_tag_byte(b: u8) -> bool {
    !b.is_ascii_whitespace() && b != b':'
}

/// A RouterOS topic list such as `firewall,info`.
fn is_topics(token: &str) -> bool {
    token.contains(',')
        && token.split(',').all(|topic| {
            !topic.is_empty()
                && topic
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

/// Reads the tag and body after a topic list. A collapsed repeat has its tag inside the wrapper:
/// `firewall,info message repeated N times: [ TAG: TAG forward: ...]`.
fn read_after_topics<'a>(c: &mut Cursor<'a>) -> Option<(&'a str, &'a str)> {
    let rest = c.rest();
    if let Some(wrapped) = rest.strip_prefix("message repeated ") {
        let (_, inner) = wrapped.split_once(" times: [")?;
        let inner = inner.strip_prefix(' ').unwrap_or(inner);
        let (tag, _) = inner.split_once(": ")?;
        return (!tag.is_empty() && tag.bytes().all(is_tag_byte)).then_some((tag, rest));
    }
    let tag = c.take_while(is_tag_byte);
    if tag.is_empty() || !c.eat(": ") {
        return None;
    }
    Some((tag, c.rest()))
}
