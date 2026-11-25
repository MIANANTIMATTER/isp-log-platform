//! A strict, bounded parser for the Step 1.10a text format: one `name{labels} value` line per series, and
//! `#` lines are comments. A malformed line is counted and skipped. Nothing here can panic on input.

/// Limits on one scrape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Longest accepted line, in bytes.
    pub max_line_bytes: usize,
    /// Most labels on one series.
    pub max_labels: usize,
    /// Most series kept from one scrape. The rest are counted as refused.
    pub max_series: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_line_bytes: 4096,
            max_labels: 16,
            max_series: 20_000,
        }
    }
}

/// One series and its value.
#[derive(Debug, Clone, PartialEq)]
pub struct Sample {
    /// Metric name.
    pub name: String,
    /// Labels, sorted by name.
    pub labels: Vec<(String, String)>,
    /// Value.
    pub value: f64,
}

/// What one scrape contained.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Parsed {
    /// The accepted series.
    pub samples: Vec<Sample>,
    /// Lines that broke the format.
    pub malformed: u64,
    /// Valid series beyond `max_series`.
    pub refused: u64,
}

fn is_name(text: &str) -> bool {
    let mut bytes = text.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_' || b == b':')
        && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b':')
}

/// Parses `key="value",...` and returns the labels and the rest of the line after `}`.
fn parse_labels(text: &str, max_labels: usize) -> Option<(Vec<(String, String)>, &str)> {
    let mut labels = Vec::new();
    let mut rest = text;
    loop {
        rest = rest.trim_start_matches([' ', ',']);
        if let Some(after) = rest.strip_prefix('}') {
            labels.sort();
            return Some((labels, after));
        }
        let (key, after) = rest.split_once('=')?;
        let key = key.trim();
        if !is_name(key) || labels.len() >= max_labels {
            return None;
        }
        let mut chars = after.strip_prefix('"')?.char_indices();
        let mut value = String::new();
        let end = loop {
            match chars.next()? {
                (i, '"') => break i,
                (_, '\\') => match chars.next()? {
                    (_, 'n') => value.push('\n'),
                    (_, c @ ('\\' | '"')) => value.push(c),
                    _ => return None,
                },
                (_, c) => value.push(c),
            }
        };
        labels.push((key.to_owned(), value));
        rest = after.get(end + 2..)?;
    }
}

fn parse_line(line: &str, limits: &Limits) -> Option<Sample> {
    let name_end = line.find(['{', ' ']).unwrap_or(line.len());
    let name = line.get(..name_end)?;
    if !is_name(name) {
        return None;
    }
    let rest = line.get(name_end..)?;
    let (labels, rest) = match rest.strip_prefix('{') {
        Some(inner) => parse_labels(inner, limits.max_labels)?,
        None => (Vec::new(), rest),
    };
    let mut fields = rest.split_whitespace();
    let value: f64 = fields.next()?.parse().ok()?;
    // An optional timestamp may follow. Anything more is malformed.
    if let Some(stamp) = fields.next()
        && (stamp.parse::<i64>().is_err() || fields.next().is_some())
    {
        return None;
    }
    if !value.is_finite() {
        return None;
    }
    Some(Sample {
        name: name.to_owned(),
        labels,
        value,
    })
}

/// Parses one scrape.
#[must_use]
pub fn parse(text: &str, limits: &Limits) -> Parsed {
    let mut out = Parsed::default();
    for line in text.lines() {
        let line = line.trim_end_matches('\r');
        if line.trim().is_empty() || line.starts_with('#') {
            continue;
        }
        if line.len() > limits.max_line_bytes {
            out.malformed += 1;
            continue;
        }
        match parse_line(line, limits) {
            Some(sample) if out.samples.len() < limits.max_series => out.samples.push(sample),
            Some(_) => out.refused += 1,
            None => out.malformed += 1,
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plain_and_labelled_series_are_read() {
        let text = "# HELP x y\n# TYPE x counter\nisp_a_total 5\n\
                    isp_b{device_id=\"dev-1\",stage=\"received\"} 12.5\n\
                    isp_c{a=\"q\\\"uote\",b=\"back\\\\slash\",c=\"line\\nbreak\"} 1 1700000000000\n";
        let parsed = parse(text, &Limits::default());
        assert_eq!(parsed.malformed, 0);
        assert_eq!(parsed.samples.len(), 3);
        assert_eq!(parsed.samples[0].name, "isp_a_total");
        assert!((parsed.samples[0].value - 5.0).abs() < f64::EPSILON);
        assert_eq!(
            parsed.samples[1].labels,
            [
                ("device_id".to_owned(), "dev-1".to_owned()),
                ("stage".to_owned(), "received".to_owned())
            ]
        );
        assert_eq!(parsed.samples[2].labels[0].1, "q\"uote");
        assert_eq!(parsed.samples[2].labels[1].1, "back\\slash");
        assert_eq!(parsed.samples[2].labels[2].1, "line\nbreak");
    }

    #[test]
    fn broken_lines_are_counted_and_skipped() {
        let text = "good 1\n\
                    9bad 1\n\
                    no_value\n\
                    bad_value abc\n\
                    open{a=\"x\" 1\n\
                    bad_escape{a=\"\\x\"} 1\n\
                    extra 1 2 3\n\
                    nan_value NaN\n";
        let parsed = parse(text, &Limits::default());
        assert_eq!(parsed.samples.len(), 1);
        assert_eq!(parsed.malformed, 7);
    }

    #[test]
    fn every_limit_holds() {
        let limits = Limits {
            max_line_bytes: 40,
            max_labels: 2,
            max_series: 2,
        };
        let long = format!("long {}\n", "1".repeat(50));
        let text = format!("a 1\nb 2\nc 3\n{long}labels{{a=\"1\",b=\"2\",c=\"3\"}} 1\n");
        let parsed = parse(&text, &limits);
        assert_eq!(parsed.samples.len(), 2);
        assert_eq!(parsed.refused, 1);
        assert_eq!(parsed.malformed, 2);
    }

    #[test]
    fn arbitrary_bytes_never_panic() {
        let mut state = 0x2545_f491_u32;
        for _ in 0..2000 {
            let mut line = String::new();
            for _ in 0..40 {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                let pick = b"ab{}=\"\\, 0.9e#\n_:x"[(state % 18) as usize];
                line.push(char::from(pick));
            }
            let _ = parse(&line, &Limits::default());
        }
    }
}
