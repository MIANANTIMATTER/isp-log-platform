//! An answer compared with the oracle's: the exact window, a complete answer, the same rows, sessions and port blocks,
//! and the same count of flagged rows left out. A difference has a kind, which a counts-only report may print, and a
//! detail with values, which only a report on fictional data may print.

use std::collections::BTreeMap;
use std::fmt::Debug;

use search_core::{ExactLookup, ResultRow, SearchAnswer, SessionResult};

use crate::model::{CLOCK_SLACK_SECONDS, Class, Expected, NS, sort_sessions};

/// An answer in the form the oracle compares, from `search-core` or from `isp-search`'s JSON.
#[derive(Debug, Clone, Default)]
pub struct Answer {
    /// The window's first instant.
    pub from_ns: i64,
    /// The window's last instant.
    pub to_ns: i64,
    /// The tolerance used.
    pub tolerance_seconds: u32,
    /// The session read window's first instant.
    pub session_from_ns: i64,
    /// The session read window's last instant.
    pub session_to_ns: i64,
    /// The maximum session length used.
    pub max_session_seconds: u32,
    /// Whether the answer is complete.
    pub complete: bool,
    /// Why not, by name.
    pub incomplete: Vec<String>,
    /// Segments the answer could not read.
    pub unavailable: usize,
    /// Flagged rows and records left out.
    pub excluded_rows: u64,
    /// Rows.
    pub rows: Vec<ResultRow>,
    /// Sessions.
    pub sessions: Vec<SessionResult>,
    /// Port blocks.
    pub port_blocks: Vec<SessionResult>,
}

impl From<&SearchAnswer> for Answer {
    fn from(a: &SearchAnswer) -> Self {
        Self {
            from_ns: a.from_ns,
            to_ns: a.to_ns,
            tolerance_seconds: a.tolerance_seconds,
            session_from_ns: a.session_read_from_ns,
            session_to_ns: a.session_read_to_ns,
            max_session_seconds: a.max_session_seconds,
            complete: a.complete,
            incomplete: a.incomplete.iter().map(|i| i.name().to_owned()).collect(),
            unavailable: a.unavailable.len(),
            excluded_rows: a.excluded_rows,
            rows: a.rows.clone(),
            sessions: a.sessions.clone(),
            port_blocks: a.port_blocks.clone(),
        }
    }
}

impl Answer {
    /// Whether the answer holds the row or record `id` (in a row, a session or a port block).
    #[must_use]
    pub fn holds(&self, id: &str) -> bool {
        self.rows.iter().any(|r| r.row_id == id)
            || self
                .sessions
                .iter()
                .chain(&self.port_blocks)
                .any(|s| s.create_ids.iter().chain(&s.delete_ids).any(|i| i == id))
    }
}

/// The limits the oracle assumes the search ran with.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// The tolerance when a lookup gives none.
    pub default_tolerance_seconds: u32,
    /// The maximum session length.
    pub max_session_seconds: u32,
}

/// What differed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// The window is not exactly the time ± the tolerance.
    Window,
    /// The session read window or the maximum session length.
    SessionWindow,
    /// The answer is incomplete or could not read a segment.
    Incomplete,
    /// The rows.
    Rows,
    /// The sessions.
    Sessions,
    /// The port blocks.
    PortBlocks,
    /// The count of flagged rows left out.
    Excluded,
}

impl Kind {
    /// The name in reports.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Window => "window",
            Self::SessionWindow => "session_window",
            Self::Incomplete => "incomplete",
            Self::Rows => "rows",
            Self::Sessions => "sessions",
            Self::PortBlocks => "port_blocks",
            Self::Excluded => "excluded_rows",
        }
    }
}

/// One difference.
#[derive(Debug, Clone)]
pub struct Difference {
    /// What differed.
    pub kind: Kind,
    /// With values: for fictional data only.
    pub detail: String,
}

/// Says which ids differ, so a failure is readable without printing whole answers.
fn differ<T: Debug>(what: &str, got: &[T], want: &[T], id: impl Fn(&T) -> String) -> String {
    let got_ids: Vec<String> = got.iter().map(&id).collect();
    let want_ids: Vec<String> = want.iter().map(&id).collect();
    let missing: Vec<&String> = want_ids
        .iter()
        .filter(|i| !got_ids.contains(i))
        .take(5)
        .collect();
    let extra: Vec<&String> = got_ids
        .iter()
        .filter(|i| !want_ids.contains(i))
        .take(5)
        .collect();
    let changed: Vec<String> = got
        .iter()
        .zip(want)
        .filter(|(g, w)| format!("{g:?}") != format!("{w:?}"))
        .take(1)
        .map(|(g, w)| format!("got {g:?}\nwant {w:?}"))
        .collect();
    format!(
        "{what}: {} given, {} expected; missing {missing:?}; extra {extra:?}; {}",
        got.len(),
        want.len(),
        changed.join("")
    )
}

/// Compares `answer` to `lookup` with the oracle's `want`. Empty when they agree.
#[must_use]
pub fn compare(
    q: &ExactLookup,
    limits: Limits,
    answer: &Answer,
    want: &Expected,
) -> Vec<Difference> {
    let mut out = Vec::new();
    let mut differ_if = |bad: bool, kind: Kind, detail: &dyn Fn() -> String| {
        if bad {
            out.push(Difference {
                kind,
                detail: detail(),
            });
        }
    };
    let tolerance = q
        .tolerance_seconds
        .unwrap_or(limits.default_tolerance_seconds);
    let span = i64::from(tolerance) * NS;
    let window = (q.time_ns - span, q.time_ns + span, tolerance);
    differ_if(
        (answer.from_ns, answer.to_ns, answer.tolerance_seconds) != window,
        Kind::Window,
        &|| {
            format!(
                "window {:?}, expected exactly the time ± the tolerance {window:?}",
                (answer.from_ns, answer.to_ns, answer.tolerance_seconds)
            )
        },
    );
    let reach = (i64::from(limits.max_session_seconds) + CLOCK_SLACK_SECONDS) * NS;
    let session_window = (
        window.0 - reach,
        window.1 + reach,
        limits.max_session_seconds,
    );
    let got_session_window = (
        answer.session_from_ns,
        answer.session_to_ns,
        answer.max_session_seconds,
    );
    differ_if(
        got_session_window != session_window,
        Kind::SessionWindow,
        &|| format!("session read window {got_session_window:?}, expected {session_window:?}"),
    );
    differ_if(
        !answer.complete || !answer.incomplete.is_empty() || answer.unavailable > 0,
        Kind::Incomplete,
        &|| {
            format!(
                "complete {}, incomplete {:?}, {} segments unavailable",
                answer.complete, answer.incomplete, answer.unavailable
            )
        },
    );
    differ_if(answer.rows != want.rows, Kind::Rows, &|| {
        differ("rows", &answer.rows, &want.rows, |r| r.row_id.clone())
    });
    let sid = |s: &SessionResult| format!("{:?}/{:?}", s.create_ids, s.delete_ids);
    let mut sessions = answer.sessions.clone();
    let mut blocks = answer.port_blocks.clone();
    sort_sessions(&mut sessions);
    sort_sessions(&mut blocks);
    differ_if(sessions != want.sessions, Kind::Sessions, &|| {
        differ("sessions", &sessions, &want.sessions, sid)
    });
    differ_if(blocks != want.port_blocks, Kind::PortBlocks, &|| {
        differ("port blocks", &blocks, &want.port_blocks, sid)
    });
    differ_if(
        answer.excluded_rows != want.excluded,
        Kind::Excluded,
        &|| {
            format!(
                "{} flagged rows left out, expected {}",
                answer.excluded_rows, want.excluded
            )
        },
    );
    out
}

/// What the expected answers held, summed over lookups: to show each case was met.
#[derive(Debug, Default, Clone)]
pub struct Tally {
    /// Lookups compared.
    pub lookups: u64,
    /// Rows expected.
    pub rows: u64,
    /// Sessions expected.
    pub sessions: u64,
    /// Port blocks expected.
    pub port_blocks: u64,
    /// Flagged rows and records expected to be left out.
    pub excluded: u64,
    /// Rows expected from segments of late arrivals.
    pub late_rows: u64,
    /// Rows and records that met a lookup in files search must not use, by class.
    pub left_out: BTreeMap<Class, u64>,
    /// Sessions and blocks with an unknown start and a known end.
    pub unknown_starts: u64,
    /// With a known start and no end.
    pub open_ends: u64,
    /// With exact duplicates merged.
    pub duplicates_merged: u64,
    /// With neither bound.
    pub untimed: u64,
    /// Lookups whose expected answer is empty.
    pub empty_answers: u64,
}

impl Tally {
    /// Adds one expected answer.
    pub fn add(&mut self, want: &Expected) {
        self.lookups += 1;
        self.rows += want.rows.len() as u64;
        self.sessions += want.sessions.len() as u64;
        self.port_blocks += want.port_blocks.len() as u64;
        self.excluded += want.excluded;
        self.late_rows += want.late_rows;
        for (class, n) in &want.left_out {
            *self.left_out.entry(*class).or_default() += n;
        }
        for s in want.sessions.iter().chain(&want.port_blocks) {
            self.unknown_starts += u64::from(s.start_ns.is_none() && s.end_ns.is_some());
            self.open_ends += u64::from(s.start_ns.is_some() && s.end_ns.is_none());
            self.untimed += u64::from(s.start_ns.is_none() && s.end_ns.is_none());
            self.duplicates_merged += u64::from(s.create_ids.len() > 1 || s.delete_ids.len() > 1);
        }
        self.empty_answers += u64::from(
            want.rows.is_empty() && want.sessions.is_empty() && want.port_blocks.is_empty(),
        );
    }

    /// The tally as JSON: counts only.
    #[must_use]
    pub fn json(&self) -> serde_json::Value {
        let left_out: serde_json::Map<String, serde_json::Value> = self
            .left_out
            .iter()
            .map(|(c, n)| (c.name().to_owned(), (*n).into()))
            .collect();
        serde_json::json!({
            "lookups": self.lookups,
            "rows": self.rows,
            "sessions": self.sessions,
            "port_blocks": self.port_blocks,
            "excluded": self.excluded,
            "late_rows": self.late_rows,
            "left_out": left_out,
            "unknown_starts": self.unknown_starts,
            "open_ends": self.open_ends,
            "duplicates_merged": self.duplicates_merged,
            "untimed": self.untimed,
            "empty_answers": self.empty_answers,
        })
    }
}
