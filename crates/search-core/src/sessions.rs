//! Session and port-block intervals at search time (Part B2, ADR 0033 decision 3, ADR 0016 search semantics).
//!
//! Port blocks (`NAT_PORT_BLOCK`, part 2.3b2) are paired by the same rules: an allocation is a `CREATE` with
//! `session_start_utc`, a release a `DELETE` with `session_end_utc`, and the key also holds the event type and the
//! block's first and last port, so a session never pairs with a block, nor one block with another. No vendor parser
//! writes port blocks yet; tests construct them (ADR 0016: vendor syntax is not invented).
//!
//! A session producer (the BNG today) writes each session as two `NAT_SESSION` records: `CREATE` with
//! `session_start_utc` and `DELETE` with `session_end_utc`. They are stored separately, in any order and in any
//! segment, so the parsers stay stateless and nothing changes in Kafka, the checkpoints or exactly-once. A search
//! pairs them here:
//!
//! - **Key:** tenant, device, VRF, protocol, the source, private, public and destination addresses and ports, and
//!   a vendor's ICMP query ids (kept in extensions, because schema v1 has no ports on ICMP). Two records pair only
//!   when all of it is equal.
//! - **Order:** session time, never arrival order. An `SDEL` stored before its `SADD` pairs the same way. At equal
//!   times a `CREATE` comes before a `DELETE`, so a session of zero length pairs.
//! - **A `DELETE` pairs with the latest unpaired `CREATE` at or before it.** One full tuple cannot hold two sessions
//!   at once, so an earlier unpaired `CREATE` lost its `DELETE` and stays open.
//! - **A `DELETE` with no `CREATE`:** an interval with an unknown start. **A `CREATE` with no `DELETE`:** never
//!   treated as ended (ADR 0016). Both match conservatively: an unknown bound is unbounded.
//! - **Exact duplicates** (same key, action and time) are one session point; every record id is kept as evidence.
//! - **A session record with no session time** cannot be placed. It is kept as an interval with both bounds
//!   unknown, so it matches every window and is never dropped, and it is counted.
//!
//! What this module does not do: choose which segments to read. A session can be written long after it started,
//! so a lookup at T reads records written up to a maximum session length before and after T: `Searcher::exact`
//! does that (part 2.3b1; 24 hours by default, owner 11 Dec 2026).

use std::collections::BTreeMap;

use common::canonical::v1::{CanonicalEvent, EventType, NatEventAction};
use segment_writer::schema::to_nanos;

/// Extension-key endings that carry a vendor's ICMP query ids (`bng.icmp_inside_id`, ADR 0033).
pub const QUERY_ID_SUFFIXES: [&str; 2] = [".icmp_inside_id", ".icmp_outside_id"];

/// What two session (or two port-block) records must share to pair.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SessionKey {
    /// `NAT_SESSION` or `NAT_PORT_BLOCK`.
    pub event_type: i32,
    /// Tenant.
    pub tenant_id: String,
    /// Device.
    pub device_id: String,
    /// VRF, empty when not logged.
    pub vrf: String,
    /// Protocol enum value.
    pub protocol: i32,
    /// Protocol number, when logged.
    pub protocol_number: Option<u32>,
    /// Source address.
    pub source_ip: String,
    /// Source port.
    pub source_port: Option<u32>,
    /// Private (inside) address.
    pub private_ip: String,
    /// Private port.
    pub private_port: Option<u32>,
    /// Public (translated) address.
    pub public_ip: String,
    /// Public port.
    pub public_port: Option<u32>,
    /// A port block's first port.
    pub public_port_start: Option<u32>,
    /// A port block's last port.
    pub public_port_end: Option<u32>,
    /// Destination address.
    pub destination_ip: String,
    /// Destination port.
    pub destination_port: Option<u32>,
    /// ICMP query ids from extensions, as `(key, value)` sorted by key.
    pub query_ids: Vec<(String, String)>,
}

impl SessionKey {
    /// The key of one record.
    #[must_use]
    pub fn of(e: &CanonicalEvent) -> Self {
        let mut query_ids: Vec<(String, String)> = e
            .extensions
            .iter()
            .filter(|(k, _)| QUERY_ID_SUFFIXES.iter().any(|s| k.ends_with(s)))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        query_ids.sort();
        Self {
            event_type: e.event_type,
            tenant_id: e.tenant_id.clone(),
            device_id: e.device_id.clone(),
            vrf: e.vrf.clone(),
            protocol: e.protocol,
            protocol_number: e.protocol_number,
            source_ip: e.source_ip.clone(),
            source_port: e.source_port,
            private_ip: e.private_ip.clone(),
            private_port: e.private_port,
            public_ip: e.public_ip.clone(),
            public_port: e.public_port,
            public_port_start: e.public_port_start,
            public_port_end: e.public_port_end,
            destination_ip: e.destination_ip.clone(),
            destination_port: e.destination_port,
            query_ids,
        }
    }
}

/// One session as a search sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionInterval {
    /// What its records share.
    pub key: SessionKey,
    /// Start in nanoseconds since the epoch, UTC; `None` when no `CREATE` was found (or it had no time).
    pub start_ns: Option<i64>,
    /// End in nanoseconds since the epoch, UTC; `None` while no `DELETE` was found: never treated as ended.
    pub end_ns: Option<i64>,
    /// Ids of the `CREATE` records (more than one only for exact duplicates).
    pub create_ids: Vec<String>,
    /// Ids of the `DELETE` records (more than one only for exact duplicates).
    pub delete_ids: Vec<String>,
}

impl SessionInterval {
    /// True when the session may have been active at some instant of `[from_ns, to_ns]`, both inclusive. An unknown
    /// start or end is unbounded, so an unpaired record is never excluded by a bound it does not have.
    #[must_use]
    pub fn active_during(&self, from_ns: i64, to_ns: i64) -> bool {
        self.start_ns.is_none_or(|start| start <= to_ns)
            && self.end_ns.is_none_or(|end| end >= from_ns)
    }

    /// True when a `CREATE` was paired or found.
    #[must_use]
    pub fn start_known(&self) -> bool {
        self.start_ns.is_some()
    }

    /// True when a `DELETE` was paired or found.
    #[must_use]
    pub fn ended(&self) -> bool {
        self.end_ns.is_some()
    }
}

/// The result of pairing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Paired {
    /// Every session, ordered by its first known time, then by key.
    pub intervals: Vec<SessionInterval>,
    /// Input records that are not `NAT_SESSION` or `NAT_PORT_BLOCK` `CREATE` or `DELETE` records.
    pub not_sessions: usize,
    /// Session records with no session time, kept as intervals with both bounds unknown.
    pub untimed: usize,
    /// Records merged into another as exact duplicates.
    pub duplicates: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Create,
    Delete,
}

/// Pairs the `NAT_SESSION` and `NAT_PORT_BLOCK` records among `events` into intervals.
#[must_use]
pub fn pair(events: &[CanonicalEvent]) -> Paired {
    let mut out = Paired::default();
    let mut points: BTreeMap<SessionKey, Vec<(i64, Kind, String)>> = BTreeMap::new();
    for e in events {
        let paired_type = e.event_type == EventType::NatSession as i32
            || e.event_type == EventType::NatPortBlock as i32;
        let kind = match NatEventAction::try_from(e.nat_event_action) {
            _ if !paired_type => None,
            Ok(NatEventAction::Create) => Some(Kind::Create),
            Ok(NatEventAction::Delete) => Some(Kind::Delete),
            _ => None,
        };
        let Some(kind) = kind else {
            out.not_sessions += 1;
            continue;
        };
        let time = match kind {
            Kind::Create => e.session_start_utc.as_ref(),
            Kind::Delete => e.session_end_utc.as_ref(),
        };
        let Some(time) = time else {
            out.untimed += 1;
            let (create_ids, delete_ids) = match kind {
                Kind::Create => (vec![e.event_id.clone()], Vec::new()),
                Kind::Delete => (Vec::new(), vec![e.event_id.clone()]),
            };
            out.intervals.push(SessionInterval {
                key: SessionKey::of(e),
                start_ns: None,
                end_ns: None,
                create_ids,
                delete_ids,
            });
            continue;
        };
        points.entry(SessionKey::of(e)).or_default().push((
            to_nanos(time),
            kind,
            e.event_id.clone(),
        ));
    }
    for (key, mut list) in points {
        list.sort();
        // Merge exact duplicates: same time and action.
        let mut merged: Vec<(i64, Kind, Vec<String>)> = Vec::with_capacity(list.len());
        for (time, kind, id) in list {
            match merged.last_mut() {
                Some((t, k, ids)) if *t == time && *k == kind => {
                    ids.push(id);
                    out.duplicates += 1;
                }
                _ => merged.push((time, kind, vec![id])),
            }
        }
        let mut open: Vec<(i64, Vec<String>)> = Vec::new();
        for (time, kind, ids) in merged {
            match kind {
                Kind::Create => open.push((time, ids)),
                Kind::Delete => {
                    let (start_ns, create_ids) =
                        open.pop().map_or((None, Vec::new()), |(s, c)| (Some(s), c));
                    out.intervals.push(SessionInterval {
                        key: key.clone(),
                        start_ns,
                        end_ns: Some(time),
                        create_ids,
                        delete_ids: ids,
                    });
                }
            }
        }
        for (start, create_ids) in open {
            out.intervals.push(SessionInterval {
                key: key.clone(),
                start_ns: Some(start),
                end_ns: None,
                create_ids,
                delete_ids: Vec::new(),
            });
        }
    }
    out.intervals.sort_by(|a, b| {
        let first = |i: &SessionInterval| i.start_ns.or(i.end_ns);
        first(a)
            .cmp(&first(b))
            .then_with(|| a.key.cmp(&b.key))
            .then_with(|| a.end_ns.cmp(&b.end_ns))
    });
    out
}
