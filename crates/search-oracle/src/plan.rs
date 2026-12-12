//! Lookups planned from stored data, for the pipeline suite and a real sample: each sampled row and session record
//! by its own lookup, the window's bounds to the nanosecond, repeated identical lines, and random lookups. Every
//! lookup is also compared whole with the oracle's answer.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::IpAddr;

use common::canonical::v1::{EventType, NatEventAction};
use search_core::{ExactLookup, Filters};

use crate::model::{
    CLOCK_SLACK_SECONDS, Class, ICMP, ICMPV6, Index, NS, SELF_TEST_TENANT, Stored, TCP, UDP, nanos,
    port_of,
};

/// SplitMix64: small, deterministic, and enough to spread lookups.
#[derive(Debug, Clone)]
pub struct Rng(pub u64);

impl Rng {
    /// The next value.
    pub const fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A value below `n` (`n` > 0).
    pub const fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }

    /// A value in `0..n` (`n` > 0).
    pub fn int(&mut self, n: i64) -> i64 {
        i64::try_from(self.below(u64::try_from(n.max(1)).unwrap_or(1))).unwrap_or(0)
    }

    /// True `percent` times in 100.
    pub const fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }

    /// One of `items` (not empty).
    pub fn pick<T: Copy>(&mut self, items: &[T]) -> T {
        items[self.index(items.len())]
    }

    /// An index below `len` (> 0).
    pub fn index(&mut self, len: usize) -> usize {
        usize::try_from(self.below(len as u64)).unwrap_or(0)
    }
}

/// What a planned lookup asserts beyond equality with the oracle.
#[derive(Debug, Clone)]
pub enum Purpose {
    /// A sampled row by its own lookup: found unless search must leave it out.
    OwnRow {
        /// The row.
        id: String,
        /// The outcome the rules give: `found`, `flagged` or the class of its file.
        outcome: &'static str,
    },
    /// A sampled session or port-block record by its own lookup at its own session time.
    OwnRecord {
        /// The record.
        id: String,
        /// `found`, `flagged`, the class of its file, or `beyond_reach` (written further from its session time
        /// than the read window reaches).
        outcome: &'static str,
    },
    /// A row on a bound of the window (found) or one nanosecond outside it (not found).
    Bound {
        /// The row.
        id: String,
        /// Whether the window holds it.
        inside: bool,
    },
    /// Identical lines received more than once: one lookup returns each as its own row.
    Repeated {
        /// The rows.
        ids: Vec<String>,
    },
    /// A random lookup.
    Random,
}

impl Purpose {
    /// The group name in reports.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::OwnRow { .. } => "own_rows",
            Self::OwnRecord { .. } => "own_records",
            Self::Bound { .. } => "bounds",
            Self::Repeated { .. } => "repeated_lines",
            Self::Random => "random",
        }
    }
}

/// How many lookups of each kind.
#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    /// Sampled rows.
    pub own_rows: usize,
    /// Sampled session and port-block records.
    pub own_records: usize,
    /// Rows whose window bounds are checked (four lookups each).
    pub bounds: usize,
    /// Groups of repeated identical lines, at most.
    pub repeats: usize,
    /// Random lookups.
    pub random: usize,
}

impl Sizes {
    /// From one number: `n` own rows and random lookups, half as many records, a fifth as many bounds and repeats.
    #[must_use]
    pub const fn scaled(n: usize) -> Self {
        Self {
            own_rows: n,
            own_records: n / 2,
            bounds: n / 5,
            repeats: n / 5,
            random: n,
        }
    }
}

/// The limits the planner and the oracle assume.
#[derive(Debug, Clone, Copy)]
pub struct Assumed {
    /// The tolerance when a lookup gives none.
    pub default_tolerance_seconds: u32,
    /// The highest tolerance a lookup may ask.
    pub max_tolerance_seconds: u32,
    /// The maximum session length.
    pub max_session_seconds: u32,
}

fn tenants_of(stored: &[Stored]) -> Vec<String> {
    let set: BTreeSet<&str> = stored
        .iter()
        .map(|s| s.event.tenant_id.as_str())
        .filter(|t| *t != SELF_TEST_TENANT)
        .collect();
    set.into_iter().map(str::to_owned).collect()
}

/// The tenant itself most of the time, else every tenant of the data (never the self-test tenant: refused).
fn tenants_for(g: &mut Rng, own: &str, all: &[String]) -> Vec<String> {
    if own == SELF_TEST_TENANT || g.chance(30) {
        all.to_vec()
    } else {
        vec![own.to_owned()]
    }
}

fn pick_tolerance(g: &mut Rng, a: Assumed) -> Option<u32> {
    match g.below(6) {
        0 => None,
        1 => Some(0),
        2 => Some(1),
        3 => Some(60.min(a.max_tolerance_seconds)),
        4 => Some(300.min(a.max_tolerance_seconds)),
        _ => Some(u32::try_from(g.below(u64::from(a.max_tolerance_seconds) + 1)).unwrap_or(0)),
    }
}

/// The address as stored, or one time in eight as its IPv4-mapped IPv6 form, which must find the same rows.
fn asked_ip(g: &mut Rng, ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V4(v4) if g.chance(12) => IpAddr::V6(v4.to_ipv6_mapped()),
        other => other,
    }
}

/// Every port: what a TCP or UDP lookup without a port of its own asks (isp-search needs a port or range for them).
const ALL_PORTS: (u16, u16) = (0, u16::MAX);

/// For TCP and UDP the port itself, a range around it, or every port; for other protocols no port.
fn ports_around(g: &mut Rng, port: Option<u32>, protocol: i32) -> Option<(u16, u16)> {
    if protocol != TCP && protocol != UDP {
        return None;
    }
    let Some(p) = port_of(port) else {
        return Some(ALL_PORTS);
    };
    Some(match g.below(4) {
        0 | 1 => (p, p),
        2 => (
            p.saturating_sub(u16::try_from(g.below(50)).unwrap_or(0)),
            p.saturating_add(u16::try_from(g.below(50)).unwrap_or(0)),
        ),
        _ => ALL_PORTS,
    })
}

/// For TCP and UDP the port itself (every port if the row has none); for other protocols no port.
fn exact_ports(port: Option<u32>, protocol: i32) -> Option<(u16, u16)> {
    (protocol == TCP || protocol == UDP).then(|| port_of(port).map_or(ALL_PORTS, |p| (p, p)))
}

/// Filters from the row's own fields one time in four, so it still matches.
fn own_filters(g: &mut Rng, s: &Stored) -> Filters {
    let e = &s.event;
    let mut f = Filters::default();
    if !g.chance(25) {
        return f;
    }
    match g.below(5) {
        0 => f.destination_ip = e.destination_ip.parse().ok(),
        1 if e.protocol == TCP || e.protocol == UDP => {
            f.destination_port = port_of(e.destination_port)
        }
        2 => f.subscriber_ref = (!e.subscriber_ref.is_empty()).then(|| e.subscriber_ref.clone()),
        3 => f.private_ip = e.private_ip.parse().ok(),
        _ => f.device_id = Some(e.device_id.clone()),
    }
    f
}

/// Filters taken from any stored row, which may or may not match. Port filters only for TCP and UDP: isp-search
/// refuses them for ICMP, which has no ports.
fn other_filters(g: &mut Rng, stored: &[Stored], protocol: i32) -> Filters {
    if stored.is_empty() || !g.chance(20) {
        return Filters::default();
    }
    let s = &stored[g.index(stored.len())];
    let mut f = own_filters(&mut Rng(g.next() | 1), s);
    if g.chance(50) {
        f.private_port = port_of(s.event.private_port);
    }
    if protocol != TCP && protocol != UDP {
        f.destination_port = None;
        f.private_port = None;
    }
    f
}

/// The time a session or port-block record logs for itself: its start, its end, or neither.
fn session_time(s: &Stored) -> Option<i64> {
    let e = &s.event;
    if e.nat_event_action == NatEventAction::Delete as i32 {
        nanos(e.session_end_utc.as_ref())
    } else {
        nanos(e.session_start_utc.as_ref())
    }
}

/// Plans the lookups. `index` is the scan's; `stored` the rows it indexes.
#[must_use]
pub fn plan(
    stored: &[Stored],
    index: &Index<'_>,
    seed: u64,
    sizes: Sizes,
    a: Assumed,
) -> Vec<(ExactLookup, Purpose)> {
    let mut g = Rng(seed);
    let all = tenants_of(stored);
    let mut out = Vec::new();
    let rows: Vec<&Stored> = stored
        .iter()
        .filter(|s| s.event.event_type == EventType::NatTranslation as i32 && s.public.is_some())
        .collect();
    let records: Vec<&Stored> = stored
        .iter()
        .filter(|s| {
            (s.event.event_type == EventType::NatSession as i32
                || s.event.event_type == EventType::NatPortBlock as i32)
                && s.public.is_some()
        })
        .collect();
    let lookup =
        |tenants: Vec<String>, ip, ports, protocol, time_ns, tolerance, filters| ExactLookup {
            tenants,
            public_ip: ip,
            public_ports: ports,
            protocol,
            time_ns,
            tolerance_seconds: tolerance,
            max_rows: None,
            filters,
        };
    // A row a crashed writer left in a superseded file is replayed into a new segment with the same id: found.
    let returnable: BTreeSet<&str> = stored
        .iter()
        .filter(|s| s.class == Class::Searchable && !s.flagged)
        .map(|s| s.event.event_id.as_str())
        .collect();
    let outcome = |s: &Stored| match (s.class, s.flagged) {
        _ if returnable.contains(s.event.event_id.as_str()) => "found",
        (Class::Searchable, _) => "flagged",
        (class, _) => class.name(),
    };

    // Each sampled row by its own lookup.
    for _ in 0..sizes.own_rows.min(rows.len() * 4) {
        let s = rows[g.index(rows.len())];
        let e = &s.event;
        let tolerance = pick_tolerance(&mut g, a);
        let span = i64::from(tolerance.unwrap_or(a.default_tolerance_seconds)) * NS;
        let time = s.time_ns - span + g.int(2 * span + 1);
        let q = lookup(
            tenants_for(&mut g, &e.tenant_id, &all),
            asked_ip(&mut g, s.public.unwrap_or(IpAddr::from([0, 0, 0, 0]))),
            ports_around(&mut g, e.public_port, e.protocol),
            e.protocol,
            time,
            tolerance,
            own_filters(&mut g, s),
        );
        out.push((
            q,
            Purpose::OwnRow {
                id: e.event_id.clone(),
                outcome: outcome(s),
            },
        ));
    }

    // Each sampled session or port-block record by its own lookup, at the time it logs for itself.
    for _ in 0..sizes.own_records.min(records.len() * 4) {
        let s = records[g.index(records.len())];
        let e = &s.event;
        let time = session_time(s).unwrap_or(s.time_ns);
        let tolerance = g.pick(&[0, 1, 60.min(a.max_tolerance_seconds)]);
        let span = i64::from(tolerance) * NS;
        let reach = (i64::from(a.max_session_seconds) + CLOCK_SLACK_SECONDS) * NS + span;
        let block = e.event_type == EventType::NatPortBlock as i32;
        let protocol = if block && e.protocol != TCP && e.protocol != UDP {
            g.pick(&[TCP, UDP])
        } else {
            e.protocol
        };
        let ports = if block {
            match (port_of(e.public_port_start), port_of(e.public_port_end)) {
                (Some(lo), Some(hi)) if lo <= hi => {
                    let p = lo + u16::try_from(g.below(u64::from(hi - lo) + 1)).unwrap_or(0);
                    Some((p, p))
                }
                _ => Some(ALL_PORTS),
            }
        } else {
            ports_around(&mut g, e.public_port, protocol)
        };
        let reached = (s.time_ns - time).abs() <= reach;
        let outcome = match outcome(s) {
            "found" if !reached => "beyond_reach",
            other => other,
        };
        let q = lookup(
            tenants_for(&mut g, &e.tenant_id, &all),
            asked_ip(&mut g, s.public.unwrap_or(IpAddr::from([0, 0, 0, 0]))),
            ports,
            protocol,
            time,
            Some(tolerance),
            Filters::default(),
        );
        out.push((
            q,
            Purpose::OwnRecord {
                id: e.event_id.clone(),
                outcome,
            },
        ));
    }

    // The window never widens: a row exactly on a bound is found, one nanosecond outside it is not.
    let searchable: Vec<&Stored> = rows
        .iter()
        .copied()
        .filter(|s| s.class == Class::Searchable && !s.flagged)
        .collect();
    for _ in 0..sizes.bounds.min(searchable.len()) {
        let s = searchable[g.index(searchable.len())];
        let e = &s.event;
        let tolerance = g.pick(&[0, 1, 60.min(a.max_tolerance_seconds)]);
        let span = i64::from(tolerance) * NS;
        for (time, inside) in [
            (s.time_ns + span, true),
            (s.time_ns - span, true),
            (s.time_ns + span + 1, false),
            (s.time_ns - span - 1, false),
        ] {
            let q = lookup(
                vec![e.tenant_id.clone()],
                s.public.unwrap_or(IpAddr::from([0, 0, 0, 0])),
                exact_ports(e.public_port, e.protocol),
                e.protocol,
                time,
                Some(tolerance),
                Filters::default(),
            );
            out.push((
                q,
                Purpose::Bound {
                    id: e.event_id.clone(),
                    inside,
                },
            ));
        }
    }

    // Repeated identical lines: the same raw line, device and time, stored as separate rows.
    let mut same: BTreeMap<(u64, &str, &str, i64), Vec<&Stored>> = BTreeMap::new();
    for s in &searchable {
        same.entry((
            s.raw_hash,
            s.event.tenant_id.as_str(),
            s.event.device_id.as_str(),
            s.time_ns,
        ))
        .or_default()
        .push(s);
    }
    for group in same.values().filter(|g| g.len() > 1).take(sizes.repeats) {
        let s = group[0];
        let e = &s.event;
        let q = lookup(
            vec![e.tenant_id.clone()],
            s.public.unwrap_or(IpAddr::from([0, 0, 0, 0])),
            exact_ports(e.public_port, e.protocol),
            e.protocol,
            s.time_ns,
            Some(0),
            Filters::default(),
        );
        out.push((
            q,
            Purpose::Repeated {
                ids: group.iter().map(|s| s.event.event_id.clone()).collect(),
            },
        ));
    }

    // Random lookups: addresses of the data and two that hold nothing, any protocol, ports, times and tolerances.
    let mut addresses: Vec<IpAddr> = index.by_ip.keys().copied().collect();
    addresses.sort();
    addresses.extend(
        ["192.0.2.1", "2001:db8:ffff:ffff::1"]
            .iter()
            .filter_map(|a| a.parse::<IpAddr>().ok()),
    );
    let (first, last) = stored
        .iter()
        .map(|s| s.time_ns)
        .fold((i64::MAX, i64::MIN), |(lo, hi), t| (lo.min(t), hi.max(t)));
    let (first, last) = if first <= last {
        (first - 600 * NS, last + 600 * NS)
    } else {
        (0, NS)
    };
    let ports: Vec<u16> = rows
        .iter()
        .filter_map(|s| port_of(s.event.public_port))
        .collect();
    if all.is_empty() {
        return out;
    }
    for _ in 0..sizes.random {
        let ip = g.pick(&addresses);
        let protocol = match (ip, g.below(10)) {
            (IpAddr::V4(_), 0) => ICMP,
            (IpAddr::V6(_), 0) => ICMPV6,
            (_, 1..=5) => TCP,
            _ => UDP,
        };
        let ports = (protocol == TCP || protocol == UDP).then(|| {
            let p = if ports.is_empty() {
                1024
            } else {
                g.pick(&ports)
            };
            match g.below(3) {
                0 => (p, p),
                1 => (
                    p.saturating_sub(u16::try_from(g.below(200)).unwrap_or(0)),
                    p,
                ),
                _ => (0, u16::MAX),
            }
        });
        let own = all[g.index(all.len())].clone();
        let q = lookup(
            tenants_for(&mut g, &own, &all),
            asked_ip(&mut g, ip),
            ports,
            protocol,
            first + g.int(last - first + 1),
            pick_tolerance(&mut g, a),
            other_filters(&mut g, stored, protocol),
        );
        out.push((q, Purpose::Random));
    }
    out
}

/// Counts of planned lookups whose own check passed or failed, by group and outcome.
#[derive(Debug, Default)]
pub struct Outcomes {
    /// `(group, outcome) -> (passed, failed)`.
    pub counts: BTreeMap<(&'static str, String), (u64, u64)>,
}

impl Outcomes {
    /// Checks the purpose of one lookup against `holds` (whether the answer holds an id), and counts it.
    pub fn check(&mut self, purpose: &Purpose, holds: &dyn Fn(&str) -> bool) -> bool {
        let (outcome, ok) = match purpose {
            Purpose::OwnRow { id, outcome } | Purpose::OwnRecord { id, outcome } => {
                ((*outcome).to_owned(), holds(id) == (*outcome == "found"))
            }
            Purpose::Bound { id, inside } => (
                (if *inside {
                    "on_the_bound"
                } else {
                    "one_ns_outside"
                })
                .to_owned(),
                holds(id) == *inside,
            ),
            Purpose::Repeated { ids } => {
                ("all_returned".to_owned(), ids.iter().all(|id| holds(id)))
            }
            Purpose::Random => ("compared".to_owned(), true),
        };
        let entry = self.counts.entry((purpose.name(), outcome)).or_default();
        if ok {
            entry.0 += 1;
        } else {
            entry.1 += 1;
        }
        ok
    }

    /// As JSON: `{group: {outcome: {passed, failed}}}`.
    #[must_use]
    pub fn json(&self) -> serde_json::Value {
        let mut groups: HashMap<&str, serde_json::Map<String, serde_json::Value>> = HashMap::new();
        for ((group, outcome), (passed, failed)) in &self.counts {
            groups.entry(group).or_default().insert(
                outcome.clone(),
                serde_json::json!({"passed": passed, "failed": failed}),
            );
        }
        let mut out = serde_json::Map::new();
        let mut names: Vec<&&str> = groups.keys().collect();
        names.sort();
        for name in names {
            out.insert(
                (*name).to_owned(),
                serde_json::Value::Object(groups[*name].clone()),
            );
        }
        serde_json::Value::Object(out)
    }

    /// Whether any own check failed.
    #[must_use]
    pub fn failed(&self) -> u64 {
        self.counts.values().map(|(_, f)| f).sum()
    }
}
