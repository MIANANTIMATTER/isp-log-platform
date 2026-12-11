//! Session pairing (Part B2, ADR 0033 decision 3): the BNG golden events, arrival order, port reuse, lost and
//! unmatched records, duplicates, and conservative matching of unknown bounds; and port blocks (part 2.3b2).

use common::canonical::v1::{CanonicalEvent, EventType, NatEventAction, Protocol};
use pbjson_types::Timestamp;
use search_core::sessions::{SessionInterval, pair};

/// Seconds of an interval's start and end.
type Bounds = (Option<i64>, Option<i64>);
/// A change to one record.
type Change = Box<dyn Fn(&mut CanonicalEvent)>;

const GOLDEN: &str = include_str!("../../../tests/fixtures/bng/session-pairs.expected.json");

fn golden() -> Vec<CanonicalEvent> {
    let value: serde_json::Value = serde_json::from_str(GOLDEN).expect("json");
    serde_json::from_value(value["events"].clone()).expect("events")
}

/// Seconds since the epoch of a `YYYY-MM-DDTHH:MM:SSZ` time on the fixture's day.
fn at(hms: &str) -> i64 {
    let (h, rest) = hms.split_at(2);
    let (m, s) = rest[1..].split_at(2);
    let day = 1_794_960_000; // 2026-11-18T00:00:00Z
    day + h.parse::<i64>().expect("h") * 3600
        + m.parse::<i64>().expect("m") * 60
        + s[1..].parse::<i64>().expect("s")
}

fn ns(hms: &str) -> i64 {
    at(hms) * 1_000_000_000
}

fn ts(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

/// A TCP session record built from the first golden event, with its own id.
fn record(action: NatEventAction, seconds: i64, id: &str) -> CanonicalEvent {
    let mut e = golden().remove(0);
    e.nat_event_action = action as i32;
    e.session_start_utc = None;
    e.session_end_utc = None;
    match action {
        NatEventAction::Create => e.session_start_utc = Some(ts(seconds)),
        _ => e.session_end_utc = Some(ts(seconds)),
    }
    e.event_id = id.to_owned();
    e
}

fn bounds(i: &SessionInterval) -> Bounds {
    (
        i.start_ns.map(|n| n / 1_000_000_000),
        i.end_ns.map(|n| n / 1_000_000_000),
    )
}

fn active<'a>(
    intervals: &'a [SessionInterval],
    public_port: Option<u32>,
    protocol: Protocol,
    hms: &str,
) -> Vec<&'a SessionInterval> {
    intervals
        .iter()
        .filter(|i| i.key.public_port == public_port && i.key.protocol == protocol as i32)
        .filter(|i| i.active_during(ns(hms), ns(hms)))
        .collect()
}

#[test]
fn the_golden_sessions_pair_into_six_intervals() {
    let events = golden();
    assert_eq!(events.len(), 10);
    let paired = pair(&events);
    assert_eq!(
        (paired.not_sessions, paired.untimed, paired.duplicates),
        (0, 0, 0)
    );
    let got: Vec<(Option<u32>, Bounds)> = paired
        .intervals
        .iter()
        .map(|i| (i.key.private_port, bounds(i)))
        .collect();
    assert_eq!(
        got,
        [
            // TCP pair.
            (Some(40001), (Some(at("19:13:41")), Some(at("19:15:20")))),
            // UDP pair whose SDEL was stored first.
            (Some(53001), (Some(at("19:14:50")), Some(at("19:15:40")))),
            // ICMP pair: no ports; the query ids keep it apart.
            (None, (Some(at("19:15:49")), Some(at("19:16:10")))),
            // Public port 1024 again, from another inside port.
            (Some(50000), (Some(at("19:16:20")), Some(at("19:18:05")))),
            // SDEL with no SADD: unknown start.
            (Some(41000), (None, Some(at("19:19:00")))),
            // SADD with no SDEL: never treated as ended.
            (Some(42000), (Some(at("19:19:01")), None)),
        ]
    );
    for interval in &paired.intervals {
        assert_eq!(
            interval.create_ids.len() + interval.delete_ids.len(),
            if interval.start_known() && interval.ended() {
                2
            } else {
                1
            }
        );
    }
    let icmp = &paired.intervals[2];
    assert_eq!(icmp.key.query_ids.len(), 2);
}

#[test]
fn a_reused_public_port_is_told_apart_by_time() {
    let paired = pair(&golden());
    let at_1915 = active(&paired.intervals, Some(1024), Protocol::Tcp, "19:15:00");
    assert_eq!(at_1915.len(), 1);
    assert_eq!(at_1915[0].key.private_port, Some(40001));
    let at_1917 = active(&paired.intervals, Some(1024), Protocol::Tcp, "19:17:00");
    assert_eq!(at_1917.len(), 1);
    assert_eq!(at_1917[0].key.private_port, Some(50000));
    // Between the two sessions nothing held the port.
    assert!(active(&paired.intervals, Some(1024), Protocol::Tcp, "19:16:00").is_empty());
    // ICMP is found by public IP, protocol and time, not by port.
    assert_eq!(
        active(&paired.intervals, None, Protocol::Icmp, "19:16:00").len(),
        1
    );
}

#[test]
fn unknown_bounds_match_conservatively() {
    let paired = pair(&golden());
    let lone_delete = &paired.intervals[4];
    let lone_create = &paired.intervals[5];
    // Unknown start: active at any time up to its end, inclusive; not after.
    assert!(lone_delete.active_during(ns("00:00:00"), ns("00:00:00")));
    assert!(lone_delete.active_during(ns("19:19:00"), ns("19:19:00")));
    assert!(!lone_delete.active_during(ns("19:19:01"), ns("23:59:59")));
    // Never ended: active at any time from its start; not before.
    assert!(lone_create.active_during(ns("23:59:59"), ns("23:59:59")));
    assert!(lone_create.active_during(ns("19:19:01"), ns("19:19:01")));
    assert!(!lone_create.active_during(ns("19:00:00"), ns("19:19:00")));
}

#[test]
fn arrival_order_does_not_matter() {
    let events = golden();
    let forward = pair(&events);
    let mut reversed = events.clone();
    reversed.reverse();
    assert_eq!(pair(&reversed), forward);
    let mut rotated = events;
    rotated.rotate_left(3);
    assert_eq!(pair(&rotated), forward);
}

#[test]
fn the_same_tuple_reused_gives_two_sessions() {
    let events = [
        record(NatEventAction::Delete, 200, "d2"),
        record(NatEventAction::Create, 100, "c1"),
        record(NatEventAction::Create, 150, "c2"),
        record(NatEventAction::Delete, 120, "d1"),
    ];
    let paired = pair(&events);
    let got: Vec<_> = paired.intervals.iter().map(bounds).collect();
    assert_eq!(got, [(Some(100), Some(120)), (Some(150), Some(200))]);
    assert_eq!(paired.intervals[0].create_ids, ["c1"]);
    assert_eq!(paired.intervals[1].delete_ids, ["d2"]);
}

#[test]
fn a_lost_delete_leaves_the_earlier_session_open() {
    // One tuple cannot hold two sessions at once: the DELETE belongs to the later CREATE.
    let events = [
        record(NatEventAction::Create, 100, "c1"),
        record(NatEventAction::Create, 150, "c2"),
        record(NatEventAction::Delete, 200, "d2"),
    ];
    let got: Vec<_> = pair(&events).intervals.iter().map(bounds).collect();
    assert_eq!(got, [(Some(100), None), (Some(150), Some(200))]);
}

#[test]
fn a_second_delete_has_an_unknown_start() {
    let events = [
        record(NatEventAction::Create, 100, "c1"),
        record(NatEventAction::Delete, 120, "d1"),
        record(NatEventAction::Delete, 180, "d2"),
    ];
    let got: Vec<_> = pair(&events).intervals.iter().map(bounds).collect();
    assert_eq!(got, [(Some(100), Some(120)), (None, Some(180))]);
}

#[test]
fn a_delete_before_any_create_stays_unpaired() {
    // An SDEL whose time is before the only SADD cannot end it.
    let events = [
        record(NatEventAction::Delete, 90, "d0"),
        record(NatEventAction::Create, 100, "c1"),
    ];
    let got: Vec<_> = pair(&events).intervals.iter().map(bounds).collect();
    assert_eq!(got, [(None, Some(90)), (Some(100), None)]);
}

#[test]
fn exact_duplicates_are_one_session_with_every_id() {
    let events = [
        record(NatEventAction::Create, 100, "c1"),
        record(NatEventAction::Create, 100, "c1-again"),
        record(NatEventAction::Delete, 130, "d1"),
        record(NatEventAction::Delete, 130, "d1-again"),
    ];
    let paired = pair(&events);
    assert_eq!(paired.duplicates, 2);
    assert_eq!(paired.intervals.len(), 1);
    assert_eq!(bounds(&paired.intervals[0]), (Some(100), Some(130)));
    assert_eq!(paired.intervals[0].create_ids, ["c1", "c1-again"]);
    assert_eq!(paired.intervals[0].delete_ids, ["d1", "d1-again"]);
}

#[test]
fn a_session_of_zero_length_pairs() {
    let events = [
        record(NatEventAction::Delete, 100, "d"),
        record(NatEventAction::Create, 100, "c"),
    ];
    let got: Vec<_> = pair(&events).intervals.iter().map(bounds).collect();
    assert_eq!(got, [(Some(100), Some(100))]);
}

#[test]
fn records_pair_only_on_the_whole_key() {
    let create = record(NatEventAction::Create, 100, "c");
    let mut changes: Vec<Change> = vec![
        Box::new(|e| e.tenant_id = "tenant-other".into()),
        Box::new(|e| e.device_id = "dev-other".into()),
        Box::new(|e| e.vrf = "vrf-other".into()),
        Box::new(|e| e.public_port = Some(9999)),
        Box::new(|e| e.private_port = Some(9999)),
        Box::new(|e| e.destination_ip = "198.51.100.99".into()),
        Box::new(|e| e.protocol = Protocol::Udp as i32),
        Box::new(|e| {
            e.extensions.insert("bng.icmp_inside_id".into(), "7".into());
        }),
        Box::new(|e| e.event_type = EventType::NatPortBlock as i32),
        Box::new(|e| e.public_port_start = Some(1024)),
        Box::new(|e| e.public_port_end = Some(2047)),
    ];
    for change in changes.drain(..) {
        let mut delete = record(NatEventAction::Delete, 120, "d");
        change(&mut delete);
        let got: Vec<_> = pair(&[create.clone(), delete])
            .intervals
            .iter()
            .map(bounds)
            .collect();
        assert_eq!(got, [(Some(100), None), (None, Some(120))]);
    }
}

#[test]
fn other_records_are_counted_and_untimed_ones_kept() {
    let mut translation = golden().remove(0);
    translation.event_type = EventType::NatTranslation as i32;
    translation.nat_event_action = NatEventAction::Unspecified as i32;
    let mut untimed = record(NatEventAction::Create, 100, "c");
    untimed.session_start_utc = None;
    let paired = pair(&[translation, untimed]);
    assert_eq!((paired.not_sessions, paired.untimed), (1, 1));
    assert_eq!(paired.intervals.len(), 1);
    let kept = &paired.intervals[0];
    assert_eq!(bounds(kept), (None, None));
    assert!(kept.active_during(i64::MIN, i64::MIN));
    assert!(kept.active_during(i64::MAX, i64::MAX));
    assert_eq!(kept.create_ids, ["c"]);
}

/// A port-block record: the session record made a block of `start..=end`, with no public port and no protocol.
fn block(action: NatEventAction, seconds: i64, id: &str, start: u32, end: u32) -> CanonicalEvent {
    let mut e = record(action, seconds, id);
    e.event_type = EventType::NatPortBlock as i32;
    e.public_port = None;
    e.public_port_start = Some(start);
    e.public_port_end = Some(end);
    e.protocol = Protocol::Unspecified as i32;
    e
}

#[test]
fn port_blocks_pair_with_their_own_release_only() {
    let events = [
        block(NatEventAction::Delete, 500, "b1-release", 1024, 2047),
        block(NatEventAction::Create, 100, "b1-allocate", 1024, 2047),
        // Another block of the same address: never paired with the first.
        block(NatEventAction::Create, 200, "b2-allocate", 2048, 3071),
        // A session with the same key otherwise: never paired with a block.
        record(NatEventAction::Delete, 600, "s-delete"),
    ];
    let paired = pair(&events);
    assert_eq!(paired.not_sessions, 0);
    let mut got: Vec<_> = paired
        .intervals
        .iter()
        .map(|i| {
            (
                bounds(i),
                i.create_ids.clone(),
                i.delete_ids.clone(),
                i.key.public_port_start,
            )
        })
        .collect();
    got.sort();
    let ids = |list: &[&str]| list.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        got,
        [
            ((None, Some(600)), ids(&[]), ids(&["s-delete"]), None),
            (
                (Some(100), Some(500)),
                ids(&["b1-allocate"]),
                ids(&["b1-release"]),
                Some(1024)
            ),
            (
                (Some(200), None),
                ids(&["b2-allocate"]),
                ids(&[]),
                Some(2048)
            ),
        ]
    );
}
