//! Content admission, layer L5 of the source admission policy (ADR 0010, rule 9).
//!
//! A parsed record is checked against what the inventory says its device may do. This module is
//! pure: it reads a [`DeviceContext`] and never does I/O.

use std::fmt;
use std::net::IpAddr;
use std::str::FromStr;

use common::canonical::v1::{CanonicalEvent, QuarantineReason, ValidationFlag};
use common::validation::MAX_EXTENSIONS;

use super::{
    DeviceContext, IngestContext, Owner, ParseOutcome, ParserLimits, Rejection, nanos, quarantine,
};

/// Extension that names the check a monitored record failed.
pub const WOULD_QUARANTINE_EXTENSION: &str = "admission.would_quarantine";

/// A canonical IPv4 or IPv6 network, such as `203.0.113.192/29`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct IpNetwork {
    address: IpAddr,
    prefix: u8,
}

fn mask_v4(value: u32, prefix: u8) -> u32 {
    if prefix == 0 {
        0
    } else {
        value & (u32::MAX << (32 - u32::from(prefix)))
    }
}

fn mask_v6(value: u128, prefix: u8) -> u128 {
    if prefix == 0 {
        0
    } else {
        value & (u128::MAX << (128 - u32::from(prefix)))
    }
}

impl IpNetwork {
    /// The prefix length.
    #[must_use]
    pub fn prefix(&self) -> u8 {
        self.prefix
    }

    /// True for an IPv4 network.
    #[must_use]
    pub fn is_ipv4(&self) -> bool {
        self.address.is_ipv4()
    }

    /// True if `ip` is inside this network. Address families never match each other.
    #[must_use]
    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.address, ip) {
            (IpAddr::V4(network), IpAddr::V4(ip)) => {
                mask_v4(u32::from(ip), self.prefix) == u32::from(network)
            }
            (IpAddr::V6(network), IpAddr::V6(ip)) => {
                mask_v6(u128::from(ip), self.prefix) == u128::from(network)
            }
            _ => false,
        }
    }

    /// True if the two networks share any address.
    #[must_use]
    pub fn overlaps(&self, other: &Self) -> bool {
        self.contains(other.address) || other.contains(self.address)
    }
}

impl fmt::Display for IpNetwork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.address, self.prefix)
    }
}

impl FromStr for IpNetwork {
    type Err = String;

    /// Parses canonical CIDR text. Host bits must be zero.
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let invalid = || format!("{text:?} is not a canonical CIDR network");
        let (address, prefix) = text.split_once('/').ok_or_else(invalid)?;
        if prefix.is_empty()
            || prefix.len() > 3
            || !prefix.bytes().all(|b| b.is_ascii_digit())
            || (prefix.len() > 1 && prefix.starts_with('0'))
        {
            return Err(invalid());
        }
        let prefix: u8 = prefix.parse().map_err(|_| invalid())?;
        let parsed: IpAddr = address.parse().map_err(|_| invalid())?;
        if parsed.to_string() != address {
            return Err(invalid());
        }
        let clean = match parsed {
            IpAddr::V4(ip) => prefix <= 32 && mask_v4(u32::from(ip), prefix) == u32::from(ip),
            IpAddr::V6(ip) => prefix <= 128 && mask_v6(u128::from(ip), prefix) == u128::from(ip),
        };
        if !clean {
            return Err(invalid());
        }
        Ok(Self {
            address: parsed,
            prefix,
        })
    }
}

/// What the inventory allows a device to report.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AdmissionPolicy {
    /// Public addresses this device may translate to.
    pub nat_pools: Vec<IpNetwork>,
    /// Expected subscriber ranges. Empty means "not checked".
    pub subscriber_ranges: Vec<IpNetwork>,
}

/// How a failed L5 check is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionMode {
    /// Keep the record, flagged so that search can never use it for a CGNAT answer.
    Monitor,
    /// Quarantine the record.
    Enforce,
}

/// Platform-wide admission settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionLimits {
    /// Monitor or enforce.
    pub mode: AdmissionMode,
    /// How far behind its receive time a record may be and still be accepted as late.
    pub late_window_seconds: i64,
}

impl Default for AdmissionLimits {
    /// Enforcing is the safe default: nothing unverified can reach search.
    fn default() -> Self {
        Self {
            mode: AdmissionMode::Enforce,
            late_window_seconds: 86_400,
        }
    }
}

fn violation(
    event: &CanonicalEvent,
    device: &DeviceContext,
    receive_nanos: i128,
    limits: &AdmissionLimits,
) -> Option<Rejection> {
    if !event.public_ip.is_empty()
        && let Ok(ip) = event.public_ip.parse::<IpAddr>()
        && !device.admission.nat_pools.iter().any(|n| n.contains(ip))
    {
        return Some(Rejection::new(
            QuarantineReason::NatPoolMismatch,
            format!("device={} public_ip={}", device.device_id, event.public_ip),
        ));
    }
    let event_nanos = nanos(event.event_time_utc.as_ref()?);
    let lag = receive_nanos - event_nanos;
    let tolerance = i128::from(device.clock_skew_tolerance_seconds) * 1_000_000_000;
    let late_window = i128::from(limits.late_window_seconds) * 1_000_000_000;
    if -lag > tolerance {
        return Some(Rejection::new(
            QuarantineReason::ClockSkew,
            format!("ahead_seconds={}", -lag / 1_000_000_000),
        ));
    }
    if lag > tolerance.max(late_window) {
        return Some(Rejection::new(
            QuarantineReason::ClockSkew,
            format!("behind_seconds={}", lag / 1_000_000_000),
        ));
    }
    None
}

fn add_flag(event: &mut CanonicalEvent, flag: ValidationFlag) {
    event.validation_flags.push(flag as i32);
    event.validation_flags.sort_unstable();
    event.validation_flags.dedup();
}

/// Applies the L5 checks to a parsed event from `device`.
pub(super) fn admit(
    mut event: Box<CanonicalEvent>,
    ingest: &IngestContext<'_>,
    device: &DeviceContext,
    limits: &ParserLimits,
    admission: &AdmissionLimits,
) -> ParseOutcome {
    let owner = Owner {
        tenant_id: &device.tenant_id,
        vendor: device.vendor,
        device: Some(device),
    };
    // The record was validated, so these only fail if a parser breaks that contract.
    let unusable = (!event.public_ip.is_empty() && event.public_ip.parse::<IpAddr>().is_err())
        || (!event.source_ip.is_empty() && event.source_ip.parse::<IpAddr>().is_err())
        || event.event_time_utc.is_none();
    if unusable {
        let raw = event.raw_message.clone();
        let rejection = Rejection::new(QuarantineReason::InvalidField, "admission fields");
        return quarantine(raw.as_bytes(), ingest, limits, owner, rejection);
    }

    if !device.admission.subscriber_ranges.is_empty()
        && let Ok(source) = event.source_ip.parse::<IpAddr>()
        && !device
            .admission
            .subscriber_ranges
            .iter()
            .any(|n| n.contains(source))
    {
        add_flag(&mut event, ValidationFlag::SrcRangeUnexpected);
    }

    let receive = nanos(&ingest.receive_time_utc);
    let Some(rejection) = violation(&event, device, receive, admission) else {
        let tolerance = i128::from(device.clock_skew_tolerance_seconds) * 1_000_000_000;
        if event
            .event_time_utc
            .as_ref()
            .is_some_and(|t| receive - nanos(t) > tolerance)
        {
            add_flag(&mut event, ValidationFlag::LateArrival);
        }
        return ParseOutcome::Event(event);
    };
    // A full extension map cannot carry the marker, so the record is held back instead.
    let can_flag = event.extensions.len() < MAX_EXTENSIONS;
    if admission.mode == AdmissionMode::Monitor && can_flag {
        add_flag(&mut event, ValidationFlag::AdmissionWouldQuarantine);
        event.extensions.insert(
            WOULD_QUARANTINE_EXTENSION.to_owned(),
            rejection
                .reason
                .as_str_name()
                .trim_start_matches("QUARANTINE_REASON_")
                .to_owned(),
        );
        return ParseOutcome::Event(event);
    }
    let raw = event.raw_message.clone();
    quarantine(raw.as_bytes(), ingest, limits, owner, rejection)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn net(text: &str) -> IpNetwork {
        text.parse().expect("network")
    }

    fn ip(text: &str) -> IpAddr {
        text.parse().expect("address")
    }

    #[test]
    fn membership_is_exact() {
        let pool = net("203.0.113.192/29");
        assert!(pool.contains(ip("203.0.113.192")));
        assert!(pool.contains(ip("203.0.113.199")));
        assert!(!pool.contains(ip("203.0.113.191")));
        assert!(!pool.contains(ip("203.0.113.200")));
        assert!(net("203.0.113.63/32").contains(ip("203.0.113.63")));
        assert!(!net("203.0.113.63/32").contains(ip("203.0.113.62")));
        assert!(net("0.0.0.0/0").contains(ip("198.51.100.1")));
        let v6 = net("2001:db8:1::/48");
        assert!(v6.contains(ip("2001:db8:1:ffff::1")));
        assert!(!v6.contains(ip("2001:db8:2::1")));
        assert!(!v6.contains(ip("203.0.113.1")), "families never match");
        assert!(
            !pool.contains(ip("::ffff:203.0.113.192")),
            "families never match"
        );
    }

    #[test]
    fn only_canonical_networks_parse() {
        for good in [
            "10.0.0.0/8",
            "203.0.113.1/32",
            "2001:db8::/32",
            "::/0",
            "0.0.0.0/0",
        ] {
            assert_eq!(net(good).to_string(), good);
        }
        for bad in [
            "203.0.113.1",
            "203.0.113.193/29",
            "203.0.113.0/33",
            "203.0.113.0/-1",
            "203.0.113.0/08",
            "2001:DB8::/32",
            "2001:0db8::/32",
            "2001:db8::/129",
            "nonsense/8",
            "/8",
            "10.0.0.0/",
        ] {
            assert!(bad.parse::<IpNetwork>().is_err(), "{bad}");
        }
    }

    #[test]
    fn overlap_detection() {
        assert!(net("203.0.113.192/29").overlaps(&net("203.0.113.192/30")));
        assert!(net("203.0.113.192/30").overlaps(&net("203.0.113.192/29")));
        assert!(!net("203.0.113.192/29").overlaps(&net("203.0.113.200/32")));
        assert!(!net("10.0.0.0/8").overlaps(&net("2001:db8::/32")));
    }
}
