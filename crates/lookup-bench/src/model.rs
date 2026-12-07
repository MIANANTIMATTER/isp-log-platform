//! The fictional traffic model: who sends how many lines, behind which public address and port.
//!
//! Every value is an assumption until the pilot measures the real shape (part 2.10d), and each one is written so a
//! lookup is harder, not easier: every line is distinct, every router is spread over every writer shard, and the
//! busiest subscribers share a few public addresses. All addresses come from documentation and benchmark ranges.

use std::fmt::Write as _;
use std::net::Ipv4Addr;

use serde::{Deserialize, Serialize};

/// Kafka partitions of the events topic (`configs/platform.example.yaml`).
pub const PARTITIONS: u64 = 12;
/// `partitioning.key_buckets` of every fictional router: a router's lines are spread over this many keys.
pub const KEY_BUCKETS: u64 = 96;
/// Fictional destinations, `198.19.0.1` to `198.19.255.254` without the `.0` and `.255` hosts.
pub const DESTINATIONS: u32 = 256 * 254;
/// Most routers: their sender addresses are `192.0.2.1` to `192.0.2.254`.
pub const MAX_ROUTERS: u32 = 254;
/// Most public NAT addresses: `203.0.113.1-254` and `198.51.100.1-254`.
pub const MAX_POOL_ADDRESSES: u32 = 2 * 254;
/// Most subscribers: their private addresses are `198.18.0.0/16`.
pub const MAX_SUBSCRIBERS: u32 = 65_536;
/// The routers' time zone, as in the UI seed.
pub const ZONE: &str = "Asia/Karachi";

/// The shape of the fictional traffic.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Shape {
    /// Tenants, `bench-t1` and up.
    pub tenants: u32,
    /// Routers per tenant.
    pub routers_per_tenant: u32,
    /// Public NAT addresses per router (the real R6 pool has 9, `docs/spec/MIKROTIK_LOG_FORMAT.md`).
    pub pool_size: u32,
    /// Subscribers per router.
    pub subscribers_per_router: u32,
    /// Zipf exponent of the routers' shares: router 0 is the busiest.
    pub router_skew: f64,
    /// Zipf exponent of a router's subscribers' activity.
    pub subscriber_skew: f64,
    /// Zipf exponent of the destinations' popularity.
    pub destination_skew: f64,
    /// Lines per second, constant. 121,700 is 2 GB/min at the real sample's 274 bytes per line.
    pub lines_per_second: u32,
    /// Length of the run.
    pub seconds: u32,
    /// First second, UTC, on a 15-minute boundary.
    pub start: i64,
    /// Writer shards, each with its own files.
    pub writers: u32,
    /// Seed. The same shape and seed always give the same lines.
    pub seed: u64,
}

impl Default for Shape {
    fn default() -> Self {
        Self {
            tenants: 4,
            routers_per_tenant: 5,
            pool_size: 8,
            subscribers_per_router: 2_000,
            router_skew: 1.0,
            subscriber_skew: 1.0,
            destination_skew: 1.0,
            lines_per_second: 121_700,
            seconds: 300,
            // 2026-11-18T19:00:00Z.
            start: 1_795_028_400,
            writers: 2,
            seed: 1,
        }
    }
}

impl Shape {
    /// Checks the limits that keep every address fictional and every count sane.
    ///
    /// # Errors
    /// What is out of range.
    pub fn validate(&self) -> Result<(), String> {
        let routers = self.routers();
        let checks = [
            ((1..=64).contains(&self.tenants), "tenants must be 1 to 64"),
            (
                self.routers_per_tenant >= 1,
                "routers per tenant must be at least 1",
            ),
            (
                routers <= u64::from(MAX_ROUTERS),
                "at most 254 routers in all",
            ),
            (self.pool_size >= 1, "the pool size must be at least 1"),
            (
                routers * u64::from(self.pool_size) <= u64::from(MAX_POOL_ADDRESSES),
                "at most 508 public addresses in all",
            ),
            (
                self.subscribers_per_router >= 1,
                "at least 1 subscriber per router",
            ),
            (
                routers * u64::from(self.subscribers_per_router) <= u64::from(MAX_SUBSCRIBERS),
                "at most 65,536 subscribers in all",
            ),
            (
                [
                    self.router_skew,
                    self.subscriber_skew,
                    self.destination_skew,
                ]
                .iter()
                .all(|s| (0.0..=3.0).contains(s)),
                "skews must be 0 to 3",
            ),
            (
                (1..=1_000_000).contains(&self.lines_per_second),
                "1 to 1,000,000 lines per second",
            ),
            ((1..=86_400).contains(&self.seconds), "1 to 86,400 seconds"),
            (
                self.start.rem_euclid(900) == 0,
                "the start must be on a 15-minute boundary",
            ),
            (
                (1..=PARTITIONS).contains(&u64::from(self.writers)),
                "1 to 12 writers",
            ),
        ];
        match checks.iter().find(|(ok, _)| !ok) {
            Some((_, why)) => Err((*why).to_owned()),
            None => Ok(()),
        }
    }

    /// Routers in all.
    #[must_use]
    pub fn routers(&self) -> u64 {
        u64::from(self.tenants) * u64::from(self.routers_per_tenant)
    }

    /// Lines in all.
    #[must_use]
    pub fn lines(&self) -> u64 {
        u64::from(self.lines_per_second) * u64::from(self.seconds)
    }
}

/// SplitMix64's output function: a full 64-bit mix.
#[must_use]
pub fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// A small deterministic generator (SplitMix64). Each line has its own, so any line can be drawn alone.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    /// The generator of line `k`.
    #[must_use]
    pub fn for_line(seed: u64, k: u64) -> Self {
        Self(mix64(seed ^ mix64(k.wrapping_add(0x9E37_79B9_7F4A_7C15))))
    }

    /// Next 64 random bits.
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        mix64(self.0)
    }

    /// Uniform in `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Uniform in `[0, n)`.
    pub fn below(&mut self, n: u32) -> u32 {
        ((u128::from(self.next_u64()) * u128::from(n)) >> 64) as u32
    }
}

/// Picks an index with Zipf weights `1 / (i + 1)^s`.
#[derive(Debug, Clone)]
pub struct Zipf {
    cdf: Vec<f64>,
}

impl Zipf {
    /// Weights for `n` items.
    #[must_use]
    pub fn new(n: u32, s: f64) -> Self {
        let mut cdf = Vec::with_capacity(n as usize);
        let mut sum = 0.0;
        for i in 0..n {
            sum += 1.0 / f64::from(i + 1).powf(s);
            cdf.push(sum);
        }
        for c in &mut cdf {
            *c /= sum;
        }
        Self { cdf }
    }

    /// The index for a uniform `u` in `[0, 1)`.
    #[must_use]
    pub fn pick(&self, u: f64) -> u32 {
        let i = self.cdf.partition_point(|c| *c <= u);
        i.min(self.cdf.len().saturating_sub(1)) as u32
    }

    /// The share of item `i`.
    #[must_use]
    pub fn share(&self, i: usize) -> f64 {
        let low = if i == 0 {
            0.0
        } else {
            self.cdf.get(i - 1).copied().unwrap_or(1.0)
        };
        self.cdf.get(i).copied().unwrap_or(1.0) - low
    }
}

/// One fictional router.
#[derive(Debug, Clone)]
pub struct Router {
    /// Position, 0 to routers - 1. Router 0 is the busiest.
    pub index: u32,
    /// Tenant position.
    pub tenant: u32,
    /// Tenant id.
    pub tenant_id: String,
    /// Device id.
    pub device_id: String,
    /// Hostname, as it reports itself.
    pub hostname: String,
    /// Sender address.
    pub source: Ipv4Addr,
    /// Its public NAT addresses.
    pub pool: Vec<Ipv4Addr>,
    /// The writer shard of each key bucket.
    pub shards: Vec<u32>,
}

/// Everything drawn for one line.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Draw {
    /// Line number.
    pub k: u64,
    /// Second of the run.
    pub second: u32,
    /// Nanoseconds into that second at which it is received, before the fixed delay.
    pub offset_ns: u32,
    /// Router position.
    pub router: u32,
    /// Writer shard.
    pub shard: u32,
    /// Subscriber position within the router.
    pub subscriber: u32,
    /// TCP, or else UDP.
    pub tcp: bool,
    /// Subscriber address.
    pub private_ip: Ipv4Addr,
    /// Subscriber port.
    pub private_port: u16,
    /// Public NAT address.
    pub public_ip: Ipv4Addr,
    /// Public NAT port.
    pub public_port: u16,
    /// Destination address.
    pub destination_ip: Ipv4Addr,
    /// Destination port.
    pub destination_port: u16,
    /// Packet length in the line.
    pub length: u16,
}

/// The routers and the samplers, built once from a shape.
#[derive(Debug, Clone)]
pub struct Model {
    /// The shape it was built from.
    pub shape: Shape,
    /// The routers, busiest first.
    pub routers: Vec<Router>,
    router_pick: Zipf,
    subscriber_pick: Zipf,
    destination_pick: Zipf,
}

/// The `i`-th fictional public NAT address.
fn pool_address(i: u32) -> Ipv4Addr {
    let host = (i % 254 + 1) as u8;
    if i < 254 {
        Ipv4Addr::new(203, 0, 113, host)
    } else {
        Ipv4Addr::new(198, 51, 100, host)
    }
}

/// FNV-1a, a stable hash for the partition of a key.
fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

impl Model {
    /// Builds the routers and samplers.
    ///
    /// # Errors
    /// If the shape is out of range.
    pub fn new(shape: &Shape) -> Result<Self, String> {
        shape.validate()?;
        let mut routers = Vec::new();
        for index in 0..(shape.tenants * shape.routers_per_tenant) {
            let tenant = index / shape.routers_per_tenant;
            let device_id = format!("dev-b{index:04}");
            let shards = (0..KEY_BUCKETS)
                .map(|bucket| {
                    let partition = fnv1a(format!("{device_id}/{bucket}").as_bytes()) % PARTITIONS;
                    (partition % u64::from(shape.writers)) as u32
                })
                .collect();
            routers.push(Router {
                index,
                tenant,
                tenant_id: format!("bench-t{}", tenant + 1),
                device_id,
                hostname: format!("EXAMPLE-BENCH-R{index:03}"),
                source: Ipv4Addr::new(192, 0, 2, (index + 1) as u8),
                pool: (0..shape.pool_size)
                    .map(|j| pool_address(index * shape.pool_size + j))
                    .collect(),
                shards,
            });
        }
        Ok(Self {
            shape: shape.clone(),
            router_pick: Zipf::new(shape.tenants * shape.routers_per_tenant, shape.router_skew),
            subscriber_pick: Zipf::new(shape.subscribers_per_router, shape.subscriber_skew),
            destination_pick: Zipf::new(DESTINATIONS, shape.destination_skew),
            routers,
        })
    }

    /// The share of the lines that router `i` sends.
    #[must_use]
    pub fn router_share(&self, i: usize) -> f64 {
        self.router_pick.share(i)
    }

    /// Line `k`'s router and writer shard: cheap, so a shard can skip the lines of the others.
    #[must_use]
    pub fn route(&self, k: u64) -> (u32, u32) {
        let mut rng = Rng::for_line(self.shape.seed, k);
        let router = self.router_pick.pick(rng.unit());
        let shard = self
            .routers
            .get(router as usize)
            .and_then(|r| r.shards.get((k % KEY_BUCKETS) as usize))
            .copied()
            .unwrap_or(0);
        (router, shard)
    }

    /// Everything about line `k`.
    #[must_use]
    pub fn draw(&self, k: u64) -> Draw {
        let shape = &self.shape;
        let lps = u64::from(shape.lines_per_second);
        let mut rng = Rng::for_line(shape.seed, k);
        let router = self.router_pick.pick(rng.unit());
        let (_, shard) = self.route(k);
        let subscriber = self.subscriber_pick.pick(rng.unit());
        let tcp = rng.unit() < 0.75;
        // Ephemeral ports: Linux and Android 32768-60999, Windows and Apple 49152-65535.
        let private_port = if rng.unit() < 0.7 {
            32_768 + rng.below(28_232)
        } else {
            49_152 + rng.below(16_384)
        } as u16;
        // MikroTik keeps the subscriber's port when it is free.
        let public_port = if rng.unit() < 0.9 {
            private_port
        } else {
            (1_024 + rng.below(64_512)) as u16
        };
        let destination = self.destination_pick.pick(rng.unit());
        let u = rng.unit();
        let destination_port = match (tcp, u) {
            (true, u) if u < 0.7 => 443,
            (true, u) if u < 0.9 => 80,
            (false, u) if u < 0.4 => 443,
            (false, u) if u < 0.7 => 53,
            (false, u) if u < 0.75 => 123,
            _ => (1_024 + rng.below(64_512)) as u16,
        };
        let length = if tcp {
            60
        } else {
            (40 + rng.below(1_360)) as u16
        };
        let private = u32::from(Ipv4Addr::new(198, 18, 0, 0))
            + router * shape.subscribers_per_router
            + subscriber;
        let pool = self
            .routers
            .get(router as usize)
            .map(|r| r.pool.as_slice())
            .unwrap_or_default();
        let sticky = (mix64(u64::from(private)) % pool.len().max(1) as u64) as usize;
        Draw {
            k,
            second: (k / lps) as u32,
            offset_ns: ((k % lps) * 1_000_000_000 / lps) as u32,
            router,
            shard,
            subscriber,
            tcp,
            private_ip: Ipv4Addr::from(private),
            private_port,
            public_ip: pool.get(sticky).copied().unwrap_or(Ipv4Addr::UNSPECIFIED),
            public_port,
            destination_ip: Ipv4Addr::new(
                198,
                19,
                (destination / 254) as u8,
                (destination % 254 + 1) as u8,
            ),
            destination_port,
            length,
        }
    }

    /// The MikroTik line for a draw, as the UI seed writes it; `stamp` is the router's local time of its second.
    pub fn text(&self, d: &Draw, stamp: &str, out: &mut String) {
        let host = self
            .routers
            .get(d.router as usize)
            .map_or("", |r| r.hostname.as_str());
        let proto = if d.tcp { "TCP (SYN)" } else { "UDP" };
        let _ = write!(
            out,
            "{stamp} EXAMPLE-RELAY {host}: {host} forward: in:<pppoe-sub-b{:03}-{:05}> out:ether1, \
             connection-state:new,snat proto {proto}, {}:{}->{}:{}, NAT ({}:{}->{}:{})->{}:{}, len {}",
            d.router,
            d.subscriber,
            d.private_ip,
            d.private_port,
            d.destination_ip,
            d.destination_port,
            d.private_ip,
            d.private_port,
            d.public_ip,
            d.public_port,
            d.destination_ip,
            d.destination_port,
            d.length
        );
    }

    /// The fictional inventory for these routers, in the format `isp-parse` loads.
    #[must_use]
    pub fn inventory_yaml(&self) -> String {
        let mut y = String::from(
            "# Fictional inventory for the lookup benchmark (isp-lookup-bench). Every name and address is fictional.\n\
             config_version: 1\n\ntenants:\n",
        );
        for t in 0..self.shape.tenants {
            let _ = write!(
                y,
                "  - tenant_id: bench-t{0}\n    display_name: Fictional benchmark tenant {0}\n    enabled: true\n",
                t + 1
            );
        }
        y.push_str("\ndevices:\n");
        for r in &self.routers {
            let pools: Vec<String> = r.pool.iter().map(|a| format!("{a}/32")).collect();
            let _ = write!(
                y,
                "  - device_id: {}\n    tenant_id: {}\n    hostname: {}\n    display_name: Benchmark router {}\n\
                 \x20   vendor: mikrotik\n    model: null\n    firmware: null\n\
                 \x20   parser: {{ parser_id: mikrotik-firewall-nat, parser_version: \"0.2.0\" }}\n\
                 \x20   identity: {{ source_addresses: [{}], tls_identity: null, reported_name: {} }}\n\
                 \x20   admission:\n      nat_pools: [{}]\n      subscriber_ranges: [198.18.0.0/16]\n\
                 \x20     clock_skew_tolerance_seconds: 300\n      expected_eps_max: 1000000\n\
                 \x20     shared_nat_pool_group: null\n\
                 \x20   transport: {{ protocol: udp, port: 514 }}\n    partitioning: {{ key_buckets: {KEY_BUCKETS} }}\n\
                 \x20   timestamp_policy:\n      format: rfc3164\n      timezone: {ZONE}\n\
                 \x20     on_missing_timezone: use_device_timezone\n      year_source: receive_time\n\
                 \x20   monitoring:\n      silence_alert_minutes: 5\n      severity: critical\n      notify: [noc]\n\
                 \x20     expected_min_eps: null\n      muted_until: null\n\
                 \x20   expected_subscribers: {}\n    enabled: true\n    config_version: 1\n",
                r.device_id,
                r.tenant_id,
                r.hostname,
                r.index,
                r.source,
                r.hostname,
                pools.join(", "),
                self.shape.subscribers_per_router,
            );
        }
        y
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    fn small() -> Shape {
        Shape {
            tenants: 2,
            routers_per_tenant: 3,
            lines_per_second: 1_000,
            seconds: 20,
            ..Shape::default()
        }
    }

    #[test]
    fn the_same_seed_gives_the_same_lines_and_another_seed_does_not() {
        let a = Model::new(&small()).expect("model");
        let b = Model::new(&small()).expect("model");
        let c = Model::new(&Shape { seed: 2, ..small() }).expect("model");
        let draws = |m: &Model| (0..2_000).map(|k| m.draw(k)).collect::<Vec<_>>();
        assert_eq!(draws(&a), draws(&b));
        assert_ne!(draws(&a), draws(&c));
        for k in 0..2_000 {
            let d = a.draw(k);
            assert_eq!(a.route(k), (d.router, d.shard), "route agrees with draw");
        }
    }

    #[test]
    fn traffic_is_skewed_like_a_cgnat_and_stays_in_fictional_ranges() {
        let model = Model::new(&Shape::default()).expect("model");
        let n = 200_000u64;
        let mut per_router = vec![0u64; model.routers.len()];
        let mut per_subscriber = vec![0u64; model.shape.subscribers_per_router as usize];
        let mut per_shard = vec![vec![0u64; 2]; model.routers.len()];
        let mut kept = 0u64;
        for k in 0..n {
            let d = model.draw(k);
            let router = &model.routers[d.router as usize];
            per_router[d.router as usize] += 1;
            per_shard[d.router as usize][d.shard as usize] += 1;
            if d.router == 0 {
                per_subscriber[d.subscriber as usize] += 1;
            }
            assert!(router.pool.contains(&d.public_ip), "{d:?}");
            let [a, b, ..] = d.public_ip.octets();
            assert!((a, b) == (203, 0) || (a, b) == (198, 51), "{d:?}");
            assert_eq!(d.private_ip.octets()[..2], [198, 18]);
            assert_eq!(d.destination_ip.octets()[..2], [198, 19]);
            assert!(d.private_port >= 32_768 && d.public_port >= 1_024);
            kept += u64::from(d.public_port == d.private_port);
            assert_eq!(d.second as u64, k / 121_700);
        }
        // Router 0's share is 1 / H(20), about 28%.
        let share = per_router[0] as f64 / n as f64;
        assert!((share - model.router_share(0)).abs() < 0.01, "{share}");
        assert!(per_router.windows(2).filter(|w| w[0] >= w[1]).count() >= 15);
        // The busiest 1% of a router's subscribers send over 40% of its lines (Zipf, s = 1).
        let mut sorted = per_subscriber.clone();
        sorted.sort_unstable_by(|a, b| b.cmp(a));
        let top: u64 = sorted.iter().take(20).sum();
        let all: u64 = sorted.iter().sum();
        assert!(top * 10 > all * 4, "{top} of {all}");
        // MikroTik keeps about 90% of the ports.
        let kept = kept as f64 / n as f64;
        assert!((0.88..0.93).contains(&kept), "{kept}");
        // Every busy router reaches every writer shard (key buckets).
        for (router, shards) in per_shard.iter().enumerate().take(5) {
            assert!(shards.iter().all(|s| *s > 0), "router {router}: {shards:?}");
        }
    }

    #[test]
    fn shapes_outside_the_fictional_ranges_are_refused() {
        let bad = [
            Shape {
                tenants: 0,
                ..Shape::default()
            },
            Shape {
                tenants: 64,
                routers_per_tenant: 4,
                ..Shape::default()
            },
            Shape {
                pool_size: 30,
                ..Shape::default()
            },
            Shape {
                subscribers_per_router: 4_000,
                ..Shape::default()
            },
            Shape {
                router_skew: 4.0,
                ..Shape::default()
            },
            Shape {
                start: 1_795_029_601,
                ..Shape::default()
            },
            Shape {
                writers: 13,
                ..Shape::default()
            },
            Shape {
                seconds: 0,
                ..Shape::default()
            },
        ];
        for shape in bad {
            assert!(Model::new(&shape).is_err(), "{shape:?}");
        }
        assert!(Model::new(&Shape::default()).is_ok());
    }
}
