# The lookup benchmark's dataset (Phase 2 part 2.2a1, 7 Dec 2026)

Fictional data, measured on the development laptop (8 vCPU, WSL2). **Laptop numbers are not server numbers.**

## What it is

`isp-lookup-bench generate` (`crates/lookup-bench`, development only; `make bench-data`) makes the data for the
lookup-index benchmark (part 2.2a2, ADR 0012).
- **Lines:** fictional MikroTik NAT lines in the UI seed's format, one per connection.
- **Parsing:** the real MikroTik parser, through `parser-core` exactly as `isp-parse` calls it, with a fictional
  inventory. Every line must parse; a quarantined line stops the run.
- **Writing:** the real segment writer with its production settings: 5-minute windows, row groups of at most 50,000
  rows, files rotated at 384 MiB, Zstd level 3. Format v2 sorts the rows by `public_ip`, `public_port`, `protocol`
  and `event_time_utc` **inside each row group**.

So the files, row groups, statistics and sort order are what production would write for this traffic. A fixed seed
always gives the same lines. All data stays outside the repository; every address is a documentation or benchmark
address.

## The shape: assumptions, not measurements

The real distributions are not known yet (owner items D-30 and D-34; the pilot measures them in 2.10d). Where a
choice was needed, it makes a lookup **harder**.

| Parameter | Default | Why |
|---|---|---|
| Rate | 121,700 lines/s, constant | 2 GB/min at the real sample's 274 bytes per line (`docs/capacity-plan.md`) |
| Tenants and routers | 4 tenants × 5 routers | Several tenants, so each tenant's files are separate as in production |
| Router shares | Zipf, s = 1: router 0 sends 28%; tenant 1 gets 63% of the lines | One router carries most of the lines on the real network (D-34) |
| Public NAT pool | 8 addresses per router | The real R6 pool has 9 (`docs/spec/MIKROTIK_LOG_FORMAT.md`) |
| Subscribers | 2,000 per router, activity Zipf s = 1 | The busiest 1% send over 40% of a router's lines |
| Public address | Sticky per subscriber | Busy subscribers make busy public addresses: a skewed IP distribution |
| Ports | Ephemeral: 70% in 32768–60999, 30% in 49152–65535. The public port keeps the subscriber's port 90% of the time | MikroTik keeps the port when it is free (the fixtures show it) |
| Protocol | TCP 75%, UDP 25% | Assumed |
| Destinations | 65,024 addresses, popularity Zipf s = 1 | Assumed |
| Writer shards | 2. Each router's lines are spread over 96 key buckets and 12 partitions, so every shard gets every router | As `partitioning.key_buckets: 96` does. More files per window |
| Repeated lines | None: every line is distinct | The real sample repeats 80.7% of its lines and compresses to 22 bytes per row. Distinct lines make bigger files, so more files and row groups per window |

## Measured: one 5-minute window at 2 GB/min

`make bench-data` with the defaults (`--seed 1`), one 5-minute window starting 2026-11-18T19:00:00Z:

| What | Measured |
|---|---|
| Lines generated and parsed | 36,510,000, none quarantined |
| Rows in the published segments | 36,510,000 |
| Segments | 10. Tenant 1 has 4: two per shard, the first rotated at 7,100,000 rows and 405.6 MB. The other three tenants have 2 each |
| Row groups | 734. Tenant 1 has 464; the others have 132, 80 and 58 |
| Rows per tenant | 63.5%, 17.9%, 10.8% and 7.8%, as the router shares predict |
| Bytes | 2,114,945,136, which is 57.9 bytes per row |
| Run | 336 s, about 108,700 rows/s with 2 writer threads, 288% CPU, 1.0 GB peak resident memory |
| Probes | 1,000 sampled lines in `probes.jsonl` |

57.9 bytes per row lies between the real sample (22.0, many repeated lines) and the UI seed (98.9, all distinct and
more varied).

## Extrapolation to production (an estimate, not a measurement)

- **The unit of a lookup's cost is one window.** Catalog pruning (2.1a) limits a lookup to the windows that its time
  ± tolerance touches: one or two 5-minute windows. This dataset holds one full window at 2 GB/min. At 4 GB/min a
  window has twice the rows and row groups.
- **One window at 2 GB/min:**
  - 36.5 million rows, 734 row groups and 10 files, with 4 tenants and 2 writer shards;
  - the busiest tenant alone has 23.2 million rows, 464 row groups and 4 files.
- **90 days at 2 GB/min (25,920 windows):**
  - 946 billion rows, about 19 million row groups and about 259,000 files (catalog rows);
  - about 55 TB at this data's 57.9 bytes per row, or 21 TB at the real sample's 22.0, inside the capacity plan's
    10–90 TB.
  - At 4 GB/min, about twice the rows and row groups.
- **Files per window grow with tenants × writer shards.** Row groups grow only slightly, by one part-filled group per
  tenant and shard: 734 here, where full groups of 50,000 rows would need 731. The rows per window do not grow.
- **For 2.2a2:** how many of a window's row groups each option must read for one lookup. Without pruning, a lookup
  in the busiest tenant must check all 464 of them.
