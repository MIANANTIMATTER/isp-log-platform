# Real-log measurement: first sample (2026-11-21)

**Scope:** one real rsyslog sample, measured on the development laptop. The log file stayed outside
the repository. This report holds counts and masked shapes only.

**How far to trust it:**

- The sample is **three minutes from one day** (1 November). It does not show a busy hour or the
  server's real input rate, so it does **not** answer D-02.
- In two of the three minutes, **one flow is 83-89% of all lines**. That inflates compression, so
  disk planning below uses the sample with those dominant flows removed.
- Speed was measured on a shared Intel i7-1185G7 laptop (4 cores, 8 threads) under WSL2. Repeated runs
  varied by up to 57%. Treat speeds as rough, and repeat them on the Rocky server.
- Writer speed excludes Kafka, Vector and rsyslog. **End-to-end throughput has not been measured.**

## 1. What the file contains

| Item | Result |
|---|---|
| Size and lines | 252,163,622 bytes (240.5 MiB), 920,806 lines |
| Structure | Three minute files joined together, plus one stray Ctrl-Z byte at the end |
| Minutes (local time) | 04:35 (483,471 lines, 130.7 MB), 04:55 (321,569, 90.4 MB), 23:57 (115,766, 31.1 MB) |
| Event time range | 04:34:59 to 23:58:01 on 1 November, with large gaps between the minutes |
| Peak rate in the sample | 9,219 lines in one second |
| Line length | Average 273.9 bytes with newline; p50 269, p90 282, p99 302, max 334 |
| Real routers | 5, carrying 82.95%, 6.60%, 3.99%, 3.98% and 2.45% of lines |
| Sending hosts (field 4) | 6: one for each router, plus the log server itself |
| MikroTik `forward: in:` lines | 920,504 (99.967%) |
| Other lines | 302: 301 from the log server's own OS, and the Ctrl-Z byte |
| BNG, Cisco or Huawei lines | **None** |
| `message repeated N times` | 25,782 lines standing for 104,847 events |

Field 5 shows 46 distinct values, but 41 of them are program tags from the log server (such as
`systemd[pid]`), not routers. For one router, field 5 is the topic list `firewall,info`, and its real
name is the next field.

**Dominant flows.** One flow has the same protocol (UDP), source, destination and NAT mapping.

| Minute | Lines | Largest single flow | Zstd level 3 on the raw minute |
|---|---:|---:|---:|
| 04:35 | 483,471 | 89.36% | 46.4:1 |
| 04:55 | 321,569 | 83.29% | 41.0:1 |
| 23:57 | 115,766 | 19.12% | 13.4:1 |

The platform stores every one of these lines. The filtered dataset exists only to avoid overstating
compression. Investigate these flows with the network team: they may be an attack, a loop or one
very chatty device.

## 2. Parse results

| | Before the parser fix | After the fix |
|---|---:|---:|
| Parsed | 874,772 (95.00%) | **920,504 (99.967%)** |
| Quarantined | 46,034 (5.00%) | **302 (0.033%)** |
| Reconciled (`read = parsed + quarantined`) | Yes | **Yes** |

Parse speed was about **287,000 lines/s** on one thread with counts only (three runs: 256,000-303,000).
Writing event JSON slows it to 55,000-75,000 lines/s. Peak memory was under 7 MB.

### Quarantine reasons, with masked examples

**After the fix**

| Reason | Lines | Masked examples |
|---|---:|---|
| `UNSUPPORTED_FORMAT` | 301 | `<TS> <host> <program>[<pid>]: <w> <w> <w> <w>.` / `<TS> <host> <program>[<pid>]: <w>.service: Failed <w> <w> '<w>'.` / `<TS> <host> <program>[<pid>]: <w>.service: <w> process <w>, code=<w>, status=<n>/USER` |
| `MISSING_SYSLOG_HEADER` | 1 | The single byte `0x1A`. This reason had no other line |

These lines are correct to quarantine. In production the log server's own lines come from a source
outside the inventory, so they become `UNKNOWN_DEVICE`.

**Before the fix (now parsed)**

| Reason | Lines | Masked examples |
|---|---:|---|
| `MISSING_SYSLOG_HEADER` | 36,733 | `<TS> <ip> firewall,info <r>: <r> forward: in:<pppoe> out:<w> <n>, connection-state:new,snat src-mac <mac>, proto UDP, ...` / the same with `proto TCP (SYN)` and no `src-mac` / the same with `proto TCP (ACK,RST)` |
| `MALFORMED_SYNTAX` | 8,999 | `... NAT (<ip>:<n>-><ip>:<n>)-><ip>:<n>, prio 7->0, len <n>` with `proto UDP` / with `proto TCP (SYN)` / with `proto TCP (ACK,RST)` |

## 3. New MikroTik edge cases

| Edge case | Lines | Handling | Fixture |
|---|---:|---|---|
| RouterOS topics between host and tag (`firewall,info`) | 36,733 | Parsed; kept in `extensions["syslog.topics"]` | `mikrotik/routeros-topics` |
| Space inside the `out:` interface name | 36,733 | Parsed; a missing comma is still rejected | `mikrotik/routeros-topics`, `malformed/out-name-missing-comma` |
| Collapsed repeat in the topics form | 140 | One row with `repeat_count = N` | `mikrotik/routeros-topics-repeated` |
| `prio F->T` clause before `len` | 8,999 | Parsed; kept in `extensions["mikrotik.prio"]` | `mikrotik/priority-clause`, `malformed/bad-priority` |
| Log server's own OS lines in the same file | 301 | Quarantined | `malformed/collector-own-line` |
| Stray Ctrl-Z byte from a Windows copy | 1 | Quarantined | `malformed/ctrl-z-byte` |

The parser is now `mikrotik-firewall-nat` **0.2.0**. The canonical schema did not change: both new
values use the existing `extensions` field.

## 4. Segment writer

The real `isp-segment` CLI on all 920,504 events at Zstd level 3: 33,928 rows/s, **225 MB peak RAM**,
and every row reconciled and re-verified. Most of that time is its JSON input. The figures below feed
the same writer from Protobuf, which is what production uses.

### Time per stage (one thread, dominant flows removed, 198,679 rows)

| Stage | Seconds | Share |
|---|---:|---:|
| Protobuf decode | 1.13 | 42% |
| Build Arrow columns | 0.60 | 22% |
| Sort by event time | 0.54 | 20% |
| Parquet + Zstd level 3 | 0.42 | 16% |

- The raw line column accounts for about half of the Parquet stage (0.42 s with it, 0.22 s without).
- Zstd level 1 or 3 adds no measurable time over no compression. Level 6 raises the Parquet stage to
  0.75 s.

### Zstd level (one writer)

| Dataset | Level | Rows/s | Ratio with raw line | Ratio without raw line |
|---|---:|---:|---:|---:|
| Dominant flows removed | 1 | 63,479 | 5.24:1 | 11.58:1 |
| | **3** | **74,888** | **5.55:1** | **11.74:1** |
| | 6 | 61,305 | 6.19:1 | 11.93:1 |
| Minute 23:57 | 1 | 67,434 | 5.78:1 | 12.56:1 |
| | 3 | 77,357 | 6.11:1 | 12.79:1 |
| | 6 | 54,023 | 6.84:1 | 13.09:1 |
| As delivered | 1 | 82,018 | 16.89:1 | 35.90:1 |
| | 3 | 87,627 | 17.22:1 | 36.62:1 |
| | 6 | 74,659 | 18.93:1 | 37.39:1 |

**Keep level 3.** Level 6 gains little and is slower. The raw line is about 53% of Parquet size.

### Parallel writer shards (level 3, median of three runs)

| Shards | Dominant flows removed: rows/s | Speedup | As delivered: rows/s | Speedup |
|---:|---:|---:|---:|---:|
| 1 | 64,788 | 1.00x | 81,177 | 1.00x |
| 2 | 102,891 | 1.59x | 133,371 | 1.64x |
| 4 | 165,214 | 2.55x | 202,664 | 2.50x |
| 8 | 197,315 | 3.05x | 227,046 | 2.80x |

- This laptop has 4 physical cores, so scaling flattens beyond 4 shards.
- These runs spread rows evenly. **Sharding by device alone reached only 132,662 rows/s with 8 shards**,
  because one router holds 83% of the lines (D-32).
- More shards produced smaller files and lower ratios here (5.55:1 down to 3.82:1). Production windows
  hold far more rows per shard, so this should shrink, but it must be re-measured.

## 5. Compressing the raw archive with Zstd

| Dataset | Level | Ratio | Speed (one thread) |
|---|---:|---:|---:|
| Dominant flows removed | 1 | 10.35:1 | 565 MB/s |
| | 3 | 12.25:1 | 437 MB/s |
| | **6** | **15.58:1** | **112 MB/s** |
| | 9 | 17.32:1 | 63 MB/s |
| Whole file as delivered | 1 | 32.33:1 | 844 MB/s |
| | 3 | 34.32:1 | 899 MB/s |
| | 6 | 43.65:1 | 216 MB/s |
| | 9 | 45.92:1 | 140 MB/s |

Every compressed copy of the whole file was decompressed and matched the original exactly.

## 6. Throughput and 90-day storage

Using the measured average line of 273.85 bytes:

| Input | MB/s | Events/s | 3x catch-up target | Best writer result (8 shards) |
|---|---:|---:|---:|---|
| 2 GB/min | 33.3 | 121,721 | 365,162 | 197,315 rows/s = **1.6x average, below 3x** |
| 4 GB/min | 66.7 | 243,441 | 730,324 | 197,315 rows/s = **0.8x average, not enough** |

Parsing and writing together need about 2.3 busy threads at 2 GB/min and 4.6 at 4 GB/min, or 6.9 and
13.8 at the 3x target. This assumes linear scaling and leaves out Kafka, Vector and rsyslog.

**90-day storage (TB, planning case: dominant flows removed)**

| Option | 2 GB/min | 4 GB/min |
|---|---:|---:|
| Raw archive, uncompressed | 259.2 | 518.4 |
| Raw archive, Zstd level 6 | 16.6 | 33.3 |
| Parquet with raw line | 46.7 | 93.4 |
| Parquet without raw line | 22.1 | 44.2 |
| **A:** Parquet with raw line + Zstd archive | 63.3 | 126.7 |
| **B:** Parquet without raw line + Zstd archive | **38.7** | **77.4** |

Option B at 70% disk fill needs about **55 TB** at 2 GB/min and **111 TB** at 4 GB/min, before Kafka,
PostgreSQL, index and backups. On the sample as delivered, B would be only 13.0 and 26.0 TB. Do not
size hardware from that figure.

## 7. D-20 decision

**Accepted by the owner on 2026-11-22: option B.** Store Parquet **without** `raw_message`, keep the rsyslog archive as the
evidence store compressed per minute file with Zstd level 6, and put a `raw_archive_ref` on each row.

- It uses about **39% less disk than option A** (38.7 against 63.3 TB at 2 GB/min).
- Parquet files are about half the size, so searches read less.
- The original bytes stay exactly as rsyslog wrote them, which is the strongest evidence.

**Conditions before `raw_message` is removed:**

1. **Exact-byte retrieval is proven.** Rows arriving through Vector do not yet know their archive file
   and byte offset. Steps 1.8 and 1.9 must define this reference and test that it returns the exact
   original line, including for byte-identical lines.
2. The compressed archive has a checksum per file, is backed up, and has retention at least as long
   as Parquet (D-08).
3. Compressing the archive never slows or blocks rsyslog, and runs only on closed minute files.
4. The ratios are re-measured on a full busy hour.

Until all four are met, `raw_message` stays in Parquet.

## 8. Next measurements

- A full **busy hour** from the real server, to settle D-02 and confirm these ratios.
- Writer and parser speed on the **real Rocky server**.
- A Kafka partition key that spreads a dominant router across shards (D-32, Step 1.7).
