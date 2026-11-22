# Inventory derived from real logs (2026-11-22)

**Scope:** the same real sample as `2026-11-21-real-log-sample.md`: three minute files from 1 November,
920,806 lines. Routers are labelled A to E. Real names, IPs and pools exist only in the private
`~/isp-samples/derived-inventory.yaml`.

**How far to trust it:** three minutes cannot show a full NAT pool or a normal daily rate. Every pool
below is a **candidate** for the network team to confirm (D-30). Sender IPs are not in the archive.

## Routers and NAT pools

| Router | Lines | Share | Subscribers | NAT IPs seen | Candidate pool | Source ranges |
|---|---:|---:|---:|---:|---|---:|
| A | 763,816 | 82.98% | 2,790 | 15 | 16 addresses in 1 block | 12 |
| B | 60,801 | 6.61% | 2,005 | 11 | 11 addresses in 4 blocks | 25 |
| C | 36,733 | 3.99% | 1,062 | 2 | 2 addresses in 1 block | 6 |
| D | 36,627 | 3.98% | 2,179 | 12 (11 public) | 11 addresses in 8 blocks | 11 |
| E | 22,527 | 2.45% | 832 | 7 | 7 addresses in 4 blocks | 16 |

No NAT IP or subscriber name appears on two routers, and no candidate pools overlap.

## Rates and silence thresholds

Lines per sampled minute. "Longest gap" is the longest silence inside any sampled minute.

| Router | Min | Avg | Max | Peak per second | Longest gap | Suggested silence alert |
|---|---:|---:|---:|---:|---:|---:|
| A | 27,104 | 254,605 | 450,646 | 8,624 | 1 s | 5 min |
| B | 9,134 | 20,267 | 42,440 | 1,113 | 1 s | 5 min |
| C | 8,595 | 12,244 | 19,290 | 758 | 1 s | 5 min |
| D | 8,417 | 12,209 | 17,550 | 865 | 1 s | 5 min |
| E | 6,573 | 7,509 | 9,285 | 244 | 1 s | 5 min |

All five routers log every second during busy minutes, so the default of 5 minutes is safe to start
with. A quiet night may be slower, so review this after a full day of logs.

## Clock skew

Measured between each line's timestamp and the minute file holding it.

| Router | Lines outside their minute | Most ahead | Most behind |
|---|---:|---:|---:|
| A | 2.673% | 2 s | 0 s |
| B | 0.015% | 0 s | 1 s |
| C | 0.000% | 0 s | 0 s |
| D | 0.035% | 0 s | 1 s |
| E | 0.000% | 0 s | 0 s |

All are far inside the 300-second tolerance. This assumes router clocks use Asia/Karachi (D-05).

## Replay through admission

| Result | Enforce | Monitor |
|---|---:|---:|
| Lines read | 920,806 | 920,806 |
| Accepted | 919,898 | 920,504 |
| `NAT_POOL_MISMATCH` | 606 quarantined | 606 kept and flagged |
| `UNKNOWN_DEVICE` (the log server's own lines) | 301 | 301 |
| `MISSING_SYSLOG_HEADER` (one Ctrl-Z byte) | 1 | 1 |
| Accepted with `SRC_RANGE_UNEXPECTED` | 8,308 | 8,308 |

Every count matches a separate calculation that does not use the Rust parser, and per-device metrics
add up to all 920,806 lines.

## Anomalies for the network team

| Finding | Where | Why it matters |
|---|---|---|
| 606 lines translate to a **private** address | Router D | Not a public NAT address, so they fail the pool check (D-33) |
| 8,308 lines have a **public source IP** | Routers A, B, D, E | Static customers, infrastructure or a routing issue (D-34) |
| One flow is 83-89% of lines in two minutes | Router A | Possible attack, loop or chatty device |
| A monitoring agent on the log server fails and restarts repeatedly | Log server | 36 restart cycles in the sample |
| One router sends its IP as the header host and adds topics | Router C | Gives a candidate sender IP, still unconfirmed |

## Vendors

All 920,504 router lines are MikroTik. There are **no BNG, Cisco or Huawei lines** in this sample, so
no vendor format document could be written from it. The 301 other lines are Linux host messages
(`docs/spec/LINUX_HOST_LOG_FORMAT.md`).
