<!-- Repository copy. Real router/host names, IP addresses and the log-server path were replaced
     on 2026-11-21 using the same deterministic mapping as tests/fixtures. Public IPs -> RFC 5737.
     Line endings normalized to LF.
     Converted to Markdown from the owner's HTML version. -->

# ISP Log Platform: Complete Architecture & Phase-wise Plan

**Version:** 1.0 (consolidated) · **Date:** 21 Nov 2026 · **Status:** Phase 1 closed (4 Dec 2026). Phase 2 follows `docs/spec/PHASE2_PROMPT.md`

> **Repository note (4 Dec 2026, Phase 2 part 2.0a).** Monitoring is `isp-monitor` and our own web UI: no
> Prometheus, Alertmanager, Grafana or exporters (owner, 25 Nov and 2 Dec 2026; ADR 0022). The references below were
> corrected. The Phase 1 step table below is the plan as written on 21 Nov; the results are in `docs/phase-plan.md`
> and `docs/acceptance/phase1-closing-report.md`. For Phase 2 the parts in `docs/spec/PHASE2_PROMPT.md` replace the
> Phase 2 step list in this document.

This document brings together everything decided so far: the original spec, your real log samples, the single-server decision, the admission (authentication) rules, and the progress reports from your coding agent. Read it from top to bottom once. After that, use it as a reference.

---

## Contents

1. What we are building
2. Confirmed decisions
3. The final system: full architecture
4. Journey of one log line
5. Components in detail
6. The standard record (canonical schema)
7. Admission: which logs are accepted
8. Storage, compression and capacity
9. How search works
10. Reliability: no silent loss
11. Security
12. Single-server layout (Rocky Linux 9)
13. PHASE-WISE PLAN
14. Open decisions
15. Your action checklist
16. Rules that are never broken
17. Glossary

---

## 1. What we are building

A **self-hosted ISP log platform** that:

1. **Collects** NAT/CGNAT syslog from all routers: **MikroTik, BNG, Cisco, Huawei**.
2. **Parses** each vendor's format into **one standard record**.
3. **Stores** the records compressed (Parquet + Zstd) for 90 days or more.
4. **Searches** fast. The main question it answers:

> **"Who was using public IP `X`, port `Y`, protocol `Z` at time `T`?"** → router, **pppoe user**, private IP:port, destination, exact time.

It is used for lawful requests, abuse complaints and investigations. Because of that, **accuracy and evidence integrity matter more than anything else.**

---

## 2. Confirmed decisions

| Topic | Decision |
|---|---|
| Vendors | MikroTik, BNG, Cisco, Huawei. **MikroTik first**, the others from real samples in Phase 3 |
| Log transport | All send **text syslog through rsyslog** (no NetFlow/IPFIX) |
| Fields needed from every log | timestamp, router, **pppoe name**, source IP:port, **NAT IP:port**, destination IP:port, protocol, len |
| Production | **One Rocky Linux 9 server**, SELinux enforcing |
| Same server as today's rsyslog? | **Yes.** rsyslog keeps writing `<log-archive>/YYYY/MM/DD/HH/MM.log` |
| Ingest path | rsyslog :514 → **forwarded copy** → Vector (127.0.0.1:5514) → Kafka → Rust |
| Buffer | Apache **Kafka 4.3.2**, single node (KRaft), loopback only |
| Data plane | **Rust**: parsers, segment writer, ingest worker |
| Storage | **Parquet + Zstd** files on disk |
| Catalog / metadata | **PostgreSQL 18.7** (never stores log events) |
| Search engine | **DataFusion / Arrow** (Rust) |
| API / UI | **Go** API + web UI behind nginx (HTTPS) |
| Monitoring | `isp-monitor` with email alerts (Step 1.10, ADR 0022); Web UI alerts, Device Status, Live Logs and operations pages in our own UI (Phase 2) |
| Alert channels | **Email + Web UI** (D-25) |
| Install method | **Ansible + systemd**, RPM packages built by CI |
| Dev machine | Windows + **WSL Ubuntu** + VS Code + Docker Desktop |
| Code hosting | **Private** GitHub repo `isp-log-platform` |
| License | Proprietary (`publish = false`) |
| Router timezone | **Pending.** Default Asia/Karachi (UTC+5), configurable per device |

---

## 3. The final system: full architecture

```text
                         ROUTERS
   MikroTik      BNG        Cisco        Huawei      (each sends text syslog)
       \          |           |           /
        \         |           |          /
         v        v           v         v
 ┌────────────────────────── ROCKY LINUX 9 SERVER ───────────────────────────────┐
 │                                                                               │
 │  [L1 firewalld]  port 514 open ONLY to allowlisted router IPs                 │
 │        |                                                                      │
 │        v                                                                      │
 │  RSYSLOG (existing, :514) [L2 allowed senders]                                │
 │        |──────────────────────────────►  <log-archive>/...        (ARCHIVE)   │
 │        |  forwarded copy                  existing evidence store             │
 │        |  (own bounded disk queue,        (later: zstd-compressed)            │
 │        |   never blocks the archive)                                          │
 │        v                                                                      │
 │  VECTOR  127.0.0.1:5514                                                       │
 │   adds envelope: router IP (fromhost-ip), receive time, collector id          │
 │        v                                                                      │
 │  KAFKA topic: raw.syslog          (durable buffer, replayable)                │
 │        v                                                                      │
 │  RUST INGEST WORKER                                                           │
 │   [L3 identity] IP + router name in inventory? enabled?                       │
 │   [L4 format]   parser assigned to this device                                │
 │      MikroTik parser | BNG parser | Cisco parser | Huawei parser              │
 │   [L5 content]  NAT IP inside router's NAT pool? time sane? fields valid?     │
 │        |                                       |                              │
 │        v ok                                    v failed                       │
 │  KAFKA normalized.events                 KAFKA quarantine.events              │
 │        v                                       v                              │
 │  RUST SEGMENT WRITERS (parallel shards)  quarantine files (admin review)      │
 │   5-min event windows, size rotation                                          │
 │   Parquet + Zstd → fsync → validate → SHA-256 → atomic publish                │
 │        |                  |                                                   │
 │        v                  v                                                   │
 │  /data/parquet/...   sidecar index (IP+port → file/row-group)                 │
 │        |                                                                      │
 │        v                                                                      │
 │  POSTGRESQL catalog: segments, devices, users, audit   (127.0.0.1:5432)       │
 │        |                                                                      │
 │        v                                                                      │
 │  SEARCH: catalog prune → index → DataFusion reads only needed row groups      │
 │        v                                                                      │
 │  GO API (auth, roles, tenant, limits, audit, CSV export)                      │
 │        v                                                                      │
 │  NGINX HTTPS :443  ◄── investigators (management network / VPN only)          │
 │                                                                               │
 │  ISP-MONITOR + OWN WEB UI + EMAIL ALERTS  (counters, lag, disk, errors)       │
 └───────────────────────────────────────────────────────────────────────────────┘
                 |
                 v
         OFF-SERVER BACKUPS (NAS / other site): PostgreSQL, configs, Parquet
```

---

## 4. Journey of one log line

Real example (anonymized here):

```text
Nov 19 00:18:37 RELAY-HOST EXAMPLE-SITEC-R59: EXAMPLE-SITEC-R59 forward: in:<pppoe-user042> out:vlan-up,
connection-state:new,snat proto TCP (SYN), 10.4.15.112:63219->198.51.100.4:443,
NAT (10.4.15.112:63219->203.0.113.88:63219)->198.51.100.4:443, len 52
```

| # | Stage | What happens | Time |
|---|---|---|---|
| 1 | Router | Sends the line to the server :514 | 0 |
| 2 | Firewall (L1) | Is the router IP allowlisted? If yes, continue | µs |
| 3 | rsyslog | Writes it to the archive file **and** forwards a copy | ms |
| 4 | Vector | Adds `fromhost-ip`, receive time, collector id. Sends to Kafka with `acks=all` | ms |
| 5 | Kafka | Stores it durably in `raw.syslog`. It can be replayed if anything later fails | ms |
| 6 | Ingest worker (L3) | Router IP + name `EXAMPLE-SITEC-R59` found in inventory, enabled | µs |
| 7 | MikroTik parser (L4) | Extracts all fields | µs |
| 8 | Content check (L5) | `203.0.113.88` is inside R59's NAT pool ✔, time sane ✔ | µs |
| 9 | normalized.events | Standard record written to Kafka. The raw offset is committed only after this | ms |
| 10 | Segment writer | Buffered into the 00:15–00:20 window, then a Parquet file is published | ≤ minutes |
| 11 | Catalog | File registered in PostgreSQL. **Only now is it searchable** | ms |
| 12 | Search | "203.0.113.88:63219 TCP at 00:18:37" → **user042**, R59, 10.4.15.112:63219 → 198.51.100.4:443 | seconds |

**Parsed result:**

| Field | Value |
|---|---|
| event_time | 2026-11-19 00:18:37 (+05:00, stored as UTC) |
| router | EXAMPLE-SITEC-R59 |
| pppoe_user | user042 |
| src | 10.4.15.112 : 63219 |
| **nat** | **203.0.113.88 : 63219** |
| dst | 198.51.100.4 : 443 |
| protocol | TCP (flags SYN) |
| len | 52 |
| repeat_count | 1 |

---

## 5. Components in detail

| Component | Language / tool | Responsibility | Where it lives |
|---|---|---|---|
| **rsyslog** | existing | Receive from routers, write archive, forward copy | `/etc/rsyslog.d/90-forward-isp-platform.conf` |
| **Vector** | Vector | Receive forward on loopback, attach envelope, produce to Kafka | `deploy/vector/vector.yaml` |
| **Kafka** | Apache Kafka 4.3.2 | Durable buffer: `raw.syslog`, `normalized.events`, `quarantine.events` | `/var/lib/kafka` |
| **common** | Rust crate | Standard record types (from Protobuf) + validation | `crates/common` |
| **parser-core** | Rust crate | Parser trait, registry, quarantine outcome, size limits | `crates/parser-core` |
| **parser-mikrotik** | Rust crate | MikroTik adapter (token parser, all edge cases) | `crates/parser-mikrotik` |
| parser-bng / cisco / huawei | Rust crates | Phase 3, from real samples only | `crates/parser-*` |
| **isp-parse** | Rust CLI | Offline: parse a log file → events + quarantine + counts | measurement tool |
| **segment-writer** | Rust crate + CLI `isp-segment` | Parquet/Zstd, windows, rotation, safe publish, late data | `crates/segment-writer` |
| **ingest-worker** | Rust service | Kafka raw → admission → parser → normalized/quarantine | `crates/ingest-worker` |
| **sidecar-index** | Rust crate | Fast IP+port+time → file/row-group lookup (Phase 2) | `crates/sidecar-index` |
| **query engine** | Rust + DataFusion | Selective reads of Parquet | Phase 2 |
| **PostgreSQL** | 18.7 | Catalog: tenants, devices, parser versions, segments, IP ranges, users, roles, audit, exports, retention jobs | `migrations/` |
| **Go API** | Go | Login, roles, search, export, device admin, health, audit | `services/api-go` (Phase 2) |
| **Web UI** | HTMX or React (ADR 0013) | Search form, results, export, device health, audit view | `web/` (Phase 2) |
| **nginx** | nginx | HTTPS, security headers, only reachable from the management network | Phase 2 |
| **Monitoring** | `isp-monitor` (our own Rust service) + our own web UI | Metrics history, alerts, email, operations pages | Phase 1 → 3 |
| **Deploy** | Ansible + systemd + RPM | Repeatable install, upgrade, rollback | `deploy/`, `packaging/` |

**Kafka topics**

| Topic | Contains | Key | Retention |
|---|---|---|---|
| `raw.syslog` | Original line + envelope | device_id (busy routers spread per line, ADR 0019) | 24 h, capped by the disk budget |
| `normalized.events` | Standard records (Protobuf) | device_id | ~24 h |
| `quarantine.events` | Failed lines + reason + original bytes | device_id | longer, for review |

---

## 6. The standard record (canonical schema)

Defined in `proto/canonical/v1/event.proto`. **The same record comes out of every vendor parser.**

| Group | Fields |
|---|---|
| Identity | tenant_id, event_id (Kafka topic+incarnation+partition+offset; **never a payload hash**), schema_version |
| Time | event_time_utc, source_timestamp (original text), source_timezone, receive_time_utc |
| Source | device_id, router name, vendor, model, source_address (router IP), collector_id |
| Classification | event_type (`nat_translation` / `firewall_connection` / `nat_session` / `nat_port_block`), parser_id, parser_version |
| Network | protocol, src_ip/port, dst_ip/port |
| **NAT** | nat_type (snat/dstnat), **private_ip/port, public_ip/port**, port block start/end (Cisco/Huawei/BNG), session id/start/end, action (create/delete) |
| Connection | connection_state, tcp_flags, in_interface, out_interface, vrf |
| Subscriber | **pppoe_user** (exact case), src_mac |
| Traffic | packet_length (`len`). `bytes` / `packets` only when a vendor reports them |
| Provenance | raw_message **or** raw_archive_ref (file + offset), repeat_count |
| Quality | parse_status, validation_flags (e.g. `hairpin`), warnings |

**Three event models** (ADR 0016), so all vendors fit:

| Model | Who uses it | Search match |
|---|---|---|
| Per packet / connection | MikroTik | exact public port at that time |
| Per session (create/delete) | often Cisco / Huawei / BNG | exact port, session active at that time |
| Port block (e.g. ports 1024–2047) | often CGNAT on BNG | port **inside** the block during its active time |

**MikroTik edge cases already handled** (from your real logs): double spaces · optional `packet-mark` / `src-mac` · `<pppoe-name >` with a space inside · non-pppoe interfaces (pppoe = empty, line kept) · `message repeated N times` (kept, `repeat_count = N`) · identical lines are kept, **never deduplicated** · out-of-order times · hairpin loops (flagged) · subscriber IPs outside 100.64/10 · no year/timezone in the timestamp · uppercase / leading-digit names.

---

## 7. Admission: which logs are accepted

Only logs from **allowed devices** are accepted. There are 5 layers (`SOURCE_ADMISSION_POLICY.md`):

| Layer | Check | On failure |
|---|---|---|
| L1 Firewall | Router IP in the allowlist (generated from inventory) | blocked + counted |
| L2 rsyslog | Same IP check, a second time | blocked + counted |
| L3 Identity | IP in inventory, device enabled, **router name matches the IP** | quarantine `INVALID_ENVELOPE` / `UNKNOWN_DEVICE` / `DEVICE_DISABLED` / `DEVICE_IDENTITY_MISMATCH` |
| L4 Format | Parses with the parser **assigned** to that device | quarantine `UNSUPPORTED_FORMAT` or a specific parse reason |
| L5 Content | **NAT IP inside the router's NAT pool**, time within skew, valid IPs/ports | quarantine `NAT_POOL_MISMATCH` / `CLOCK_SKEW` / `INVALID_IP_ADDRESS` / `INVALID_PORT` / `INVALID_FIELD` |

- Quarantined = **kept, never deleted**. It is hidden from search and visible to admins, who can review and replay it.
- Limit: UDP source IPs can be spoofed. The strong fix is TCP + TLS with certificates where the routers support it.
- **Rollout order:** discover all routers → monitor mode → enforce in the platform → enforce at the firewall **last**.

---

## 8. Storage, compression and capacity

### 8.1 File layout

```text
/data/parquet/tenant=<t>/event_type=nat_translation/year=YYYY/month=MM/day=DD/hour=HH/
      window_start=YYYYMMDDTHHmm/part-<writer>-<seq>.parquet   + index-<writer>-<seq>.idx
/data/quarantine/tenant=<t>/date=YYYY-MM-DD/...
<log-archive>/YYYY/MM/DD/HH/MM.log       (raw archive, existing)
```

The **PostgreSQL catalog is the authority**. Files that are not in the catalog are never searched.

### 8.2 Safe file publication

`write temp file → fsync → re-open & validate (rows, time bounds) → SHA-256 → atomic publish → catalog commit → searchable`

A crash at any point leaves only a temp file, which is never searchable and gets cleaned up by reconciliation.

### 8.3 Throughput needed (estimate, average line ≈ 330 bytes)

| Raw rate | MB/s | Events/sec (avg) |
|---|---|---|
| 2 GB/min | 33.3 | ~100,000 |
| 4 GB/min | 66.7 | ~200,000 |

Peaks are higher. The target is **≥ 3× peak**, so the system can catch up after an outage.

**Measured so far (synthetic, Step 1.4):** one writer at **42,000 rows/s**, 284 MB RAM. That is **not enough yet**. Fixes: release build, parallel writer shards, profiling, a lower Zstd level. **To be re-measured on real logs.**

### 8.4 Storage (90 days)

| Option | 2 GB/min | 4 GB/min |
|---|---|---|
| Raw (uncompressed) | 259 TB | 518 TB |
| Parquet **with** raw line (3.8:1, synthetic) | ~68 TB | ~136 TB |
| Parquet **without** raw line (9.3:1, synthetic) | ~28 TB | ~56 TB |
| Raw archive zstd-compressed (assumed ~15:1, **to measure**) | ~17 TB | ~35 TB |

**Decision (D-20, accepted 2026-11-22):** Parquet **without** the raw line, plus the **zstd-compressed rsyslog archive** as the evidence store, with each row referencing file + line. Add Kafka (~1–3 TB), PostgreSQL (small), and 20–30% free-space headroom.

---

**Real sample (2026-11-21):** with its dominant flows removed, Parquet compressed 5.55:1 with the raw
line and 11.74:1 without it, and the raw archive 15.58:1 at Zstd level 6. These replace the synthetic and
assumed ratios above for planning: option B is about 38.7 TB at 2 GB/min for 90 days. `raw_message` stays in Parquet until exact-byte retrieval from the archive is proven. See `docs/measurements/2026-11-21-real-log-sample.md`.

## 9. How search works

```text
User: public IP 203.0.113.88, port 63219, TCP, 2026-11-19 00:18:37 ± 60 s
  1. Login + role + tenant checked (server side)
  2. Inputs validated (IP, port 0–65535, protocol, time range within limits)
  3. Catalog: which Parquet files cover tenant + 00:17:37–00:19:37 + nat events?   → e.g. 4 files
  4. IP metadata + sidecar index: which row groups contain 203.0.113.88:63219?    → e.g. 2 row groups
  5. DataFusion reads only those row groups, only the needed columns, exact filter
  6. Results: time, router, pppoe user, private IP:port, NAT IP:port, destination, protocol
  7. Audit row written: who, when, query, result count, request id
  8. Optional CSV export (streamed, size-limited, formula-injection safe, audited)
```

The time tolerance is explicit. The system **never silently widens** the time range. Late-arriving events are included in search.

---

## 10. Reliability: no silent loss

**Counters that must always reconcile:** `received = accepted + blocked` · `accepted = parsed + quarantined` · `parsed = rows in Parquet` (per device, per time range).

| Failure | Behaviour |
|---|---|
| Platform down / slow | rsyslog keeps writing the archive. The forward queue fills, then drops are **counted** and **backfilled from the archive** |
| Parser crash | Kafka offset was not committed, so the batch is replayed. Nothing is lost |
| Writer crash mid-file | Temp file is never searchable. Reconciliation on restart |
| Kafka restart | Clean restart loses nothing. A power cut can lose recently acknowledged records, which are backfilled from the archive |
| PostgreSQL down | No file becomes searchable without a catalog commit. Writers back off |
| Disk full | Backpressure, alerts at 70/80/90%. Never runs out of RAM |
| Corrupt file / index | Checksum detects it, the file is quarantined, and the index is rebuilt from Parquet |
| Whole server lost | Restore from **off-server backups** |

Identical lines are **separate events**. Nothing is ever deduplicated by content.

---

## 11. Security

| Area | Controls |
|---|---|
| Network | firewalld zones. 514 only from routers. 443 only from the management network/VPN. Kafka/PG/internal ports on **127.0.0.1 only** |
| Host | SELinux **enforcing**, one non-root user per service, hardened systemd units, SSH keys only, monthly patching |
| Devices | 5-layer admission (section 7); TLS + certificates where supported |
| Users (Phase 2) | Login required for everything. Roles: viewer, investigator/exporter, device admin, platform admin, auditor. Argon2id passwords. Secure cookies. MFA later |
| Application | Parameterized SQL, input limits, CSRF/XSS protection, rate limits, no path traversal, CSV formula escaping |
| Data | LUKS-encrypted data disks and backups. Subscriber data treated as sensitive. No secrets in git (Ansible Vault) |
| Audit | Every search, export and admin change is logged. Audit records are protected from users |
| Repo | Private GitHub. Real logs and real configs **never committed** (anonymized fixtures only, leak scan in CI) |

### 11.1 Monitoring, live logs & alerts (owner requirement; full detail in `MONITORING_ALERTING_SPEC.md`)

| Feature | What you get | Phase |
|---|---|---|
| **Router silence alert** | Alert when a router/IP sends **no logs for 5 min** (configurable per device, mute for maintenance). "Resolved" message when it comes back. Grouped, so 10 silent routers = 1 message. Suppressed if the pipeline itself is down (one `PipelineDown` alert instead) | 1.6 / 1.8 / 1.10 |
| **"Sending but all rejected" alert** | Router sends, but every line is quarantined | 1.10 |
| **Server & disk monitoring** | CPU, RAM, disk % (70/80/90) + "disk full in 24 h" prediction, RAID/SMART health, I/O, UDP receive errors, every service up/down, rsyslog queue/discards, Kafka lag, PostgreSQL, time sync, certificates, backups | 1.10 / 1.12 |
| **Notifications** ✅ decided | **Email** (from Step 1.10) + **Web UI alerts**: bell icon, red banner, Alerts page with active/history, acknowledge, mute (Phase 2). A dead-man's switch proves monitoring itself works | 1.10 / 2 |
| **Device Status page** | 🟢🟡🔴 per router, last seen, lines/sec, quarantine % | 2 |
| **Live Logs page** | Real-time stream with filters (router, IP, pppoe, NAT IP…), pause, raw/parsed view. Rate-limited, role-restricted, audited, never slows ingestion | 2 |
| **Operations pages (own UI)** | Platform, devices, server, rsyslog/Kafka, alert history; our own charts, no external dashboard product | 2 |

---

## 12. Single-server layout (Rocky Linux 9)

### 12.1 Disks (separate volumes, XFS + LUKS, all RAID)

| Mount | Purpose | Suggested disk |
|---|---|---|
| `/` | OS | 2× SSD RAID1 |
| `<log-archive>` | **Existing** rsyslog archive (untouched) | existing |
| `/var/lib/kafka` | Kafka buffer | NVMe/SSD RAID1/10 |
| `/var/lib/pgsql` | PostgreSQL | SSD RAID1 |
| `/data/parquet` | Searchable data | large HDD RAID6 or SSD RAID10 |
| `/data/quarantine` | Failed lines | small |

### 12.2 Services and ports

| Service | Port | Listens on |
|---|---|---|
| rsyslog | 514 | routers (allowlisted) |
| Vector | 5514 | 127.0.0.1 (rsyslog user only) |
| Kafka | 9092 | 127.0.0.1 |
| PostgreSQL | 5432 | 127.0.0.1 |
| Go API | 8080 | 127.0.0.1 (behind nginx) |
| nginx | 443 | management network |
| `isp-monitor` | loopback HTTP + Unix socket | 127.0.0.1 only (reached through `isp-api`) |

### 12.3 Priority when the server is busy

**1. rsyslog archive** › **2. ingestion** (Vector/Kafka/parser/writer) › **3. search/UI**. systemd `MemoryMax`/`CPUQuota` enforce this order.

### 12.4 Accepted risks

There is no HA. If the server is down, collection and search stop and UDP logs sent meanwhile are lost. Mitigations: UPS, RAID, hardware alerts, **off-server backups**. A second server can be added later if the ISP needs uptime guarantees.

---

## 13. PHASE-WISE PLAN

**Legend:** ✅ done · 🟡 in progress · ⬜ not started

### Overview

```text
Step 0 ──► Phase 0 ──► Phase 1 ──────────────► Phase 2 ──────► Phase 3 ──────────► Go-live ──► Phase 4
 setup     design      ingest + parse + store   SEARCH + UI     all vendors +       shadow →     scale /
  ✅         ✅          🟡 (1.0–1.7 done)        ⬜               production hard.    switch       extras
                                                                  ⬜                   ⬜            ⬜
```

---

### STEP 0: Environment & repository ✅

| **Goal** | Dev machine + empty project foundation |
|---|---|
| **Built** | WSL Ubuntu tools (Rust, Go, buf, protoc, Python), git repo, `.gitignore`, `.editorconfig`, Makefile (`make check`), CI workflow, VS Code settings |
| **Result** | First commit `5faea68` |

---

### PHASE 0: Requirements freeze & design ✅

| **Goal** | Remove ambiguity before writing services |
|---|---|
| **Built** | Canonical schema v1 (`event.proto` + doc) · ADRs 0001–0013 · 30 anonymized fixtures (49 lines) · example configs + JSON Schemas + validator · capacity plan · threat model · open questions · phase plan |
| **Exit** | Schema reviewed, fixtures exist, CI reproducible, capacity method documented |
| **What exists at the end** | Documents and contracts only. **No running services** |

---

### PHASE 1: Durable ingestion, MikroTik parser, segment writer 🟡

**Goal:** a MikroTik log goes in, and an accurate, compressed, catalogued Parquet file comes out, with no silent loss. Proven on a pilot Rocky VM.

| Step | What | Output | Status |
|---|---|---|---|
| 1.0 | Phase 0 gate; ADR 0014 (single server), 0015 (dev Kafka/PG), 0016 (session/port-block) | Gap list fixed, configs model one server | ✅ |
| 1.1 | Schema crate: Rust types + validation per event type | `crates/common` + tests | ✅ |
| 1.2 | Parser core + **MikroTik parser** | `crates/parser-core`, `crates/parser-mikrotik`, fuzz + property tests | ✅ |
| 1.3 | `isp-parse` CLI (static, runs on Rocky) | Parse real files read-only, get counts | ✅ |
| 1.4 | **Segment writer**: Parquet + Zstd, safe publish | `isp-segment`, synthetic: 42k rows/s, 3.8:1 / 9.3:1 | ✅ |
| **➡️ checkpoint** | **Real-log measurement**: parse rate, quarantine reasons, compression, shard scaling, D-20 decision | First sample done (3 minutes): 99.967% parsed. A busy hour is still needed | 🟡 in progress |
| 1.5 | PostgreSQL catalog + migrations + reconciliation | Files registered only after publish | ✅ |
| 1.6 | Device inventory + **admission L3–L5** (NAT pools, router-name match) + **monitoring fields** (silence minutes, mute, notify) with JSON Schema and defaults | Add/disable router with no code change (AT-01) | ✅ |
| 1.7 | Kafka topics, envelope, single-node durability | 3 topics, acks=all, idempotent | ✅ |
| 1.8 | Vector config + rsyslog forward + L1/L2 allowlist generation + per-source counters and last-seen + rsyslog `impstats` | Tested locally, **not** applied to production | ⬜ |
| 1.9 | Ingest worker (live pipeline) | Kafka → parse → Parquet, offsets after durable write | ⬜ |
| 1.10 | Metrics, health, reconciliation report, **`isp-monitor`: router-silence / pipeline / disk / service alerts, email notifications** (rules unit-tested on fake data, email with a local mail catcher; ADR 0022) | Proof: in = parsed + quarantined = rows. Alerts tested | ⬜ |
| 1.11 | End-to-end + crash tests | Kill/restart everything, nothing lost | ⬜ |
| 1.12 | **Rocky 9 pilot**: systemd, SELinux, firewalld, Ansible, **node/SMART/RAID/postgres exporters, dead-man's switch** | Runs on a test VM. Phase 1 acceptance table | ⬜ |

**Architecture at the end of Phase 1:**

```text
replayed / forwarded logs → Vector → Kafka → ingest-worker (MikroTik) → Parquet + catalog
                                                    └→ quarantine
metrics on /metrics          — NO search, NO UI yet —
```

**Phase 1 acceptance (spec §15):**

| Test | Pass condition |
|---|---|
| Parser | Golden fixtures match. Invalid lines quarantined |
| No silent loss | received / accepted / parsed / quarantined / committed counters reconcile |
| Durability | Restart and crash replay tests pass |
| Segments | Readable, compressed, checksummed, catalogued only after finalization |
| Recovery | Interrupted write never searchable. Orphans reconciled |
| Metrics | Ingress, parse, queue, write, disk and error metrics exposed |

---

### PHASE 2: CGNAT search, index, API & web UI ⬜

**Goal:** investigators can **search and export** through a secure web UI.

| Step (planned) | What |
|---|---|
| 2.1 | Catalog pruning by tenant / time / event type |
| 2.2 | **Sidecar index** prototype (IP+port+time → file/row group). Benchmark alternatives. Port-range support |
| 2.3 | DataFusion selective query (exact, session and port-block matching) |
| 2.4 | **Go API**: login (Argon2id), sessions, roles, tenant enforcement, validation, limits, timeouts |
| 2.5 | Audit for every search / export |
| 2.6 | **Web UI**: login, CGNAT lookup form, advanced filters (pppoe, private IP, router, destination…), pagination |
| 2.7 | Bounded, streamed **CSV export** with formula-injection protection |
| 2.8 | nginx HTTPS, security headers, management-network-only access |
| 2.9 | Operations pages in our own UI + **Alerts page (bell, banner, active/history from `alert_events`, acknowledge, mute)** + **Device Status page + Live Logs page** (rate-limited, audited) + mute/threshold editing in UI |
| 2.10 | Search tests: exact lookup, time tolerance, IPv4/IPv6, TCP/UDP, repeats, late arrivals. Performance on real hardware → agree on the numeric SLA |

**Architecture at the end of Phase 2:** the full pipeline **+ search + API + UI + export**, on the pilot VM. This is the **first version your team can actually use**.

| Acceptance | Pass condition |
|---|---|
| Accuracy | Only the expected records for fixture searches |
| Selective reads | Files / row groups / bytes scanned measured |
| Security | Unauthenticated and cross-tenant requests denied. Audit written |
| Export | CSV matches the query, streams, enforces limits |
| Performance | Numeric SLA agreed and demonstrated on the stated hardware |

---

### PHASE 3: Multi-vendor & production hardening ⬜

**Goal:** all four vendors, plus everything needed to run safely for years.

| Area | What |
|---|---|
| Parsers | **BNG, Cisco, Huawei** adapters, **one at a time**, built from real samples + golden fixtures + a compatibility matrix |
| Retention | Automated 90-day (or approved) expiry of Parquet + index + catalog. Archive compression and expiry |
| Admission | L1/L2 lists are generated in Step 1.8 and rehearsed in Step 1.12. Production enforcement happens only at go-live step 6, with owner approval (D-27) |
| Access | Full roles, access reviews, credential/certificate rotation, stronger audit |
| Backups | Automated, encrypted, off-server. **Restore drills** |
| Operations | Dashboards, capacity alerts, runbooks (disk full, backlog, parser failure, restore, cert expiry, node replacement, and every alert), backup alerts, rate-drop alerts, alert tuning |
| Packaging | RPMs from CI, Ansible `site.yml` / `upgrade.yml` / `rollback.yml` |
| Soak | **7 days, 100+ devices, real vendor mix, end-to-end reconciliation** |

---

### GO-LIVE on your Rocky server ⬜

| Step | What |
|---|---|
| 1 | Pilot VM passed Phases 1–3 acceptance |
| 2 | Prepare disks / RAID / LUKS, install via Ansible (platform only; rsyslog untouched) |
| 3 | Back up the rsyslog config, add the forward snippet, validate with `rsyslogd -N1`, restart → **shadow mode** |
| 4 | **2–4 weeks**: compare archive vs platform counts daily. Run real investigations on both |
| 5 | 7-day full-load soak + backup restore test |
| 6 | Enforce admission at L1/L2 (complete router list first) |
| 7 | Platform becomes the main search tool. Archive compressed / reduced only with ISP approval |
| **Rollback** | Remove the forward snippet and restart rsyslog. The old system is exactly as before |

---

### PHASE 4: Scale-out & product features ⬜ (only if needed)

- Second server / multi-node Kafka for HA, if the ISP needs uptime guarantees.
- Scale collectors, parsers, writers and search independently.
- SSO / MFA, multi-site DR, rolling upgrades.
- Object storage / storage tiers.
- A rebuildable serving index **only if** benchmarks prove Parquet cannot meet the SLA.
- Long-term 3–7 GB/s target, benchmarked, never promised in advance.

---

## 14. Open decisions

| ID | Question | Who | Blocks |
|---|---|---|---|
| D-02 | Real average / peak MB/min and EPS (2 or 4 GB/min?) | You (measure) | Capacity, disks |
| D-05 | Router timezone (Asia/Karachi?) and precision | Network team | Timestamp policy |
| D-03 | UDP or TCP/TLS per router | Network team | Spoofing risk |
| D-04 | Retention: 90 days? Export/audit policy | ISP management | Disk size |
| D-06 | Search speed target (p95/p99) | You, after Phase 2 prototype | Phase 2 acceptance |
| D-07 | RPO/RTO (how much loss / downtime is acceptable) | ISP | Backups, HA |
| D-20 | ✅ Accepted: Parquet without the raw line + compressed archive, once exact-byte retrieval is proven | — | Steps 1.8-1.9 |
| D-08 | Raw-archive retention period | You + legal | Storage |
| D-09 | Window size (1/5/15 min) and file size | Engineering benchmark | Writer config |
| D-10 | Sidecar index design | Engineering benchmark | Phase 2 |
| D-18 | Server hardware specs + pilot VM | You | Sizing |
| D-22 | RADIUS join when a vendor logs no username | You | Later search |
| D-23 | Off-server backup location | You | Go-live |
| D-24 | Forward queue size / backfill policy | You + engineering | Step 1.8 |
| D-25 | ✅ Alert channels decided: **Email + Web UI** | — | — |
| D-26 | SMTP server details (host, port, TLS, sender) + email recipients per group | You | Step 1.10 |
| D-27 | Approval to enforce L1/L2 on the production server | You | Go-live |
| D-30 | Sender IP per router, and confirmation of the candidate NAT pools and subscriber ranges | Network team | Enforce mode |
| D-33 | One router translates some lines to a private address: is it legitimate? | Network team | That router's NAT pool |
| D-34 | Some lines have a public source IP: static customers, infrastructure or a fault? | Network team | Subscriber ranges |
| D-31 | Late window (proposed 24 h) | You | Step 1.6 |
| D-32 | ✅ Kafka key resolved: busy routers spread per line (ADR 0019) | — | — |
| — | BNG / Cisco / Huawei: platform, version, **sample lines** | Network team | Phase 3 |

---

## 15. Your action checklist

- [ ] Push to GitHub: `gh repo create ... --push`, then `git push -u origin phase-1`. Confirm CI is green
- [ ] Copy real MikroTik logs to `~/isp-samples/`, include a busy hour (never commit them)
- [ ] Run the **real-log measurement** prompt and review the report
- [ ] Measure the real rate on the server (`find … du`, EPS command) → D-02
- [ ] Send server specs (`lscpu`, `free -h`, `lsblk`, `df -h`) → D-18
- [ ] Router discovery: list all router names and sender IPs → inventory
- [ ] Ask the network team: timezone, TCP/TLS support, **NAT pool per router**, BNG/Cisco/Huawei samples
- [ ] Decide the backup location → D-23
- [ ] Send SMTP details + alert email recipients → D-26
- [ ] Prepare a **Rocky 9 test VM** for Step 1.12
- [ ] Keep Docker Desktop running for Steps 1.5+

---

## 16. Rules that are never broken

1. One phase / step at a time. Owner approval before moving on.
2. Never silently drop malformed, unknown, repeated-looking or late records. They are quarantined with a reason.
3. **Never deduplicate** by payload. Identical lines are real, separate events.
4. PostgreSQL holds metadata only, never log events.
5. Raw evidence (or a durable reference to it) is always preserved, so data can be replayed.
6. Everything is bounded: queues, batches, memory, exports, query concurrency.
7. A file is searchable **only after** fsync + checksum + atomic publish + catalog commit.
8. **The existing rsyslog archive is never blocked or modified** by the platform.
9. No Elasticsearch / OpenSearch / ClickHouse without benchmark proof.
10. No throughput, SLA or "zero loss over UDP" claims without end-to-end tests.
11. No secrets, real logs or real configs in git.
12. Every change ships with tests, metrics, docs and rollback notes. Schema changes need an ADR.

---

## 17. Glossary

| Term | Meaning |
|---|---|
| **CGNAT** | Carrier-grade NAT: many subscribers share one public IP, separated by port |
| **pppoe user** | The subscriber's login name on the router (`in:<pppoe-NAME>`) |
| **syslog / rsyslog** | Standard way routers send log text. rsyslog is the receiver on your server |
| **Vector** | A fast log collector that forwards to Kafka |
| **Kafka** | A durable queue. Data is stored safely until processed and can be replayed |
| **KRaft** | Kafka mode without ZooKeeper (simpler; one process) |
| **Parser / adapter** | Code that understands one vendor's text format |
| **Canonical record** | The one standard record format every parser outputs |
| **Protobuf** | Compact, versioned data format used for the standard record |
| **Parquet** | Column-based file format, ideal for compressed, searchable logs |
| **Zstd** | Fast compression algorithm used inside Parquet |
| **Row group** | A chunk inside a Parquet file. Search skips row groups that can't match |
| **Sidecar index** | Small extra file that says where an IP+port appears, for fast lookup |
| **Catalog** | PostgreSQL list of every finished file: time range, size, checksum, status |
| **DataFusion / Arrow** | Rust engine that reads only the needed parts of Parquet files |
| **Quarantine** | Holding area for lines that failed checks. Kept, not deleted |
| **Fixture** | A sample log line + expected output, used in automated tests |
| **ADR** | Architecture Decision Record: a short doc explaining one design decision |
| **EPS** | Events (log lines) per second |
| **Shadow mode** | The new system runs alongside the old one on the same data, to compare |
| **RPO / RTO** | Max acceptable data loss / downtime after a failure |
| **SELinux / firewalld** | Rocky Linux security layers (access control / firewall) |
| **Ansible** | Tool that installs and configures servers from scripts in git |
| **systemd** | Linux service manager (starts, restarts, limits services) |
| **CI** | GitHub Actions automatically builds and tests every push |

---

*Related files in your repo: `docs/spec/ISP_Log_Platform_Spec_v1.0.md` · `MONITORING_ALERTING_SPEC.md` · `MIKROTIK_LOG_FORMAT.md` · `VENDOR_LOG_FORMATS.md` · `SOURCE_ADMISSION_POLICY.md` · `PHASE1_PROMPT.md` · `docs/deployment/single-server-plan.md` · `docs/deployment/production-plan.md` · `docs/adr/0001–0016`.*
