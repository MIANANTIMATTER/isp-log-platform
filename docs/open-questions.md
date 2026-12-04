# Open questions and missing inputs

Updated in Phase 1 Step 1.0 (2026-11-21). D-01 to D-10 come from spec section 17; D-11 onward were
found during Phase 0 and Step 1.0. "Owner" means who must answer. Each item gets an ADR (or an ADR update) when resolved.
On 2026-11-21 the owner assigned D-25 and D-26 to alerting, so the earlier D-25 is now **D-30** and
the earlier D-26 is now **D-31**.

## Decisions

| ID | Question | Owner | Blocks | Proposed default (until answered) |
|---|---|---|---|---|
| D-01 | Vendors are **confirmed**: MikroTik, BNG, Cisco, Huawei. Still needed: exact platforms, models, firmware and log families | ISP network team | Parser support matrix; Phase 3 adapters | MikroTik in Phase 1. BNG, Cisco and Huawei wait for real anonymized samples |
| D-02 | Real input rate: average, busy-hour and burst MB/s and EPS (spec says both 2 and 4 GB/min) | Project owner (**measuring now**) | Hardware sizing, Kafka retention size, partition count, benchmark targets | **Pending measurement.** A 3-minute real sample showed 31-131 MB/min, far below 2 GB/min, so it cannot size the server. Plan with both scenarios (`docs/capacity-plan.md`) |
| D-03 | All sources send **text syslog through rsyslog** (confirmed). Still needed: UDP or TCP/TLS from each router to :514 | ISP network team | Spoofing risk (T1), loss guarantees | UDP/514 (documented residual risk); TCP/TLS wherever a device supports it |
| D-04 | Retention for normalized data, exports and audit; legal/regulatory requirement for CGNAT records | Owner + legal/compliance | Storage size, deletion jobs, export policy | 90 days normalized (planning assumption). **Owner, 4 Dec 2026:** audit kept at least 365 days and never deleted automatically until legal decides; export files expire after 7 days, the export record stays with the audit (ADR 0031). Legal retention still open |
| D-05 | Router clock timezone and precision; are routers NTP-synchronized? | ISP network team | Correct `event_time_utc` for every RFC 3164 record | **Asia/Karachi (UTC+5), documented default, not final** (ADR 0009); second precision |
| D-06 | Search SLA (p95/p99) and concurrency | Owner | Phase 2 acceptance | Set after the Phase 2 prototype benchmark |
| D-07 | **One production server is decided** (ADR 0014). RPO/RTO are still not agreed | Owner + ISP ops | Backup schedule, uptime promises | No HA and no uptime promise until agreed |
| D-08 | Raw-archive retention: same as normalized or separate? | Owner + legal | Storage size, reprocessing ability | Same as normalized (90 days); separate access policy |
| D-09 | Segment window (1/5/15 min) and file-size target | Engineering (benchmark) | Writer tuning | 5 minutes; 384 MiB target within 256-512 MiB (ADR 0007) |
| D-10 | Sidecar index structure | Engineering (benchmark, Phase 2) | Search latency | Open (ADR 0012) |
| D-11 | ✅ **Answered 2026-11-20.** The header hostname (e.g. `SITE_ALPHA-CCR-0001`, anonymized) is a name the ISP assigned itself and is not needed. The router is identified by the router name in the tag. | Owner | — | Applied: `syslog_hostname` removed from the schema (field 26 reserved) and from the inventory; device = (source, router name in tag). This overrides the `relay_host` field in `MIKROTIK_LOG_FORMAT.md` section 1 |
| D-12 | ✅ **Answered 2026-11-20.** Phase 1 is developed and tested on **log files** (rsyslog archive format). **Live syslog is tested only after the system is complete.** | Owner | — | Applied: development uses replayed files and `isp-parse`; the rsyslog forward is tested locally in step 1.8 and reaches the real server only after the pilot, in shadow mode |
| D-13 | rsyslog repeat suppression (`$RepeatedMsgReduction`) is on and collapses real events into "message repeated N times". Turn it off? | ISP ops | Evidence completeness (N-1 events lose their own record; in the real sample 25,782 lines stood for 104,847 events) | **Turn it off.** Meanwhile keep one record with `repeat_count = N` (never N fake rows) **Step 1.8:** rsyslog applies this at the input, so it cannot be turned off for the forward alone. Turning it off changes the production archive, so it needs ISP ops approval. |
| D-14 | Who may see `subscriber_ref` (PPPoE usernames) and full NAT mappings? Masking in UI and exports? | Owner + legal | Role design (Phase 2), export format | ✅ **Owner, 4 Dec 2026:** the viewer sees masked PPPoE usernames and no NAT mappings; `device_admin` never sees raw log lines; investigators see full values (ADR 0031, ADR 0032). Legal confirmation still welcome |
| D-15 | Is hairpin/loop traffic (source = NAT = destination) needed in search results? | Owner / investigators | Storage volume | Keep and flag `HAIRPIN`; filter only in UI if asked |
| D-16 | ✅ **Decided for now (2026-11-22).** No schema registry on one server. `proto/` in git, `buf breaking` in CI and a version in every record and envelope | Engineering | — | Revisit if several independent teams or services consume the schema |
| D-17 | ✅ **Answered 2026-11-21.** Free Docker Desktop connected to WSL is used for dev Kafka and PostgreSQL | Owner | — | Applied: ADR 0015, pinned images, development only |
| D-18 | Production server hardware: CPU, RAM, disks, RAID, network; plus a pilot Rocky 9 VM | Owner / ISP ops | Benchmarks, disk layout, `kafka.disk_budget_gib`, and re-measuring the flush policy on real disks | None; required before performance claims. The 1000 GiB Kafka budget is a placeholder **Owner, 2026-11-22:** 4-5 empty NVMe totalling about 50 TB, separate from the archive, and 128 GB RAM; Kafka retention stays 24 h. Still needed: CPU cores, RAID layout (RAID 5 + LVM + LUKS recommended) and network. |
| D-19 | Which IP-representation choice is accepted: canonical text in the contract + 16-byte binary in storage? | Owner (review) | ADR 0004/0005 acceptance | As documented in `docs/schema/canonical-v1.md` section 3 |
| D-20 | ✅ **Accepted 2026-11-22, confirmed by the owner 2026-11-25.** **Target:** Parquet stores `raw_archive_ref` only, never `raw_message`. The rsyslog archive, compressed per minute file with Zstd level 6, is the evidence store, and each row points to its line with the reference defined in ADR 0020 decision 8 (kept as is, D-37). **Today `raw_message` is still written.** Segment format v2 has both columns, and both are filled in every row, because the removal conditions below are not all met. Until D-08 is settled, the production rsyslog archive, which this platform does not yet back up or retain, would otherwise be the only copy of each line | Owner | — | **Remove `raw_message` (a segment format v3 change) only when all four conditions pass:** (1) exact-byte retrieval proven: **done** in Step 1.9, 20,000 of 20,000 real rows; (2) archive checksums, backup and retention (D-08): **open**; (3) compression never slows rsyslog: **open**; (4) ratios confirmed on a busy hour (`docs/measurements/2026-11-21-real-log-sample.md` section 7): **open**. **Owner, 2026-11-25:** keep writing `raw_message` until D-08 is settled. No v3 change now |
| D-21 | ✅ **Answered 2026-11-21.** The session and port-block schema extension is accepted | Owner | — | Applied: ADR 0016, implemented in step 1.1 |
| D-22 | When a vendor logs no subscriber name, is a RADIUS/AAA join needed? | Owner | Later search accuracy | Out of scope for now |
| D-23 | Where do off-server backups go (NAS, another server, external storage)? | Owner / ISP ops | Go-live, restore test | None; required before production |
| D-24 | How long can the forward be down before backfill is required, and is 50 GB the right queue size? | Owner + engineering | Step 1.8 settings | 50 GB (about 25 min at 2 GB/min), then backfill from the archive **Owner, 2026-11-22:** keep 50 GB. **Step 1.8:** the disk queue did not absorb 2 GB/min on the test laptop, so the 25-minute figure is unproven until measured on the server (D-35). |
| D-25 | ✅ **Answered 2026-11-21.** Alert channels are **Email + Web UI** | Owner | — | Applied: email through `isp-monitor` from Step 1.10 (ADR 0022), tested with a local mail catcher; Web UI alerts in Phase 2 (`docs/spec/MONITORING_ALERTING_SPEC.md`) |
| D-26 | SMTP details: mail server host and port, TLS or STARTTLS, sender address, username, and recipients per group. The password is a secret and never goes in git | Owner (**pending**) | Real email delivery on the pilot and in production. Until then `isp-monitor` sends plain SMTP to a relay on loopback only (Step 1.10b4a), and the tests use a small mail catcher in the harness | Prefer the ISP's own mail server. A Gmail or Office 365 app password also works |
| D-27 | Approval to enforce L1/L2 on the production server | Owner | Final rollout only | Not enforced until unknown senders reach zero and a rollback command is ready |
| D-28 | `chrono` (RustSec: unmaintained) is still pulled in indirectly by `pbjson-types`, which handles proto3 JSON timestamps. Platform time logic uses `jiff` | Engineering | Nothing now; review before production | Keep tracking; replace `pbjson-types` or upgrade when it drops `chrono` |
| D-29 | ✅ **Decided 2026-11-25 (engineering, Step 1.9).** Yes. musl's default allocator gets slower as threads are added: on the real sample the worker's processing path ran at 79,113 lines/s on 1 thread, 70,323 on 4 and 52,586 on 8. With mimalloc it ran at 98,991, 378,691 and 614,821; glibc for reference 149,823, 573,356 and 719,322 (laptop, medians of 3). The static worker and writer now link mimalloc 0.1.52 (ADR 0021) | Engineering | — | Confirm on the pilot server (Step 1.12) |
| D-30 | **Sender IP for each of the 5 routers, and confirmation of each candidate NAT pool and subscriber range.** Archive lines hold no sender IP, so the private draft (`~/isp-samples/derived-inventory.yaml`) has placeholders | Owner / ISP network team | Real inventory; `admission.mode: enforce`; L1/L2 lists | Stay in monitor mode. Discover senders for 7+ days with a read-only capture on the server **Blocked on the network team; not a development blocker (owner, 2026-11-22).** |
| D-31 | Late window: how far behind its receive time may a record be and still be accepted? | Owner | Step 1.6 clock rule | 24 h, then `CLOCK_SKEW` quarantine |
| D-32 | ✅ **Resolved 2026-11-22 (ADR 0019).** A normal device keys by `device_id`. A busy router spreads per line over `partitioning.key_buckets`. On the real sample this cut the busiest partition from 83% to 13% | Engineering | — | Router A uses 96 buckets. Review after a full day of logs |
| D-33 | One router translates 606 sample lines to a **private** address. Is that address a legitimate NAT address? | ISP network team | That router's NAT pool | Left out of the pool, so these lines fail the NAT check **Blocked on the network team; not a development blocker (owner, 2026-11-22).** |
| D-34 | 8,308 sample lines on 4 routers have a **public source IP**. Are these static customers, infrastructure or a routing fault? | ISP network team | Subscriber ranges | Left out of the ranges. The lines are kept and flagged **Blocked on the network team; not a development blocker (owner, 2026-11-22).** |
| D-35 | **Real forward capacity.** The laptop's highest clean step was 2,400 MB/min for 22 s. 4 GB/min is **not** claimed | Owner + engineering | Go-live sizing, the queue's real outage time (D-24) | Measure on the pilot VM or server at 2 and 4 GB/min, sustained, in Step 1.12 |
| D-36 | **What restarts rsyslog on the log server?** Package updates, config management or cron jobs would bypass the pre-restart check and can lose up to 8,192 in-flight forward lines (the archive is not affected) | ISP ops | Applying the forward to production | List them before the pilot and make each one run `pre-restart-check.sh` |
| D-37 | ✅ **Decided 2026-11-25 (owner).** Keep the text reference from ADR 0020 as it is. In Parquet on the real sample it costs 8.9 bytes per row against 6.6 for `raw_message`, out of 22.0 in total, and 33.1 against 29.6 on unique fictional lines. A binary or shorter hash would save about 2 to 3 bytes per row on the real sample, which does not justify a format change. 80.7% of the real sample's lines repeat an earlier line, which is why both compress well | Owner | — | None |
| D-38 | **How is a total failure of the one server noticed?** A single server cannot report its own outage (`docs/spec/MONITORING_ALERTING_SPEC.md` section 3.2, ADR 0022). Options: (a) a daily heartbeat email from `isp-monitor`, so that a missing email is noticed by people; (b) a free external ping of the server's public address; (c) a second small machine that pings the server | Owner | Production alerting | Choose one or more before go-live; (a) can be built in Step 1.10b4 |
| D-39 | ✅ **Found and handled 2026-11-25 (engineering).** The Kafka-restart test stalled in about 1 of 6 runs. Cause: after a broker restart, librdkafka's `send_offsets_to_transaction` can block forever and ignore its 30-second timeout. The worker then neither errors nor progresses (seen: 721 records read, none committed, transaction `CompleteAbort` at the broker). Fix: a watchdog marks every worker Kafka call with a deadline. An overdue call ends the process, and systemd restarts it (`Restart=always`). The restarted worker resumes from the committed offsets, because output and offsets are one transaction (ADR 0021). Test: 10 of 10 Kafka restarts processed every record; the watchdog restarted the worker in 2 of them | Engineering | — | Check whether a newer librdkafka fixes the hang; the watchdog stays either way |
| D-40 | ✅ **Found and fixed 2026-11-26 (engineering), Step 1.10c2.** A caught-up reader of a transactional topic committed the offset after its last record. Each transaction ends in a commit marker that no reader receives, so that offset pointed at the marker. Once retention removed it, a restart found its offset gone and stopped. That was correct, never skipping silently, but it would never recover. It affected the quarantine store and, after 24 idle hours and a restart, the segment writer. Both now commit the consumer's position, which is past the markers. The pipeline end to end deletes both topics' records and restarts both | Engineering | — | Fixed; covered by the `quarantine-store` scenario |
## Missing inputs to collect

### Vendor samples (anonymize with `scripts/anonymize_mikrotik.py` or an equivalent, outside the repo)

| Needed | Why | Status |
|---|---|---|
| MikroTik: more lines across several hours and routers | 920,806 real lines measured (3 minutes, 5 routers, `docs/measurements/`) | **A full busy hour is still needed** |
| MikroTik **dstnat** (port-forward) lines | Exact RouterOS syntax unconfirmed; currently quarantined | Missing |
| MikroTik **ICMP** lines | Shape `proto ICMP (type T, code C)` only partly documented; fixture is synthetic | Missing |
| MikroTik **IPv6** firewall lines | Address/port notation unconfirmed | Missing |
| MikroTik non-`forward` chains (`srcnat`, `input`, `output`) | Grammar coverage | Missing |
| MikroTik lines from each RouterOS version in use | Format drift between versions | Missing |
| **BNG** NAT logs (vendor, platform, version, event model) | Phase 3 adapter. Syntax must not be invented | Missing |
| **Cisco** NAT/translation logs (model + IOS/IOS-XE/ASA version) | Phase 3 adapter. Syntax must not be invented | Missing |
| **Huawei** NAT logs (model + VRP version) | Phase 3 adapter | Missing |
| One raw minute file containing a router reboot or clock change | Clock-skew handling | Missing |

### Measurements and facts

| Needed | Used for |
|---|---|
| D-02 measurements (table in `docs/capacity-plan.md` section 6) | Sizing, Kafka retention, benchmarks |
| Router list: count per vendor/model/firmware, subscribers per router | Inventory, partitioning |
| Transport capabilities per router (UDP/TCP/TLS) | D-03 |
| Timezone and NTP configuration of routers | D-05 |
| Production server and pilot VM details | D-18 |
| Off-server backup target | D-23 |
| Sender IP, router name, NAT pools and subscriber ranges per router | D-30 |
| SMTP server details and alert email recipients per group (no password in any file) | D-26 |
| Legal retention requirement for CGNAT logs | D-04 |
