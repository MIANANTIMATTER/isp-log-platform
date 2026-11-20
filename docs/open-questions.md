# Open questions and missing inputs

Status at the end of Phase 0. D-01 to D-10 come from spec section 17; D-11 onward were found in
Phase 0. "Owner" means who must answer. Each item gets an ADR (or an ADR update) when resolved.

## Decisions

| ID | Question | Owner | Blocks | Proposed default (until answered) |
|---|---|---|---|---|
| D-01 | Which vendors, models, firmware and log families must be supported first? | ISP network team | Parser support matrix; Phase 3 adapters | MikroTik RouterOS 7 firewall NAT logs only (real samples exist). Cisco and Huawei wait for anonymized samples |
| D-02 | Real input rate: average, busy-hour and burst MB/s and EPS (spec says both 2 and 4 GB/min) | Project owner (**measuring now**) | Hardware sizing, Kafka retention size, partition count, benchmark targets | **Pending measurement.** Plan with both scenarios (`docs/capacity-plan.md`) |
| D-03 | Transport per router: TCP, TLS or UDP? Can the deployed RouterOS versions send TCP/TLS syslog? | ISP network team | Ingest design, spoofing risk (T1), loss guarantees | UDP/514 for MikroTik (documented residual risk); TCP/TLS wherever a device supports it |
| D-04 | Retention for normalized data, exports and audit; legal/regulatory requirement for CGNAT records | Owner + legal/compliance | Storage size, deletion jobs, export policy | 90 days normalized (planning assumption), audit 365 days |
| D-05 | Router clock timezone and precision; are routers NTP-synchronized? | ISP network team | Correct `event_time_utc` for every RFC 3164 record | **Asia/Karachi (UTC+5), documented default, not final** (ADR 0009); second precision |
| D-06 | Search SLA (p95/p99) and concurrency | Owner | Phase 2 acceptance | Set after the Phase 2 prototype benchmark |
| D-07 | RPO/RTO and failure domains for production | Owner + ISP ops | HA topology, backup design | Single-host dev only; no production promise until agreed |
| D-08 | Raw-archive retention: same as normalized or separate? | Owner + legal | Storage size, reprocessing ability | Same as normalized (90 days); separate access policy |
| D-09 | Segment window (1/5/15 min) and file-size target | Engineering (benchmark) | Writer tuning | 5 minutes; 384 MiB target within 256-512 MiB (ADR 0007) |
| D-10 | Sidecar index structure | Engineering (benchmark, Phase 2) | Search latency | Open (ADR 0012) |
| D-11 | ✅ **Answered 2026-11-20.** The header hostname (e.g. `SITE_ALPHA-CCR-0001`, anonymized) is a name the ISP assigned itself and is not needed. The router is identified by the router name in the tag. | Owner | — | Applied: `syslog_hostname` removed from the schema (field 26 reserved) and from the inventory; device = (source, router name in tag). This overrides the `relay_host` field in `MIKROTIK_LOG_FORMAT.md` section 1 |
| D-12 | ✅ **Answered 2026-11-20.** Phase 1 is developed and tested on **log files** (rsyslog archive format). **Live syslog is tested only after the system is complete.** | Owner | — | Applied: Phase 1 starts with a file-archive reader (`file:` ingest refs, ADR 0008); the live collector is the last Phase 1 step (`docs/phase-plan.md`) |
| D-13 | rsyslog repeat suppression (`$RepeatedMsgReduction`) is on and collapses real events into "message repeated N times". Turn it off? | ISP ops | Evidence completeness (N-1 events lose their own record) | **Turn it off.** Meanwhile keep one record with `repeat_count = N` (never N fake rows) |
| D-14 | Who may see `subscriber_ref` (PPPoE usernames) and full NAT mappings? Masking in UI and exports? | Owner + legal | Role design (Phase 2), export format | Investigator/exporter role only; masked for viewer role |
| D-15 | Is hairpin/loop traffic (source = NAT = destination) needed in search results? | Owner / investigators | Storage volume | Keep and flag `HAIRPIN`; filter only in UI if asked |
| D-16 | Schema registry product (Buf Schema Registry, Apicurio, Confluent-compatible, or git tags only) | Engineering | Phase 1 step 5 | Git-tagged `proto/` module + `schema_version` field until a registry is chosen |
| D-17 | Local Kafka/PostgreSQL for development and integration tests: is Docker (or Podman) allowed in Phase 1? | Owner | Phase 1 integration tests | Allow a single-node dev Kafka + PostgreSQL in containers, dev only |
| D-18 | Hardware inventory for the pilot (CPU, RAM, disks, network) | ISP ops | Benchmarks and capacity validation (spec 13) | None; required before Phase 1 performance work |
| D-19 | Which IP-representation choice is accepted: canonical text in the contract + 16-byte binary in storage? | Owner (review) | ADR 0004/0005 acceptance | As documented in `docs/schema/canonical-v1.md` section 3 |

## Missing inputs to collect

### Vendor samples (anonymize with `scripts/anonymize_mikrotik.py` or an equivalent, outside the repo)

| Needed | Why | Status |
|---|---|---|
| MikroTik: more lines across several hours and routers | Only 40 real lines so far (2 minutes, 4 routers) | **~500 MB promised by the owner (2026-11-21)** |
| MikroTik **dstnat** (port-forward) lines | Exact RouterOS syntax unconfirmed; currently quarantined | Missing |
| MikroTik **ICMP** lines | Shape `proto ICMP (type T, code C)` only partly documented; fixture is synthetic | Missing |
| MikroTik **IPv6** firewall lines | Address/port notation unconfirmed | Missing |
| MikroTik non-`forward` chains (`srcnat`, `input`, `output`) | Grammar coverage | Missing |
| MikroTik lines from each RouterOS version in use | Format drift between versions | Missing |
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
| Pilot hardware inventory | D-18 |
| Legal retention requirement for CGNAT logs | D-04 |
