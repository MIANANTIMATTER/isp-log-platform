# Phase plan

Source: spec section 15. Work proceeds one approved phase at a time; every phase ends with a
buildable milestone, tests, documentation, a demo and an acceptance review. Moving to the next phase
needs explicit owner approval.

## Phase 0: requirements freeze and repository foundation (current)

| Deliverable | Exit criterion (spec 15) | Evidence |
|---|---|---|
| Sample corpus | Each supported format has representative fixtures | **Partial:** `tests/fixtures/` (30 fixtures, 49 lines), `manifest.yaml` lists gaps; larger real corpus pending |
| Canonical schema v1 | Fields, types, nullability, time and compatibility reviewed | `proto/canonical/v1/event.proto`, `docs/schema/canonical-v1.md`; **owner review pending**; session/port-block extension proposed (ADR 0016) |
| Repo skeleton + CI | Reproducible build, test and lint | `make check` passes locally and from a clean copy; **GitHub CI not run yet** (no remote) |
| Capacity plan | Method to measure average, peak, EPS and storage documented | `docs/capacity-plan.md`; numbers pending D-02 |

## Phase 1: durable ingestion, MikroTik parser and segment writer

Authoritative step text: [`docs/spec/PHASE1_PROMPT.md`](spec/PHASE1_PROMPT.md). One step at a time:
each step ends with `make check`, a `feat(phase1.N): ...` commit, a report, and a stop for the
owner's "go". Target: one Rocky Linux 9 server (ADR 0014). Development and testing use replayed log
files; live traffic is connected only after the system is complete and then runs in shadow mode.

| Step | Scope | Gate items assigned from Step 1.0 |
|---|---|---|
| 1.0 ✅ | Phase 0 gate, gap list, ADRs 0014-0016 | Done |
| 1.1 ✅ | Schema crate: shared validation, round-trip tests | Done: ADR 0016 implemented; raw-evidence rule relaxed; source-admission quarantine reasons and `SRC_RANGE_UNEXPECTED` flag added |
| 1.2 ✅ | `parser-core` + `parser-mikrotik` (pure library), proptest, fuzz, benchmark | Done: all golden fixtures reproduced; pinned nightly used for fuzzing only |
| 1.3 ✅ | `isp-parse` offline CLI + real-log runbook | Done: mixed-router files resolved by name; static musl binary verified on Rocky Linux 9.9 |
| 1.4 ✅ | Segment writer: Parquet + Zstd, safe publication, late data | Done: static binaries verified on Rocky Linux 9.9; real compression measured; D-20 accepted |
| 1.5 ✅ | PostgreSQL catalog and reconciliation | Done: migrations, least-privilege roles, registration after publication, reconciliation that never deletes (ADR 0017); verified on Rocky Linux 9.9 |
| 1.6 ✅ | Device inventory, controlled reload (AT-01), **source admission L3-L5**, monitoring fields | Load `admission` (`nat_pools`, `subscriber_ranges`, `reported_name`, clock skew); inventory `monitoring:` fields with JSON Schema and defaults; monitor and enforce modes; `ingest.late_window_seconds`; **a test for every quarantine reason**; admission fixtures; sender-discovery runbook; real inventory stays git-ignored |
| 1.7 ✅ | Kafka topics, ingest envelope, single-node durability ADR | Done: topic ID in `event_id`, measured 1-second flush, per-line keys for busy routers (D-32), real log replayed byte-for-byte (ADR 0019) |
| 1.8 ✅ | rsyslog forward, `isp-forward` receiver and sender allowlists (not applied to production) | Done (ADR 0020): `omhttp` to `isp-forward` chosen over Vector, `omkafka` and RELP from measurements; forward carries `fromhost-ip`, receive time and a unique ingest id; two-stage queue protects the archive; port 5514 restricted; discards counted; reconciliation closes to 0 unexplained and lists missing ranges; L1/L2 allowlists generated in monitor mode (not applied); per-source counters and last-seen; `impstats`; archive reference defined (D-20); real sample byte-identical. Laptop peak 2,400 MB/min, **4 GB/min not claimed** |
| 1.9 ✅ | `isp-ingest-worker` and `isp-segment-writer`, offsets after durable output | Done (ADR 0021): output and offsets in one Kafka transaction; identity re-resolved from the inventory; repeated ingest ids dropped by id only; segment format v2 sorted by NAT IP, port, protocol and time; segments and offsets in one PostgreSQL transaction; overlapping replays detected by position; uncommitted work moved aside, never deleted; free-space backpressure; reconciliation and exact-byte retrieval commands; mimalloc linked into the static worker and writer (D-29). Real sample: 0 unexplained, 20,000 of 20,000 rows retrieved exactly; `raw_message` is still written until D-08 is settled (D-20), and the reference stays as it is (D-37). **Laptop throughput about 50,000 lines/s, below 2 GB/min** |
| 1.10 | Metrics, health, reconciliation report, **`isp-monitor` and email alerts** (ADR 0022 replaced the planned Prometheus and Alertmanager) | **1.10a ✅ `/metrics`, `/health` and `/ready` on `isp-forward`, the worker and the writer (`docs/runbooks/metrics.md`)**; **1.10b1 ✅ `isp-monitor` collector (ADR 0022: no Prometheus, Alertmanager or Grafana); 1.10b2a ✅ rules file and the eight built-in checks; 1.10b2b1 ✅ alert lifecycle (pending, firing, resolved, repeat); 1.10b2b2 ✅ acknowledge, silence, inhibition and grouping; 1.10b3a ✅ alert history in PostgreSQL; 1.10b3b1 ✅ samples, 48 hours; 1.10b3b2 ✅ one-minute summaries, 30 days; 1.10b4a ✅ email to a loopback relay; 1.10b4b1 ✅ CLI, API, acknowledge and silence; 1.10b4b2 ✅ controlled rules reload; 1.10b4c ✅ systemd watchdog, started email, `status.sh`**; 1.10b to 1.10e in `docs/spec/PHASE1_PROMPT.md`; **Durable quarantine store and replay of `NO_PARSER` records (ADR 0023: 1.10c1 ✅ file format and catalog; 1.10c2 ✅ store service; 1.10c3 ✅ listing, export and reconcile; 1.10c4 ✅ replay); continuous pipeline reconciliation (ADR 0021)**; **Throughput (1.10d1 ✅ baseline profile; 1.10d2 ✅ pipelined worker, ADR 0021 decision 16, `docs/measurements/2026-11-27-worker-pipeline.md`; 1.10d3 ✅ lz4, two worker processes, 8 threads and 4 writer shards measured: 121,700 lines/s not reached on the laptop)**; **Range reconciliation (ADR 0024: 1.10e1 ✅ segment receive-time bounds, migration 10; 1.10e2 ✅ the `reconcile-range` command; 1.10e3 ✅ e2e scenario `range`, docs and CI; the full-size suite is deferred to 1.12e by the owner's rule)**; **Production-scale forward reconciliation and backfill of the missing line ranges (ADR 0020)**; Detect gaps against the archive and backfill them; alert before consumer lag reaches Kafka retention; all pipeline metrics; `admission_*` counters and alerts; **DeviceSilent, PipelineDown, disk and service rules** tested with `promtool test rules`; **email** tested against a local mail catcher (Mailpit) |
| 1.11 | End-to-end and failure tests: **1.11a1 ✅ hostile input from known routers (clock-skew burst, NAT-pool storm and its alert, garbage, binary and oversized lines); found and fixed: the quarantine store stopped on reasons with digits (migration 11, ADR 0023 note)**; **1.11a2 ✅ long forward-queue outage, replayed from rsyslog's disk queue with `PipelineDown` fired and resolved, and the spec §11.3 coverage table (`docs/failure-coverage.md`)**; **1.11b ✅ end-to-end acceptance: golden fixtures through the whole pipeline, the real sample in both modes (0 unexplained, 20,000 of 20,000 rows byte for byte), and the Phase 1 acceptance table (`docs/acceptance/phase1.md`)** | Single-node fault model |
| 1.12 | Rocky 9 pilot packaging, acceptance table | **1.12a1 ✅ systemd priority (rsyslog > ingestion > search), caps and more hardening, checked with `systemd-analyze` (exposure 3.1 to 1.4, ADR 0025); the three deployment specs copied in**; **1.12a2 ✅ SELinux module `isp_platform` (data and secret types, file contexts) with install and remove scripts that never disable SELinux, checked against the targeted policy; the internal-port check**; **1.12b ✅ RPMs: six packages from the tested static binaries, install and uninstall clean in a Rocky 9 container, nothing enabled by installing (ADR 0026)**; **1.12c1 ✅ `deploy.sh` and the Ansible playbook run on the server (ADR 0027): stage 0 preflight blocks every bad host the spec names, `--dry-run`, stage 1 backup, stage 7 report**; 1.12c2 dependencies and configuration; 1.12c3 start in order and the smoke test; 1.12d and 1.12e in `docs/spec/PHASE1_PROMPT.md`; **Overlap the worker's parsing with its Kafka commit, then measure the worker and writers on the pilot (ADR 0021)**; **Measure real forward capacity against 2 and 4 GB/min (D-35)**; SELinux, firewalld, systemd limits proven on a pilot VM; **L1/L2 enforcement and rollback rehearsed on the pilot only**; node_exporter, smartctl/RAID exporter, postgres_exporter, systemd units; dead-man's switch |

### Real-log checkpoint

First sample measured: [`measurements/2026-11-21-real-log-sample.md`](measurements/2026-11-21-real-log-sample.md). Parser 0.2.0 handles
99.967% of its lines, and the rest are correctly quarantined. A full busy hour is still needed for
D-02 and to confirm the storage ratios. D-20 is accepted (2026-11-22), and D-32
(Kafka partition key) must be settled in Step 1.7.

### Source admission (owner requirement)

[`docs/spec/SOURCE_ADMISSION_POLICY.md`](spec/SOURCE_ADMISSION_POLICY.md), ADR 0010 rules 9-10.

- **Step 1.1:** the new quarantine reasons and flag in the schema (done).
- **Step 1.6:** L3 identity, L4 assigned-parser and L5 content checks. Acceptance: one test for
  **every** quarantine reason; a NAT IP outside the device's pools never reaches a searchable event;
  a source IP outside `subscriber_ranges` is kept and flagged; rate never drops traffic; adding or
  disabling a device needs no code change.
- **Golden fixtures stay parser-level.** Step 1.6 adds separate admission fixtures. For example,
  `mikrotik/event-time-in-future` remains a flagged parser output, and its admission result is
  `CLOCK_SKEW`.
- **Steps 1.8 and 1.12:** L1/L2 lists are generated from the inventory and rehearsed on the pilot VM.
- **Production enforcement order:** discover senders for 7+ days -> monitor mode -> enforce in the
  platform -> enforce L1/L2 last, only with owner approval and a rollback command ready.

### Monitoring, live logs and alerting (owner requirement)

[`docs/spec/MONITORING_ALERTING_SPEC.md`](spec/MONITORING_ALERTING_SPEC.md) section 6. Alert channels
are **Email + Web UI** (D-25). Until the Phase 2 UI exists, email is the only channel.

| Phase / step | Monitoring work |
|---|---|
| **1.6** | Inventory `monitoring:` fields, JSON Schema and defaults: silence threshold (default 5 min, 1-1440, per device), severity, notify groups, mute |
| **1.8** ✅ | `isp-forward` per-source-IP counters and last-seen; rsyslog `impstats`; forward discards and reconciliation counters |
| **1.9** ✅ | Worker and writer counters for every stage (records, outputs, quarantine by reason, repeated ids, sessions, checkpoints, overlap, disk pauses); pipeline reconciliation |
| **1.10** ✅ | All pipeline metrics; `isp-monitor` (ADR 0022): DeviceSilent, PipelineDown, disk and service alert rules, each unit-tested on fake data; email notifications tested against a local mail catcher |
| **1.12** ✅ | `isp-monitor`'s systemd unit with watchdog and the `status.sh` check; host checks read by `isp-monitor` itself (no exporters); proof on the pilot VM is open |
| **2.x** | Web UI Alerts page, bell and banner (active, history, acknowledge, mute; audited); `alert_events` history; Device Status; Live Logs; audited threshold editing; operations pages in our own UI (no Grafana) |
| **3.x** | Tuning, a runbook for every alert, backup alerts, rate-drop alerts |
| **Early win (optional)** | `isp-monitor` with only a read-only per-router silence counter on the server before the platform. **Needs owner approval** and never touches the archive |

- Acceptance tests are in section 7 of the spec. Each is run in the step that delivers the feature.
- Real email delivery needs the SMTP details (D-26). The SMTP password never goes in git.
- No Prometheus, Alertmanager, Grafana or exporters (owner, 25 Nov and 2 Dec 2026): `isp-monitor` (ADR 0022)
  does the monitoring and alerting, and every chart and status page is our own UI.

The consolidated view of the system and all phases is
[`docs/architecture/ISP_Log_Platform_Architecture_Phasewise.md`](architecture/ISP_Log_Platform_Architecture_Phasewise.md).
If it ever disagrees with this plan, this plan and the Phase 1 prompt win.

## Phase 2: CGNAT search, index and minimal API/UI

Catalog pruning; sidecar index prototype and benchmark (ADR 0012); DataFusion selective query; Go
API with auth, tenant authorization, validation, limits, audit and export lifecycle; minimal UI
(ADR 0013); tests for exact lookup, time tolerance, IPv4/IPv6, TCP/UDP, repeats and late arrivals.
Web UI monitoring from the owner requirement above: Alerts page, bell, banner, acknowledge, mute,
`alert_events` history, Device Status, Live Logs and operations pages in our own UI (no Grafana).

**The parts, their order and the working rules are in [`docs/spec/PHASE2_PROMPT.md`](spec/PHASE2_PROMPT.md).** The
design gate (2.0a, 2.0a2) is recorded in [`docs/phase2-design-gate.md`](phase2-design-gate.md), with the owner's
answers of 4 Dec 2026, the UI design direction (section 6) and two added parts: **2.0a3** (four UI mockups with
screenshots, before 2.0b) and **2.9a0** (the missing `isp-monitor` host checks and the heartbeat, before 2.9a).

**Search must exclude rows flagged `ADMISSION_WOULD_QUARANTINE` and prove it with a test (ADR 0018).**

Exit criteria (spec 15): accuracy (fixture searches return only the expected records), selective
reads measured, unauthenticated and cross-tenant access denied with audit written, CSV export
correct and bounded, numeric SLA agreed (D-06) and demonstrated on stated hardware.

## Phase 3: multi-vendor and production hardening

Cisco, Huawei and other adapters one at a time, each with real anonymized fixtures and a
compatibility matrix; retention automation; per-minute Zstd archive with checksums, only on closed files (D-20); alert tuning, a runbook for every alert, backup and rate-drop alerts; RBAC and access
reviews; credential and certificate rotation; automated backup/restore drills; a seven-day soak
with 100+ devices and end-to-end reconciliation (AT-11).

## Phase 4: scale-out and product-grade capabilities

Independent scaling of collectors, Kafka, parsers, writers and search; multi-site resilience; tenant
isolation hardening; SSO/MFA; rolling upgrades and DR; object-storage tiers after validation;
benchmark toward the long-term SRS target on documented hardware (not an initial guarantee).
