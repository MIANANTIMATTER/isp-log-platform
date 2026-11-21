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
| 1.4 | Segment writer: Parquet + Zstd, safe publication, late data | Measure compression with and without `raw_message` (D-20) |
| 1.5 | PostgreSQL catalog and reconciliation | Dev services per ADR 0015 |
| 1.6 | Device inventory, controlled reload (AT-01), **source admission L3-L5** | Load `admission` (`nat_pools`, `subscriber_ranges`, `reported_name`, clock skew); monitor and enforce modes; `ingest.late_window_seconds`; **a test for every quarantine reason**; admission fixtures; sender-discovery runbook; real inventory stays git-ignored |
| 1.7 | Kafka topics, ingest envelope, single-node durability ADR | Topic incarnation in `event_id`; measured flush policy |
| 1.8 | Vector config + rsyslog forward (not applied to production) | Forward carries `fromhost-ip` and receive time; port 5514 restricted to rsyslog; forward drops counted; **generate L1 ipset and L2 rsyslog allowlist from the inventory** (generated and tested, not applied) |
| 1.9 | `ingest-worker`, offsets after durable output | Benchmark the static binary's memory allocator (D-29) |
| 1.10 | Metrics, health, reconciliation report | Detect gaps against the archive and backfill them; `admission_*` counters and alerts |
| 1.11 | End-to-end and failure tests | Single-node fault model |
| 1.12 | Rocky 9 pilot packaging, acceptance table | SELinux, firewalld, systemd limits proven on a pilot VM; **L1/L2 enforcement and rollback rehearsed on the pilot only** |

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

## Phase 2: CGNAT search, index and minimal API/UI

Catalog pruning; sidecar index prototype and benchmark (ADR 0012); DataFusion selective query; Go
API with auth, tenant authorization, validation, limits, audit and export lifecycle; minimal UI
(ADR 0013); tests for exact lookup, time tolerance, IPv4/IPv6, TCP/UDP, repeats and late arrivals.

Exit criteria (spec 15): accuracy (fixture searches return only the expected records), selective
reads measured, unauthenticated and cross-tenant access denied with audit written, CSV export
correct and bounded, numeric SLA agreed (D-06) and demonstrated on stated hardware.

## Phase 3: multi-vendor and production hardening

Cisco, Huawei and other adapters one at a time, each with real anonymized fixtures and a
compatibility matrix; retention automation; dashboards, alerts and runbooks; RBAC and access
reviews; credential and certificate rotation; automated backup/restore drills; a seven-day soak
with 100+ devices and end-to-end reconciliation (AT-11).

## Phase 4: scale-out and product-grade capabilities

Independent scaling of collectors, Kafka, parsers, writers and search; multi-site resilience; tenant
isolation hardening; SSO/MFA; rolling upgrades and DR; object-storage tiers after validation;
benchmark toward the long-term SRS target on documented hardware (not an initial guarantee).
