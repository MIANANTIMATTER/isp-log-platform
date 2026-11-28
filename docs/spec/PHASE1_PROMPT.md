# Phase 1 Prompt (v2): Durable Ingestion + MikroTik Parser + Segment Writer

> Put this file in the repo at `docs/spec/PHASE1_PROMPT.md` (replace the old one). In VS Code, tell the agent: *"Read docs/spec/PHASE1_PROMPT.md. Continue from the first step marked NEXT."*
> Phase 1 is done in **small steps**. The agent does **one step**, commits, pushes, reports, then **stops** for the owner's "go".
> **Updated 25 Nov 2026:** steps 1.0 to 1.9 are done. Steps 1.10 to 1.12 are split into small parts (about 40 minutes each).

---

You are building **Phase 1** of the ISP Log Management and CGNAT Search Platform.

Before writing any code in a new session, re-read:
- `docs/spec/ISP_Log_Platform_Spec_v1.0.md` (especially §4–§6, §8, §11, §15 Phase 1, §17.1)
- `docs/spec/MIKROTIK_LOG_FORMAT.md`, `docs/spec/VENDOR_LOG_FORMATS.md`
- `docs/spec/SOURCE_ADMISSION_POLICY.md`, `docs/spec/MONITORING_ALERTING_SPEC.md`, `docs/deployment/DEPLOYMENT_AUTOMATION_SPEC.md`
- `docs/deployment/single-server-plan.md`
- all ADRs in `docs/adr/` (latest: ADR 0021)
- the handoff note in `~/isp-handoff/` if one exists

## Confirmed decisions (owner)
- **Vendors:** MikroTik, BNG, Cisco, Huawei. All send **rsyslog text**. Phase 1 builds the **MikroTik adapter only**. The others come in Phase 3, from real samples.
- **Production:** **one Rocky Linux 9 server**, SELinux enforcing. It is the **same server** as the existing rsyslog, which listens on :514 and writes `<log-archive>/YYYY/MM/DD/HH/MM.log`.
- **Ingress path:** existing rsyslog → forward copy → `isp-forward` on `127.0.0.1:5514` (Rust; Vector was evaluated and not used) → Kafka → Rust. The existing rsyslog file writing must **never** be blocked or slowed.
- **Hardware (production):** about 50 TB NVMe on 4–5 empty disks (separate from the archive disk), 128 GB RAM. RAID undecided.
- **Admission:** only allowed routers (5 layers, monitor mode before enforce). 90-day retention planning. Forward queue 50 GB.
- **Key search fields:** NAT IP + NAT port + protocol + time, then destination, pppoe user, private IP:port, router.
- **Alerts:** Email + Web UI. Router-silence alert default 5 minutes per device, customizable.
- **Live routers:** tested ONLY at the very end (after the full system and UI are built), in shadow mode for 2–4 weeks via `deploy.sh --connect-logs`. Until then use replayed real logs, the generator, failure injection and the pilot Rocky VM. Real logs are never copied into the repo and never committed.
- **Kafka:** single node, KRaft mode. **PostgreSQL:** catalog and metadata only.
- **Dev machine:** WSL Ubuntu. **Target:** Rocky 9. Rust binaries are static musl builds.
- **License:** proprietary, `publish = false`.
- **Router timezone:** pending. The default is Asia/Karachi (UTC+5), configurable per device.
- **D-20 (updated 25 Nov 2026):** the **target** is Parquet **without `raw_message`**, where each row carries only `raw_archive_ref` (`rsyslog-archive:v1:<file>:sha256:<hash>`) to the compressed archive. **Transition rule:** `raw_message` is still written today and stays until all four conditions are met: (1) exact-byte retrieval proven (done, 20,000 of 20,000); (2) D-08 archive checksums, backup and retention settled (open, owner item); (3) compression never slows rsyslog (open); (4) ratios confirmed on a busy hour (open). Removal is then a small segment format v3 change (column left empty) with an ADR note and tests. Do not remove it before the owner says so.
- **D-13:** rsyslog repeat reduction is left as is. **D-24:** keep the 50 GB forward queue.

## Working rules (in addition to spec §17.1)
1. **One step at a time.** At the start of a step, state its scope, the files you will touch, the risks, and the acceptance tests. At the end, run `make check` and the tests, commit (`feat(phase1.N): ...`), push, and report. Then **stop and wait for the owner's "go"**.
2. **Time limit: no step is longer than about 40 minutes of work.** If a step is turning out bigger, stop, tell the owner, and split it. Do not run a single prompt for hours.
3. **Test profile:** use the **quick** profile at the end of every whole step. **Per part (owner, 29 Nov 2026):** if a part changes only tests, scripts or docs, run `make check` and only the new or changed scenarios, not the whole profile. If a part changes product code, run the whole quick profile for it. The whole quick profile and the forward quick suite run at the end of each whole step. **Time-saving rule (owner, 28 Nov 2026):** the **full-size suite runs only once, at the end of Phase 1** (Step 1.12e, before the pilot acceptance), not at the end of each step. Steps 1.10 and 1.11 finish with the quick profile, `make check`, the leak scan and CI. Run the full-size suite earlier only if a change could affect behaviour at large sizes (batching, memory limits, queue sizes, Kafka settings) and say why.
4. **Long commands:** nothing over 10 minutes in the foreground. Run long commands in the background and tell the owner what you are waiting for.
5. Every step leaves the repo buildable, with tests passing and docs updated. One commit and one push per part.
   **CI rule (owner, 26 Nov 2026):** do not wait for CI after each part. Test each part **locally**: unit tests, `make check`, the quick profile and the leak scan, all green before the commit. Push every part as a backup, with `[skip ci]` in the commit message, and ask for the owner's "go" on the next part without waiting for CI. **CI runs and must be green only at the end of a whole step** (1.10, 1.11, 1.12): the last commit of that step has no `[skip ci]`. The owner's "go" for the next whole step needs that green CI. If CI fails, fix it before anything else, and report what the local tests missed.
6. Bounded everything: channels, batches, memory, message size. No `unwrap()` on input data. Malformed input goes to quarantine and never panics.
7. **Never deduplicate by content.** Identical lines with different ingest ids are separate events. Only an exact repeated ingest id is dropped (retry safety). `message repeated N times` gives `repeat_count = N`.
8. Use real samples only after they are anonymized. Never commit real IPs, pppoe names or MACs. Run the leak scan before every commit.
9. **Honest numbers:** measure, then report. Laptop numbers are not server numbers. Never claim a rate you did not measure.
10. Each step adds its metrics/counters, a config example, and rollback notes where relevant.
11. Any change to the schema or segment format needs an ADR plus tests.
12. **Never delete** user data, real samples or test evidence. Test runs remove only the throwaway containers they created.

---

## Status

| Step | Scope | Status |
|---|---|---|
| 1.0 | Phase 0 gate | ✅ done |
| 1.1 | Canonical schema crate | ✅ done |
| 1.2 | Parser core + MikroTik adapter | ✅ done |
| 1.3 | `isp-parse` offline CLI | ✅ done |
| 1.4 | Segment writer (library + CLI) | ✅ done |
| 1.5 | PostgreSQL catalog | ✅ done |
| 1.6 | Device inventory + admission | ✅ done |
| 1.7 | Kafka topics + ingest envelope | ✅ done |
| 1.8 | rsyslog forward + `isp-forward` receiver | ✅ done, CI green |
| 1.9 | `ingest-worker`, `segment-writer` service, reconciliation, `verify-raw` | ✅ built and tested (commit 536983e); CI green pending. Next step needs owner "go" |
| 1.10a–e | Metrics, alerts, quarantine store, throughput, range reconciliation | **NEXT** |
| 1.11a–b | Failure tests and end-to-end acceptance | pending |
| 1.12a–e | Rocky 9 pilot packaging and deploy | pending |

---

## Steps 1.0 to 1.9 (completed; kept for reference)

- **1.0** Phase 0 gate, gap list, ADRs for single-host production and dev infrastructure.
- **1.1** `crates/common`: prost types, validation, `buf lint` + `buf breaking`.
- **1.2** `parser-core` + `parser-mikrotik`: token-based parser, golden and malformed fixtures, proptest, fuzz, benchmark.
- **1.3** `isp-parse` offline CLI; `docs/runbooks/measure-real-logs.md`.
- **1.4** `segment-writer` library + CLI: Parquet + Zstd, atomic publish, SHA-256. Segment format v2 sorts by (public_ip, public_port, protocol, event_time_utc).
- **1.5** Catalog migrations 0001–0003 (segments, checkpoints), startup reconciliation. Never auto-delete evidence.
- **1.6** `devices.yaml` + JSON Schema, loaded into the catalog, 5-layer admission, 21 quarantine reasons, AT-01.
- **1.7** Kafka topics `raw.syslog`, `normalized.events`, `quarantine.events`; idempotent producer, `acks=all`.
- **1.8** `isp-forward` receiver, rsyslog forward config with its own disk queue, sender allowlists, e2e harness. Ingest id (rsyslog UUID) for at-least-once safety. Known limit: an rsyslog restart can lose up to 8,192 in-flight forward lines unless `pre-restart-check.sh` passes (the archive is unaffected; the audit detects it).
- **1.9** `isp-ingest-worker` (Kafka transaction for output + offsets, identity from the inventory, exact-id dedupe, mimalloc), `isp-segment-writer` service (catalog checkpoints, `.superseded/`, pause on low disk), `reconcile` and `verify-raw` commands. ADR 0021. Open: throughput is about 41% of the 2 GB/min target on a laptop (addressed in 1.10d). D-37 closed: keep `raw_message` until D-08 is settled, then drop it (see D-20 above).

---

## Step 1.10: Metrics, alerts, quarantine store, throughput, reconciliation (split into 5 parts)

### 1.10a: Metrics and health endpoints
- **No Prometheus, Alertmanager or Grafana (owner decision, 25 Nov 2026).** Monitoring is built into our own platform and UI.
- Every service exposes `/metrics` (plain text, simple `name{labels} value` lines, read only by our own `isp-monitor`, never by an external server), `/health` and `/ready`: `isp-forward`, `isp-ingest-worker`, `isp-segment-writer`.
- Counters/gauges: received, accepted, parsed, quarantined (by reason), committed, segments published, bytes in/out, consumer lag, disk free, per-device lines (`isp_device_lines_total`).
- Tests: endpoints respond; counters move when lines flow. Quick profile only.

### 1.10b: `isp-monitor`, alert rules and Email
- New small service **`isp-monitor`** (Rust): scrapes the services' `/metrics` and the catalog every 15 s, reads host disk space and SMART health itself, stores history in PostgreSQL (downsampled, bounded retention), and evaluates alert rules written in `configs/alert-rules.yaml` (validated by JSON Schema). Rules: **DeviceSilent** (default 5 minutes per device, customizable in `devices.yaml`), PipelineDown, consumer lag, disk (platform and archive), quarantine spike, NAT-pool mismatch, unknown sender.
- Alert lifecycle in the catalog: firing, resolved, acknowledged, silenced, with de-duplication and repeat interval. Channels: **Email** and the **Web UI alerts page** (Phase 2; until then a CLI and a JSON API `isp-monitor` exposes). SMTP details are owner item D-26: use placeholders and a root-owned secret file, never commit credentials.
- Tests: rule-file validation; rule unit tests with fake metric series (DeviceSilent fires after 5 min and resolves; disk; lag; quarantine spike); a test email is sent to a local mail container. `isp-monitor` itself is watched by a systemd watchdog and an independent "monitor is alive" check in `deploy/status.sh`.

### 1.10c: Durable quarantine store and replay
- Quarantined lines are kept beyond the 168-hour Kafka retention (durable files + catalog rows, never auto-deleted).
- Replay command for `NO_PARSER` (and other replayable reasons) after a parser or inventory fix.
- Tests: quarantine survives a Kafka retention expiry simulation; a replayed line reaches Parquet exactly once.

### 1.10d: Throughput fix
- Overlap parsing with the Kafka transaction commit (pipeline the batches) in the worker; check writer shards.
- Measure **before and after** on the same real sample and the generator, with thread/shard/partition counts.
- Compare with the required rates: about 121,700 lines/s (2 GB/min at 274 bytes per line) and about 243,000 (4 GB/min). Report honestly.

### 1.10e: Range reconciliation report and docs
- Command: for a time range, archive lines = parsed + quarantined + counted discards + still queued, with **0 unexplained**; lift the 20 million record cap or document it.
- Update docs: runbook, ADR if needed, Phase plan.
- Quick profile, `make check`, leak scan, CI. (The full-size suite is deferred to 1.12e, working rule 3.)

**Each part:** one commit (`feat(phase1.10a): ...`), push, short report, **stop for the owner's "go"**.

---

## Step 1.11: Failure tests and end-to-end acceptance (2 parts)

Most worker/writer/Kafka/PostgreSQL/disk-full failure tests already exist from 1.9. This step fills the gaps.

### 1.11a: Remaining failure scenarios
- rsyslog restart with and without `pre-restart-check.sh`, forward queue full, forward-queue replay after a long outage, clock skew bursts, oversized and binary lines, a router sending garbage, NAT-pool mismatch storm.
- Required behaviour is spec §11.3: never silent loss, no partial segment is ever searchable.

### 1.11b: End-to-end acceptance
- E2E: fixture replay and the real sample → Parquet + catalog, counters reconcile exactly, 20,000 of 20,000 sampled rows retrievable byte for byte.
- Acceptance table (spec §15 Phase 1): pass/fail with evidence. Quick profile, `make check`, leak scan and CI. (The full-size suite is deferred to 1.12e, working rule 3.)

---

## Step 1.12: Rocky 9 pilot packaging (5 parts)

### 1.12a: systemd, SELinux, firewalld
- Hardened systemd units (`MemoryMax`, `CPUQuota`, priority rsyslog > ingestion > search), SELinux file contexts and `semanage port`, firewalld rules (internal ports on localhost, 514 from the router ipset only; monitor mode first). SELinux is never disabled.

### 1.12b: RPM packaging
- RPMs for `isp-forward`, `isp-ingest-worker`, `isp-segment-writer`, CLIs. Install and uninstall cleanly on a Rocky 9 container.

### 1.12c: Ansible roles and `deploy.sh` stages 0–5 and 7
- Per `DEPLOYMENT_AUTOMATION_SPEC.md`: preflight, backup, dependencies (pinned), configure, start in order, health and self-test, report. `--dry-run`, idempotent, `status.sh`.

### 1.12d: `--connect-logs`, rollback
- Stage 6 on the **pilot** with a local rsyslog fed by replayed files: typed confirmation, 120 s watchdog, automatic rollback of the forward. `rollback.sh` for versions and for `--disconnect-logs`.

### 1.12e: Pilot runbooks and Phase 1 acceptance
- `docs/runbooks/pilot-install.md`, `rollback.md`. Molecule test on a Rocky 9 VM/container. Phase 1 acceptance table with pass/fail and evidence. Run the **full-size suite once** (the only time in Phase 1, working rule 3). Then **stop**. Phase 2 needs the owner's approval.

---

## Deferred (owner items, not blocking the next steps)
- D-18: CPU, RAID, network of the production server.
- D-30, D-33, D-34: network team answers (sender IPs, real NAT pools, private NAT IP, public source IPs, router A dominant flow). Until D-30 is answered, NAT-pool mismatches against the derived inventory are expected.
- **D-08: archive backup, checksums and retention for `<log-archive>` (blocks removing `raw_message` from Parquet).**
- D-26: SMTP details. D-23: backup location. D-35: pilot VM capacity. D-36: list of what restarts rsyslog. D-05: router timezone.
- Samples for BNG, Cisco and Huawei (Phase 3).

---

**Start now with the first step marked NEXT (1.10a only).** Confirm CI is green on the latest commit first. Report and wait for the owner's "go".
