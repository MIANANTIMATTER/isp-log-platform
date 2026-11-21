<!-- Repository copy. Real subscriber names, router/host names, interface names, MAC and IP
     addresses and the log-server path were replaced on 2026-11-21 using the same deterministic
     mapping as tests/fixtures. Public IPs -> RFC 5737; subscriber 100.x pools outside 100.64/10
     -> RFC 2544 198.18.0.0/15. Line endings normalized to LF. -->

# Phase 1 Prompt: Durable Ingestion + MikroTik Parser + Segment Writer

> Put this file in the repo at `docs/spec/PHASE1_PROMPT.md`. In VS Code, tell the agent: *"Read docs/spec/PHASE1_PROMPT.md and start with Step 1.0."*
> Phase 1 is done in **small steps**. The agent does **one step**, commits, reports, then **stops** for your "go".

---

You are starting **Phase 1** of the ISP Log Management and CGNAT Search Platform.

Before writing any code, re-read:
- `docs/spec/ISP_Log_Platform_Spec_v1.0.md` (especially §4–§6, §8, §11, §15 Phase 1, §17.1)
- `docs/spec/MIKROTIK_LOG_FORMAT.md`
- `docs/spec/VENDOR_LOG_FORMATS.md`
- `docs/deployment/single-server-plan.md`
- all ADRs in `docs/adr/`

## Confirmed decisions (owner)
- **Vendors:** MikroTik, BNG, Cisco, Huawei. All send **rsyslog text**. Phase 1 builds the **MikroTik adapter only**. The others come in Phase 3, from real samples.
- **Production:** **one Rocky Linux 9 server**, SELinux enforcing. It is the **same server** as the existing rsyslog, which listens on :514 and writes `<log-archive>/YYYY/MM/DD/HH/MM.log`.
- **Ingress path:** existing rsyslog → forward copy → Vector on `127.0.0.1:5514` → Kafka → Rust. The existing rsyslog file writing must **never** be blocked or slowed.
- **Kafka:** single node, KRaft mode. **PostgreSQL:** catalog and metadata only.
- **Dev machine:** WSL Ubuntu. **Target:** Rocky 9. Build Rust binaries as **static musl** (`x86_64-unknown-linux-musl`) so they run on Rocky without glibc mismatches.
- **License:** proprietary, `publish = false`.
- **Router timezone:** pending. The default is Asia/Karachi (UTC+5), kept configurable per device.

## Working rules (in addition to spec §17.1)
1. **One step at a time.** At the start of a step, state its scope, the files you will touch, the risks, and the acceptance tests. At the end, run `make check` and the tests, commit (`feat(phase1.N): ...`), and report. Then **stop and wait for my "go"**.
2. Every step leaves the repo buildable, with tests passing and docs updated.
3. Bounded everything: channels, batches, memory, message size. No `unwrap()` on input data. Malformed input goes to quarantine and never panics.
4. Never deduplicate. Identical lines are separate events. `message repeated N times` gives `repeat_count = N`, kept as one row with N recorded.
5. Use real samples only after they are anonymized. Never commit real IPs, pppoe names or MACs.
6. Each step adds its metrics/counters, a config example, and rollback notes where relevant.
7. Any change to the schema or segment format needs an ADR plus tests.

---

## Step 1.0: Phase 0 gate (no code)
- Check the Phase 0 exit criteria (spec §15) against the repo: schema v1, ADRs, fixtures, configs, capacity plan, threat model, CI.
- List anything missing or weak. Confirm that the canonical schema covers MikroTik per-packet events **and** future per-session and port-block events (`VENDOR_LOG_FORMATS.md` §3).
- Add the ADRs **"Single-host production on Rocky Linux 9 (accepted risks)"** and **"Dev infrastructure for Kafka/PostgreSQL"**. The second one proposes how to run Kafka and Postgres locally for tests: Docker/Podman compose versus a native install, with pinned versions.
- Output: a gap list plus a fix plan. Fix small gaps in this step.

## Step 1.1: Canonical schema crate
- `crates/common`: Rust types generated from `proto/canonical/v1/event.proto` (prost), plus shared validation: IP family, ports 0–65535, protocol enums, time bounds.
- Tests: round-trip encode/decode; validation rejects bad values; `buf lint` and `buf breaking` run in CI.

## Step 1.2: Parser core + MikroTik adapter (pure library, no I/O)
- `crates/parser-core`: a `Parser` trait, a registry keyed by `parser_id`, and `ParseOutcome = Event | Quarantine{reason, raw}`. Includes message-size limits.
- `crates/parser-mikrotik`: a token-based parser, not one giant regex. It must handle every case in `MIKROTIK_LOG_FORMAT.md` §3: double spaces, optional `packet-mark`/`src-mac`, `<pppoe-name >` with a space, non-pppoe interfaces, `message repeated N times`, TCP flags, hairpin flag, missing year/timezone (year from the receive time, with year rollover).
- Tests: every golden fixture matches its expected JSON; every malformed fixture goes to quarantine with the correct reason; property tests (`proptest`); a `cargo fuzz` target that runs in CI for a short time.
- Benchmark (`criterion`): lines/sec per core.

## Step 1.3: `isp-parse` offline CLI
- A static binary: `isp-parse --device <id> --input <file> --out events.jsonl --quarantine q.jsonl`.
- It prints counts: `lines_read = parsed + quarantined`. They must always reconcile.
- Purpose: I copy the binary to the Rocky server and run it on **real minute files** (read-only) to measure parse rate, quarantine rate and unknown formats. Write `docs/runbooks/measure-real-logs.md` explaining exactly how. Include `scp` and the commands to run. It must never modify `<log-archive>`.

## Step 1.4: Segment writer (library + CLI)
- `crates/segment-writer`: canonical events → **Parquet + Zstd**. It supports a configurable event-time window (1/5/15 min), size-based rotation (target 256–512 MiB), a configurable Zstd level, and a bounded in-memory sort/batch.
- Safe publication (spec §6.4): temp path → flush + fsync → re-open and validate (row count, time bounds) → SHA-256 → atomic rename. Partial files are never visible.
- Late events: handled by allowed lateness plus late-data segments. Never discarded.
- CLI `isp-segment --input events.jsonl --out-dir ...` prints the compression ratio, file sizes, and rows per second.
- Purpose: measure the **real compression ratio** on the server. This answers the capacity question. Add it to the measurement runbook.
- Tests: written files are readable; time bounds are correct; a crash mid-write leaves only a temp file; the checksum matches.

## Step 1.5: PostgreSQL catalog
- `migrations/`: the tables `tenants, devices, parser_versions, segments, segment_ip_ranges, users, roles, search_audit` (identity only for now). Use least-privilege DB roles.
- The writer registers a segment **after** publication, in one transaction. Batch the writes; never write per event.
- Startup reconciliation: temp files, orphan files without a catalog row, and catalog rows without files are detected and reported or quarantined. Never auto-delete evidence.
- Tests: integration tests against a local Postgres (per the Step 1.0 ADR).

## Step 1.6: Device inventory
- `configs/devices.yaml` (validated by JSON Schema) is loaded into the `devices` table, with a controlled reload and a `config_version`.
- Source mapping: router identity / source IP → `device_id`, `tenant_id`, `parser_id`, timezone. Unknown devices are quarantined with reason `unknown_device`. Never guess.
- Test AT-01: add and disable a device without any code change.

## Step 1.7: Kafka topics + ingest envelope
- Topics: `raw.syslog`, `normalized.events`, `quarantine.events`. Document partitions, retention (sized for the single-server disk), and key strategy (device_id, avoiding hot partitions).
- Producer settings: `acks=all`, idempotent producer. The envelope carries receive_time, collector_id, source address, device_id, tenant_id and raw bytes.
- Write the ADR for single-node durability limits.

## Step 1.8: Vector collector config
- `deploy/vector/vector.yaml`: listen on `127.0.0.1:5514` TCP, attach the envelope, enrich device/tenant from a CSV generated from the inventory, and send to Kafka `raw.syslog` with acks. Use a bounded disk buffer.
- `deploy/rsyslog/90-forward-isp-platform.conf`: a forward with its own disk-assisted bounded queue, so it **never blocks the existing file writing**. Validate it with `rsyslogd -N1`. Not applied to production yet.
- Test: replay a fixture file through rsyslog → Vector → Kafka locally, and check the counts match.

## Step 1.9: `ingest-worker`
- `crates/ingest-worker`: consumes `raw.syslog`, then parser registry, then validation, then `normalized.events` or `quarantine.events`. The writer service consumes `normalized.events`, writes segments, and updates the catalog.
- **Offsets are committed only after the output is durably produced or written.** Idempotency key: topic + partition + offset. Never a payload hash.
- Bounded async pipeline with backpressure. Graceful shutdown.

## Step 1.10: Metrics, health, reconciliation
- Prometheus `/metrics` and `/health` `/ready` endpoints on every service. Counters: received, accepted, parsed, quarantined, committed, segments published, bytes in/out, consumer lag, disk free.
- A reconciliation report command: for a time range, rsyslog lines vs. Kafka vs. parsed + quarantined vs. rows in Parquet.

## Step 1.11: End-to-end and failure tests
- E2E: fixture replay → Parquet + catalog, with counters reconciling exactly.
- Failure tests: kill the worker mid-batch, kill the writer mid-file, restart Kafka, PostgreSQL down, disk full simulation. The required behaviour is spec §11.3. There is never silent loss, and no partial segment is ever searchable.

## Step 1.12: Rocky 9 pilot packaging
- systemd units (hardened, with `MemoryMax`/`CPUQuota`), SELinux notes/policy, firewalld rules (internal ports on localhost only), and a minimal Ansible playbook for a **pilot Rocky 9 VM**.
- `docs/runbooks/pilot-install.md` and `rollback.md`.
- Phase 1 acceptance table (spec §15 Phase 1), with pass/fail and evidence for each row. Then **stop**. Phase 2 needs my approval.

---

**Start now with Step 1.0 only.** Report and wait for my "go".
