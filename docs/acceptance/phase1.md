# Phase 1 acceptance (spec §15)

State on 2026-12-04, after Step 1.12e (the full-size suite) and the deployment parts 1.12a to 1.12d, on the
development laptop (8 vCPU) and in CI. **Laptop results are not server
results**: the pilot server repeats the measurements in Step 1.12. Every test uses fictional data in throwaway
containers, except the real sample, which stays read-only outside the repository, is sent only into memory-only
containers, and is reported as counts only.

Test suites: **unit** (`make check`), **catalog** (`crates/catalog/tests/postgres.rs`, PostgreSQL), **forward**
(`scripts/e2e_forward.py`, `make test-e2e`) and **pipeline** (`scripts/e2e_pipeline.py`, `make test-pipeline`).
Which test proves each failure behaviour: [failure coverage](../failure-coverage.md).

## Acceptance table

| Acceptance | Pass condition (spec §15, Phase 1) | Result | Evidence |
|---|---|---|---|
| Parser | Golden fixtures map expected fields; invalid records quarantined | **Pass** | Unit: `crates/parser-mikrotik/tests/golden.rs` checks every field of every golden fixture against its `.expected.json` (58 lines: 41 events, 17 quarantine records); `crates/common/tests/fixtures.rs` checks the expected files against the schema rules. Every one of the 21 quarantine reasons is produced through the worker's real path (`crates/ingest-worker/tests/admission.rs`). Pipeline `fixtures`: the 58 fixture lines through the whole pipeline, one output per archive line, all 40 rows byte for byte |
| No silent loss | Received, accepted, parsed, unparsed and committed counters reconcile | **Pass** | Every pipeline scenario ends with `reconcile` against the archive: 0 unexplained. Real sample, 920,806 lines, monitor and enforce mode: 0 unexplained, 0 records with more than one output. `reconcile-range` reconciles from durable stores, also after Kafka retention removed the data (`range`, ADR 0024) |
| Durability | Restart and worker-crash replay tests; broker policy documented | **Pass** | Pipeline `worker-kill`, `rebalance`, `kafka-restart`, `kafka-crash` (no loss; a stall is detected, see open items), `receiver-kill`, `long-outage`; forward `receiver-crash`, `kafka-down`, `rsyslog-restart`. Broker policy: ADR 0003, ADR 0019 (one broker, `acks=all`, the accepted single-host risk of ADR 0014) |
| Segments | Readable, compressed, checksummed, catalogued only after finalization | **Pass** | Unit: `crates/segment-writer/tests/roundtrip.rs` (Parquet with Zstd, footer bounds, manifest checksums). Catalog: `writer_registers_every_segment_after_publication`, `a_corrupt_file_is_caught_by_checksum_verification`. Segments and offsets commit in one PostgreSQL transaction (ADR 0021). Pipeline `hostile-input` runs `isp-catalog reconcile --verify-checksums`: clean |
| Recovery | An interrupted write is never searchable; orphan reconciliation works | **Pass** | Pipeline `writer-kill` (open files moved to `.superseded/`, never registered), `disk-full`, `write-failure`, `postgres-down`. Catalog: `a_crash_before_registration_is_recovered`, `reconciliation_reports_temp_and_orphan_files_and_never_deletes`, `reconciliation_never_registers_an_uncommitted_checkpoint` |
| Metrics | Ingress, parse, queue, write, disk and error metrics exposed | **Pass** | `/metrics`, `/health` and `/ready` on every service (Step 1.10a, [metrics reference](../runbooks/metrics.md)); pipeline `clean` checks that the required counters exist and move. `isp-monitor` alerts on them (ADR 0022); `device-silent`, `hostile-input` and `long-outage` see the alert emails |

## End-to-end results (Step 1.11b)

| Run | Lines | Outcome | Retrieval byte for byte |
|---|---:|---|---|
| Golden fixtures (`fixtures`) | 58 sent, 59 archive lines | 40 parsed, 19 quarantined, 0 unexplained | 40 of 40 rows |
| Real sample, monitor mode | 920,806 | 920,504 parsed, 302 quarantined (`UNKNOWN_DEVICE`), 0 unexplained | 20,000 of 20,000 sampled rows, all in their named minute file |
| Real sample, enforce mode | 920,806 | 919,898 parsed, 908 quarantined (302 `UNKNOWN_DEVICE`, 606 `NAT_POOL_MISMATCH`), 0 unexplained | 20,000 of 20,000 sampled rows, all in their named minute file |

- **Fixtures end to end differ from the golden reasons by design.** The golden tests give each line its own
  receive time and source address from `tests/fixtures/manifest.yaml`. End to end, the source follows the line's
  header, a line without a known router name comes from the unknown sender (`UNKNOWN_DEVICE`), and rsyslog splits
  the 9,267-byte `message-too-large` line into two pieces. Every archive line still has exactly one output.
- The real sample's 606 `NAT_POOL_MISMATCH` records in enforce mode come from the derived inventory's NAT pools,
  which are not confirmed by the owner (D-30). Monitor mode, the shipped default, keeps them searchable.

## Full-size suite (Step 1.12e, 4 Dec 2026)

The one full-size run of Phase 1 (working rule 3): **200,000 lines per scenario**, on the laptop, with static
binaries built at 34873f5 (no Rust code changed after it). 55 minutes in all.

| Suite | Scenarios | Result |
|---|---:|---|
| Pipeline, gate scenarios (`make test-pipeline`) | 18 | **18 of 18 passed** |
| Pipeline, crash and outage (`make test-pipeline-crash`, not a gate) | 3 | **3 of 3 passed** (`kafka-crash` drained) |
| Forward (`make test-e2e`, with the archive-impact and rate runs) | 24 | **24 of 24 passed** |

- **`forged envelope`:** another local user's connection blocked (1 packet denied by the firewall), a remote
  connection blocked, 5 of 5 malformed frames quarantined as invalid, 1 wrong router detected, 2 identical lines
  kept, 0 retried ids written again.
- **`archive impact`, six conditions at 200 MB/min** (forward off, healthy, receiver stalled, receiver down, Kafka
  down, queue full): the archive complete every time (about 200,300 lines each), 0 main-queue discards, input
  never delayed, p99 latency 6.1 to 7.6 ms, worst single line 22.2 ms (receiver stalled). With the forward's queue
  full, 196,326 forwarded lines were discarded and counted while the archive kept all 200,318: the designed
  behaviour, the forwarded copy is dropped and counted, never the archive.
- Raw results are outside the repository (`~/isp-handoff/phase-1.9/results/full-size-1.12e/`).

## Deployment (Step 1.12, `make test-deploy`, containers)

Fresh Rocky 9 containers with real mounts, rsyslog, PostgreSQL 18.7, Kafka 4.3.2 and the platform's RPMs; labelled
stand-ins only for systemd (`systemctl`), SELinux (offline policy store), firewalld (offline) and chronyd (ADR 0027).

- **1.12c3b:** 15 of 15 cases.
- **1.12d:** the last full suite 16 of 17 (the connect case failed on a false rollback by the watchdog's growth
  check, since fixed). After the fixes: healthy host, connect (refuse, connect, rerun, disconnect, forced
  rollback), version rollback (refused across a migration, done without one), and the watchdog case (healthy
  archive connects; an archive already quiet before the restart is not rolled back; an archive that stops after the
  restart is rolled back) all passed. The 12 negative preflight and artifact cases passed in that full suite; 1.12d
  did not change their paths. The watchdog's decisions are also unit-tested in `make check`.

## Phase 1 deliverables (spec §15)

| Deliverable | State | Where |
|---|---|---|
| Device inventory and trusted source-to-tenant mapping | Done | ADR 0010, ADR 0018; `configs/devices.example.yaml`; `isp-catalog load-inventory` |
| TCP collector first; UDP only where required; source allowlists | Done | ADR 0020 (rsyslog forward and `isp-forward`); forward `unknown`, `forged` |
| Kafka durable buffer with explicit ack, retention, partition and offset policy | Done | ADR 0003, ADR 0019 |
| Rust adapter for MikroTik; common validation and normalization | Done | `crates/parser-mikrotik`, `crates/parser-core`, `crates/common` |
| Unparsed and quarantine stream with raw payload, source and reason | Done, and kept durably | ADR 0023 (`isp-quarantine-store`, replay) |
| Bounded segment writer: Parquet and Zstd, window, rotation, checksum, atomic publication | Done | ADR 0005, ADR 0007, ADR 0021 |
| PostgreSQL metadata for devices, parsers, segments, IP metadata and audit identity | Done | ADR 0006, ADR 0017; migrations 1 to 12 |
| Reconciliation counters and health and metrics endpoints | Done | ADR 0021, ADR 0024; Step 1.10a |
| One-command deployment on Rocky 9: preflight, backup, pinned dependencies, configuration, ordered start, smoke test, connecting the logs, rollbacks, report | Done in containers; the pilot proves it under systemd | ADR 0025 to ADR 0028; `deploy/deploy.sh`, `deploy/rollback.sh`; `docs/runbooks/deploy.md` |

## Not yet met, or open

| Item | State |
|---|---|
| Throughput | Below 2 GB/min on the laptop: at most 94,538 lines/s against 121,700 needed (`docs/measurements/2026-11-27-worker-pipeline.md`). The pilot measures it (Step 1.12, D-35) |
| Restore against an RPO and RTO | Not tested; backups and an agreed RPO and RTO are needed (spec §11.4; the archive's backup is D-08) |
| Systemd, SELinux enforcing and a live firewalld | Every unit verifies, the SELinux modules install into the policy store offline and firewalld's configuration is applied offline; running under them is proven only on the pilot (ADR 0025, ADR 0027) |
| `repeated-ids` on CI effba0f | One test container stopped during the scenario's set-up; not reproduced; the harness now names a stopped container and why. Unexplained, watching (handoff) |
| `raw_message` in every row | Kept by the owner's decision until D-08 is settled (D-20) |
| **Kafka hard crash mid-transaction (accepted by the owner, 3 Dec 2026)** | Killing Kafka while the worker commits can leave the worker's offset commit unstable, so the worker stops until an operator acts (2 of the last 5 CI runs; 3 of 22 laptop runs at 2 CPUs per container; ADR 0021). No record was lost. Detected by `OffsetsUnstable`; runbook: ingest-pipeline.md section 7. **On the pilot, never on the production server:** kill Kafka hard under its real systemd unit during load; compare `transaction.version` 2 and 1; check recovery and exact reconcile; record the real stall rate |
| **Forwarded-copy discards during an outage on real disks (accepted by the owner, 3 Dec 2026)** | CI on 7a20e8b: rsyslog discarded and counted 69 forwarded lines during `long-outage`'s two-minute outage (the archive kept every line; not reproduced on the laptop; handoff). **On the pilot, never on the production server:** stop `isp-forward` for at least two minutes under real load and real disks with the production queue settings; record each queue's `discarded.full` and `discarded.nf`; the archive must keep every line and any discard must be counted and attributed by `reconcile-range` |
| Deployment smoke test on the pilot | Stage 5 is proven in containers (ADR 0028); on the pilot it runs under real systemd |
| **Rolling back across a catalog migration (accepted by the owner, 3 Dec 2026)** | `rollback.sh --to` refuses it: the catalog is forward-only and nothing restores a dump or rewinds committed offsets automatically. The manual procedure is in `docs/runbooks/deploy.md`, untested. **On the pilot:** rehearse it once with the owner, and record what had to be reconciled and backfilled |
| Stage 6 on the pilot | `--connect-logs`, the watchdog, the automatic rollback and `--disconnect-logs` are proven in containers (ADR 0027); on the pilot with real rsyslog, real routers' lines (the router-lines check on) and the restart gap measured |
| Repeated quarantine-store session failures | Visible as failures and lag; a dedicated alert is a candidate (ADR 0023, note from 1.11a1) |
