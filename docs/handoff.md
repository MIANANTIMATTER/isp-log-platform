# Handoff: end of Phase 1, Step 1.11

**State on 2026-11-29.** Steps 1.9 to 1.11 are finished. Step 1.11 was done in parts 1.11a1, 1.11a2 and 1.11b.
The last commit of Step 1.11 runs CI, which must be green before the owner's "go" for Step 1.12 (working rule 5).
**Next is Step 1.12** (Rocky 9 pilot packaging, 5 parts), whose last part, 1.12e, also runs the full-size suite
once (working rule 3). The Phase 1 acceptance table is [`docs/acceptance/phase1.md`](acceptance/phase1.md).

**Tests per part (working rule 3, owner, 29 Nov 2026; also in `CLAUDE.md`).** A part that changes only tests,
scripts or docs runs `make check` and only its new or changed scenarios; a part that changes product code runs
the whole quick profile. 1.11a2 changed no product code: it ran `make check` (301 passed) and `long-outage` and
`hostile-input` (2 of 2). **The whole pipeline quick profile and the forward quick suite are deferred to 1.11b**
by this rule, where they run once before CI. A whole-profile run that had been chained after 1.11a2's `make
check` was stopped at its 10th scenario.

**Full-size suite deferred to 1.12e (owner's rule, 28 Nov 2026, working rule 3).** It runs only once in Phase 1,
at Step 1.12e before the pilot acceptance, not at the end of each step. Step 1.10 ended with the quick profile
(17 of 17), `make check` (300 passed), the leak scan and CI. A full-size run that had been chained after the
1.10e3 gates was stopped before it started.

> **Do not apply anything under `deploy/` to production** without the owner's approval. No production system
> or live router has been touched.

## Where things are

| Topic | Location |
|---|---|
| Worker, writer and segment format v2: decisions and numbers | [ADR 0021](adr/0021-ingest-worker-and-segment-writer-service.md) |
| Phase 1 acceptance table (spec §15) | [Acceptance](acceptance/phase1.md) |
| Which test proves each failure behaviour (spec §11.3) | [Failure coverage](failure-coverage.md) |
| Range reconciliation design (Step 1.10e) | [ADR 0024](adr/0024-range-reconciliation.md) |
| Run, reconcile, verify, recover, roll back | [Ingest pipeline runbook](runbooks/ingest-pipeline.md) |
| Measurements | [2026-11-25 ingest pipeline](measurements/2026-11-25-ingest-pipeline.md) |
| Metrics, `/health` and `/ready` of every service | [Metrics reference](runbooks/metrics.md) |
| `isp-monitor` and its alert rules | [ADR 0022](adr/0022-isp-monitor.md), [metrics reference](runbooks/metrics.md) section 3, `configs/alert-rules.example.yaml` |
| Forward path (Step 1.8) | [ADR 0020](adr/0020-forward-receiver-and-ingest-id.md), [forward runbook](runbooks/rsyslog-forward.md) |
| Owner decisions | [Open questions](open-questions.md): D-13, D-18, D-23, D-24, D-26, D-30, D-33 to D-36 open; D-20 and D-37 decided 2026-11-25 |
| Build and test commands | [Dev setup](dev-setup.md) |

## Most important open items

1. **Throughput is below 2 GB/min on the laptop (8 vCPU).** Best measured: 94,538 lines/s (worker, two
   processes, lz4, real sample) and 101,494 rows/s (writer, 4 shards), against 121,700 needed
   ([measurements](measurements/2026-11-27-worker-pipeline.md)). 8 threads do not help; the machine is
   saturated. lz4 about doubles `normalized.events` on disk. Two worker processes are a safety trade-off (ADR
   0021: the id memory is per process), so they need an owner decision. Measure on the pilot (Step 1.12, D-35).
2. **`raw_message` is still written** in every row, by the owner's decision, until D-08 (archive checksums,
   backup and retention) is settled. The target stays Parquet with `raw_archive_ref` only (D-20, D-37).
3. **Quarantine records are kept durably** by `isp-quarantine-store` (ADR 0023).
   - **Admins:** list and export them with `isp-catalog`.
   - **Reconcile:** it counts the store.
   - **Replay:** `isp-segment-writer quarantine-replay` puts them back through the worker after a fix, exactly
     once.
   - **Not replayed:** truncated originals wait for D-08.

## Next: Step 1.12

- **1.11a1 ✅** e2e scenario `hostile-input` in enforce mode: a clock-skew burst (CLOCK_SKEW), a NAT-pool storm
  (NAT_POOL_MISMATCH, with the `NatPoolMismatch` email), garbage, binary and oversized lines from known routers.
  Every line has one output, the range reconciles, nothing partial is searchable, raw retrieval is exact.
  **Found and fixed:** migration 8 refused reason names with digits, so the first `INVALID_UTF8` record stopped
  the quarantine store for good (migration 11, ADR 0023 note, unit and integration tests).
- **1.11a2 ✅** `long-outage`: the receiver is unreachable for 2 minutes while lines keep arriving; rsyslog's
  forward queue spills to disk (peak 36,736 lines) and replays: 50,000 of 50,000 exactly once, 0 discards,
  `PipelineDown` emailed and resolved, the range reconciles. Spec §11.3 coverage: `docs/failure-coverage.md`;
  every row is covered except Restore, which needs backups and an RPO and RTO agreed with the ISP (spec §11.4;
  the archive's backup is D-08).
- **1.11b ✅** end-to-end acceptance: e2e scenario `fixtures` (the 58 golden fixture lines through the whole
  pipeline, one output per archive line, every row byte for byte); the real sample, 920,806 lines, in monitor
  and enforce mode (0 unexplained, 20,000 of 20,000 sampled rows byte for byte); the Phase 1 acceptance table,
  every row a pass with evidence, and the open items listed there (throughput, restore, full-size suite at
  1.12e). Step 1.11 ended with the whole pipeline quick profile and the forward quick suite, once.

Read Step 1.12 in `docs/spec/PHASE1_PROMPT.md` and state its scope, files, risks and acceptance tests first.

Done in 1.10e (ADR 0024):
- **1.10e1** migration 10: each segment's receive-time bounds from the Parquet footer (NULL = always read), and
  an index on `quarantined_records.receive_time`.
- **1.10e2** `isp-segment-writer reconcile-range` (runbook section 5): archive minute files against segments,
  the quarantine store minus replayed originals, and what is still queued; matched by line hash with a
  one-minute tolerance; discards per range from rsyslog's timed statistics; bounded per minute, which lifts the
  20 million cap for ranges.
- **1.10e3** e2e scenario `range`: whole and partial ranges, a line one minute off, a missing and an extra
  output detected (exit 4), and the range still reconciling after Kafka retention deleted every topic's
  records; the replay scenario's range check with 350 replayed originals replaced.

Decisions for the owner from 1.10d (measurement file):
- lz4 for Kafka: faster worker, but about twice the disk for `normalized.events` on the real sample.
- Two worker processes: measured, not recommended without a shared or per-partition id memory.

The profile driver used in 1.10d is `~/isp-handoff/phase-1.9/tools/profile_1_10d.py`, outside the repo
(`--workers`, `--threads`, `--shards`, `--compressions`, `--real-log`, `--real-inventory`).

Done in 1.10d (ADR 0021 decision 16): the pipelined worker, the per-thread watchdog, and the before and after
measurements.

Done in 1.10c (ADR 0023):
- the durable quarantine store, `isp-quarantine-store`;
- admin listing and sample export;
- reconcile counting the store;
- replay with an envelope replay generation, which makes the worker's receipt key distinct;
- the D-40 fix: readers of transactional topics commit their position, which is past the commit markers.

`isp-monitor` is complete for Phase 1 (ADR 0022).

## Working rules

- One step at a time. Stop for the owner's "go" after each step.
- Parts are pushed with `[skip ci]` after local tests pass; CI runs on the last commit of a whole step (rule 5).
- Show any `sudo` or host install command and wait for approval. Pin every tool version.
- Real logs are read-only and never enter the repo or a report. Use memory-only containers.
- The leak scan must be empty before every push.
- Use the quick test profile (`make test-e2e`, `make test-pipeline`) in every part and at the end of every
  step. The full-size suite runs only once in Phase 1, at 1.12e (working rule 3, owner, 28 Nov 2026); earlier
  only if a change could affect behaviour at large sizes, with the reason stated.
- Do not delete anything, run `cargo clean` or prune Docker unless the owner says so.

## Commands

```bash
cd ~/projects/isp-log-platform
source ~/.cargo/env
H=~/isp-handoff/phase-1.8
bash $H/tools/leak_scan.sh                            # must be empty before every push
python3 $H/tools/dkapi.py run $H/tools/musl_spec.json # static build without musl-tools on the host
make check
make test-e2e E2E_BIN_DIR=target/docker-musl/x86_64-unknown-linux-musl/release
make test-pipeline E2E_BIN_DIR=target/docker-musl/x86_64-unknown-linux-musl/release
```

`~/isp-handoff/` is outside the repository and holds real identifiers and results from the real sample. Never
commit it. The Docker CLI does not work in the Claude tool shell, so use `$H/tools/dkapi.py` and
`$H/tools/compose.sh`.
