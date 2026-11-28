# Handoff: Phase 1, Step 1.10e in progress

**State on 2026-11-28.** Steps 1.9 to 1.10d are finished (1.10d in parts 1.10d1 to 1.10d3; 1.10c in parts
1.10c1 to 1.10c4, ADR 0023; 1.10b in parts 1.10b1 to 1.10b4c, ADR 0022). Step 1.10e is split into 1.10e1 to
1.10e3 (ADR 0024). **1.10e1 and 1.10e2 are done** (segment receive-time bounds, migration 10; the
`reconcile-range` command). Parts are pushed with
`[skip ci]`. The last part, 1.10e3, runs CI, which must be green before the owner's "go" for 1.11 (working rule
5). Steps 1.10 to 1.12 are split into parts of about 40 minutes each (`docs/spec/PHASE1_PROMPT.md`).

> **Do not apply anything under `deploy/` to production** without the owner's approval. No production system
> or live router has been touched.

## Where things are

| Topic | Location |
|---|---|
| Worker, writer and segment format v2: decisions and numbers | [ADR 0021](adr/0021-ingest-worker-and-segment-writer-service.md) |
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

## Next: Step 1.10e3

Range reconciliation, as designed in [ADR 0024](adr/0024-range-reconciliation.md):
- **1.10e1 ✅** migration 10: `receive_time_min_ns` and `receive_time_max_ns` on `isp_catalog.segments`, read from
  the Parquet footer at registration (NULL = always read), and an index on `quarantined_records.receive_time`.
- **1.10e2 ✅** `isp-segment-writer reconcile-range --from --to --archive-root <archive> [--rsyslog-stats]`
  (runbook section 5). Smoke test in a throwaway stack: 20,000 of 20,000 lines matched, 0 extra, reconciled.
  rsyslog's statistics lines do carry a timestamp, so discards are counted per range.
- **1.10e3** e2e scenario: several minutes, a partial range, a line one minute off, a missing output and a
  doubled output detected, a replayed line, and the range still reconciling after Kafka retention removed it.
  Then the runbook, phase plan and handoff; the full-size suite once, `make check`, the leak scan, and the
  step's CI commit without `[skip ci]`.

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
- Use the quick test profile (`make test-e2e`, `make test-pipeline`). Run the full-size suite once per step,
  at the end.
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
