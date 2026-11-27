# Handoff: Phase 1, Step 1.10d in progress

**State on 2026-11-27.** Steps 1.9 to 1.10c are finished (1.10c in parts 1.10c1 to 1.10c4, ADR 0023; 1.10b in
parts 1.10b1 to 1.10b4c, ADR 0022). In Step 1.10d, parts 1.10d1 (baseline profile) and 1.10d2 (pipelined
worker, ADR 0021 decision 16) are done and pushed with `[skip ci]`. **Next is 1.10d3.** Steps 1.10 to 1.12 are
split into parts of about 40 minutes each (`docs/spec/PHASE1_PROMPT.md`). CI runs only on the last commit of a
whole step (1.10e), by working rule 5.

> **Do not apply anything under `deploy/` to production** without the owner's approval. No production system
> or live router has been touched.

## Where things are

| Topic | Location |
|---|---|
| Worker, writer and segment format v2: decisions and numbers | [ADR 0021](adr/0021-ingest-worker-and-segment-writer-service.md) |
| Run, reconcile, verify, recover, roll back | [Ingest pipeline runbook](runbooks/ingest-pipeline.md) |
| Measurements | [2026-11-25 ingest pipeline](measurements/2026-11-25-ingest-pipeline.md) |
| Metrics, `/health` and `/ready` of every service | [Metrics reference](runbooks/metrics.md) |
| `isp-monitor` and its alert rules | [ADR 0022](adr/0022-isp-monitor.md), [metrics reference](runbooks/metrics.md) section 3, `configs/alert-rules.example.yaml` |
| Forward path (Step 1.8) | [ADR 0020](adr/0020-forward-receiver-and-ingest-id.md), [forward runbook](runbooks/rsyslog-forward.md) |
| Owner decisions | [Open questions](open-questions.md): D-13, D-18, D-23, D-24, D-26, D-30, D-33 to D-36 open; D-20 and D-37 decided 2026-11-25 |
| Build and test commands | [Dev setup](dev-setup.md) |

## Most important open items

1. **Throughput is below 2 GB/min on the laptop.** With the pipelined worker (1.10d2), one worker process
   with 4 threads commits 59,621 to 77,678 lines/s, against 121,700 needed
   ([measurements](measurements/2026-11-27-worker-pipeline.md)). Still to measure in 1.10d3: lz4, two worker
   processes, 4 writer shards. Then the pilot (Step 1.12, D-35).
2. **`raw_message` is still written** in every row, by the owner's decision, until D-08 (archive checksums,
   backup and retention) is settled. The target stays Parquet with `raw_archive_ref` only (D-20, D-37).
3. **Quarantine records are kept durably** by `isp-quarantine-store` (ADR 0023).
   - **Admins:** list and export them with `isp-catalog`.
   - **Reconcile:** it counts the store.
   - **Replay:** `isp-segment-writer quarantine-replay` puts them back through the worker after a fix, exactly
     once.
   - **Not replayed:** truncated originals wait for D-08.

## Next: Step 1.10d3

The owner's questions for the 1.10d report (27 Nov):
1. Before and after table with thread, shard and partition counts, on the generator and the real sample: done
   for one worker process and 2 writer shards (measurement file). Add the 1.10d3 runs.
2. Do the exactly-once scenarios (worker-kill, rebalance, kafka-restart, receiver-kill, repeated-ids) pass with
   pipelining on: **yes.** The 1.10d2 quick profile passed 16 of 16, and each of these shows 0 unexplained,
   0 extra lines and 0 records with more than one output; repeated-ids dropped its 50,000 copies.
3. The rebalance wait stays below `max.poll.interval.ms`: 360 s limit + 5 s watchdog check < 600 s, with a
   compile-time check (ADR 0021 decision 16).
4. Can lz4 and/or two worker processes (each owning different partitions, with the same-partition retry rule)
   reach 121,700 lines/s on the laptop, and what would the pilot need: **open, measure in 1.10d3.** Use the
   profile driver (`~/isp-handoff/phase-1.9/tools/profile_1_10d.py`, outside the repo; `--workers 2`,
   `--compressions lz4`, `--shards 4`, `--threads N`). Its approach: `Pipeline(config_changes=...)`, a second worker with `/cfg/pipeline-2.yaml`, the
   sum of both workers' counters, and Kafka's on-disk bytes per topic for lz4's disk cost. Take no safety
   trade-off for speed; stop and ask if one seems needed. Claim no rate that was not measured.

Then 1.10e (range reconciliation, and the full-size suite once at its end, with CI).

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
