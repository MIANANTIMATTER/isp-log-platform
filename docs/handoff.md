# Handoff: end of Phase 1, Step 1.10c

**State on 2026-11-26.** Steps 1.9 to 1.10c are finished. 1.10c was done in parts 1.10c1 to 1.10c4 (ADR 0023). Step 1.10d waits for the owner's "go". 1.10b was done in parts 1.10b1 to
1.10b4c (ADR 0022). The owner asked for all of 1.10c in one go (parts 1.10c1 to 1.10c4, ADR 0023), each part
committed with CI, and one stop at the end. Steps 1.10 to 1.12 are split into parts of about 40 minutes each
(`docs/spec/PHASE1_PROMPT.md`). Step 1.10b is split into 1.10b1, 1.10b2a, 1.10b2b1, 1.10b2b2, 1.10b3 and
1.10b4 (ADR 0022).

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

1. **Throughput is below 2 GB/min on the laptop.** The worker commits about 50,000 lines/s, and 73% of its
   time is the Kafka transaction. Overlap parsing with the commit, then measure on the pilot (Step 1.12, D-35).
2. **`raw_message` is still written** in every row, by the owner's decision, until D-08 (archive checksums,
   backup and retention) is settled. The target stays Parquet with `raw_archive_ref` only (D-20, D-37).
3. **Quarantine records are kept durably** by `isp-quarantine-store` (ADR 0023).
   - **Admins:** list and export them with `isp-catalog`.
   - **Reconcile:** it counts the store.
   - **Replay:** `isp-segment-writer quarantine-replay` puts them back through the worker after a fix, exactly
     once.
   - **Not replayed:** truncated originals wait for D-08.

## Next: Step 1.10d

Throughput work (`docs/spec/PHASE1_PROMPT.md`), then 1.10e (range reconciliation, and the full-size suite once at
its end).

Done in 1.10c (ADR 0023):
- the durable quarantine store, `isp-quarantine-store`;
- admin listing and sample export;
- reconcile counting the store;
- replay with an envelope replay generation, which makes the worker's receipt key distinct;
- the D-40 fix: readers of transactional topics commit their position, which is past the commit markers.

`isp-monitor` is complete for Phase 1 (ADR 0022).

## Working rules

- One step at a time. Stop for the owner's "go" after each step.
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
