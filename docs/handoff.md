# Handoff: end of Phase 1, Step 1.10c1

**State on 2026-11-26.** Steps 1.9 to 1.10b and 1.10c1 are finished. 1.10b was done in parts 1.10b1 to 1.10b4c
(ADR 0022). 1.10c is split into 1.10c1 to 1.10c4 (ADR 0023). Step 1.10c2 waits for the owner's "go". Steps 1.10 to 1.12 are split into parts of about 40 minutes each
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
3. **Quarantine records still live only in Kafka** for 168 hours. The durable store's file format and catalog
   tables are in place (1.10c1, ADR 0023). The service that fills them is 1.10c2, and replay is 1.10c4.

## Next: Step 1.10c2

The quarantine store service. It reads `quarantine.events` and writes quarantine files, catalog rows and its
Kafka offsets in one PostgreSQL transaction. It handles a crash and a full disk. End to end, the store must
survive a Kafka retention expiry.

Then:
- 1.10c3: the admin listing, the sample export, and reconcile counting the store;
- 1.10c4: replay, after an ADR 0023 addendum for the envelope's replay marker.

Already in place (1.10c1):
- `QuarantineRecord.ingest_id`;
- migration 8 (`quarantine_files`, `quarantined_records`; admins read, normal users see nothing, nobody
  deletes);
- `segment_writer::quarantine`, which writes, reads and verifies the files;
- `catalog::quarantine::register`.

`isp-monitor` is complete for Phase 1 (ADR 0022). Then 1.10d (throughput) and 1.10e (range reconciliation, and
the full-size suite once at its end).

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
