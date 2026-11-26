# Handoff: end of Phase 1, Step 1.10b4b1

**State on 2026-11-26.** Steps 1.9 to 1.10b4b1 are finished (1.10b is in parts: see ADR 0022). Step 1.10b4b2
waits for the owner's "go". Steps 1.10 to 1.12 are split into parts of about 40 minutes each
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
3. **Quarantine records live only in Kafka** for 168 hours. A durable store and `NO_PARSER` replay are
   Step 1.10.

## Next: Step 1.10b4b2

The controlled rules reload: a new rules file is checked first, a bad one is refused and the running rules
stay, and each reload is logged. The CLI, the JSON API, and acknowledge and silence over the control socket
are in place. Then 1.10b4c: the systemd watchdog, the "monitor restarted" email and
the `status.sh` check. Email to a loopback relay is in place (no real SMTP yet, D-26).
Alert history (migration 4), samples kept 48 hours (migration 5) and one-minute summaries kept 30 days
(migration 6) are in place (ADR 0022, [metrics reference](runbooks/metrics.md)). Then 1.10b4 (email, CLI and JSON API). There is no
Prometheus, Alertmanager or Grafana (owner decision, 2026-11-25). Then 1.10c (quarantine store), 1.10d
(throughput) and 1.10e (range reconciliation, full-size suite). The scope is in `docs/spec/PHASE1_PROMPT.md`.

`isp-monitor` reads its rules file once, at start. The controlled reload of ADR 0022 decision 7 is planned with
the CLI in 1.10b4.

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
