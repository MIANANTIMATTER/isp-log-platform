# Handoff: end of Phase 1, Step 1.8

**State on 2026-11-23.** Step 1.8 is finished and waiting for the owner's "go" before Step 1.9.

> **Do not apply anything under `deploy/` to production** without the owner's approval. No production system
> or live router has been touched.

## Where things are

| Topic | Location |
|---|---|
| Decision and all measured numbers | [ADR 0020](adr/0020-forward-receiver-and-ingest-id.md) |
| Apply, restart, find gaps, roll back | [Forward runbook](runbooks/rsyslog-forward.md) |
| Summary of measurements | [2026-11-23 forward path](measurements/2026-11-23-forward-path.md) |
| Owner decisions | [Open questions](open-questions.md): D-13, D-18, D-23, D-24, D-26, D-30, D-33 to D-36 |
| Build and test commands | [Dev setup](dev-setup.md) |

## Next: Step 1.9

The ingest worker must:

1. Drop any record whose `ingest_id` was already accepted, by id and never by content.
2. Prove exact-byte retrieval through `raw_archive_ref`. `raw_message` stays until this passes.

## Working rules

- One step at a time. Stop for the owner's "go" after each step.
- Show any `sudo` or host install command and wait for approval. Pin every tool version.
- Real logs are read-only and never enter the repo or a report. Use memory-only containers.
- The leak scan must be empty before every push.
- Use the quick test profile (`make test-e2e`). Run the full-size suite once per step, at the end.
- Do not delete anything, run `cargo clean` or prune Docker until the owner says "delete the safe list".

## Commands

```bash
cd ~/projects/isp-log-platform
source ~/.cargo/env
H=~/isp-handoff/phase-1.8
bash $H/tools/leak_scan.sh                            # must be empty before every push
python3 $H/tools/dkapi.py run $H/tools/musl_spec.json # static build without musl-tools on the host
make check
make test-e2e E2E_BIN_DIR=target/docker-musl/x86_64-unknown-linux-musl/release
```

`~/isp-handoff/phase-1.8/` is outside the repository and holds real identifiers. Never commit it. The Docker CLI
does not work in the Claude tool shell, so use `$H/tools/dkapi.py` and `$H/tools/compose.sh`. Stopped test
containers from interrupted runs are kept, because nothing may be deleted yet.
