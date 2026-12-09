# Working notes for this repository

The full rules are in `docs/spec/PHASE1_PROMPT.md` (working rules) and `docs/handoff.md` (current state). This
file repeats the rules that decide how much to test and when CI runs, so they are not missed.

## Tests (working rule 3, owner, updated 9 Dec 2026: local first)

- **Locally, before every push:** `make check`, the leak scan, and every local suite the change can affect
  (`make test-pipeline`, `make test-e2e`, `make test-ui`, `make test-integration`, `make fuzz-smoke`, and so on).
  Name them and say why. CI confirms; it is not where problems are found. This replaces "never locally" of 30 Nov.
- **One push per finished part.** No pushes to save progress.
- **While CI runs** on a push, the next part may be read and built locally, but it is not pushed until the
  previous push's CI is green.
- **Phase 1:** the full-size suite (200,000 lines per scenario) runs only once, at Step 1.12e, unless a change
  could affect behaviour at large sizes (batching, memory limits, queue sizes, Kafka settings); say why if so.

## CI (owner, 29 Nov 2026)

- **Never use `[skip ci]`** in a commit message, and never quote that token in one: GitHub skips CI if the message
  contains it anywhere. Every commit pushed runs CI.
- After a push, wait for that commit's CI and report its result before going on. If CI fails, fix it before
  anything else and report what the local tests missed.
- This replaces working rule 5's per-part `[skip ci]` (26 Nov 2026).
- **CI settings (owner, 9 Dec 2026):** a newer push cancels the older run of the same branch, and the fuzz job
  caches cargo-fuzz. Each job builds its own binaries.

## Gate and not-gate tests (owner, 3 Dec 2026)

- **Gate:** every CI job except `crash and outage (not a gate)`, that is `make check`, the catalog integration
  tests, the forward suite, the pipeline gate scenarios (`make test-pipeline`) and the fuzz smoke. A gate failure
  blocks everything, as before.
- **Not a gate:** `kafka-restart`, `kafka-crash` and `long-outage` (`make test-pipeline-crash`). They run on every
  push and every failure is investigated and recorded. A failure there does **not** block the next part when
  **all** of these hold: no data was lost; every discard was counted; the cause, or "unexplained", is written in
  `docs/handoff.md` with diagnostics in place. Otherwise it blocks like a gate failure.
- Their real proof is on the pilot (real disks, real systemd): see the pilot items in `docs/acceptance/phase1.md`.
- Never re-run CI to get green, and never use a skip token.

## Always

- The leak scan must be empty before every push. Real logs, names, addresses and the real archive path never
  enter the repository: the archive path is written as `<log-archive>`.
- **Until Phase 1 ends (owner, 3 Dec 2026):** run the remaining parts (1.12c3b, 1.12d, 1.12e) in sequence without
  waiting for "go". Stop and report only if a gate test fails, a decision is needed, or something touches
  exactly-once, the archive or security. One short summary per part; each part at most about 40 minutes.
