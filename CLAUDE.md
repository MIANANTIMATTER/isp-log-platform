# Working notes for this repository

The full rules are in `docs/spec/PHASE1_PROMPT.md` (working rules) and `docs/handoff.md` (current state). This
file repeats the rules that decide how much to test and when CI runs, so they are not missed.

## Tests (working rule 3, owner, updated 30 Nov 2026)

- **Locally:** run only `make check`, the leak scan, and the scenarios the change can affect. Name them and say why.
- **Never locally:** the whole pipeline quick profile and the forward quick suite. CI runs both on every push.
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

## Always

- The leak scan must be empty before every push. Real logs, names, addresses and the real archive path never
  enter the repository: the archive path is written as `<log-archive>`.
- Stop for the owner's "go" after each part.
