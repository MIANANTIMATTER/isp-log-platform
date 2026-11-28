# Working notes for this repository

The full rules are in `docs/spec/PHASE1_PROMPT.md` (working rules) and `docs/handoff.md` (current state). This
file repeats the rules that decide how much to test and when CI runs, so they are not missed.

## Tests (working rule 3)

- **Per part:** if a part changes only tests, scripts or docs, run `make check` and only the new or changed
  scenarios, plus any scenario that uses a harness helper the part changed (name them). If a part changes
  product code, run the whole quick profile for it.
- **Per whole step:** the whole pipeline quick profile (`make test-pipeline`) and the forward quick suite
  (`make test-e2e`) run once at the end of each whole step, before CI.
- **Phase 1:** the full-size suite runs only once, at Step 1.12e. Earlier only if a change could affect
  behaviour at large sizes (batching, memory limits, queue sizes, Kafka settings), with the reason stated.
- Say in the handoff and the commit message what was deferred, and to which step.

## CI (working rule 5)

- Test each part locally, then push it as a backup with `[skip ci]` in the commit message.
- CI runs only on the last commit of a whole step (no `[skip ci]`), and must be green before the owner's "go"
  for the next whole step. If CI fails, fix it before anything else and report what the local tests missed.

## Always

- The leak scan must be empty before every push. Real logs, names, addresses and the real archive path never
  enter the repository: the archive path is written as `<log-archive>`.
- Stop for the owner's "go" after each part.
