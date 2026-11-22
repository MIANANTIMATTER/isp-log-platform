# Handoff: Phase 1, Step 1.8

**State on 2026-11-22, about 17:00 PKT.** This is work in progress on branch `phase-1`. It is not accepted and not for merge.

> **Do not apply anything under `deploy/` to production.** The rsyslog forward and Vector configs in this commit are known to fail the Step 1.8 rules (sections 4.1 to 4.3). No production system or live router has been touched, and no real log line has gone through the new forward path.

## 1. Current step and status

Step 1.8 is Vector config, rsyslog forward and sender allowlist. The last accepted commit is `e6ec35e` (Step 1.7, CI green).

| Requirement | Status | Where it stands |
|---|---|---|
| 1. Vector config | **Open** | Written and validated. Uses a plain TCP socket and a disk buffer. It loses lines if Vector crashes and is too slow (4.1, 4.3) |
| 2. rsyslog forward | **Open** | Written and passes `rsyslogd -N1`. Still the single-queue `omfwd` design, which slows the archive under overload (4.2). The better two-stage design exists only in the bench |
| 3. Port 5514 restriction | Partly done | The nftables rule blocked another local user and remote clients in Docker. The SELinux module compiles but has not been enforced. Rocky runs rsyslog as root, so the rule does not block other root processes |
| 4. Allowlists from `devices.yaml` | Done for monitor mode | `isp-inventory generate` writes the L1 and L2 lists. Enforce needs an approval and refuses placeholder addresses. Apply and rollback were tested offline only |
| 5. Replay tool, generator, E2E | Partly done | `isp-replay` works. The last full synthetic run passed 8 of 12 scenarios. **The real sample has not been run** |
| Archive impact acceptance test | Bench only | Forward on versus off is measured in `queue_designs.py`. It has no pass thresholds and is not in `scripts/e2e_forward.py` yet |
| Reconciliation test | **Not done** | `isp-kafka audit` finds missing and extra lines. It does not yet combine them with rsyslog's discard counters or fail on unexplained lines |
| 6. Production untouched | Holds | Nothing was applied |
| 7. Docs, ADRs, threat model, runbook, CI job | **Not started** | ADR 0020, ADR 0010 update, T27/T28, runbook, phase plan, capacity plan, dev-setup pins, `make test-e2e` |

`make check` was **not** run on this commit, so CI may fail. Only these were run on the Step 1.8 code: clippy on the changed crates, the allowlist tests, and the `replay-tool` and `kafka-io` unit tests.

## 2. Test setup

All numbers below use **fictional data** on Docker Desktop (8 vCPU, 7.5 GiB), with rsyslog, Vector, Kafka and the sender sharing that machine. All input was **TCP**. The production routers send UDP, and UDP has not been tested.

## 3. What is proven

- **Configs are valid:** rsyslog (monitor and enforce), nftables, firewalld apply and rollback, the SELinux module build, and Vector.
- **Exact counts at low rate:** 200,000 lines sent, archived and in Kafka, byte-compared, with 0 missing and 0 extra.
- **The archive stayed complete in every run,** including every overload and failure test.
- **Repeat lines reconcile:** with reduction on, 200,001 events became 129,257 lines in both the archive and Kafka, and the recorded counts add back to 200,001.
- **Repeat reduction cannot be turned off for the forward alone.** rsyslog applies it at the input, before any rule. A `message repeated` line also goes to the default ruleset even when the input is bound to another one, so the forward must run in the default ruleset.
- **These failure tests passed:** Kafka down (0 missing, 0 extra), planned Vector restart (0 missing, 0 extra), unknown sender (10,000 of 10,000 counted and archived in monitor mode), and forged envelope (blocked for another user and remote clients, 4 of 4 malformed frames quarantined, wrong router detected).
- **`omhttp` with Vector acknowledgements lost 0 lines** when Vector was killed mid-stream, at the cost of 1,578 duplicates.

## 4. What is failing or open

### 4.1 Loss investigation

The original 2.4M-line run left **147,026 lines unexplained**:

| Hop | Lines |
|---|---:|
| Sent and archived | 2,400,000 |
| Delivered to Kafka | 2,127,989 |
| Counted as discarded by rsyslog | 124,303 |
| Still in rsyslog's queue | 682 |
| **Unexplained** | **147,026** |

**Cause found:** the queue limit (`queue.maxDiskSpace="50g"`) was larger than the test's 512 MB queue filesystem. When that filesystem fills, rsyslog loses lines without counting them. The control changed only the filesystem size:

| Queue filesystem | Peak used | Unexplained | Archive p99 | Sender time |
|---|---:|---:|---:|---:|
| 512 MB | 512 MB (full) | **424,907** | 12,419 ms | 35.1 s |
| 2,600 MB | 777 MB | **0** | 780 ms | 17.9 s |

Still open:

- The control used a counting receiver. The original run has **not** been repeated through Vector and Kafka with a large enough queue filesystem.
- **Whether rsyslog logs an error in this case is unknown.** My test setting had turned off rsyslog's internal log during these runs, so their "no error logged" result is not valid.
- Nothing yet stops a deployment with a queue limit larger than its filesystem. It needs a pre-flight check and an alert.
- The disk queue can strand its last lines. One run recovered 10 after an rsyslog restart. Another left 116 that were still undelivered 30 s after the restart.
- The queue-full test is off by one: 196,019 counted discards, 196,018 missing lines and 1 duplicate. The cause has not been investigated.

### 4.2 Archive protection

The forward must never slow the archive. Results for 2.4M lines at 2 GB/min, with a 400 MB queue limit unless noted:

| Queue design | Receiver | Archive p50 / p99 (ms) | Main queue peak | Forward discards | Unexplained |
|---|---|---:|---:|---:|---:|
| No forward (baseline, run 1) | n/a | 3.5 / 127.7 | 20,577 | n/a | n/a |
| No forward (baseline, run 2) | n/a | 3.7 / 8.0 | 4,222 | n/a | n/a |
| Action queue with disk (**current config**) | Stalled | 22.0 / 879.9 | 70,000 | 1,555,435 | 0 |
| Same, default delay marks | Stalled | 276.7 / 982.5 | 70,000 | 1,465,811 | 0 |
| Same, receiver down | Down | 16.3 / 374.7 | 51,411 | 1,429,563 | -2 |
| Memory only (no disk queue) | Stalled | 3.3 / 12.7 | 3,694 | 1,891,233 | 0 |
| **Two-stage: ruleset queue, then disk queue** | Stalled | 4.4 / 44.1 | 6,408 | 1,294,403 | 0 |
| **Two-stage** | Down | 4.3 / 85.3 | 14,361 | 1,597,682 | -2 |
| Disk queue on a too-small filesystem | Stalled | 1,251 / 10,314 | 70,000 | 785,681 | **436,415** |

- The current config pushes the main queue to rsyslog's 70,000 delay mark, which **fails** the no-slowdown rule.
- The two-stage design stayed close to baseline and is the leading candidate. It has only one run per condition and has not been tested with Kafka down or with the queue full at a realistic size.
- A negative value means a retried line arrived twice at the counting receiver.
- **The disk queue cannot absorb 2 GB/min on this machine.** It discarded 955,992 lines while the disk still had free space. The 25-minute estimate in D-24 is therefore unproven.

### 4.3 Throughput against the required rate

The requirement is **2,000 and 4,000 MB/min** with 0 loss. The Vector path does not reach it here:

| Path | Lines/s | MB/min | Result |
|---|---:|---:|---|
| `omfwd`, Vector socket, disk buffer, Kafka | 32,903 | 491 | Too slow |
| `omhttp`, Vector acknowledgements, Kafka | 37,203 | 555 | Too slow |
| Same, 6 parallel Kafka sinks, no per-source metrics | 49,974 | 746 | Too slow |
| Same, 8 parallel Kafka sinks, no per-source metrics | 47,680 | 712 | Too slow |
| Vector only, no Kafka, with per-source metrics | 82,236 | 1,227 | Metrics branch halves capacity |
| Vector only, no Kafka, no per-source metrics | 154,238 | 2,302 | Kafka output is the main limit |
| `omkafka` direct to Kafka (**one run**) | 170,710 | 2,548 | Passes 2 GB/min, not 4 GB/min |

In the last full suite, the sustained 2, 4 and 12 GB/min scenarios failed. The sender only reached 1,036 to 1,407 MB/min, and 291,208 to 435,527 lines did not reach Kafka. Those runs also had the too-small queue filesystem from 4.1.

### 4.4 Duplicates and a unique ingest id

Any path that retries after a failure can write the same received line twice. The acknowledged `omhttp` path produced 1,578 duplicates in the crash test.

The project rule forbids deduplicating by content, because identical lines are separate events. A **unique ingest id** would let the worker remove only transport retries. The id must be created in rsyslog, before the retry boundary, or a retry would get a new id. rsyslog's `%uuid%` property is the first thing to test. It is untested on this build. Adding it changes `IngestEnvelope`, so it needs an ADR, tests and an owner decision.

### 4.5 ADR 0020: forward mechanism (not decided)

| Option | Capacity here | Receiver crash | Effect on production rsyslog | Envelope |
|---|---|---|---|---|
| `omhttp` + Vector acknowledgements | 555 to 746 MB/min | 0 lost, 1,578 duplicates | Adds `omhttp`, already in the base package | Protobuf kept |
| `omkafka` direct | 2,548 MB/min, one run | **Not measured** (interrupted) | Puts a Kafka client (librdkafka 1.6.1) inside the production rsyslog process | rsyslog cannot write Protobuf, so `raw.syslog` and ADR 0019 would change |
| RELP | **Not measured** | **Not measured** | Adds `omrelp`. Vector has no RELP source, so another receiver is needed | Depends on the receiver |
| Rust receiver behind `omhttp` | **Not built**. The existing Rust producer replayed files at about 280,000 lines/s | **Not measured** | Adds `omhttp` only | Protobuf kept, acknowledged after Kafka |

The current engineering lean is the Rust receiver, because it keeps the Kafka client out of the production rsyslog process and keeps the Protobuf envelope. **This is not a decision and it has no test numbers yet.** It would replace Vector in the approved architecture, so it needs the ADR and the owner's approval first.

### 4.6 Other gaps

- `iproute`, `procps-ng`, `checkpolicy` and `policycoreutils` are not version-pinned in `scripts/e2e_forward.py`.
- `docs/dev-setup.md` does not list the new tools yet. To record: Vector `sha256:f6c23b5a7e16fb2838d33619ef7acf4bad2289a7cf22bc90efc2371f520c4ea2` (0.61.0-debian), rsyslog-8.2604.0-4.el9_9.1, rsyslog-kafka and rsyslog-relp at the same version, nftables-1.0.9-9.el9_8, firewalld-1.3.4-20.el9_8, checkpolicy-3.6-1.el9, policycoreutils-3.6-9.el9, librdkafka-1.6.1-102.el9, librelp-1.10.0-7.el9, and the `socket2` crate 0.6.5. These were installed only in throwaway test images.
- The disk cleanup and its protections (`make clean`, `make clean-data`, capped temp output, free-space checks) are **on hold** by owner instruction. About 25 GB is on the safe list and nothing has been deleted.

## 5. How to rerun the key tests

Set up the shell first:

```bash
cd ~/projects/isp-log-platform
source ~/.cargo/env
H=~/isp-handoff/phase-1.8
BIN=target/docker-musl/x86_64-unknown-linux-musl/release
```

| Purpose | Command |
|---|---|
| Leak scan (must be empty before every push) | `bash $H/tools/leak_scan.sh` |
| Rebuild static binaries, after any Rust change | `python3 $H/tools/dkapi.py run $H/tools/musl_spec.json` |
| Unit tests for this step | `cargo test --locked -p inventory -p replay-tool -p kafka-io` |
| All repo checks | `make check` |
| Config validation | `python3 scripts/e2e_forward.py --bin-dir "$BIN" --only config` |
| Full synthetic suite (about an hour while the rate tests fail) | `python3 scripts/e2e_forward.py --bin-dir "$BIN" --lines 200000 --rate-lines 2400000 --report $H/results/e2e.json` |
| Compare queue designs (9 runs, about 10 minutes) | `python3 scripts/wip/forward_bench/queue_designs.py 2400000 2gb-min none:healthy,action_da:stalled,action_da_default_marks:stalled,action_mem:stalled,two_stage:stalled,action_da:down,two_stage:down,action_da_tiny_fs:stalled,none:healthy > $H/results/queue-designs.jsonl` |
| Queue filesystem control | `for s in 512m 2600m; do BENCH_SPOOL=$s python3 scripts/wip/forward_bench/queue_designs.py 2400000 2gb-min action_da_tiny_fs:stalled > $H/results/queue-fs-$s.jsonl; done` |
| Counters at every hop | `python3 scripts/wip/forward_bench/trace_hops.py 2400000 2gb-min 150 > $H/results/hop-trace.txt` |
| **Finish the interrupted comparison** | `python3 scripts/wip/forward_bench/forward_options.py omkafka_direct,omrelp_relay_hop capacity,crash > $H/results/options.jsonl` |
| Rerun Vector options | `python3 scripts/wip/forward_bench/forward_options.py omfwd_socket_disk,omhttp_acks_memory capacity,crash > $H/results/options-vector.jsonl` |
| Show option results | `python3 scripts/wip/forward_bench/show_options.py $H/results/options.jsonl` |

Real sample, memory-only containers. **Do not run this until action 4.** This path has never been run:

```bash
python3 scripts/e2e_forward.py --bin-dir "$BIN" --only config \
  --real-log ~/isp-samples/rsys.log \
  --real-inventory ~/isp-samples/derived-inventory.yaml \
  --report $H/results/real.json
```

Practical notes:

- The Docker CLI does not work in the Claude tool shell. Use `$H/tools/dkapi.py` for the Engine API and `$H/tools/compose.sh` for Compose.
- Do not wrap a build in `timeout`. Killing the client leaves the build container running.
- **Starting any E2E or bench run removes the stopped `isp-e2e-*` containers from the previous run.** It does not touch the dev volumes, images or real samples.
- All containers are stopped now. The `isp-e2e-*` containers are kept. `docker compose down` removed the two dev containers and their network. The volumes `isp-log-dev_postgres-data` and `isp-log-dev_kafka-data` are kept. Start them again with `$H/tools/compose.sh up -d --wait`.

## 6. Results files

| Location | Contents | Real data |
|---|---|---|
| `docs/measurements/wip-1.8/` | Saved results: last E2E suite, queue designs, filesystem control, hop traces, receiver isolation, Vector sinks, partial `omkafka` | No, counters from fictional data |
| `scripts/wip/forward_bench/` | The benches used for this investigation | No |
| This document | The first `omfwd` and `omhttp` comparisons and the Vector-only runs, which were printed but not saved to a file | No |
| `~/isp-handoff/phase-1.8/tools/` | Build spec, Docker helpers and leak scan | **Holds real identifiers. Never commit** |
| `~/isp-handoff/phase-1.8/scratchpad-backup/` | Copy of the session scratchpad | **Some older files hold values derived from real logs. Never commit** |
| `~/isp-handoff/phase-1.8/results/` | Output of future reruns | Keep real-sample results here |
| `~/isp-samples/` | Real logs and the private inventory | **Yes. Read-only. Never commit** |

## 7. Open owner items

| Item | What is needed | Effect now |
|---|---|---|
| **D-18** | Partly answered: 4-5 NVMe totalling about 50 TB, empty and separate from the rsyslog archive, and 128 GB RAM. Kafka retention stays 24 h. Still needed: CPU cores, RAID layout (RAID 5 + LVM + LUKS recommended) and network | Performance claims and queue filesystem sizing |
| **D-30** | Sender IP of each of the 5 routers, and confirmation of each NAT pool and subscriber range | Blocked on the network team. Placeholders are used. Blocks enforce mode, not development |
| **D-33** | Is the private NAT address on one router (606 sample lines) legitimate? | Blocked on the network team. Lines stay flagged |
| **D-34** | Are the 8,308 sample lines with a public source IP static customers, infrastructure or a fault? | Blocked on the network team. Lines stay flagged |
| **D-26** | SMTP host, port, TLS, sender and recipients. The password never goes in git | Real email alerts on the pilot and in production |
| **D-23** | Where off-server backups go | Required before go-live and the restore test |
| D-13 | Turn off rsyslog repeat reduction? Recommended, but it is global and also changes the production archive | Until then, `message repeated` lines are kept as one row with `repeat_count = N` |
| D-24 | The 50 GB queue is kept, but the disk queue did not absorb 2 GB/min here | Recheck after the mechanism is chosen |
| **New: ADR 0020** | Choose the forward mechanism (4.5) | Blocks finishing Step 1.8 |
| **New: ingest id** | Approve a unique ingest id in the envelope (4.4) | Decides how retry duplicates are handled |

## 8. Next 5 actions, in order

1. **Finish the mechanism comparison.** Run `omkafka` and RELP capacity and crash tests. Build a minimal Rust receiver behind `omhttp` and run the same tests. Repeat the 2.4M-line run through the real path with a queue filesystem larger than its limit, with rsyslog's internal log working.
2. **Write ADR 0020 and get the owner's decision** on the forward mechanism and the unique ingest id, with the test numbers.
3. **Implement the chosen path:** the two-stage queue, a pre-flight check that refuses a queue limit larger than its filesystem, the ingest id if approved, and final `deploy/` files.
4. **Prove it.** Add the archive-impact acceptance test (forward on versus off with a slow receiver, Vector down, Kafka down and queue full) and an automated reconciliation that must end at 0 unexplained. Run 2 and 4 GB/min, overload, connection reset and restarts, then the real sample in memory-only containers.
5. **Finish and ship Step 1.8.** Complete the ADRs, threat model, runbook, phase plan, open questions, capacity plan, version pins, `make test-e2e` and the CI job. Run `make check` and the leak scan, commit `feat(phase1.8): ...`, push, confirm CI is green, report with tables, and **stop for the owner's "go" before Step 1.9**.

## 9. Rules that still apply

- One step at a time. Stop and wait for the owner's "go" after each step.
- Show any `sudo` or host install command and wait for approval. Pin every tool version in `docs/dev-setup.md`.
- Real logs are read-only and never enter the repo or a report. Real-data tests run only in throwaway memory-only containers.
- The leak scan must be empty before every push.
- Do not touch the production rsyslog or connect a live router until the final phase.
- Never deduplicate by content and never drop a line silently. Every loss must be detected and counted. Backfill is recovery only.
- Do not delete anything, run `cargo clean` or prune Docker until the owner says "delete the safe list".

## 10. Resume

```bash
cd ~/projects/isp-log-platform && git switch phase-1 && git pull --ff-only
claude --resume 0f039cb2-3f51-435d-a5d7-8168bf8d8ca9
```

Then say: `Read docs/handoff.md and continue Step 1.8 from next action 1.`

If that session is no longer available, start a new one in the repo with the same sentence.
