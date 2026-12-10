# ADR 0020: rsyslog forward through `omhttp` to `isp-forward`, with a unique ingest id

- **Status:** Proposed (implemented in Phase 1 step 1.8; not applied to production)
- **Date:** 2026-11-23
- **Changes:** the receiver named in ADR 0014 (Vector becomes `isp-forward`); adds `ingest_id` to the
  envelope in ADR 0019

## Context

The existing rsyslog archive is the evidence store. Step 1.8 must send a copy of every line to Kafka
under these rules:

- the forward must never block or slow the archive;
- every line that does not arrive must be detected and counted;
- identical lines are separate events and are never deduplicated by content;
- the design must handle 2 to 4 GB/min.

The first design used `omfwd` over plain TCP into Vector. Testing showed four problems:

| Finding | Evidence |
|---|---|
| A Vector crash loses lines on the plain TCP hop | 263 lines lost and 88 duplicated in a 400,000-line run |
| A single disk-assisted action queue slows the archive under overload | Archive p99 went from about 8 ms to 880 ms, and the main queue reached rsyslog's delay mark |
| Vector's Kafka path is too slow here | 491 to 746 MB/min against a 2,000 MB/min requirement |
| A queue limit larger than its filesystem loses lines without counting them | 424,907 unexplained lines on a 512 MB filesystem, 0 on 2,600 MB with the same config |

## Decision

**1. Path.** `rsyslog -> memory gate -> forward queue -> omhttp -> isp-forward (127.0.0.1:5514) -> Kafka`.
`isp-forward` is a small Rust service. It builds the Protobuf `IngestEnvelope`, uses the partition key
rule from ADR 0019, and exposes per-source counters and last-seen times on `127.0.0.1:9598`.

**2. At-least-once delivery.** `isp-forward` answers `200` only after Kafka has acknowledged every
record in the batch (`acks=all`, idempotent producer). Until then rsyslog keeps the batch and retries it.
A crash or connection reset therefore causes a retry, not a loss.

**3. Unique ingest id (`IngestEnvelope.ingest_id`, field 9).** rsyslog creates a UUID for each line
before the first retry boundary. The id is saved with the message in the disk queue and survives a
restart (tested: 300 of 300 ids unchanged). The rule is:

- the same id means the same receipt, so it is a transport retry;
- two identical lines have different ids, so both stay.

Retries are removed in two places:

- `isp-forward` remembers recently delivered ids, restores them from the end of each Kafka partition when
  it starts, and refuses a batch whose ids are still in flight.
- **The Step 1.9 worker must drop any record whose `ingest_id` it has already accepted.** The receiver
  cannot catch every case: in the harshest test, 8 of about 2.2 million records still reached Kafka twice,
  because the broker was finishing a write when the receiver was killed. They carried the same id, so they
  were identified exactly. **Done in Step 1.9 (ADR 0021).**

Content is never compared to decide that two records are the same.

**4. The archive is protected by a two-stage queue.** The worker that writes the archive only does one
memory enqueue into a ruleset queue. `call` enqueues without flow control, and `queue.timeoutEnqueue="0"`
discards at once when full. The disk queue sits behind that gate, so its work never runs in the archive's
worker.

**5. The queue must fit its filesystem.** `deploy/rsyslog/preflight-forward.sh` refuses a limit above the
filesystem size plus a 10% margin, or a queue on the archive's filesystem.

**6. Reconciliation.** `isp-kafka audit` compares the archive with Kafka by exact bytes and counts identical
lines one by one. Every missing line must be a counted discard or still queued:

`unexplained = missing - discarded - queued`, and only 0 passes.

It reports the missing ranges by file and line number, with no log content.

**7. Repeat reduction.** rsyslog applies `$RepeatedMsgReduction` at the input, before any rule, so it cannot be
turned off for the forward alone. The forward carries the same `message repeated N times` lines as the
archive, and the parser records `repeat_count = N`. Turning it off changes the production archive, so it
remains owner decision D-13.

**8. How a row references its archive line (D-20).** The format is:

`rsyslog-archive:v1:<YYYY/MM/DD/HH/MM.log>:sha256:<hash of the exact line bytes>`

The minute comes from `receive_time_utc` in the archive's timezone. rsyslog picks the file when it writes,
so retrieval checks that minute and the minutes next to it. Identical lines have identical bytes, so any
matching copy is valid evidence. **Step 1.9 must prove exact-byte retrieval before `raw_message` can be
removed.** Proven in Step 1.9 on the real sample, 20,000 of 20,000 rows (ADR 0021). `raw_message` stays until
the other D-20 conditions pass, and the reference's storage cost is open (D-37).

**9. Port 5514.** The listener is loopback-only. An nftables owner-match rule allows only rsyslog's account.
A SELinux module labels the port.

**10. Allowlists.** `isp-inventory generate` builds the L1 firewalld and L2 rsyslog lists. The default is
monitor. Enforce needs an owner approval reference and refuses placeholder addresses.

**11. The forwarded line depends on the syslog format (Phase 2 B3, 10 Dec 2026, owner's go).** Until B3 the
frame always rebuilt rsyslog's traditional file format. For an RFC 5424 line that format drops the MSGID
and the structured data, which is where the BNG puts every session field (ADR 0033): the line
`<134>1 <time> <host> NAT <pid> SADD [nsess ...] time='...'.` became `<Mmm dd hh:mm:ss> <host> NAT[<pid>] time='...'.`.
The gate now picks the line template per message:

- `$protocol-version == "1"` (RFC 5424): `IspArchiveLineRfc5424`, the line as received (`%rawmsg%`);
- anything else: `IspArchiveLineTraditional`, byte for byte the template used since Step 1.8.

One MikroTik line changes too: an RFC 5424 MikroTik line (the fixture `mikrotik/syslog-rfc5424.log`) was
quarantined through the old frame and now parses as its golden file expects. No MikroTik line in the real export
is RFC 5424, and every RFC 3164 line is forwarded exactly as before.

The chosen line is saved in `$.isp_line`, so it travels with the message through the disk queue like
`$uuid`. Each queued message therefore carries one more copy of its line: the 50 GB disk limit holds fewer
lines than before, still bounded and still counted. **The RFC 5424 template must equal the production
archive's, and `%rawmsg%` is UNCONFIRMED (owner, 10 Dec 2026: no production rsyslog server to check; it is the
working choice).** It rests only on the header shapes of the owner's two exported sample files (`bng.txt` and
`test.log`, counts only): every line keeps its `<PRI>` and MikroTik lines keep their RFC 3164 header, which of the
three candidate templates only "as received" gives. Exports are not the archive. The pilot-day check in
`docs/runbooks/deploy.md` (section 3) compares real BNG archive lines with their forwarded copies byte for byte
before the forward stays on, and changes this template if they differ; only its result confirms it.

The test stacks' archive keeps the built-in traditional format for RFC 3164 lines and writes RFC 5424 lines as
received, into the same per-minute file, so the byte-exact checks still compare the forward against an
archive written by a different template. **Known limit:** with repeat reduction on, rsyslog's "message
repeated N times" record of an RFC 5424 line keeps the original raw line, so in the archive and in the forward
it looks like one more copy and `repeat_count` is not recorded. The BNG sends each session event once, so
this is noted, not fixed.

## Options measured

All on one laptop: Docker Desktop with 8 vCPU and 7.5 GiB, with the sender, rsyslog, receiver and Kafka
sharing it. Fictional data. The capacity runs are not identical in shape, so treat small differences as noise.

| Option | Capacity | Receiver or broker killed mid-stream | Effect on the production rsyslog | Result |
|---|---:|---|---|---|
| `omfwd` to Vector, disk buffer | 491 MB/min | 263 lost, 88 duplicated | Small | Rejected: loses lines |
| `omhttp` to Vector with acknowledgements | 555 MB/min, 746 at best with 6 sinks and no per-source metrics | 0 lost, 1,578 duplicated | Adds `omhttp` | Rejected: too slow |
| `omkafka` direct | 2,524 to 2,604 MB/min in 3 runs, 207 in one earlier run | 0 lost, 1 duplicated | **Puts a Kafka client inside the process that writes the archive** | Rejected |
| RELP to a second rsyslog | 9 MB/min, untuned | 293,504 of 400,000 not delivered when the test ended | Adds `omrelp` and another rsyslog | Rejected |
| **`omhttp` to `isp-forward`** | **2,400 MB/min** highest clean step | **0 lost**, retries removed by id | Adds `omhttp`, already in the base package | **Chosen** |

`omkafka` was about as fast. It was rejected for these reasons:

- a client fault or memory problem would hit the same process that writes the evidence archive;
- rsyslog cannot write the Protobuf envelope, so `raw.syslog` and ADR 0019 would have to change;
- it has no per-source metrics or retry suppression.

## Test results

Full-size suite: **22 of 23 scenarios passed** on the fictional data. The one failure was the
crash-under-load scenario's first criterion, which required zero copies in Kafka. It found 8 copies with a
shared ingest id. Decision 3 now states that the worker removes them, and the criterion was changed to match.
That scenario was not rerun at full size.

The full-size suite ran before the one-line empty-message template fix. After the fix, the quick profile
(50,000 lines per scenario) passed 20 of 20 and the real sample was rerun.

| Scenario | Lines | Lost | Copies in Kafka | Unexplained |
|---|---:|---:|---:|---:|
| Exact counts | 200,000 | 0 | 0 | 0 |
| Receiver crash | 200,000 | 0 | 0 | 0 |
| Connection reset | 200,000 | 0 | 0 | 0 |
| Receiver planned restart | 200,000 | 0 | 0 | 0 |
| Kafka down | 200,000 | 0 | 0 | 0 |
| rsyslog restart after the check, live UDP | 195,840 archived | 0 | 0 | 0 |
| 4 receiver crashes at 1.8 GB/min | 2,400,000 | 195,298 counted discards | 8, same id | 0 |
| Buffer full | 200,000 | 196,307 counted discards | 0 | 0 |
| rsyslog restart **without** the check, receiver down | 200,000 | **7,258, all listed in the gap report** | 0 | 7,258 detected |
| Queue filesystem too small | 200,000 | **176,097**, of which 131 counted | 0 | 175,966 detected |
| **Real sample, memory-only containers** | **920,806** | **0** | **0** | **0** |

The real sample is byte-identical to the archive. An earlier run found one differing line: a 33-byte
line with an empty message, where rsyslog's built-in archive format adds a trailing space and a normal
template does not. The forward template now matches, and `tests/e2e/fixtures/empty-message.log` is a
fictional regression fixture of that shape.

**Hard acceptance test: the archive with the forward on versus off.** 2.4 million lines at 2 GB/min. Limits:
no archive loss, main queue below rsyslog's 70,000 delay mark, at least 95% of the baseline rate, and p99
at most 500 ms.

| Condition | Archive lines/s | p50 ms | p99 ms | Main queue peak | Forward discards | Result |
|---|---:|---:|---:|---:|---:|---|
| Forward off (baseline) | 130,475 | 4.9 | 38.5 | 6,800 | 0 | Pass |
| Forward healthy | 129,271 | 6.7 | 149.2 | 24,861 | 0 | Pass |
| Receiver stalled | 130,544 | 4.2 | 271.0 | 41,450 | 283,185 | Pass |
| Receiver down | 130,415 | 4.1 | 55.2 | 9,385 | 284,576 | Pass |
| Kafka down | 130,455 | 4.8 | 246.4 | 37,045 | 426,389 | Pass |
| Queue full | 130,359 | 3.9 | 41.1 | 8,861 | 2,396,508 | Pass |

The archive lost nothing and kept its rate. Its tail latency does rise under overload, within the limit.

## Capacity: laptop numbers are not server numbers

**4 GB/min is NOT claimed.**

| Rate step (3.6 million lines, 22 to 27 s) | Discards | Unexplained |
|---|---:|---:|
| 2,000 MB/min | 0 | 0 |
| 2,200 MB/min | 0 | 0 |
| **2,400 MB/min (highest clean step on this laptop)** | **0** | 0 |
| 2,600 MB/min | 102,801 | 0 |

- These runs last under 30 seconds, and the queues help during them, so 2,400 MB/min is not a long-run
  capacity.
- A 9-second burst at 4 GB/min lost nothing only because the queues absorbed it. Draining it took 20 s.
- During an outage, the disk queue did not absorb the full 2 GB/min here, so the excess was discarded and
  counted. The "25 minutes at 2 GB/min" estimate for the 50 GB queue (D-24) is unproven.
- **The real capacity must be measured on the pilot VM or server (D-35).**

## Known limitation: restarting rsyslog

rsyslog saves its queued forward lines across a restart, but it can lose the batches **in flight** when the
receiver or Kafka cannot answer at that moment: up to 8 workers x 1,024 lines = 8,192 lines. Testing lost
about 7,200 lines. Changing the timeouts or shutdown settings did not fix it. One worker reduced it to 2
lines but cannot carry the load.

- **The archive is not affected.**
- **The loss is detected, not silent.** The audit reports it as unexplained and lists the exact line ranges.
- `deploy/rsyslog/pre-restart-check.sh` waits until the receiver and Kafka are healthy and the queue has
  drained. With the check passing, a restart under live traffic lost 0 lines.
- There is deliberately no switch that stops lines entering the forward, because that would create a gap.
- Any automation that restarts rsyslog must use the check (D-36).

## Consequences

- One more small service to run, with no state of its own. rsyslog's queue holds what is unacknowledged.
- Vector is no longer in the path. Its config stays in `deploy/vector/` only to repeat this comparison.
- The envelope gains an optional field. Existing records stay readable.
- Step 1.9 must drop repeated ingest ids and prove exact-byte retrieval. Both are done (ADR 0021).
- Step 1.10 must add production-scale reconciliation and range backfill. Today's audit holds at most 10
  million lines and compares a whole topic.
- UDP was used only for the restart scenario, and UDP loss before rsyslog was not measured.
- SELinux enforcement is proven only at the pilot (Step 1.12).

## Rollback

Remove `90-forward-isp-platform.conf`, restart rsyslog after the pre-restart check, and stop `isp-forward`.
The archive is exactly as before. Steps are in `docs/runbooks/rsyslog-forward.md`.
