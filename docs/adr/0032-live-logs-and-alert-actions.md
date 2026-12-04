# ADR 0032: Live logs and alert actions from the web UI

- **Status:** Proposed (Phase 2 part 2.0a; waits for the owner's approval)
- **Date:** 2026-12-04
- **Decided by:** not yet. Settled by the owner already: live tail never slows ingestion and is audited; alerts are
  email plus the Web UI; acknowledge and mute are audited (monitoring spec sections 4.2 and 5.3, D-25)
- **Related:** ADR 0021 (worker and writer, the transactional topics), ADR 0022 (`isp-monitor` and its control
  socket), ADR 0030 (`isp-search`), ADR 0031 (audit)
- **Changes (when built):** `isp-search` (a live module, 2.9c), `isp-api` (2.9b, 2.9c), `isp-monitor`'s control
  socket (2.9b)

## Context

Live logs show newly parsed records as they arrive, from `normalized.events`. Kafka listens on loopback with
PLAINTEXT and no authorization (`server.properties.j2`), so a consumer's read-only behaviour is a property of our
code, not enforced by the broker. Alerts are owned by `isp-monitor`. Its control socket records the caller's uid
from the kernel (`SO_PEERCRED`) with every acknowledgement and silence, so a call made by `isp-api` would today
record "isp-api", not the person.

## Decision

### Live logs

1. **One live reader, inside `isp-search`.** `isp-search` is already the read-only, low-priority reader, and it is
   written in Rust next to the existing Kafka and protobuf code.
   - **How it reads:** one Kafka consumer that **assigns** every partition of `normalized.events` at the end offset.
   - **No consumer group:** it does not join the workers' group or any other group, never commits offsets, and has
     no producer.
   - **Isolation:** `isolation.level=read_committed`, so aborted copies (ADR 0021) are never shown.
   - **Quarantine stream:** a second, identical reader for the quarantine topic serves the quarantine view, for the
     roles allowed to see it.
   - **Lifetime:** the reader runs only while at least one stream is open.
2. **Fan-out with drops, never back-pressure.**
   - **Per viewer:** each viewer has a bounded queue. When it is full, lines are dropped and counted.
   - **The browser sees:** "N lines skipped to keep up", and a "sampled" badge above the rate limit.
   - **The Kafka reader** never waits for a viewer.
3. **Path:** `isp-api` opens `GET /v1/live` on `isp-search`'s socket (NDJSON) and relays it to the browser as
   Server-Sent Events. Filters are applied in `isp-search`, before anything leaves it: router, source IP, PPPoE user,
   NAT IP, private IP, protocol, destination, and text contains.
4. **Bounds, all config values with a metric when hit:**
   - **Rate:** 200 lines per second to one browser.
   - **Duration:** 30 minutes per stream; then the stream ends and the page offers to restart it.
   - **Streams:** 5 open in total and 2 per user.
   - **Line size:** each line clipped to 2 KiB.
   - These are the monitoring spec's examples, proposed as defaults.
5. **Who may see what (owner, 4 Dec 2026):**
   - **No live logs:** `viewer` and `auditor`.
   - **`investigator`:** live logs with parsed fields and the raw line, tenant-restricted.
   - **`device_admin`:** parsed fields without PPPoE user names, and the quarantine stream, **never raw lines**.
   - **`platform_admin`:** the same as `device_admin`.
   - **Enforced twice:** `isp-api` asks for raw lines only for an allowed role, and strips them again before sending.
6. **Every stream start and stop is audited** (ADR 0031): the user, the filters, start, end, lines sent and lines
   skipped.
7. **Proof that ingestion is not slowed:** the worker's and writer's rate and lag with the maximum number of open
   streams, in the e2e tests (2.9c) and on the pilot (2.10d).

### Alert actions

8. **Reading alerts:** `isp-api` reads open alerts from `isp-monitor`'s loopback JSON API, and history from
   `isp_monitor.alert_events` through `api_reader` (ADR 0031). The bell count comes from the same JSON API.
9. **Changing alerts goes through `isp-monitor`'s existing control socket, extended with an `on_behalf_of` field.**
   This is a change to `isp-monitor` in part 2.9b.
   - **Who may set it:** `isp-monitor` accepts the field only from uids in a configured list (`isp-api`'s account)
     and refuses it from anyone else. The uid is still taken from the kernel.
   - **What is recorded:** in `alert_events`, as `<user> via isp-api (uid N)`.
   - **The CLI path:** for a person at the server it does not change.
   - **Socket access:** `isp-api`'s account is added to the socket's group by the deploy role.
10. **The order of an action:**
    1. `isp-api` checks the role: acknowledge and silence are for `device_admin` and `platform_admin` (owner,
       4 Dec 2026). The `auditor` sees alerts and the operations pages read-only.
    2. It requires a comment, and an end time for a silence.
    3. It writes the audit row.
    4. It calls the socket.
    5. If the call fails, a second audit row records the failure, and the user sees the error.
11. **Muting a device permanently, and editing its threshold, are inventory changes,** not alert actions. They go
    through the inventory's controlled reload (AT-01). That write path from `isp-api` does not exist yet: the
    inventory is a root-owned file. It is designed as an addendum to this ADR before part 2.9d. Until then the UI
    offers only the time-limited silence.
12. **Email keeps working as before.** The UI adds a channel; it does not replace one.

## Options considered

| Option | Result |
|---|---|
| **Live reader inside `isp-search`, assigned partitions, no group** | **Proposed.** One reader for all viewers, no group to rebalance, no offsets, lowest priority already applied |
| A consumer group per viewer, in `isp-api` (Go Kafka client) | Not proposed: a second Kafka client library, a Go protobuf decoder for the canonical event, and one broker connection per viewer |
| A separate `isp-live` service | Possible later. It adds one more unit, account and RPM for no gain today |
| `isp-api` writes `alert_events` directly | Rejected: `isp-monitor` owns the lifecycle (ADR 0022); two writers would disagree |
| WebSocket instead of SSE | Not proposed: the stream is one-way; SSE reconnects by itself and passes through nginx simply |

## Consequences

- `isp-search` holds one Kafka connection while anyone watches. Its CPU and memory caps (ADR 0030) also bound the
  live path.
- The trust in `on_behalf_of` rests on the kernel uid of the caller and the socket's permissions. A compromised
  `isp-api` could name any user; its own audit row would still show the action.
- Because Kafka has no authorization, a bug in our live reader could, in theory, commit offsets for another group.
  It is prevented by never setting a group id that a worker uses and never calling commit, and tested by checking the
  workers' group offsets during a live stream (2.9c).
