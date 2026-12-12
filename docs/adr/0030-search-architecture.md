# ADR 0030: Search architecture: `isp-search`, its boundary with `isp-api`, and its limits

- **Status:** Proposed (Phase 2 part 2.0a; waits for the owner's approval)
- **Date:** 2026-12-04
- **Decided by:** not yet. Settled by the owner already: one Rocky Linux 9 server, `isp-search` in Rust is the only
  reader of Parquet, `isp-api` in Go is the only thing the browser reaches, read-only access, search never starves
  ingestion (`docs/spec/PHASE2_PROMPT.md`)
- **Related:** ADR 0006 (catalog), ADR 0012 (lookup index; accepted 9 Dec 2026, to be reconfirmed on the pilot), ADR 0016 (sessions and port
  blocks), ADR 0018 (admission flag), ADR 0025 (resource priority), ADR 0028 (self-test tenant)
- **Changes (when built):** a new crate `search-core` (2.1), a new service `isp-search` (2.3), a migration for a
  search-only database role (2.4a), systemd unit and RPM (2.3b, 2.10a)
- **Built so far:**
  - **2.1a:** `search-core` catalog pruning through `searchable_segments`, from one read-only snapshot. Too many
    matches is an error, never a shorter list.
  - **Migration 13:** a segment's events span less than its window, so pruning bounds its index scan by the longest
    window (`docs/schema/catalog-v1.md`).
  - **2.1b:** `search-core` opens a pruned segment only below the data root and checks its size and footer against
    the catalog row before reading (item 4). It returns the open file, the footer, and per row group the rows and
    exact event-time range. A failure is `segment_unavailable` with the reason. The full SHA-256 is a separate call,
    not made per query (`docs/schema/segment-v1.md`, section 5a).
    - **Paths:** stricter than item 4. Hidden components (`.inprogress`, `.superseded`) are refused, and so is an
      absolute symlink even when it points inside the root.
  - **2.2b (ADR 0012):** the writer's 1,024-row pages and the page-index region checksum (2.2b1); the checked
    page-index loader and its cache (2.2b2a); the lookup read path (2.2b2b); search metrics and the whole-file
    SHA-256 scrub in passes, the periodic check of item 4 (2.2b3). `isp-search` serves the metrics and runs the
    scrub from part 2.3b.
  - **2.3a1:** the exact lookup in `search-core` (`Searcher::exact`, `search.rs`): the request checked, the window
    exactly the time ± the tolerance, `nat_translation` segments pruned from one snapshot, the matching rows found
    through the page index (ADR 0012) and only their output columns read, page by page. Admission-flagged rows are
    excluded and counted (item 4). The answer states what item 2 lists, with `read_limit` in place of
    `memory_limit`.
  - **2.3a2:** the `isp-search` binary (crate `search-service`): `isp-search run --config platform.yaml`, with a new
    `search` section in `platform.yaml` (schema and example).
    - **Socket:** `search.socket_path`, mode 0660. A file already there is replaced only if it is a socket nobody
      answers on.
    - **Caller:** its uid from `SO_PEERCRED` must be in `search.allowed_uids` (never 0). Anyone else gets 403, and
      their request is never parsed.
    - **HTTP:** hand-written (owner decision 3): one request per connection, an 8 KiB head, a body only with
      `Content-Length` up to `max_request_bytes`, 10 s for the whole request, `Transfer-Encoding` refused.
    - **Request id:** `X-Request-Id`, 1 to 64 characters of `A-Z a-z 0-9 . _ : -`. It is required on `/v1/*`,
      generated for `/health` and `/ready`, and echoed on every answer.
    - **Endpoints:** `POST /v1/lookup` (the JSON is in `search-service/src/api.rs`), `GET /health` and `GET /ready`.
      `/ready` is 200 only while the searchable view can be read and the data root is a directory.
    - **Limits:**
      - connections are capped (`max_connections`); one more gets `busy` at once;
      - searches take one of `max_concurrent_searches` slots, each with its own catalog connection;
      - a search waits at most `queue_wait_ms`, then gets `busy` with `Retry-After`, never an empty answer;
      - a request is checked before it waits.
    - **Errors:** one shape, `{"request_id", "error": {"code", "message"}}`. A message never repeats the
      request's values. An unreachable catalog is `503 catalog_unavailable`, never "no rows".
    - **Database:** item 5's search-only role is migration 16, `search_reader`: `SELECT` on the two searchable
      views only. `isp-search` logs in as `search.user`, a member of it, and search-core's own tests now log in
      the same way. `catalog_reader`'s `INSERT` on `search_audit` stays until audit moves to `isp-api` (part 2.5).
    - **Logs:** one JSON line per request on stderr (request id, caller uid, path, status, rows, time), never the
      lookup's values.
    - **Built ahead of 2.3b:** the concurrency slots and the queue wait of item 6. Still in 2.3b: their metrics,
      `/metrics`, the scrub on a timer, sessions and port blocks, and the systemd unit (with the socket's group).
  - **2.3b1:** sessions in the exact lookup (owner decision 4).
    - **Records read:** `NAT_SESSION` records are pruned from the window widened on both sides by the maximum
      session length (default 24 hours) and the 5-minute clock slack of ADR 0033's cross-check. Within that, only
      the records of the public IP, port and protocol are read, whole, page by page.
    - **Matching:** the records are paired by `sessions::pair` (ADR 0033, decision 7), and the sessions active at
      some instant of the window are returned, with start and end or "unknown".
    - **What is missed:** a session longer than the maximum is still found, with one end unknown. A session longer
      than about twice the maximum that spans T has neither record in the read window, and is missed. The cost
      is about 2 × 24 h / 5 min ≈ 580 windows per tenant and writer shard. The public-IP pruning below cuts that
      to the segments whose address range can hold the address.
    - **Public-IP pruning:** pruning now also uses the catalog's `public_ip` ranges (`segment_ip_ranges`). A segment
      with no range is kept. Translation and session segments are pruned in one snapshot, and together they must
      stay within `max_segments`.
    - **The answer adds:**
      - the session read window;
      - the maximum used;
      - the session records read;
      - the sessions, each with start and end or `null`, its `CREATE` and `DELETE` row ids, and their raw archive
        references.
    - **Exclusions:** admission-flagged session records are excluded and counted like rows, so a session whose
      `DELETE` was flagged stays open.
    - **The row cap** counts rows and sessions in the answer, and caps the session records one search reads.
    - **The page-index loader** now keeps every column's page locations, so whole records are read page by page.
    - **ICMP sessions** (found by address and time, no port) come in 2.3b2.
  - **2.3b2:** port blocks, port ranges, ICMP, filters, IPv4 and IPv6.
    - **The request:** TCP and UDP take one public port or an inclusive range (`public_port_range`), never both;
      ICMP and ICMPv6 take none. An empty range, a port on ICMP, or no port on TCP or UDP is refused before
      anything is read.
    - **Port blocks** (ADR 0016: the asked port within the block during its active time): `NAT_PORT_BLOCK` records
      are read over the same widened window as sessions, from the segments of the public IP and protocol (a block
      that logs no protocol matches TCP and UDP). Only those whose block overlaps the asked port or range are kept.
      Allocation and release records are paired like sessions; the key also holds the event type and the block's
      ports, so a block never pairs with a session or another block. An unknown bound is unbounded, as for
      sessions. ICMP has no ports, so it reads no block segment. No vendor parser writes port blocks yet; the tests
      construct them (ADR 0016: vendor syntax is not invented).
    - **ICMP:** rows and sessions by address, protocol and time, with no port test. ICMP sessions carry their
      vendor's query ids (`bng.icmp_inside_id`, `bng.icmp_outside_id`) in the answer.
    - **Filters:** destination IP and port, subscriber (the PPPoE user), private IP and port, and router (its
      inventory id). Each one given must hold, on rows, sessions and blocks alike. A record that does not log the
      field does not match it, so a destination filter leaves no port block. Text is compared byte for byte;
      addresses after IPv4-mapped IPv6 is made IPv4. A session's subscriber is the first of its records that has
      one. Filters narrow the answer; they do not narrow what is read.
    - **IPv4 and IPv6:** the same paths. A segment that holds both families has a wide `public_ip` range, so the
      catalog keeps it for most addresses; it is read and gives nothing.
    - **The answer adds** the port blocks (with their first and last port), the port-block records read, and each
      session's query ids. The row cap counts rows, sessions and port blocks together, and caps session records and
      block records each.
  - **2.3b3:** monitoring, the scrub on a timer, changed segments unavailable (owner decision 5), the systemd unit,
    and the segments' read access (owner decision 6).
    - **`/metrics`, `/health` and `/ready`** on `search.metrics_listen` (loopback; default `127.0.0.1:9640`) for
      `isp-monitor`, from `isp-search`'s own small server (`monitoring.rs`), so it does not link the Kafka client.
      Item 6's "a metric when hit":
      - answers on the socket by HTTP status (`isp_search_requests_total{status}`, refusals included);
      - `busy` answers by limit (`isp_search_busy_total{reason="queue_wait"|"connections"}`);
      - searches refused for `max_segments` (`isp_search_too_many_segments_total`);
      - incomplete answers by reason (`isp_search_incomplete_answers_total{reason}`: `timeout`, `row_cap`,
        `read_limit`, `segment_unavailable`), answers by result and a time histogram (`isp_search_answer_seconds`);
      - slots and connections in use with their limits, readiness, the version, and everything of part 2.2b3.

      Every label value comes from a fixed list.
    - **The scrub on a timer:** one thread with its own catalog connection as `search.user`. Passes of at most
      `search.scrub.max_pass_gib` at `mib_per_second`, `pause_seconds` apart, each resuming where the last one
      stopped; the position is held in memory, so a restart begins a new cycle. A stop is seen within one hashed
      1 MiB chunk, so stopping never waits for a whole file. One JSON line per pass and one per failure.
    - **Changed segments (owner decision 5):** a segment whose whole-file SHA-256 differs is marked as the scrub
      finds it, before the pass ends, and logged once (`"event": "segment_changed"`). From then on it is never
      opened: every answer that needs it is incomplete (`segment_unavailable`) and lists it with
      `checksum_differs`, while the other segments still answer. `isp_search_segments_changed` counts them;
      `isp-monitor`'s new built-in check `segments_changed` raises the critical alert `SegmentsChanged` while it is
      above 0. A lookup alone never says `checksum_differs`: it checks the size and the footer, and notices a change
      only if it decodes the changed page (`bad_data`).
    - **`isp-monitor`** polls `isp-search` at `search.metrics_listen`. The shipped rules add `search_down`
      (`service_not_ready`, warning after 120 s, inhibits nothing) and `segments_changed` (critical).
    - **The unit** `deploy/systemd/isp-search.service` (item 6):
      - `CPUWeight=20`, `IOWeight=20`, `Nice=10`, and `OOMScoreAdjust=500`, so the kernel ends search before
        ingestion;
      - placeholder `CPUQuota=200%` and `MemoryMax=2G`, with `MemoryHigh` at 85%, until D-18 and part 2.10d;
      - `ReadOnlyPaths=/data/parquet` under `ProtectSystem=strict`;
      - the socket's group `isp-search-clients` as `Group=`, in `RuntimeDirectory=isp-search` (0750);
      - the shared read group through `SupplementaryGroups=isp-data-read`;
      - the hardening of the pipeline's units (exposure 1.3 locally; the forward suite checks it in Rocky 9).

      Its RPM, accounts, groups, secret and Ansible tasks come with part 2.10.
    - **Segment access (owner decision 6):** the writer creates segment files 0640 and partition directories 0750,
      and its unit's `UMask` is now 0027 so those modes hold. Manifests (0600), `.inprogress`, `.superseded` and a
      root the writer creates itself (0700) stay private. Directories are never `chmod`ed, which would clear the
      inherited set-group-ID bit.
    - **Tests:**
      - the writer's CLI test checks each mode;
      - with PostgreSQL, a byte changed inside one segment's data is found by the scrub, marked and reported once
        across passes; later answers list it with `checksum_differs` and the other segments answer exactly as
        before; it is counted in the metrics, which `isp-monitor`'s parser reads; a new process reads it again; a
        stop inside a file leaves that segment for the next pass;
      - over the socket and the monitoring port, the same through the real service and its timer;
      - `isp-monitor`'s check on fake data;
      - the pipeline suite runs `isp-search` in every scenario. In the clean run, two scrub cycles confirm every
        segment the writers published, with no failure, and the monitor sees it up and ready.
  - **2.3c1:** the oracle tests (`crates/search-core/tests/oracle.rs`, in `make test-integration`). Each exact lookup
    is compared, field by field, with the answer computed from a brute-force scan of the same stored data.
    - **The scan** reads every Parquet file under the data root whole, with Arrow's plain reader: no catalog pruning,
      no page index, no row selection. It decides from the catalog table itself whether search may use a file.
    - **The expected answer** is computed in the test from this ADR and ADRs 0016 and 0033, with its own pairing and
      filters, sharing no code with search's read path. It covers rows, sessions with their bounds, port blocks,
      excluded (flagged) rows, the window and the session read window.
    - **The generated dataset** (seeded; `ISP_ORACLE_SEED` replays another seed) has about 24,000 rows. It has two
      tenants with two writers each, plus the self-test tenant, written with 300-row row groups and 128-row pages.
      It holds:
      - translations, sessions and port blocks on IPv4 and IPv6, with ICMP;
      - late arrivals, repeated identical lines and flagged rows;
      - sessions written at close or as they happen, lost halves, exact duplicates, untimed records, and keys used
        again after their session ended;
      - an uncatalogued writer, a superseded one, and one quarantined segment per event type.
    - **The checks (default seed, 1,209 lookups, every answer equal to the scan):**
      - every sampled event is found by its own lookup, IPv4-mapped addresses included, unless search must leave it
        out (flagged, or in a file search may not use);
      - an event exactly on the window's bound is found, and one nanosecond outside it is not;
      - repeated identical lines come back as separate events;
      - random lookups with any protocol, ports, times, tolerances and filters;
      - sessions and port blocks are found at an instant inside them, with both ends, under the one-hour and
        24-hour maximums;
      - a lookup naming `_selftest` is refused.
      - The test also asserts that it met each case: rows left out from quarantined, uncatalogued, superseded and
        self-test files; flagged and late rows; unknown starts, open ends, merged duplicates, untimed records and
        empty answers.
    - **The golden fixtures** (MikroTik and BNG) are each found by their own lookup at tolerances 0 and 60, and every
      answer equals the scan.
    - **Found by the test, in the test's own generator, not in search:** two later sessions could reuse one key and
      overlap, which a real NAT cannot do and no pairing can tell apart. Each key is now used again only after its
      latest session ended.
  - **2.3c2:** the same oracle against the real service, over its socket, on data that went through the whole
    pipeline, and on the real sample with counts only.
    - **`crates/search-oracle`** (development only, never packaged; the RPM lists its binaries) holds the oracle
      model, moved out of 2.3c1's test so that both use one copy. It also has:
      - `isp-search`'s JSON, written and read independently of `search-service`. Decoding also checks each answer
        against itself: every RFC 3339 time against its nanoseconds, every count against its list, and `start_known`
        and `ended` against the bounds.
      - a lookup planner;
      - the binary `isp-search-oracle`, built by `make build-static` for the pipeline suite only.
    - **`isp-search-oracle check`**, inside the pipeline's collector:
      - scans `/data/parquet` whole against a dump of `isp_catalog.segments`, kept in the container's memory-only
        `/data`;
      - plans lookups from the stored rows:
        - each sampled row and session record by its own lookup, expected found unless search must leave it out;
        - the window's bounds, to the nanosecond;
        - repeated identical lines;
        - random lookups;
        - one lookup naming `_selftest`, which must be refused;
      - sends them through a child process running as `search.allowed_uids`' uid (985), never root, with the
        socket's group (`isp-search-clients` in production; root's group in the test stack);
      - compares every answer with the oracle's.
      - It reports counts only. `--counts-only` keeps every value out of all output, errors included.
    - **In the pipeline suite**, after the data is final:
      - **clean run:** each sampled row found, bounds, repeated identical lines, random lookups;
      - **identical lines:** each copy returned as its own row;
      - **writer killed mid-file:** the crashed writer's partial files under `.superseded/` are scanned (counted as
        unreadable), and each replayed row is returned once;
      - **golden fixtures:** each BNG session record found by its own lookup; the MikroTik fixtures keep their own
        dates, so their rows are flagged and left out (below);
      - **the real sample** in monitor and enforce mode.
      - `isp_search_answers_total` rises by exactly the number of lookups.
    - **Found by the oracle, in the test data, not in search:** `isp-replay synth` stamps every line
      "Nov 19 00:mm:ss" (RFC 3164 has no year). On a run weeks later that is beyond the 1-day late window, so
      monitor-mode admission flags every synthetic row `ADMISSION_WOULD_QUARANTINE`, and search rightly returns none.
      Phase 1's pipeline checks never looked at the flags.
      - The scenarios that check search now move the synth lines to two hours before the run, in the routers' zone,
        as the BNG fixtures already were.
      - The other scenarios keep the fixed date, which none of their checks depends on.
    - **The real sample** (920,806 lines, read-only, sent only into memory-only containers; counts only, 12 Dec
      2026):
      - **Monitor mode:** 920,504 rows in 23 segments (302 lines quarantined `UNKNOWN_DEVICE`). Every row is flagged:
        the lines are weeks behind the receive time, beyond the 1-day late window.
        - The oracle's 600 lookups (300 sampled rows, 300 random) gave every answer equal to the scan. Each sampled
          row was left out, and each answer's count of rows left out matched the scan's: 54.6 and 58.0 million over
          the 600 answers in two runs (segment boundaries differ between runs, so different rows are sampled).
        - The scan took 20–21 s and the lookups 125–188 s.
        - The run reconciles with 0 unexplained, and 20,000 of 20,000 sampled rows match the archive byte for byte.
      - **Enforce mode:** every line is quarantined: 919,898 `CLOCK_SKEW`, 606 `NAT_POOL_MISMATCH` and 302
        `UNKNOWN_DEVICE`, with 0 unexplained. The lines are now older than the late window's 30-day maximum, so
        nothing is searchable and no real row can be found.
        - The oracle has nothing to compare; it checks only that `_selftest` is refused.
        - **The run reports failed:** with nothing stored, the archive byte check has no row to sample, and
          `verify-raw` passes only when it sampled at least one. That check is left strict, because it is the
          archive check, until the owner decides.
      - **Not shown on real data:** a real row found by its own lookup. That needs a sample younger than the late
        window (a fresh export), or the pilot.

## Owner decisions (11 Dec 2026)

1. **No DataFusion: Parquet is read directly,** as the lookup path of part 2.2b does: only the row groups and pages
   that may match, then only the matching rows' output columns. Item 6's DataFusion memory pool is replaced by the
   row cap, a per-search read limit (bytes read from segment files; a cut answer says `read_limit`) and systemd's
   `MemoryMax`. `target_partitions` does not apply.
2. **The stable row id is the event id,** `<ingest_stream>@<ingest_position>` (ADR 0008): one per received line,
   unchanged if a segment is ever rewritten.
3. **The Unix-socket HTTP/1.1 is hand-written and bounded,** like the pipeline services' `/metrics` endpoint: no
   HTTP library and no async runtime (part 2.3a2).
4. **The maximum session length is 24 hours by default,** configurable as `search.max_session_hours` up to 7 days
   (ADR 0033, decision 3; part 2.3b1).
5. **A segment the scrub found changed is treated as unavailable** until an operator acts. Search stops reading
   it; every answer that would need it is incomplete with reason `checksum_differs` and lists the segment; a
   metric drives an `isp-monitor` alert. `isp-search` is read-only and cannot quarantine it in the catalog, so this
   is held in memory: after a restart the next scrub pass finds it again (part 2.3b3).
6. **`isp-search` reads the segments through a shared read group** (part 2.3b3).
   - **The writer** creates published segment files 0640 and partition directories 0750. Manifests and in-progress
     files stay private.
   - **Ansible** makes `/data/parquet` `isp-writer:isp-data-read`, mode 2750, so new entries inherit the group.
     Only `isp-search` is in `isp-data-read` (`SupplementaryGroups=`), and its unit also mounts the path
     read-only. Others still get nothing.
   - **Not chosen:** running search as the writer's account (it could read the writer's password file and signal
     its processes), and `CAP_DAC_READ_SEARCH` (it reads any file on the host).

## Context

The primary query is a public IP, a public port, a protocol and a time, with an explicit tolerance (spec 7.1). The
data is Parquet segments, format v2, sorted by `public_ip`, `public_port`, `protocol`, `event_time_utc`
(`docs/schema/segment-v1.md`), listed in the PostgreSQL catalog. Search runs on the same server as rsyslog, Kafka and
the pipeline (ADR 0014), so it must never take the resources that ingestion needs.

## Decision

1. **Two processes, two validation layers.** `isp-api` authenticates, authorizes, resolves the user's tenants,
   validates, rate-limits and writes the audit row. It then asks `isp-search`, which validates the request again,
   prunes with the catalog, reads Parquet and answers. `isp-api` never opens Parquet; `isp-search` never sees a
   session, a password or the browser.
2. **The boundary is HTTP/1.1 with JSON over a Unix socket.**
   - **Socket:** `/run/isp-search/search.sock`, mode 0660, group `isp-search-clients`. Only `isp-api`'s account is in
     that group. `isp-search` also checks the caller's uid from the kernel (`SO_PEERCRED`) against a configured list.
   - **Endpoints:** `POST /v1/lookup`, `POST /v1/export` (streamed NDJSON, written to a CSV file by `isp-api`), `GET /v1/live`
     (ADR 0032), `/health`, `/ready`. All are versioned. Debugging is `curl --unix-socket`.
   - **Every request carries a request id**, the tenant ids `isp-api` authorized, the criteria, and limits that may
     only be smaller than `isp-search`'s own caps.
   - **Every answer states:**
     - the exact time window used (from and to, UTC) and the tolerance;
     - segments considered and read, row groups read, and bytes scanned;
     - `complete: true|false` with the reasons when false: `timeout`, `row_cap`, `memory_limit`,
       `segment_unavailable`;
     - `index_fallback` when the lookup index was missing or failed its checksum (slower, still correct, not a
       cut-short);
     - the catalog snapshot time.
   - **A busy answer:** when every search slot is taken, a request waits at most a configured time and then gets
     `busy` with a retry hint, never an empty result.
   - **Options considered for the boundary:** gRPC needs code generation in both languages and HTTP/2; cgo linking of
     a Rust library into Go puts a crash in search into the API process. Both were rejected.
3. **Pagination is by an opaque cursor.**
   - **What it holds:** a hash of the criteria, the catalog snapshot time, and the position (segment, row group, row).
   - **Signing:** an HMAC with a key from a root-owned secret file.
   - **Reuse:** a cursor used with other criteria, or after its segment was superseded, is refused with a clear
     error.
   - **Stability:** segments published after the snapshot are not mixed into later pages; the response says data
     newer than the snapshot may exist.
4. **What search may return.**
   - **Segments:** only from `isp_catalog.searchable_segments` (published only). That excludes quarantined,
     superseded and uncatalogued files.
   - **Admission flag:** rows carrying `VALIDATION_FLAG_ADMISSION_WOULD_QUARANTINE` are excluded (ADR 0018, phase plan),
     proved by a test in 2.3c.
   - **Self-test tenant:** tenant `_selftest` (ADR 0028) is never returned to people. Only the deploy smoke test's
     one-time account may search it (2.10b).
   - **Paths:** Parquet paths come only from the catalog's relative path under the configured data root, checked
     against `..`, absolute paths and symlinks leaving the root.
   - **Integrity:** every file's size and footer are checked against the catalog before reading. The full SHA-256 is
     checked by the verify and rebuild commands, not by every query. The cost of checking per query is measured in
     2.2a and reported, so the owner can choose.
5. **Read-only by design.**
   - **Service account:** its own, `isp-search`, non-root.
   - **Data:** a read-only bind of the data directory (`ReadOnlyPaths=`). The rest is `ProtectSystem=strict`.
   - **Database:** a new group role with `SELECT` on the searchable views only (migration 13 or later). The existing
     `catalog_reader` also holds `INSERT` on the old `search_audit` table; that grant is removed in the same
     migration, because audit moves to `isp-api` (ADR 0031).
   - **Network:** no network listener except `/metrics` on a loopback port, as the pipeline services do, read by
     `isp-monitor`.
6. **Search can never starve ingestion.**
   - **systemd:**
     - `CPUWeight=20` and `IOWeight=20`, against the pipeline's 50 and rsyslog's 100 (ADR 0025);
     - `Nice=10`;
     - `CPUQuota` and `MemoryMax`, with `MemoryHigh` at 85% of `MemoryMax`. Both are placeholders until D-18 and are
       measured in 2.10d.
   - **DataFusion:** a fixed-size memory pool below `MemoryMax`. Disk spilling is off, so a query that needs more
     stops with `memory_limit` instead of filling the disk. `target_partitions` is capped.
   - **Limits, all config values with a documented default and a metric when hit:**
     - concurrent searches (default 4);
     - queue wait (default 2 s);
     - query timeout (default 30 s, hard maximum 120 s);
     - rows per page (default 500);
     - rows per search (default 100,000);
     - window length (default 31 days);
     - tolerance (default ±60 s, hard maximum ±3,600 s);
     - export rows (default 1,000,000).

     The defaults are proposals, to be set with the owner after 2.10d.
   - **The proof** is a measurement in 2.10d: ingestion's rate and lag with and without concurrent searches.
7. **Never silently widen or hide.** The window is exactly the requested time ± the stated tolerance. A cut-short or
   failed search is never shown as complete. `isp-search` being down gives a clear 503 through `isp-api`, never "no
   results".
8. **Export files expire after 7 days (owner, 4 Dec 2026).** An export is a job, as in spec 7.4.
   - **Writing:** `isp-api` streams the rows from `isp-search` and writes the CSV file, with formula-injection
     protection, into its own directory (`/var/lib/isp-api/exports`, mode 0700, owned by `isp-api`).
   - **Limits:** row and size caps per export, and a cap on the directory's total size; all are config values with a
     metric. A full directory refuses new exports with a clear message.
   - **Download:** only by the user who made the export, with `Cache-Control: no-store`. Every download is audited.
   - **Expiry:** files are deleted 7 days after creation by `isp-api`'s own timer. The deletion is audited, and the
     export record stays in the audit (ADR 0031).
   - **Backups and disk:** export files are not backed up; they can be made again from the same query. Their
     directory is on the server's disk budget (D-18).
9. **Sessions and port blocks** follow the schema (ADR 0016).
   - **A port-block row** matches when the port is inside its block and the time is inside its allocation.
   - **A session row** matches inside its start and end.
   - **No producer yet:** the MikroTik parser emits per-connection records only, so these are tested with fixtures
     written through the real segment writer.

## Consequences

- One more service, account, unit, socket and RPM to deploy and watch (2.10a, 2.10b). `isp-monitor` gains it in
  `PipelineDown`-style readiness checks.
- The two-process split costs one local hop per request (well under a millisecond on a Unix socket); the safety of
  keeping Parquet and DataFusion out of the API process is worth it.
- Limits that are too tight show as `busy` or cut-short answers on screen; they are config values the owner can raise
  after 2.10d.
- The lookup index (ADR 0012) plugs in behind the same boundary; this ADR does not depend on its outcome.
