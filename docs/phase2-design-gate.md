# Phase 2 design gate (part 2.0a)

**Date:** 2026-12-04 (2.0a; revised in 2.0a2 after the owner's review). **Branch:** `phase-1`. **Prompt:** [`docs/spec/PHASE2_PROMPT.md`](spec/PHASE2_PROMPT.md).
Documents only: no code changed in this part.

## 1. Start conditions

| Condition | State |
|---|---|
| 1. Phase 1 closed: CI green, 1.12e table done, owner "go" | **Met.** CI green on 4b531fb; `docs/acceptance/phase1.md` and the closing report; owner "go" on 4 Dec 2026 |
| 2. The `kafka-restart` stall closed with a green CI and an ADR note | **Settled by the owner (4 Dec 2026):** the stall is an accepted open item and does not block parts 2.0 to 2.9. Before that: **not met as written.** On 3 Dec 2026 the owner accepted the stall as an open item instead (closing report section 3): detected by `OffsetsUnstable`, no record lost, cause to be settled on the pilot. The prompt was written on 2 Dec, before that decision. **Owner decision needed:** does the 3 Dec acceptance satisfy this condition for parts 2.0 to 2.9? |
| 3. Pilot machine named (deploy parts 2.10 only) | Not yet. It is **D-18** (owner, 4 Dec 2026), needed only for 2.10 |

## 2. Conflicts between the prompt and the repository, and what is used instead

| Prompt says | Repository has | Used instead |
|---|---|---|
| ADRs 0028 to 0031 | ADR 0028 is the deployment self-test | **ADRs 0029 to 0032** (same order and subjects) |
| "Migrations 12 and later" (2.4a) | Migration 12 is the self-test tenant | **Migrations 13 and later** |
| D-35 is the pilot machine | In `docs/open-questions.md`, D-35 is the real forward capacity. The pilot VM is part of **D-18** | **D-18** for the pilot machine; D-35 stays the capacity measurement (owner, 4 Dec 2026) |
| ADR 0028 replaces nothing | ADR 0013 (UI choice, open) exists | ADR 0029 supersedes ADR 0013 when accepted |
| Audit table design (2.5) | Migration 1 has `isp_catalog.search_audit`: append-only, searches only, no hash chain, never written to | ADR 0031: a new `isp_audit.events` with a hash chain; the old table stays (forward-only) and loses its grants |
| `isp-search` read-only | `catalog_reader` (migration 1) has `INSERT` on `search_audit` | ADR 0030: a new search-only role, built as migration 16 `search_reader` (2.3a2); `catalog_reader`'s grant is removed when audit moves to `isp-api` (2.5) |
| Viewer: "no subscriber search" | `isp_catalog.roles` describes viewer as "read-only access with masked subscriber data"; D-14's default is "masked for viewer" | Owner question 2 |
| 2.3a: "DataFusion reading only the needed row groups and columns"; ADR 0030's DataFusion memory pool | No DataFusion; part 2.2b reads Parquet directly by row group and page | **Parquet directly** (owner, 11 Dec 2026): `search-core` reads only the matching rows' pages; the row cap, a per-search read limit (`read_limit`, in place of `memory_limit`) and systemd's `MemoryMax` bound a search |
| 2.3a: "a stable row id" | Not defined | **The event id** `<ingest_stream>@<ingest_position>` (ADR 0008; owner, 11 Dec 2026) |

## 3. Gaps between the documents and the code

1. **The monitoring spec does not fully match `isp-monitor`.**
   - **Built:** sections 1, 2, 5.1, 5.2 and 5.3 (email) match ADR 0022 and the code. The built-in checks are
     `device_silent`, `device_all_quarantined`, `service_not_ready`, `disk_used_percent`, `consumer_lag`,
     `quarantine_spike`, `nat_pool_mismatch`, `unknown_sender` and `offsets_unstable`. Inode use is a metric
     without a rule.
   - **Not built, from section 3:**
     - the disk-full prediction, SMART and RAID;
     - disk I/O, CPU, RAM and swap;
     - UDP receive errors and network;
     - the systemd state of rsyslog, Kafka and PostgreSQL;
     - rsyslog's `impstats` queues;
     - PostgreSQL connections;
     - chrony, certificate expiry, the backup result and the heartbeat.
   - **History:** ADR 0022 planned them for Step 1.12, and Step 1.12 did not build them.
   - **Why it matters:** the Phase 2 Server and Overview pages (2.9a) need them. **Proposal:** a part before 2.9a
     (for example 2.9a0) adds them to `isp-monitor`, each with a unit test on fake data. Owner question 10.
2. **The search exclusion of `ADMISSION_WOULD_QUARANTINE` rows** (ADR 0018, `docs/phase-plan.md`) is not in the
   prompt's 2.3c. **Added** to ADR 0030 and to 2.3c's oracle tests.
3. **The self-test tenant `_selftest`** (ADR 0028) must never appear in people's searches, but the 2.10b smoke test
   must search its event. Designed in ADR 0030 (only the smoke test's one-time account may search it).
4. **Alert actions record the kernel uid** of the control socket's caller (`crates/monitor/src/control.rs`). A web
   user acting through `isp-api` would be recorded as `isp-api`. ADR 0032: an `on_behalf_of` field, accepted only
   from `isp-api`'s uid (a change to `isp-monitor` in 2.9b).
5. **No write path for device edits from the UI.** The inventory is a root-owned file with a controlled reload
   (AT-01). 2.9d needs a design (an ADR 0032 addendum) before it is built. Until then, only time-limited silences from
   the UI.
6. **Session and port-block records have no producer.** The MikroTik parser emits per-connection records only.
   2.3b's session and port-block matching is tested with fixtures written through the real segment writer.
   **Part B (BNG, ADR 0033) adds a session producer.** The BNG writes a session's SADD and SDEL when the session
   closes, so **a session can be written long after it started (owner, 9 Dec 2026):** a lookup at time T must read
   rows written up to **T + a maximum session length**, not only T ± the tolerance. That maximum is proposed as a
   2.3b setting and is not decided now.
7. **Kafka has no authentication or authorization** (PLAINTEXT on loopback). The live reader's "read-only" is a
   property of our code, and is tested (ADR 0032).
8. **The monitoring spec's roles differ from the prompt's.**
   - **Operations pages:** section 4.3 gives them to `platform_admin` **and `auditor`**. The prompt's auditor sees
     only audit and export history.
   - **Acknowledge:** section 5.3 gives it to a "NOC/device-admin role", and there is no NOC role.

   Owner questions 2 and 9.
9. **Exports:** spec 7.4 lists an export lifecycle (creation, download, cancellation, expiry); the prompt's 2.7 is a
   streamed export. **Owner, 4 Dec 2026:** export files expire after 7 days, and the record stays with the audit. So
   an export is a stored file with a 7-day expiry (ADR 0030 item 8); creation, download, expiry and failure are
   audited (ADR 0031).
10. **CSV formula characters:** spec 7.4 lists `=`, `+`, `-` and `@`; the prompt adds tab and carriage return. The
    prompt's wider set is used.
11. **Node.js on the dev machine:** the Linux side has no Node (only the Windows install under `/mnt/c`). Playwright
    and the Playwright MCP (2.0b) need a Linux Node, so the install command is shown for the owner's approval in 2.0b.
    Go 1.27.4 is installed.
12. **Stale documents corrected in this part.** These no longer claim Prometheus, Alertmanager or Grafana:
    - the architecture document, the overview and the phase plan;
    - `docs/open-questions.md` (D-25) and `docs/runbooks/kafka.md`;
    - a note at the top of the owner's spec v1.0.

    The owner's spec text itself is otherwise unchanged.

## 4. ADRs (all Proposed)

| ADR | Subject | Waits for |
|---|---|---|
| [0029](adr/0029-ui-technology-and-design-system.md) | UI technology and design system: option A (Go templates, HTMX, uPlot) against option B (React, TypeScript), with measured sizes; strict CSP | **The owner decides after the mockups (2.0a3)** |
| [0030](adr/0030-search-architecture.md) | `isp-search` ↔ `isp-api` boundary, read-only access, limits, never starving ingestion | Approval; numeric limits after 2.10d |
| [0031](adr/0031-authentication-sessions-and-audit.md) | Argon2id, sessions, cookies, CSRF, lockout, bootstrap, MFA hook, hash-chained audit | Approval (owner's answers applied) |
| [0032](adr/0032-live-logs-and-alert-actions.md) | Live logs from one read-only reader; alert actions through `isp-monitor` with the acting user | Approval (owner's answers applied) |

## 5. Owner answers (4 Dec 2026)

| # | Question | Answer | Applied in |
|---|---|---|---|
| 1 | Accounts and concurrent users | **Open (owner only).** Designed for 10 accounts and 5 concurrent users until then; all limits are config values | ADR 0031 |
| 2 | Roles, D-14 | Viewer sees **masked** PPPoE usernames and **no** NAT mappings; `device_admin` does **not** see raw log lines | ADR 0031, ADR 0032 |
| 3 | Case reference | **Mandatory for every search and export:** free text with a minimum length (default 10 characters), plus an optional reference field | ADR 0031 |
| 4 | Idle timeout | **30 minutes idle, 8 hours absolute** | ADR 0031 |
| 5 | Audit retention (D-04) | **At least 365 days, never deleted automatically** until legal decides. **Export files expire after 7 days**; the export record stays with the audit | ADR 0031, ADR 0030 |
| 6 | Production TLS certificate | **Open (owner only).** The pilot uses a self-signed certificate made by the deploy role | 2.10a |
| 7 | Router timezone and NTP (D-05) | **Open (owner only).** Asia/Karachi stays the documented default (ADR 0009) | — |
| 8 | UI language | **English first;** UTF-8 and logical CSS properties so Urdu right-to-left can be added later | ADR 0029, section 6 |
| 9 | Alert actions, auditor | `device_admin` and `platform_admin` acknowledge and silence; the **auditor sees the operations pages read-only** | ADR 0031, ADR 0032 |
| 10 | Missing host checks | **Yes:** the missing `isp-monitor` host checks and the heartbeat become their own part **2.9a0**, before 2.9a | Section 7 |
| 11 | Start condition 2 | **Yes:** the `kafka-restart` stall is an accepted open item and does not block parts 2.0 to 2.9 | Section 1 |
| 12 | Pilot item number | **D-18.** D-35 is the capacity measurement. The pilot is not named yet; needed only for 2.10 | Section 2 |

## 6. UI design direction (owner, 4 Dec 2026)

The UI must look like a professional log and security platform. **Wazuh and Graylog are references for layout ideas
only:** no copied code, logos, icons, colours taken as branding, or names. Everything below is built by us. Fonts,
icons and chart code are bundled in the repository and served from our own origin, so the CSP allows `'self'` only
(ADR 0029).

### 6.1 Shell (every page)

- **Left sidebar, grouped navigation,** collapsible to icons. Groups and pages, each shown only to roles that may open
  it (the server still checks every request):
  - **Investigate:** CGNAT search, saved searches, exports.
  - **Monitor:** overview, device status, alerts, live logs.
  - **Administer:** devices, users and roles, quarantine, system.
  - **Audit:** audit log, export history.
- **Top bar:**
  - **Global time-range picker:** relative ranges (15 min, 1 h, 24 h, 7 d, 30 d) and an absolute from and to.
  - **Timezone display:** always visible, for example "UTC" or "Asia/Karachi (UTC+05:00)", switchable. The stored
    value is UTC.
  - **The alert bell** with a count; critical and warning are shown with icon, number and colour.
  - **The user menu:** role, theme, password, logout.
  - **The red critical banner** below the top bar while a critical alert is active.
- **Filter pills** under the top bar: each pill is `field: value`, can be negated, edited or removed, and is part of
  the page's state. A zoom or a histogram drag that changes the time window becomes a visible pill and changes the
  time picker. It is never a silent change.

### 6.2 Dashboards (Overview, Device Status, Alerts)

- **KPI tiles:**
  - each shows a value, its unit, the change against the previous period, a sparkline, and a status (icon, text and
    colour);
  - for example lines per second, Kafka lag, quarantine %, disk used, routers silent and active alerts.
- **Time-series charts:** a hover crosshair with values, drag-to-zoom on the time axis (sets the global time range),
  "reset zoom", and a legend that toggles series.
- **Charts and tables:**
  - **Donut and bar charts:** for shares, for example lines by router or quarantine by reason. Each donut has a legend
    table, so no value is read from colour alone.
  - **Top-N tables:** for example the noisiest routers or the most quarantined reasons. Clicking a row adds a filter
    pill.
- Every chart has a "show as table" view (accessibility) and states its time range and zone.

### 6.3 CGNAT search page

- **The lookup form:**
  - **Fields:** public IP, port, protocol, time, tolerance (default ±60 s, maximum shown), **case reason
    (mandatory)** and case reference (optional);
  - **Advanced filters:** destination, PPPoE user, private IP:port, router.
- **A histogram of matches over the search window,** above the results. Dragging on it narrows the window to an
  explicit new range, shown as a pill and in the time picker; the original window stays one click away.
- **The field sidebar (left of the results):**
  - the fields of the result, with their top values and counts;
  - clicking adds a filter pill or toggles a column;
  - the counts say **"in these N rows"**, because they are computed over the rows returned, never presented as
    totals of the whole data.
- **The results table:**
  - sticky header; monospaced IPs, ports and times; copy buttons; column visibility; stable widths;
  - **expandable rows** showing the parsed fields as a table and the **raw line** in monospace with a copy button.
    The raw line is only for roles allowed to see it;
  - above the table, always: the exact window used, the tolerance, the zone, the segments and row groups read, and
    the **cut-short banner** whenever the result is not complete.
- **Saved searches:** a name and the criteria, stored server-side per user, never the results. **Recent searches:**
  also server-side.

### 6.4 Visual system

- **Themes:** dark by default, light as an option, both from the same design tokens: colour, spacing, type scale,
  radius and elevation. WCAG AA contrast in **both** themes, checked by axe.
- **Status:** critical, high, warning, ok, muted and info. Each always has an **icon, text and colour**, never colour
  alone.
- **Density:** compact rows (32 px) by default for tables, with a comfortable (40 px) option.
- **Typography:** Inter for the interface and JetBrains Mono for IPs, ports, timestamps and raw lines. Both are
  bundled (OFL-1.1).
- **Icons:** a bundled Lucide sprite (ISC), only the icons used.
- **Layout:** logical CSS properties throughout, so `dir="rtl"` works later; UTF-8 everywhere. Calm, dense and
  readable for a long working day; no layout shift.
- **States:** every list has loading (skeleton), empty (with a hint) and error (what failed, what to do) states.
- **Accessibility:** keyboard reachable everywhere with a visible focus ring; `prefers-reduced-motion` is respected.

### 6.5 Mockups (part 2.0a3)

- **Pages:** four static HTML pages with **fictional data only**: CGNAT search with results, Device Status, Alerts,
  and the Platform Overview dashboard.
  - **Addresses:** RFC 5737 and 198.18.0.0/15.
  - **Names:** invented router names and invented PPPoE names.
- **Location:** `web/mockups/`. They use the bundled uPlot, fonts and icons, under the same strict CSP, as option A
  would build them.
- **Screenshots:** at 1366×768, 1920×1080 and a tablet width (820×1180), taken with headless Chrome. It is already
  installed on the dev machine, so nothing is installed. The screenshots are kept outside the repository and shown to
  the owner.
- **Leak scan:** before any commit.

### 6.6 Mockup results (2.0a3, 4 Dec 2026)

- **Pages:** `web/mockups/` holds the four pages (fictional data), written by `web/mockups/generate.py` and using
  `css/app.css` and `js/app.js`.
- **Vendored assets:** in `web/static/vendor/`, from the official releases, each with its licence and SHA-256.
  `make check-vendor` (part of `make check`) fails on a changed or unlisted file.
- **CSP:** each page counts violations of `'self'`-only. All four pages show **0**, also with the charts' hover and
  selection active. No page references another origin (checked by grep).
- **Screenshots:** 15, taken with headless Chrome on the dev machine and kept outside the repository in
  `~/isp-handoff/phase-2.0a3/screenshots/`:
  - the four pages at 1366×768, 1920×1080 and 820×1180;
  - the light theme;
  - hover and zoom selection on the overview and on the search histogram.
- **Page weight:** 89.1 KB of CSS and JavaScript per page (our CSS 24.1 KB unminified, our JavaScript 12.1 KB,
  uPlot 52.9 KB). With HTMX (52.2 KB) that would be 141.3 KB, under the 150 KB budget but with little room.
  Minifying our CSS would recover some.
- **Fonts:** 318 KB (official full character sets), **over the proposed 250 KB budget**. A Latin-only subset needs
  `fonttools` (not installed; owner decision).
- **Not shown in the mockups:** the cut-short banner, empty, loading and error states, the live-log page and the
  admin pages. They come with their parts (2.8, 2.9).

## 7. Parts after this gate

| Part | Scope |
|---|---|
| 2.0a2 ✅ | The owner's answers, this design section, ADR 0029's comparison with measured sizes, ADRs 0030 to 0032 updated |
| **2.0a3** ✅ | The four mockups and their screenshots (section 6.6). **2.0b does not start until the owner has seen them and decided ADR 0029** |
| 2.0b1 ✅ | UI test harness: fonts cut with `fonttools`, Playwright in its pinned image, nginx with the security headers, smoke tests of the four mockups (headers, CSP, other origins, axe in both themes, screenshots at three sizes, page weight), `make test-ui`, CI job |
| 2.0b2a ✅ | The fictional seed (`scripts/ui_seed.py`): 3 tenants, 20 routers, 300,001 lines over 24 h through the real parser (`isp-parse`) and segment writer (`isp-segment`), registered by `isp-catalog reconcile --apply` on PostgreSQL; quarantined lines counted by reason; the counts must reconcile; `make ui-seed`, `make ui-stack`; in the CI job `UI end to end` |
| 2.0b2b ✅ | The seed's quarantine store files and rows, and alert history in `isp_monitor`, through the dev-only `isp-ui-seed` (`crates/ui-seed`): the store's own file writer, the catalog's own registration, and the monitor's own alert lifecycle and history writer playing a fictional 24-hour timeline. Checked: stored records = parsed per reason, `quarantine-export` verifies the files, the history holds exactly the timeline's transitions |
| 2.0b3 ✅ | The Playwright MCP for the agent: the official image `mcr.microsoft.com/playwright/mcp:v0.0.86` pinned by digest, in Claude Code's local scope, on an internal Docker network that reaches only the UI stack's nginx (`make ui-stack` creates it). The command was approved by the owner on 5 Dec 2026, re-approved with one tmpfs ownership fix; it is recorded in `docs/dev-setup.md` |
| 2.1a ✅ | Catalog pruning: the crate `search-core` and migration 13 (a segment's events span less than its window), so the index scan is bounded on both sides. Tests against PostgreSQL: late arrivals, superseded, uncatalogued and quarantined segments, a segment published during the query, an empty window, day, month and year boundaries, a tenant without data, tenant isolation, the self-test tenant, the segment cap, inclusive bounds, and EXPLAIN on 77,760 catalog rows |
| 2.1b ✅ | Opening a pruned segment: its path resolved by the kernel below the data root (`openat2` with `RESOLVE_BENEATH`; no `..`, absolute paths, hidden directories or escaping symlinks), its size and Parquet footer checked against the catalog row, and per-row-group metadata (rows, exact event-time range, bytes). The SHA-256 on request. Tests on real writer output, with and without PostgreSQL, and three mutation checks |
| 2.2a1 ✅ | The lookup benchmark's dataset: the dev-only `isp-lookup-bench generate` (`make bench-data`) writes fictional MikroTik NAT lines in a production shape through the real parser and the real segment writer at production settings, with sampled probe lookups. One 5-minute window at 2 GB/min measured: 36.5 million rows, 10 files, 734 row groups (`docs/measurements/2026-12-07-lookup-dataset.md`) |
| 2.2a2a ✅ | The benchmark harness on that data (`make bench-lookup`): exact, port-block and random lookups; row-group statistics and the page index after catalog pruning; files, row groups, pages, rows, bytes and read requests counted, p50/p95/p99; every answer checked against a full scan. Measured: 0 differences in 900 lookups; the page index reads 13 MB and 2.3 M rows per exact lookup against 36 MB and 5.9 M with row-group statistics (`docs/measurements/2026-12-09-lookup-statistics.md`) |
| 2.2a2b ✅ | The remaining options on the same data and lookups (`make bench-rewrite`): a copy with the same rows and row groups, bloom filters on `public_ip` and `public_port` and data pages of 1,024 rows; a cold pass with only the dataset's files dropped from the page cache. Every answer checked against a full scan: 0 differences. Measured: smaller pages with the page index decode 0.27 M rows per exact lookup instead of 2.33 M, warm p95 42 ms instead of 132; bloom filters remove 26% of row groups and none for port blocks; a sidecar from key to row group would hold 0.98 entries per row, so it was not built (owner, 9 Dec 2026) (`docs/measurements/2026-12-09-lookup-bloom-pages.md`) |
| 2.2a3 ✅ | The report (`docs/measurements/2026-12-09-lookup-index-report.md`) and ADR 0012's decision, **accepted by the owner on 9 Dec 2026, to be reconfirmed on the pilot**: no sidecar and no bloom filters; the page index with 1,024-row pages and `public_port` delta-encoded without a dictionary (measured on a copy: 0.43 MB and p95 27 ms per exact lookup warm, 312 ms with the VM cache dropped, files +0.9%); a page-index-region checksum in the catalog (owner: yes); the search SLA as a pilot target (D-06; concurrency open). The full SHA-256 per query measured at 683 MB/s, about 0.8 s per lookup, so not per query (ADR 0030) |
| **B** | BNG NAT log support (owner, 9 Dec 2026; ADR 0033): after 2.2a3, before 2.2b and 2.3. Three sub-parts, each tested locally first, pushed on its own with its CI result, and reported with a stop for the owner's "go" (owner, 9 Dec 2026); the CI changes go with B1 |
| B1 (9 Dec 2026) | The parser: RFC 5424 MSGID and structured data passed to parsers; the per-device identity field (BNG by hostname, the source IP still checked); `parser-bng` with unit tests (fields, the time zone with explicit answers, the time cross-check, ICMP, IPv6 flagged, truncated and garbled lines, 100.64/10, usernames); fictional fixtures; registration; a fuzz target |
| B2 (10 Dec 2026) | Session intervals at search time in `search-core` (pairing, SDEL before SADD, SDEL with no SADD, SADD with no SDEL, port reuse); per-vendor counters in the worker and an `isp-monitor` alert on unparsed lines; the counts-only real-sample command, run locally |
| B3 (10 Dec 2026) | BNG lines in the pipeline gate (exact counts, nothing lost); the rsyslog forward sends RFC 5424 lines as received (ADR 0020, decision 11; the template is UNCONFIRMED until the pilot-day BNG line check in `docs/runbooks/deploy.md`); the handoff and this gate, with what is not proven (real throughput, other vendors, IPv6, the maximum session length); all local suites |
| 2.2b | Build ADR 0012's accepted decision: the writer's page and `public_port` settings, selective page-index reads with a cache, the region checksum, fallbacks that are never wrong or empty, metrics and their tests. Three sub-parts, each pushed and stopped for the owner's "go" |
| 2.2b1 ✅ (10 Dec 2026) | The writer and the catalog: `segments.data_page_rows` (default 1,024), `public_port` delta-encoded without a dictionary, the page-index region's SHA-256 in the manifest and the catalog (migration 14), checked by `verify_segment` and reconciliation |
| 2.2b2a ✅ (10 Dec 2026) | The checked page-index loader: migration 15 (the region in `searchable_segments`), the region read once and its SHA-256 checked, only the sort columns' entries decoded, a cache bounded in bytes, fallbacks counted by reason; tests for each reason and the cache |
| 2.2b2b ✅ (11 Dec 2026) | The lookup read path on top of it (the rest of the 2.2b2 row below): page selection, merged reads, every row tested, answers equal to a full scan |
| 2.2b2 | Search reads: the four sort columns' page-index entries by their own byte ranges for the row groups kept, a cache bounded in bytes, nearby reads merged, the region hash checked on first load; fallback to row-group statistics, never wrong or empty; answers equal a full scan. A segment without a region hash (written before 2.2b) is read with row-group statistics only (owner, 10 Dec 2026, decision B), tested against a full scan |
| 2.2b3 ✅ (11 Dec 2026) | Metrics (per search, fallbacks by reason, checksum failures, cache) and the periodic whole-file SHA-256 scrub, in `search-core`: the scrub in resumable passes within segment, byte and rate limits; `isp-search` serves the metrics and runs the scrub on a timer from part 2.3b |
| 2.3a1 ✅ (11 Dec 2026) | The exact lookup in `search-core` (`Searcher::exact`): the request checked (TCP or UDP, tolerance default ± 60 s up to the configured maximum, row cap only smaller), the window exactly the time ± the tolerance, catalog → page index → only the matching rows' output columns, admission-flagged rows excluded and counted; the answer states the window, snapshot, segments considered and read, row groups and bytes, `index_fallback`, and `complete` with `timeout`, `row_cap`, `read_limit` or `segment_unavailable`. Tests against PostgreSQL compare every answer with the events written |
| 2.3a2 ✅ (11 Dec 2026) | `isp-search` (crate `search-service`): the `search` config section, `POST /v1/lookup` as JSON over the Unix socket (hand-written bounded HTTP/1.1, owner 11 Dec 2026), the caller's uid by `SO_PEERCRED`, a request id on every call, `/health`, `/ready`; the search-only role `search_reader` (migration 16); search slots with a bounded queue wait and `busy` (pulled forward from 2.3b) |
| 2.3b1 ✅ (11 Dec 2026) | Sessions in the exact lookup: `NAT_SESSION` records read from the window widened by the maximum session length (owner, 11 Dec 2026: 24 hours, configurable up to 7 days) and the 5-minute clock slack, paired by `sessions::pair`, the sessions active in the window returned with known or unknown bounds; pruning by the catalog's public-IP ranges |
| 2.3b2 ✅ (11 Dec 2026) | Port blocks (the public port within the block during its active time; a block without a protocol matches TCP and UDP; paired like sessions, never with one), port ranges (`public_port_range`), ICMP and ICMPv6 rows and sessions by address and time (query ids in the answer), filters (destination IP and port, PPPoE user as `subscriber_ref`, private IP and port, router as `device_id`; a record that does not log a filtered field does not match), IPv4 and IPv6; tested against the events themselves through the real writer and catalog, and over the socket |
| 2.3b3 ✅ (11 Dec 2026) | `/metrics`, `/health` and `/ready` on `search.metrics_listen` (requests by status, busy by reason, slots, connections, answers complete or incomplete by reason, answer times, the read path, the page-index cache, the scrub); the scrub on a timer in paced, resumable passes that stop at shutdown; a segment the scrub found changed is not read again until a restart, and answers that need it say `segment_unavailable` with `checksum_differs` (owner, 11 Dec 2026); `isp-monitor` polls `isp-search` and ships `search_down` and the new check `segments_changed`; the systemd unit (`deploy/systemd/isp-search.service`: below ingestion's CPU and I/O weight, `CPUQuota=200%`, `MemoryMax=2G`, `/data/parquet` read-only, group `isp-search-clients` for the socket); read access by the group `isp-data-read` (owner, 11 Dec 2026: segment files 0640, partition directories 0750, the writer's `UMask=0027`); `docs/runbooks/search.md`. The RPM, accounts, groups, Ansible and SELinux come in 2.10 |
| 2.3c | Oracle tests (prompt's 2.3c): every search result equals a brute-force scan of the same data; every sampled event found by its own lookup; nothing quarantined, superseded, uncatalogued or admission-flagged returned; the window never widened; repeated identical lines kept separate; a real-sample check in memory-only containers, counts only. Two sub-parts, each pushed and stopped for the owner's "go" |
| 2.3c1 ✅ (12 Dec 2026) | The Rust oracle on a seeded generated dataset (about 24,000 rows, two tenants and two writers each, the self-test tenant, small row groups and pages, an uncatalogued writer, a superseded one, quarantined segments) and on the golden fixtures, in `make test-integration` |
| 2.3c2 ✅ (12 Dec 2026) | The oracle over `isp-search`'s socket in the pipeline suite and on the real sample, counts only, in memory-only containers: `crates/search-oracle` (development only, never packaged) holds the model shared with 2.3c1's test, the JSON written and read independently of `search-service`, and `isp-search-oracle`. It runs in the clean, identical-lines, writer-kill and golden-fixtures scenarios and on the real sample in both modes. Found on the way: the synth's fixed date left every synthetic row flagged by admission, so those scenarios now move it to the run's clock |
| 2.4a | Go API skeleton (prompt's 2.4a). Three sub-parts (2.4a2 split on 13 Dec 2026, being bigger than one part), each pushed and stopped for the owner's "go" |
| 2.4a1 ✅ (12 Dec 2026) | `services/api-go`: Go 1.27.5 pinned, `go.yaml.in/yaml/v3` the only module; the `api` config section with its schema and the same checks in Go; the API and monitoring listeners on loopback; request ids, the uniform error format, logs without request data, bounds with metrics, `/health`, `/ready`, `/metrics`, graceful shutdown; `openapi.yaml` held to the served routes by a test; `make go-check` in `make check` and `govulncheck` in CI. No endpoint yet (2.4b) |
| 2.4a2a ✅ (13 Dec 2026) | Database roles (migration 17): `api_reader` (the searchable views, the inventory and its history, every `isp_monitor` table; read-only) and `api_identity` (users: read, create, change `status` only; roles and assignments: read; sessions with their table in 2.4b, `isp_audit.append` in 2.5), tested privilege by privilege and on Phase 1 data as a login holding both; the login `isp_api` from the deploy in 2.10; `isp-monitor` polls `isp-api` with an `api_down` rule, and the deploy test and pipeline suite leave the section (and in the suite the rule) out where `isp-api` does not run |
| 2.4a2b ✅ (13 Dec 2026) | `isp-api` on PostgreSQL as `isp_api` with `pgx` v5.13.0 (owner's "proceed", 13 Dec 2026) under `govulncheck`: `api.user` (never `catalog.user`), `api.password_file` and `api.db_max_connections` with the `catalog` section's host, port, database and sslmode (loopback, `disable`); the password file under the Rust services' rules, read for every new connection; the `PG*` environment ignored; session limits on every connection; `/ready` checks both roles every 2 s with a fixed list of reasons that hold no secret, and metrics for the check and the pool; tests against PostgreSQL in `make test-integration` and CI's catalog job |
| 2.4b ✅ (16 Dec 2026) | Login and sessions (prompt's 2.4b; ADR 0031 decisions 1 to 9). Four sub-parts (owner's "proceed", 13 Dec 2026), each pushed and stopped for the owner's "go". Login and password endpoints take form-encoded bodies and answer JSON; a failed login's journal line never holds the attempted username |
| 2.4b1 ✅ (13 Dec 2026) | Passwords: Argon2id at RFC 9106's second setting from `golang.org/x/crypto` v0.61.0 (owner's "proceed", 13 Dec 2026), PHC strings read strictly within ceilings, NFKC, at most `api.password_hashes_at_once` hashes at once with metrics; the rules for a new password (15 to 128 characters, no control characters, not the username, not guessable). Known answers from the reference C implementation |
| 2.4b2 ✅ (13 Dec 2026) | Migration 18 (schema `isp_auth`): credentials (an Argon2id PHC string whose form the table checks, must-change, an empty `totp_secret`) and one-time tokens (only the SHA-256, `bootstrap`, `recover` or `reset`, at most 30 minutes). `api_identity` assigns no role: the first `platform_admin` comes only from the function `isp_auth.bootstrap_admin`, refused while an active one exists, two calls at once taking turns on an advisory lock. `isp-api bootstrap-admin` prints the token once and writes every outcome to the system log (facility auth), changing nothing without it; `--recover` (active again, password cleared, earlier tokens ended; a journal warning now, audit row and alert email in 2.5); `docs/runbooks/accounts.md` |
| 2.4b3 ✅ (16 Dec 2026) | Sessions (migration 19). Three sub-parts (owner's "proceed", 16 Dec 2026; 2.4b3b split in two at its start), each pushed and stopped for the owner's "go" |
| 2.4b3a ✅ (16 Dec 2026) | Migration 19: `isp_auth.sessions` with only the token's SHA-256, the state (`active`, `password_change`, `pending_second_factor` kept for MFA), a CSRF secret, the client address, idle and absolute expiry (at most 24 hours) and an end with its reason, each checked by the table; `api_identity` reads, adds and deletes, and changes only use, idle expiry and end. The session store (`internal/sessions`, no HTTP): idle 30 minutes and absolute 8 hours by default, 3 per user (the oldest ends) and 30 in all (a new one refused), logins at once taking turns on advisory lock 7464321005; a new id by `Replace`; a disabled account's session ended at its next check; cleanup; metrics. `--recover` ends the account's sessions; `/ready` reads `isp_auth` |
| 2.4b3b1 ✅ (16 Dec 2026) | `POST /api/v1/auth/login` (a form: a password, or a one-time token used up in the session's own transaction), `POST /api/v1/auth/logout`, `GET /api/v1/auth/session`; one answer (401 `login_failed`) and one Argon2id hash for every failed login, taken forward from 2.4b4; a stronger hash written at a login; `__Host-isp_session` (`Secure`, `HttpOnly`, `SameSite=Strict`, `Path=/`, no `Domain`); a new session at every login, the browser's earlier one ended as `replaced`; `Require` (`unauthenticated`, `session_expired`, `password_change_required`, nothing for `pending_second_factor`); the four limits in config; the client address from nginx's `X-Real-IP`; the store, its metrics and a cleanup every 10 minutes in `isp-api`; journal lines without anything typed |
| 2.4b3b2 ✅ (16 Dec 2026) | `POST /api/v1/auth/password`: the forced change of a `password_change` session with the new password alone, a chosen one with the current password too (403 `wrong_password`); the rules (400 `password_rejected` naming the rule); in one transaction after the sessions' lock, the asking session still live, the password stored, the account's unused tokens and every session of it ended, and a new active session with a new cookie |
| 2.4b4 ✅ (16 Dec 2026) | CSRF, throttling and lockout (ADR 0031 decisions 5 and 9). Two sub-parts (owner's "proceed", 16 Dec 2026; split at its start), each pushed and stopped for the owner's "go". The same answer and one hash for an unknown user were built in 2.4b3b1 |
| 2.4b4a ✅ (16 Dec 2026) | CSRF: every request that may change state, the login included, needs `Sec-Fetch-Site: same-origin` and `Origin` equal to `https://` and its `Host`, checked before the database; with a session also the session's token (its secret masked anew in every session answer as `csrf_token`), in `X-CSRF-Token` or a form's `csrf_token`; a live session's logout too; 403 `csrf_failed`, a journal warning and `isp_api_csrf_failures_total{reason}`. Open with ADR 0029: `Referrer-Policy: no-referrer` gives `Origin: null` on plain form posts |
| 2.4b4b ✅ (16 Dec 2026) | Throttling and lockout of every password check, a login's and a chosen change's current password: per username and per client address (an IPv6 one by its /64) over 15 minutes, from the 5th failure a wait of 1 s doubling up to 60 s, a username's 10th failure locking it for 15 minutes; 429 `too_many_attempts` with `Retry-After` before the account is read, without a hash, unknown usernames alike; counted when let in, so attempts at once cannot pass; a success clears its username, not its address; a one-time token still logs in while locked. In memory (HMACs of usernames, a key per process; a restart clears it), at most 100,000 keys of a kind. The spec's seven tests for 2.4b listed in ADR 0031 |
| 2.4c ✅ (18 Dec 2026) | Roles and tenant enforcement (prompt's 2.4c; ADR 0031 decision 10). Two sub-parts (owner's "proceed", 17 Dec 2026; split at its start), each pushed and stopped for the owner's "go" |
| 2.4c1 ✅ (17 Dec 2026) | The role table (`internal/roles`, no HTTP): sixteen permissions, eleven granted for the tenants of an account's assignments and five only by an assignment for every tenant, which only `platform_admin` and `auditor` may have; search, export, full usernames, NAT mappings and raw lines the investigator's only (read from D-14 and ADRs 0032 and 0033 against the spec's "all of the above"; to decide before 2.6); an unknown role, a tenant-less assignment of another role and a malformed one grant nothing, with their reason; a scope as a query's condition (`tenant_id = ANY($n)`, `TRUE` for every tenant, `FALSE` for none); an account's assignments read as `api_identity`. The table written out a second time in its test; the condition run on PostgreSQL |
| 2.4c2 ✅ (18 Dec 2026) | Every route declares its permission (`Public`, `AnySession` or `Allow` with a permission of the role table) and `server.New` refuses one without; `openapi.yaml` gives each as `x-isp-permission`. `Allow`, after the session, its state and the CSRF checks: the account's assignments read at every request, the request let through only for a permission granted for at least one tenant, the handler given the tenants, otherwise 403 `forbidden`; 503 when they cannot be read; `request forbidden` and `role assignment ignored` in the journal, `isp_api_forbidden_total{permission}` and `isp_api_role_assignments_ignored_total{reason}`. The authorization matrix: every endpoint × eight callers (no session, a password to change, no role, each role), its rows held to the routes, every cell sent to the server on PostgreSQL, and the check shown to find a wrong cell and a route that never checks. CI on `68a396c` failed in the forward suite's `kafka-down`: a harness race, not the change (the test Kafka's port inside the ephemeral range, taken by a client connecting to itself while Kafka was down), fixed in `225fb92` by reserving the port; CI green on `225fb92` |
| 2.5 | Audit (prompt's 2.5; ADR 0031 decision 12). Sub-parts (owner's "proceed 2.5 without asking", 18 Dec 2026; 2.5a split in two and 2.5b in four at their starts), each pushed, without a stop between them |
| 2.5a1 ✅ (18 Dec 2026) | Migration 20: `isp_audit.events` with decision 12's columns (request and export ids as text with the request ids' rule), a SHA-256 chain written only by `isp_audit.append` (`SECURITY DEFINER`, the chain's advisory lock, a unique `prev_hash` so no snapshot can fork it), triggers that refuse change, removal and emptying to everyone, the owner included while they are on, `api_identity` with `EXECUTE` on `append` only, a new group role `audit_reader` that only reads, and `search_audit`'s grants removed. `internal/audit`: `Append` in the caller's transaction, `Verify` checking every link and hash itself and reporting the head and the first break |
| 2.5a2 ✅ (18 Dec 2026) | `isp-api audit verify`: the whole chain read in one statement, in a read-only transaction whose `statement_timeout` is raised to an hour, and checked; the result, the head and the first break on stdout; an `audit_verified` row without an account (`audit.Verified`); a line with the head in the system log; exit codes 0 intact, 1 failed or not recorded, 2 usage, 3 broken; `docs/runbooks/audit.md` |
| 2.5b1 ✅ (18 Dec 2026) | The rows of logins (`ok`, and each failed password check, with the lock it caused), logouts that end a live session, and password changes (`ok`, wrong current password, rule), each the last statement of the action's transaction, or its own for a refusal; 503 and nothing done when the row cannot be written; `/ready` needs `append` (migration 20) |
| 2.5b2 ✅ (18 Dec 2026) | The rows of cheap refusals (throttled logins and password changes, CSRF failures), gathered in memory by kind and network and written once a minute, one row per group with its count and its first request and address, since each row takes the chain's lock; at most 60 networks a minute, the rest folded into a row per kind; kept when a write fails, written at SIGTERM, counted when lost |
| 2.5b3 ✅ (18 Dec 2026) | The rows of `bootstrap-admin` (`created` and `recovered` in the change's transaction, so no row, no change; `refused` with its reason) and of session expiry (`idle` or `absolute`, written in the transaction that deletes the session's row a day after the expiry, so exactly once, in batches of 500); a password change and a recovery end only live sessions; the command's texts say migration 20 |
| 2.5b4a ✅ (18 Dec 2026) | The chain head in the system log (facility auth, a notice whatever `api.log_level` says) at the start and every hour, retried a minute after a failure, logged and counted; `/ready` needs `audit_reader`, and the example config's `api.user` names it |
| 2.5b4b ✅ (19 Dec 2026) | `isp-api audit verify --heads FILE` (`-` for stdin), in place of the planned `--head SEQ:HASH`: every head kept (each `seq <n> hash <hex>` in the lines, such as the system log's), looked for in the check's one read, since the newest head alone misses a cut or rewrite made before it was written; each held, missing or changed, one not held making the check `broken` (exit 3), with the number and the first by seq on stdout, in the row's criteria and in the system log line |
| 2.5b5 ✅ (19 Dec 2026) | The alert email of `bootstrap-admin --recover` (ADR 0031, decision 3), added in 2.5b3: the split had left it out. The command sends it itself, once the recovery is committed and in the system log and before the token is shown, to the groups in `monitor.email.start_notify` through the monitor's loopback relay, in at most 20 s; it names the account, the time, the server and the audit row, never the token. If the relay does not take it, the recovery stands, the token is shown and the run exits 1, saying why on stderr and in the system log; wrong email settings stop a recovery before any change; `check-config` says who gets it, and `isp-api run` never reads those settings |
| 2.5c | The auditor's view (split in two at its start, 19 Dec 2026): 2.5c1 and 2.5c2 |
| 2.5c1 ✅ (19 Dec 2026) | `POST /api/v1/audit/events` for `audit.view`, the auditor alone: the audit's rows filtered by time, actions, outcome, account, name, tenant, request, export, case reference and client address or network, newest first, in pages of at most 200 cut by `seq`. A POST, so that no filter (a name may be a mistyped password) is in an address; never logged; a field that is unknown or not readable is refused. Two searches at once, one more waiting up to 10 s, so that logins keep their connections; at most 15 s each. No migration and no setting |
| 2.5c2 (19 Dec 2026) | `POST /api/v1/audit/verify` for `audit.view`: the whole chain checked on request by the code of `isp-api audit verify`, and that it still holds the hourly heads this `isp-api` has written to the system log since it started. One check at a time, a read of at most 45 s, ended with its client or `isp-api`; recorded as an `audit_verified` row with the account, and its head in the system log; a check that was made is answered even when neither could be written. No migration and no setting |
| **2.9a0** | The missing `isp-monitor` host checks (section 3, gap 1) and the heartbeat, each with a unit test on fake data. Before 2.9a |
