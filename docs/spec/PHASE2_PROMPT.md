<!-- Repository copy of the owner's prompt (received 2 Dec 2026), added in part 2.0a on 4 Dec 2026. Text unchanged;
     line endings normalized to LF. Where it conflicts with the repository (ADR and migration numbers, owner item
     numbers), docs/phase2-design-gate.md section 2 lists the conflict and the number used instead. -->

# Phase 2 Prompt (v1): CGNAT Search, Go API and our own Web UI

> Put this file in the repo at `docs/spec/PHASE2_PROMPT.md`. In VS Code, tell the agent: *"Read docs/spec/PHASE2_PROMPT.md. Continue from the first step marked NEXT."*
> Phase 2 is done in **small parts** (about 40 minutes each). The agent does **one part**, commits, pushes, waits for CI, reports, then **stops** for the owner's "go".
> **Written 2 Dec 2026.** It starts only when the **start conditions** below are met.

---

You are building **Phase 2** of the ISP Log Management and CGNAT Search Platform: investigators search and export CGNAT records through a **secure, professional web UI that we build ourselves**. The same UI shows device status, alerts, live logs and server health.

## Start conditions (do not start Phase 2 before all are true)
1. Phase 1 is closed: CI green on the latest commit, the 1.12e acceptance table is done, and the owner has said "go" for Phase 2.
2. The known `kafka-restart` defect (the stalled worker after a Kafka restart) is closed with a green CI and an ADR note.
3. For deploy parts (2.10) only: the owner has named the pilot machine (owner item D-35).

Parts 2.0 to 2.9 run in containers on the dev machine and do not need the pilot machine.

## Re-read before the first part
- `docs/spec/ISP_Log_Platform_Spec_v1.0.md` (especially the search, security, Phase 2 and acceptance sections)
- `docs/spec/MONITORING_ALERTING_SPEC.md` (the Alerts, Device Status and Live Logs pages), `docs/spec/SOURCE_ADMISSION_POLICY.md`
- `docs/deployment/DEPLOYMENT_AUTOMATION_SPEC.md`, `docs/handoff.md`, `CLAUDE.md`
- all ADRs in `docs/adr/` (latest: the highest number; ADR 0021 worker/writer, 0022 `isp-monitor`, 0027 deploy)
- the canonical schema `proto/canonical/v1/event.proto` and the segment format v2 notes (sorted by public_ip, public_port, protocol, event_time)

## Owner decisions that are already settled (do not reopen)
- **No Prometheus, Alertmanager, Grafana or any external monitoring or dashboard product (owner, 25 Nov 2026 and again 2 Dec 2026).** Every chart, status page and alert view is **our own UI**. If an old document still says Grafana (the architecture document's Phase 2 step "Grafana dashboards"), correct the document in 2.0a; never build it.
- **Alerts:** Email (already built in `isp-monitor`) plus the **Web UI alerts page**. Router-silence default is 5 minutes, customizable per device.
- **One Rocky Linux 9 server** (SELinux enforcing), the same server that runs rsyslog and the pipeline. No HA in Phase 2.
- **Search fields:** public (NAT) IP + public port + protocol + time first; then destination, pppoe user, private IP:port, router.
- **Live routers** are connected only at the very end, in shadow mode. Until then: replayed logs, the generator and the pilot VM. Real logs and real subscriber data never enter the repo, tests, screenshots or the Playwright browser session.
- **Phase 1 rules still apply:** one part at a time; never `[skip ci]` and never quote that token; wait for CI and report it; honest numbers; leak scan before every commit; never delete data or evidence; no `unwrap()` on input data.
- The owner will **deploy Phase 2 on the pilot server and test it by hand** with real-scale (replayed) data. Everything built here must therefore be **live-server compatible** (see the checklist below), not only working in containers.

## Architecture of Phase 2

```
Browser ──HTTPS──► nginx (443, management network only)
                     │  loopback only
                     ▼
                 isp-api (Go)  ── login, sessions, roles, validation, rate limits, audit, export, admin
                     │  Unix socket (service account only)
        ┌────────────┼──────────────────────────┐
        ▼            ▼                          ▼
   isp-search     PostgreSQL                isp-monitor
   (Rust, DataFusion)  catalog (read-only role),   alerts, history, ack/silence
   reads Parquet       users/sessions/audit (own role)  (existing Unix socket + JSON API)
   (read-only mounts)
```

- **`isp-search`** (Rust) is the only component that reads Parquet. It has read-only access to the data mount and the catalog. **`isp-api`** (Go) never touches Parquet.
- **`isp-api`** is the only thing the browser talks to (through nginx). It validates every input again; `isp-search` validates again too (two layers).
- The UI is **server-rendered Go templates with HTMX and a small amount of plain JavaScript**, all assets **vendored in the repo** (pinned versions, checksums recorded). No CDN, no Node on the server, no runtime internet. The owner may change this choice in 2.0a (ADR 0028) before UI work starts.
- Nothing listens on a non-loopback address except nginx.

## Working rules for Phase 2 (in addition to the Phase 1 rules)
1. **One part at a time.** At the start of a part state: scope, files, risks, acceptance tests. At the end: `make check`, the leak scan and the tests this part can affect, commit (`feat(phase2.N): ...`), push, wait for CI green, report, **stop for the owner's "go"**.
2. **Time limit about 40 minutes per part.** If it is bigger, stop, tell the owner and split it.
3. **Tests:** CI runs everything on every push (including the UI end-to-end tests). Locally run only `make check`, the leak scan and the tests the change can affect, each named with the reason. You may prepare the next part locally while CI runs; do not push it until the previous CI is green.
4. **Every part adds its tests with it.** A feature without a test that fails when the feature is broken is not done.
5. **Security first:** no endpoint without authentication and an authorization check; every endpoint listed in the authorization matrix test (role × endpoint); no secret in the repo; no subscriber data in logs.
6. **Honest numbers:** measure, then report. Laptop numbers are not server numbers. The search speed target (SLA) is agreed with the owner **after** measuring on the pilot machine (2.10d); do not promise one earlier.
7. **Bounded everything:** query time, rows, memory, concurrent searches, export size, live-log rate, request body size, session count. Every bound is a config value with a documented default and a metric when it is hit.
8. **Never silently widen or hide.** Time tolerance is explicit and shown. A search that was cut short (timeout, row cap, unavailable segment) says so on screen and in the API response. Partial results are never shown as complete.
9. Any new table, format or protocol needs an ADR and tests. Migrations are forward-only and tested on a catalog that already holds Phase 1 data.
10. The leak scan also covers UI templates, screenshots, test data and Playwright traces.

## Playwright and the Playwright MCP (owner suggestion, accepted)
Use both, for different jobs:
- **Committed Playwright tests** (`@playwright/test`, pinned, in `web/e2e/`) are the regression suite. They run headless in CI against the container stack with **fictional seed data**: login, search, export, device status, alerts, live logs, admin pages, role restrictions, session expiry, CSRF failure. They also run an accessibility check (axe) on every page and compare screenshots at three viewport sizes.
- **Playwright MCP** (the `@playwright/mcp` server, version pinned and recorded in `docs/dev-setup.md`) is for you, the agent, while building the UI: open the page, look at it, click through it, take screenshots, and fix what looks wrong. **It is a development tool only.**
  - Install it in 2.0b on the dev machine only (for example `claude mcp add playwright -- npx @playwright/mcp@<pinned version> --headless`); the owner approves the command first.
  - Point it **only at the local container stack with fictional data**. Never at the pilot or production server, never with real data or real credentials. Use a throwaway test account created by the seed script.
  - Keep its output (traces, screenshots, videos) outside the repo unless it is a reviewed fictional baseline; leak-scan anything you keep.
  - The server runs no Node and no browser. Playwright exists on the dev machine and in CI only.
- **Visual review loop for every UI part:** build, open with Playwright MCP, screenshot at 1366×768, 1920×1080 and a narrow tablet width, check the checklist below, fix, repeat. Attach the final screenshots (fictional data) to the report so the owner can judge the look before approving.

## What "very professional UI" means (acceptance checklist for every page)
- One **design system** in `web/static/css/` built on design tokens (colour, spacing, type scale, radius, elevation), light and dark themes, and a small set of consistent components: buttons, inputs, selects, tables, tabs, badges, toasts, modals/drawers, empty states, skeleton loaders, pagination.
- Calm, dense, readable layout for a long working day: sticky table headers, monospaced IPs and ports, one-click **copy** for IPs, ports and rows, column visibility, stable column widths, no layout shift.
- **Time is always explicit:** the page shows the timezone in use (UTC and the configured router zone), the search window and the tolerance. Never an ambiguous timestamp.
- Every list has a loading state, an empty state with a hint, and an error state that says what failed and what to do. No raw stack traces, no blank pages.
- Keyboard accessible, visible focus, WCAG AA contrast (checked by axe in CI), no colour-only meaning (status uses icon + text + colour), reduced-motion respected.
- Fast on a LAN: first meaningful render under 1 second for ordinary pages; a **page weight budget** recorded and checked in CI. Search results stream or paginate; the browser never receives more rows than it shows.
- Safe by construction: HTML auto-escaping everywhere, strict **Content-Security-Policy** (no inline scripts, no external origins), no sensitive data in URLs or local storage, `Cache-Control: no-store` on every page that shows subscriber data, idle-session timeout with a clear "session expired" screen.
- English first. Strings live in one place so another language can be added later.

## Roles (owner to confirm in 2.0a)
| Role | Can |
|---|---|
| **viewer** | Dashboards, device status, alerts (read). No subscriber search, no export |
| **investigator** | Everything a viewer can, plus CGNAT search and CSV export (each needs a **case reference / reason**, recorded in the audit) |
| **device admin** | Add, disable and edit routers (thresholds, mute) through the audited, controlled path; view quarantine summary |
| **platform admin** | Users and roles, system settings, server health, all of the above except reading audit content |
| **auditor** | Read-only audit log and export history. Nothing else |

Server-side checks only; hiding a button is never the protection. Tenant is enforced in every query.

---

## Status

| Part | Scope | Status |
|---|---|---|
| 2.0a | Design gate, ADRs, document fixes | **NEXT** (after the start conditions) |
| 2.0b | UI test harness: container stack, Playwright tests, Playwright MCP | pending |
| 2.1 | Catalog pruning (tenant, time, event type) | pending |
| 2.2a–b | Lookup index: benchmark, then build the winner | pending |
| 2.3a–c | `isp-search`: exact, session and port-block search; oracle tests | pending |
| 2.4a–c | Go API: skeleton, login and sessions, roles and tenant checks | pending |
| 2.5 | Audit | pending |
| 2.6 | Search API | pending |
| 2.7 | CSV export | pending |
| 2.8a–c | UI foundation, search pages, export and audit pages | pending |
| 2.9a–d | Overview and device status, alerts, live logs, admin pages | pending |
| 2.10a–d | nginx and TLS, packaging and deploy, security pass, scale and performance | pending |
| 2.11 | Phase 2 acceptance, manual test plan, runbooks | pending |

---

## 2.0 Design gate and test harness

### 2.0a Design gate (documents only)
- Re-read the documents above. List any gap or conflict you find between them and the code that exists.
- **Correct stale documents:** remove Prometheus, Alertmanager and Grafana from the architecture document and the phase plan (replace with "own UI"); confirm the monitoring spec matches `isp-monitor`.
- ADRs, each marked Proposed until the owner approves:
  - **0028 UI technology and design system:** Go templates + HTMX + vendored assets (default), the alternative (a React single-page app) with its costs, charting approach for our own charts (small vendored library or inline SVG), no Node on the server.
  - **0029 Search architecture:** the `isp-search` ↔ `isp-api` boundary (Unix socket, message format), read-only access, resource limits and how search can never starve ingestion (systemd `CPUQuota`, `MemoryMax`, `IOWeight`; query concurrency and timeouts).
  - **0030 Authentication, sessions and audit:** Argon2id parameters, server-side sessions in PostgreSQL, cookies (`HttpOnly`, `Secure`, `SameSite=Strict`), CSRF tokens, login throttling and lockout, first-admin bootstrap (no default password), password change, where MFA (TOTP) will plug in later, audit table design (append-only, hash chain recommended).
  - **0031 Live logs and alert actions:** how the live stream reads (a separate read-only Kafka consumer group on `normalized.events`, never the workers' group), bounds, who may see raw lines, and how `isp-api` acknowledges and silences alerts through `isp-monitor`'s controlled path with the acting user recorded.
- **Owner questions to put in the report:** team size and concurrent users; role list above; whether a case reference is mandatory for every search (recommended: yes); idle-timeout minutes; audit retention period; where the TLS certificate comes from (pilot: self-signed; production: owner's decision); router timezone (D-05); UI language.
- Then **stop for the owner's approval of the ADRs.**

### 2.0b UI test harness
- A container stack for UI tests: PostgreSQL with migrations applied and a **fictional seed** (a few tenants, 20 routers, a few hundred thousand events written through the real segment writer, some quarantine, some alerts), `isp-search`, `isp-api`, nginx, started by `make ui-stack`.
- `web/e2e/` with Playwright (pinned), one smoke test, `make test-ui`, and a CI job. Axe accessibility check and screenshot comparison wired in.
- Configure the Playwright MCP for the agent as described above (owner approves the command).
- Tests: the smoke test passes in CI; the leak scan covers `web/`.

---

## 2.1 Catalog pruning
- A Rust crate `search-core`: given tenant, time window and event type, return the list of published segments (never superseded, never uncatalogued, never quarantined files), with their time bounds, row-group metadata and checksums.
- Migration for any index the query needs; prove with `EXPLAIN` that it is used.
- Tests: late arrivals, superseded segments, a segment published during the query, an empty window, a window across a day and a month boundary, a tenant that has no data.

## 2.2 Lookup index (two parts)
### 2.2a Benchmark first
- Compare, on the same data: (1) Parquet row-group statistics on the sorted columns, (2) Parquet bloom filters on public_ip/public_port, (3) a small sidecar index (public_ip + public_port + protocol + time → file and row group). Include **port-range** lookup (port blocks).
- Use a **synthetic large dataset** produced by the real segment writer: build a generator that scales to the production shape (90 days, many tenants, a skewed IP distribution). Report the dataset size you reached and how you extrapolate to production, clearly labelled as an estimate.
- Report lookup time, files and row groups touched, index size and rebuild time. ADR: choose the simplest option that meets the measured need; do not build the sidecar index if statistics or bloom filters are enough.
### 2.2b Build the winner
- Rebuildable from the Parquet files alone; corrupt or missing index is detected (checksum) and the search falls back to statistics rather than returning wrong or empty results; rebuild command; metrics.
- Tests: rebuild gives the same index; a corrupted index is detected; a missing index still returns correct results (slower).

## 2.3 `isp-search` (three parts)
### 2.3a Exact lookup
- Input: public IP, public port, protocol, time, tolerance (default ±60 s, configurable, hard maximum). Query catalog → index → DataFusion reading only the needed row groups and columns.
- Output rows: time, router, pppoe user, private IP:port, public IP:port, destination, protocol, event type, `raw_archive_ref`, and a stable row id.
- The response always states the exact time window used, how many segments and row groups were read, and whether anything was cut short.
### 2.3b Sessions, port blocks, filters, limits
- Session matching and port-block matching as defined by the schema (read `event.proto` and the ADRs). Port ranges. IPv4 and IPv6. TCP and UDP. Filters: destination, pppoe user, private IP:port, router.
- Limits from config: query timeout, row cap, memory pool for DataFusion, maximum concurrent searches (extra requests wait briefly then get a clear "busy" answer). A Unix-socket server with a request id on every call. Metrics and `/health`, `/ready`.
- systemd unit written now (priority below ingestion, `CPUQuota`, `MemoryMax`, read-only data mount).
### 2.3c Oracle tests
- For fixtures and for a generated dataset: every search result equals what a brute-force scan of the same data finds; every sampled event is found by its own lookup; nothing quarantined, superseded or uncatalogued is returned; the time window never widens; repeated identical lines stay separate events.
- A **real-sample check** in memory-only containers (as in Phase 1): counts only, never content in a report.

## 2.4 Go API (three parts)
### 2.4a Skeleton
- `services/api-go`: config file with JSON Schema (validated like the other configs), structured logs without subscriber data, request ids, uniform error format, `/health`, `/ready`, `/metrics` (read by `isp-monitor`), graceful shutdown, an OpenAPI description in the repo, Go version and modules pinned, `govulncheck` in CI.
- Database roles: a **read-only** role for the catalog and monitor schema, and a separate role that may only `INSERT` into audit and write users and sessions. Migrations 12 and later.
### 2.4b Login and sessions
- Argon2id, server-side sessions, cookies, CSRF, login throttling and lockout, first-admin bootstrap command (prints a one-time token; no default password), forced password change on first login, logout, idle and absolute session timeout.
- Tests: wrong password, throttle, session fixation, expired session, CSRF failure, cookie flags, password never logged.
### 2.4c Roles and tenant enforcement
- Authorization middleware, the role table above, tenant scoping on every query, an **authorization matrix test** (every endpoint × every role, expected allow or deny) that fails when a new endpoint is added without a row.

## 2.5 Audit
- Append-only audit of every login, failed login, search (who, when, query values, result count, window, reason), export, admin change, role change and live-log session. The application role cannot update or delete rows; a hash chain makes tampering detectable; an auditor view and a verify command exist.
- Tests: every action above writes exactly one row; update and delete are refused by the database; a broken chain is detected.

## 2.6 Search API
- `POST /api/v1/search` with strict validation (IP, port 0–65535, protocol, time range within limits, reason required), pagination with a stable cursor, the "cut short" flags, per-user rate limits, and the audit row written before results are returned.
- Tests: validation table, limits, rate limit, authorization, audit written, `isp-search` down gives a clear 503, never an empty "no results".

## 2.7 CSV export
- Streamed, bounded (row and time limits from config), a reason required, **formula-injection protection** (cells starting with `=`, `+`, `-`, `@`, tab or carriage return are escaped), correct quoting, UTF-8, a header row, an export record in the audit with the row count and the query.
- Tests: injection strings, huge result stops at the cap and says so, a client that disconnects mid-stream, memory stays flat.

## 2.8 UI: foundation, search, export and audit (three parts)
### 2.8a Foundation
- Design system, themes, layout shell (top bar, side navigation, bell icon, user menu), login and password-change pages, error pages, session-expired screen, role-aware navigation. Playwright tests and the visual review loop.
### 2.8b Search pages
- The CGNAT lookup form (public IP, port, protocol, time, tolerance, reason), advanced filters, results table with the cut-short banner, row detail drawer (including `raw_archive_ref`), copy buttons, pagination, remembered recent searches (stored server-side per user, not in the browser).
### 2.8c Export and audit pages
- Export dialog and export history; the auditor's audit browser with filters and a "verify chain" action.

## 2.9 UI: operations pages (four parts)
### 2.9a Overview and device status
- **Overview:** pipeline health (lines per second, lag, quarantine %, disk), service states, newest alerts. **Device status:** one row per router with a status badge (icon + text + colour), last seen, lines per minute, parsed and quarantine %, silent-for. Data comes from `isp-monitor`'s history in PostgreSQL through the read-only role. Our own charts, no external library that needs the internet.
### 2.9b Alerts page
- Bell icon with a count, red banner for critical alerts, active and history lists, acknowledge, mute with a reason and an end time, all through the controlled path in ADR 0031 with the acting user in the audit. Email keeps working as before.
### 2.9c Live logs
- Server-sent events stream with filters (router, IP, pppoe, NAT IP), pause, parsed and raw view (raw only for allowed roles), a visible rate limit, a maximum duration and a maximum number of open streams, a separate Kafka consumer group so ingestion is never slowed, every stream start and stop audited. Drops are counted and shown ("N lines skipped to keep up").
### 2.9d Admin pages
- Devices (add, disable, edit thresholds and mute through the existing controlled reload; AT-01 must still hold), users and roles, quarantine summary and sample view, system and server health, version and build info.

## 2.10 Live-server readiness (four parts)
### 2.10a nginx, TLS, packaging
- nginx configuration (HTTPS only, modern TLS, security headers, strict CSP, request size and rate limits, management-network-only allow list, HTTP→HTTPS redirect), RPMs for `isp-api` and `isp-search`, hardened systemd units, SELinux policy additions (own types; nginx may reach only the API socket or loopback port), firewalld rule for 443 from the management network only. Self-signed certificate for the pilot, generated by the deploy role; the production certificate is the owner's decision.
### 2.10b Deploy
- Extend the Ansible roles and `deploy.sh`: install, configure, start in order, health, **a smoke test that logs in with a one-time account and runs a real search for the self-test event**, report. `status.sh` includes both services. Upgrade and rollback tested with a migration. A second run changes nothing. Under the same rules as Phase 1: no privileged containers, no Docker socket, nothing claimed as tested that was not.
### 2.10c Security pass
- OWASP-style checklist run as tests: authorization matrix, CSRF, XSS (hostile router names, pppoe names and log text rendered safely), SQL injection attempts, path traversal, CSV injection, session handling, rate limits, headers, TLS settings. `govulncheck`, `cargo deny`, and an audit of vendored front-end assets. Fix findings; list anything accepted with a reason.
### 2.10d Scale and performance
- On the pilot machine (or the best available container host if the pilot is not ready; say which): search latency at the largest synthetic scale you can build, concurrent searches, export throughput, live-log load while the pipeline is under load, and the **effect of searching on ingestion** (it must be none you can measure beyond the agreed cap). Report honestly, with the estimate for production clearly separated from what was measured. Propose the numeric SLA to the owner.

## 2.11 Acceptance and hand-over
- **Phase 2 acceptance table** (pass or fail with evidence): search accuracy, no silent widening, no partial result shown as complete, authorization matrix, audit completeness, export safety, UI checklist on every page, accessibility, deploy and upgrade on a fresh Rocky 9 container, performance numbers.
- **`docs/runbooks/manual-test-plan.md`** for the owner's hand testing on the pilot: install, first admin, each role, a search for a known event, an export, an alert acknowledge and mute, live logs, a router going silent, a Kafka restart while searching, restarting each service, a restore of users and audit from backup.
- Runbooks: install and upgrade, create users, rotate the certificate, back up and restore users and audit, what to do when `isp-search` or `isp-api` is down.
- Run the full-size suites once. Then **stop**: the live-router shadow run (Phase 3 and go-live) needs the owner's approval.

---

## Live-server compatibility checklist (every part must keep these true)
1. **Same install path as production:** RPM + Ansible + systemd. No dev-only path, port or flag. Every path and limit comes from the config file.
2. **Loopback only** behind nginx; one non-root user per service; **SELinux enforcing** with our own policy additions. Never `setenforce 0`.
3. **Search can never starve ingestion:** lower CPU, memory and I/O priority than the pipeline, bounded concurrency, timeouts, and a measured result (2.10d).
4. **Read-only by design:** `isp-search` and `isp-api` have read-only database roles for the catalog and read-only mounts for Parquet. The audit role can only insert.
5. **Works at production scale:** pagination everywhere, no full scans, `EXPLAIN` proof for catalog queries, synthetic scale tests with honest extrapolation.
6. **No internet at runtime:** no CDN, no external fonts or scripts, no update checks.
7. **Backups:** users, roles, sessions config and audit are part of the backup plan (owner item D-23) and a restore is tested.
8. **Time:** store UTC; display zone configurable (D-05); the UI always shows which zone.
9. **Upgrades and rollback:** forward-only migrations tested on a catalog with Phase 1 data; `deploy.sh` upgrade tested; the API reports its version.
10. **Observable:** `isp-api` and `isp-search` expose `/metrics`, `/health`, `/ready`, are watched by `isp-monitor`, and log to journald without subscriber data.
11. **Fails loudly and safely:** PostgreSQL down, `isp-search` down, Kafka down, disk full: a clear message on screen, `/ready` fails, nothing crashes, no wrong or silently partial answer.
12. **Small team scale:** designed for a handful of concurrent users (owner to confirm the number); the limits are config values.

## Owner items for Phase 2 (not blocking 2.0 to 2.9)
- D-35 pilot machine (needed for 2.10), D-26 SMTP, D-05 router timezone, D-23 backup location, TLS certificate source for production, number of users, audit retention period, idle-timeout minutes, whether a case reference is mandatory.
- D-30 NAT pools and the other network-team answers still decide how realistic the live shadow run will be.

---

**Start with 2.0a only, after the start conditions are met.** Confirm CI is green on the latest commit first. Report and wait for the owner's "go".
