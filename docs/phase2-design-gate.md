# Phase 2 design gate (part 2.0a)

**Date:** 2026-12-04. **Branch:** `phase-1`. **Prompt:** [`docs/spec/PHASE2_PROMPT.md`](spec/PHASE2_PROMPT.md).
Documents only: no code changed in this part.

## 1. Start conditions

| Condition | State |
|---|---|
| 1. Phase 1 closed: CI green, 1.12e table done, owner "go" | **Met.** CI green on 4b531fb; `docs/acceptance/phase1.md` and the closing report; owner "go" on 4 Dec 2026 |
| 2. The `kafka-restart` stall closed with a green CI and an ADR note | **Not met as written.** On 3 Dec 2026 the owner accepted the stall as an open item instead (closing report section 3): detected by `OffsetsUnstable`, no record lost, cause to be settled on the pilot. The prompt was written on 2 Dec, before that decision. **Owner decision needed:** does the 3 Dec acceptance satisfy this condition for parts 2.0 to 2.9? |
| 3. Pilot machine named (deploy parts 2.10 only) | Not yet. Not needed before 2.10 |

## 2. Conflicts between the prompt and the repository, and what is used instead

| Prompt says | Repository has | Used instead |
|---|---|---|
| ADRs 0028 to 0031 | ADR 0028 is the deployment self-test | **ADRs 0029 to 0032** (same order and subjects) |
| "Migrations 12 and later" (2.4a) | Migration 12 is the self-test tenant | **Migrations 13 and later** |
| D-35 is the pilot machine | In `docs/open-questions.md`, D-35 is the real forward capacity. The pilot VM is part of **D-18** | D-18 for the pilot machine, unless the owner renumbers. **Owner to confirm** |
| ADR 0028 replaces nothing | ADR 0013 (UI choice, open) exists | ADR 0029 supersedes ADR 0013 when accepted |
| Audit table design (2.5) | Migration 1 has `isp_catalog.search_audit`: append-only, searches only, no hash chain, never written to | ADR 0031: a new `isp_audit.events` with a hash chain; the old table stays (forward-only) and loses its grants |
| `isp-search` read-only | `catalog_reader` (migration 1) has `INSERT` on `search_audit` | ADR 0030: a new search-only role; that grant is removed |
| Viewer: "no subscriber search" | `isp_catalog.roles` describes viewer as "read-only access with masked subscriber data"; D-14's default is "masked for viewer" | Owner question 2 |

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
7. **Kafka has no authentication or authorization** (PLAINTEXT on loopback). The live reader's "read-only" is a
   property of our code, and is tested (ADR 0032).
8. **The monitoring spec's roles differ from the prompt's.**
   - **Operations pages:** section 4.3 gives them to `platform_admin` **and `auditor`**. The prompt's auditor sees
     only audit and export history.
   - **Acknowledge:** section 5.3 gives it to a "NOC/device-admin role", and there is no NOC role.

   Owner questions 2 and 9.
9. **Exports:** spec 7.4 lists an export lifecycle (creation, download, cancellation, expiry). The prompt's 2.7 is a
   streamed export with no stored file. Proposal: streamed only; the audit records creation, completion, a client
   disconnect and failure. No file is kept on the server, so there is nothing to expire.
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
| [0029](adr/0029-ui-technology-and-design-system.md) | UI technology and design system: Go templates, HTMX, vendored assets, inline SVG charts, strict CSP | The owner's choice (default or React) before 2.8a |
| [0030](adr/0030-search-architecture.md) | `isp-search` ↔ `isp-api` boundary, read-only access, limits, never starving ingestion | Approval; numeric limits after 2.10d |
| [0031](adr/0031-authentication-sessions-and-audit.md) | Argon2id, sessions, cookies, CSRF, lockout, bootstrap, MFA hook, hash-chained audit | Approval and owner questions 1 to 5 |
| [0032](adr/0032-live-logs-and-alert-actions.md) | Live logs from one read-only reader; alert actions through `isp-monitor` with the acting user | Approval and owner questions 2 and 9 |

## 5. Owner questions (one batch)

1. **Team size and concurrent users:** how many people will have accounts, and how many use it at the same time?
2. **Roles:** is the prompt's role table right? Within it:
   - **D-14:** who may see PPPoE usernames and full NAT mappings? Does the viewer see none, or masked values?
   - **Raw lines:** may `device_admin` see raw log lines?
3. **Case reference:** mandatory for every search? (Recommended: yes.) Free text, or a fixed format?
4. **Idle timeout:** how many minutes? (The ADR's placeholder is 30; the absolute limit is 12 hours.)
5. **Audit retention (D-04):** how long? (The planning value is 365 days.) The same for the export history?
6. **TLS certificate:** self-signed on the pilot, as the prompt says. Where does the production certificate come from
   (an internal CA, a public CA, or self-signed with a pinned fingerprint)?
7. **Router timezone (D-05):** is Asia/Karachi (UTC+5) confirmed for every router, and are they NTP-synchronized?
8. **UI language:** English only, or also Urdu later (which affects right-to-left layout)?
9. **Alert actions:** which roles may acknowledge and silence alerts (proposal: `device_admin` and `platform_admin`)?
   And does the `auditor` see the operations pages (monitoring spec 4.3) or not (prompt)?
10. **Host checks:** add the missing `isp-monitor` host checks (section 3, gap 1) as a part before 2.9a?
11. **Start condition 2:** does the 3 Dec acceptance of the `kafka-restart` stall satisfy it?
12. **Pilot item number:** is the pilot machine D-18 (as in `docs/open-questions.md`) or a new D-35?
