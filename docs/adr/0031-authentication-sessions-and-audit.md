# ADR 0031: Authentication, sessions and audit

- **Status:** Proposed (Phase 2 part 2.0a; owner's answers of 4 Dec 2026 applied in 2.0a2; waits for the owner's
  approval)
- **Date:** 2026-12-04
- **Decided by:** not yet. The spec requires Argon2id, Secure, HttpOnly and SameSite cookies, rotation, idle and
  absolute expiry, CSRF protection, login rate limits, and audit protected from users (spec 10.2 to 10.4)
- **Related:** ADR 0006 and migration 1 (`users`, `roles`, `user_roles`, `search_audit`), ADR 0030
- **Changes (when built):** `services/api-go` (2.4b, 2.4c, 2.5), migrations 13 and later, the backup plan (D-23)
- **Built so far:**
  - **2.4a2a (13 Dec 2026), decision 11's group roles (migration 17):**
    - **`api_reader`:** `SELECT` on the two searchable views, the inventory (`tenants`, `devices`,
      `inventory_versions`, `device_audit`) and every `isp_monitor` table (alerts, their history, samples, series,
      minute summaries, rules reloads). Nothing else, and no write.
    - **`api_identity`:** `SELECT` and `INSERT` on `users`, `UPDATE` of `users.status` only (a user is created,
      disabled or enabled, never renamed), and `SELECT` on `roles` and `user_roles`. Credentials and sessions are
      granted by the migration that creates them (2.4b), role assignments when an endpoint writes them, and
      `EXECUTE` on `isp_audit.append` in 2.5.
    - **Neither** reads segment rows, quarantine contents, checkpoints, `parser_versions`, `search_audit` or the
      migrations table, creates anything, or can log in, and neither is a superuser or may create roles or
      databases, replicate or bypass row security. A test lists every privilege each role holds on the database,
      the schemas, every table, view, column, sequence and function, and fails on any other.
    - **The login `isp_api`** (member of both) is created by the deploy with its secret in 2.10, like the other
      services' logins; the tests create it now.
  - **2.4a2b (13 Dec 2026), `isp-api` logs in as `isp_api`** (`api.user`, `api.password_file`; ADR 0002). Its
    `/ready` check reads no row from a table of each role, so the login must hold both: a login with only one, a
    group role without its grants, a wrong password and a database without migration 17 each give their own reason,
    tested against PostgreSQL. `api.user` may not be `catalog.user`.
  - **2.4b (owner's "proceed", 13 Dec 2026)** is built in four parts: 2.4b1 passwords; 2.4b2 migration 18 and the
    admin bootstrap; 2.4b3 sessions; 2.4b4 CSRF, throttling and lockout. Choices taken with it: the login and
    password endpoints take form-encoded bodies (what an HTML form and HTMX send) and answer JSON; a failed login's
    journal line never carries the attempted username, because people type passwords into that field; `--recover`
    warns in the journal from 2.4b2, and its audit row and alert email come with the audit in 2.5.
  - **2.4b1 (13 Dec 2026), decisions 1 and 2** (`services/api-go/internal/password`):
    - **Argon2id** at RFC 9106's second setting (64 MiB, 3 passes, 4 lanes, 16-byte salt, 32-byte hash) as a PHC
      string, from `golang.org/x/crypto` (ADR 0002). Checked against four known answers made by the reference C
      implementation (Ubuntu's `argon2` 0~20190702+dfsg-5). About 74 ms per hash on the development machine; the
      pilot's figure (2.10d) decides whether to raise the passes.
    - **Verifying** compares in constant time and says when a stored hash was made with other parameters, so the
      login can write a new one. A stored hash is read strictly: Argon2id version 19 only, one spelling, a 16- to
      64-byte salt and a 32- to 64-byte output, and at most 256 MiB, 10 passes and 16 lanes, so a row changed in
      the database cannot make a login take more.
    - **NFKC** before hashing (NIST SP 800-63B), so one password has one hash however it was typed; at most 512
      bytes are hashed.
    - **At most `api.password_hashes_at_once` hashes at once** (default 4, so about 256 MiB), with metrics; a
      waiting login gives up when its request ends.
    - **The rules for a new password:** 15 to 128 characters after NFKC, no control characters, not containing the
      username (when it has 4 or more characters), and not guessable. Guessable means one of a built-in list of
      long common passwords; one short part repeated; a straight run of letters or digits; or only common words
      (this service's own names among them) with digits, symbols and separators around or between them, also
      written with look-alike characters. No composition rules. Each refusal names the rule, never the password.
  - **2.4b2 (13 Dec 2026), decision 3, with the tables for decisions 1, 4 and 6** (migration 18, schema
    `isp_auth`; `services/api-go/internal/accounts`):
    - **`credentials`:** an Argon2id PHC string whose form the table checks, whether it must be changed, and when it
      was set. `totp_secret` stays `NULL` until MFA is built.
    - **`one_time_tokens`:** only a token's SHA-256, its purpose (`bootstrap`, `recover` or `reset`), at most 30
      minutes of validity, and when it ended.
    - **`api_identity` here:** reads and adds rows, changes only a password's columns and a token's end, deletes
      nothing and assigns no role.
    - **`isp-api bootstrap-admin --username NAME`** calls `isp_auth.bootstrap_admin`, the only way to the first
      `platform_admin`.
      - **What it makes:** the role for every tenant, no password, and a 30-minute token.
      - **When it refuses:** while any active `platform_admin` exists.
      - **Two runs at once** take turns on an advisory lock, so only one admin is made.
    - **`--recover`** is for an existing `platform_admin`: the account is made active, its password cleared, its
      earlier tokens ended, and a new token made. From 2.4b3a it also ends the account's sessions.
    - **The token** is 32 random bytes (43 characters), printed once on stdout and never logged.
    - **The system log:** every run writes one line to it (facility auth): a notice for a bootstrap, a warning for a
      recovery, an error for a failure.
      - A refusal's line does not name the account.
      - Without the system log, nothing is changed.
    - **Runbook:** `docs/runbooks/accounts.md`.
  - **2.4b3 (owner's "proceed", 16 Dec 2026)** is built in three parts, each pushed and stopped for the owner's
    "go": 2.4b3a migration 19 and the session store, with no HTTP; 2.4b3b1 the login, logout and session
    endpoints, the cookie, the config for the limits, and the store's wiring into `isp-api`; 2.4b3b2 the password
    change. 2.4b3b was split at its start (second "proceed", 16 Dec 2026), as it was more than one part.
  - **2.4b3a (16 Dec 2026), decision 7's sessions** (migration 19, `isp_auth.sessions`;
    `services/api-go/internal/sessions` and `internal/token`):
    - **A session row** keeps only its token's SHA-256 (the token, 32 random bytes as 43 characters, is only in the
      cookie), the account, its state, a 32-byte CSRF secret for 2.4b4, the client address, its start, last use,
      idle and absolute expiry, and its end with the reason.
      - **States:** `active`, and `password_change`, which will allow only the password change and logout (after
        a one-time token, or a password that must be changed). `pending_second_factor` is kept for MFA.
      - **The table checks** that the idle expiry never passes the absolute one, which is at most 24 hours after the
        start, and that an end always has a reason.
    - **`api_identity` here:** reads, adds and deletes rows, and changes only the last use, the idle expiry and the
      end. A new state is a new session with a new id (`Replace`), so a session's account, state and absolute
      expiry never change.
    - **Limits** (defaults; config in 2.4b3b): 30 minutes idle, 8 hours absolute, 3 sessions per user, 30 in all.
      - **A user's fourth login** ends that user's oldest live session (`limit`).
      - **The platform's cap** refuses a new login, and never ends another user's session.
      - **Logins at once** take turns on advisory lock 7464321005, so neither limit is passed.
    - **Checking a session:**
      - a malformed token never reaches the database;
      - an ended or expired session is refused, and so is one whose account is no longer active, which is then
        ended (`disabled`);
      - use is written at most every 30 s, and moves the idle expiry forward, never past the absolute one.
    - **End reasons:** `logout`; `replaced` (given up for a new id); `limit`; `password_changed` (every session of
      the account, in the password change's transaction); `recovered` (`bootstrap-admin --recover` now ends every
      session of the account in its own transaction); `disabled`.
    - **Cleanup** deletes rows that ended or expired more than a given time ago; the period and the loop come with
      the wiring in 2.4b3b.
    - **Metrics** (written by the store, served from 2.4b3b): sessions started, refused at the cap, ended by reason,
      checks by result, rows removed, and the two limits.
    - **`/ready`** also reads no row of each `isp_auth` table, so a login without those grants, or a catalog without
      migration 19, has its own reason.
  - **2.4b3b1 (16 Dec 2026), decisions 3, 5 (in part), 7 and 8** (`services/api-go/internal/auth`):
    - **Endpoints:** `POST /api/v1/auth/login` (a form with one `username` and one `password`), `POST
      /api/v1/auth/logout` (204) and `GET /api/v1/auth/session`, answering JSON (`openapi.yaml`).
    - **A login** checks the password, or, in the password field, a one-time token, which it uses up in the same
      transaction that starts the session, so two logins with one token make one session. After a token, or a
      password that must be changed, the session's state is `password_change`.
    - **One answer and one hash** (decision 5's uniform answer, taken forward from 2.4b4): every failure is 401
      `login_failed` with one message, and every attempt costs one Argon2id hash (an unknown account, or one
      without a password, is checked against a hash computed at the start). A secret in a token's form is looked up
      whatever the account, so that lookup's time tells nothing either. Only a password over 512 bytes is not
      hashed, which says nothing about an account.
    - **A stronger hash** of the same password is written with the session when the stored one has older
      parameters (decision 1).
    - **No fixation:** a login always makes a new session with a new token; the session the browser sent, if any,
      ends as `replaced` in the login's transaction, before the account's sessions are counted; a failed login ends
      nothing.
    - **The cookie** `__Host-isp_session`: `Secure`, `HttpOnly`, `SameSite=Strict`, `Path=/`, no `Domain`, no
      expiry of its own (the server's decides). Cleared by logout and by any answer about a session that ended,
      expired or never was; several cookies of that name count as none.
    - **`Require`**, which every later endpoint goes through: no session is 401 `unauthenticated`; an ended or
      expired one 401 `session_expired` (the UI's "session expired" screen, 2.8a); `password_change` gets only the
      routes that allow it (here only the session's answer and logout), otherwise 403 `password_change_required`;
      any other state (`pending_second_factor`) gets nothing.
    - **Config:** `api.session_idle_minutes` (1 to 1440, 30), `api.session_absolute_hours` (1 to 24, 8),
      `api.sessions_per_user` (1 to 20, 3), `api.sessions_max` (1 to 10,000, 30); idle at most absolute, the cap at
      least the per-user limit. In the example, the schema, `isp-api`'s checks and the validator.
    - **The client address** is nginx's `X-Real-IP` when there is exactly one valid one, otherwise the
      connection's. `api.listen` is loopback only, so only a process on the host could send its own; nginx's
      config (2.10a) must set it to `$remote_addr`.
    - **The journal** names the account by its id: `login` (with what, the state, the client), `login failed` (a
      reason from a fixed list, the account's id only when the username named one, the client), `logout`, and a
      warning when the cap refuses a login. Never a password, a token or a typed username.
    - **Old rows:** sessions that ended or expired more than 24 hours ago are removed every 10 minutes; logins and
      logouts are kept by the audit (2.5), not by these rows.
  - **2.4b3b2 (16 Dec 2026), decisions 2, 3 and 8's password change** (`POST /api/v1/auth/password`):
    - **Who may:** a `password_change` session (after a one-time token, or a password that must be changed) with
      the new password alone; an active session only with the current password too (403 `wrong_password`, one
      hash, nothing changed). Not asked again after a token: the token already proved who is asking.
    - **The new password** must pass decision 2's rules (400 `password_rejected`, whose message names the rule;
      the journal names it too, never the password). It is not compared with the old one.
    - **In one transaction, after the sessions' lock:** the session asking must still be live (otherwise 401
      `session_expired` and nothing changes, so a change from another browser meanwhile is never undone); the
      password is stored and no longer must change; every one-time token of the account not yet used ends;
      every session of the account ends as `password_changed`; and a new, active session starts, whose cookie is
      the answer's (decision 8's new id at a password change).
    - **The journal:** `password changed` (`forced` true after a token or a must-change password) and `password
      change refused` (a wrong current password, or the rule), with the account's id and the client.
  - **2.4b4 (owner's "proceed", 16 Dec 2026)** is built in two parts, split at its start: 2.4b4a CSRF; 2.4b4b
    throttling and lockout, with the prompt's remaining tests.
  - **2.4b4a (16 Dec 2026), decision 9** (`services/api-go/internal/auth/csrf.go`):
    - **Where a request came from:** every request that may change state (every method but GET, HEAD, OPTIONS and
      TRACE), the login included, must carry `Sec-Fetch-Site: same-origin` and an `Origin` of `https://` and the
      request's `Host`, each exactly once. Otherwise it is refused before a session or an account is read. Both are
      required, as this decision says, so a browser that sends no `Sec-Fetch-Site` (Safari before 16.4, March
      2023) cannot change anything. nginx must pass the browser's `Host` on with its port (`proxy_set_header Host
      $http_host`) and answer only the platform's own name (part 2.10a).
    - **The token:** the session's 32-byte CSRF secret (migration 19) is never sent as it is. Each session answer
      (`csrf_token`) holds a new random 32-byte mask and the secret XORed with it, 86 URL-safe Base64 characters,
      so no two answers repeat it. Every one fits the session for its whole life, compared in constant time. A new
      session, at a login or a password change, has a new secret, so an old session's tokens never fit it.
    - **Where it is sent:** a request with a session that may change state must send the token once, in
      `X-CSRF-Token` (HTMX, from an attribute on `<body>`) or, from a plain HTML form, a `csrf_token` field; the
      header comes first. A form read for the field is put back for the handler, within `api.max_request_bytes`.
      `Require` checks it for every such route, after the session.
    - **Logout:** a live session's logout needs its token, so another site cannot end it. With no live session
      there is nothing to end, and only the cookie is cleared.
    - **A failure** is 403 `csrf_failed`, and nothing changes. The journal has `csrf check failed` (warn; the
      reason `fetch_site`, `origin` or `token`; the account's id when the request had a session; the client), and
      `/metrics` counts `isp_api_csrf_failures_total{reason}`. The audit row comes with the audit in 2.5, and the
      clear page with the pages that carry the token.
    - **Open, with ADR 0029:** its `Referrer-Policy: no-referrer` makes a browser send `Origin: null` on the
      platform's own plain form posts (the Fetch standard; HTMX requests keep their origin), which the check above
      refuses. Before the UI posts a plain form (an export's download, for instance), either `Referrer-Policy:
      same-origin` (proposed: still no `Referer` to other sites) or every change through HTMX. For the owner.
  - **2.4b4b (16 Dec 2026), decision 5** (`services/api-go/internal/auth/throttle.go`):
    - **Read as:** the backoff per username and per client address; the lock per username only, because
      colleagues behind one NAT share an address, and the early unlock by an admin is an account's. The wait after
      the 5th failure in 15 minutes is 1 s, doubling after each further one: 1, 2, 4, 8 and 16 s for a username,
      whose 10th failure locks it for 15 minutes; up to 60 s for an address, from its 11th.
    - **Where:** every password check, a login's and a chosen password change's current password, so a stolen
      session cannot guess the password faster than a login can. A refused attempt is answered at once, 429
      `too_many_attempts` with `Retry-After` in whole seconds, before the account is read and without a hash,
      and is not counted. An unknown username is counted the same way, so the answers tell nothing.
    - **Counted when let in:** an attempt counts as a failure from the moment it is let in, and is taken back if
      it succeeds or ends without an answer about the secret (the account database could not be used, or
      `sessions_full`), so attempts at once cannot pass the limit. A success clears its username, never its
      address, or one account's login would clear the guesses at another.
    - **Recovery:** while a username waits or is locked, a secret in a one-time token's form is still checked, as
      a token only (no hash), so `isp-api bootstrap-admin --recover` opens a locked account. The early unlock by
      an admin (audited) comes with the admin endpoints and the audit (2.5); until then a restart of `isp-api`
      clears every lock.
    - **In memory:** the table keeps an HMAC of each username under a key made at start, never the username,
      because people type passwords into that field; an IPv6 client counts by its /64, which one host can hold
      whole. A restart clears it. Every failure costs a hash, so it grows no faster than
      `api.password_hashes_at_once` hashes; beyond 100,000 keys of a kind a random one is forgotten, and counted.
      The numbers are this decision's, constants rather than config.
    - **Seen:** the journal's `login locked` (warn; the account's id when the username names one; the client),
      `isp_api_logins_total{result="throttled"}`, `isp_api_password_changes_total{result="throttled"}`,
      `isp_api_login_locks_total`, `isp_api_login_throttle_keys{kind}` and
      `isp_api_login_throttle_evictions_total`. A refused attempt has no line of its own: it costs nothing, so
      such lines could come faster than anyone reads them; its request's line has the status.
    - **The spec's tests for 2.4b** (`services/api-go/internal/auth` unless named): wrong password
      (`TestIntegrationEveryFailedLoginHasOneAnswer`); throttle (`TestIntegrationTheThrottle`,
      `TestIntegrationAChosenChangeIsThrottled`, `throttle_test.go`); session fixation
      (`TestIntegrationALoginNeverKeepsTheBrowsersSession`); expired session (`TestIntegrationSessionsThatAreOver`);
      CSRF failure (`TestIntegrationCSRF`, `csrf_test.go`); cookie flags (`TestTheCookieHasItsFlags`, and the
      binary's `TestIntegrationTheBinaryIsReadyWithTheCatalog`); password never logged (checked at the end of every
      integration test here, and in the binary's).
  - **2.4c (owner's "proceed", 17 Dec 2026)** is built in two parts, split at its start: 2.4c1 the role table and
    tenant scopes; 2.4c2 the check before every handler and the authorization matrix.
  - **2.4c1 (17 Dec 2026), decision 10's role table** (`services/api-go/internal/roles`; nothing serves it until
    2.4c2):
    - **Sixteen permissions,** each named for what it opens. Eleven are granted for the tenants of an account's
      assignments; five are for the platform as a whole, and only an assignment for every tenant grants them (E
      below). Y: granted for the assignment's tenant.

      | Permission | What it opens | viewer | investigator | device_admin | platform_admin | auditor |
      |---|---|---|---|---|---|---|
      | `operations.view` | overview, device status, alerts (read) | Y | Y | Y | Y | Y |
      | `alerts.act` | acknowledge and silence | | | Y | Y | |
      | `live.view` | live logs, parsed fields | | Y | Y | Y | |
      | `live.quarantine` | the live quarantine stream | | | Y | Y | |
      | `search` | subscriber search, saved searches | | Y | | | |
      | `export` | CSV exports and their download | | Y | | | |
      | `subscriber.data` | full PPPoE and BNG usernames, NAT mappings | | Y | | | |
      | `subscriber.masked` | PPPoE usernames masked; no BNG usernames, no NAT mappings | Y | | | | |
      | `raw_lines` | raw log lines | | Y | | | |
      | `devices.manage` | routers, thresholds and mutes | | | Y | Y | |
      | `quarantine.view` | the quarantine summary | | | Y | Y | |
      | `users.manage` | accounts and role assignments | | | | E | |
      | `settings.manage` | the platform's settings | | | | E | |
      | `server.view` | server and system health, the version | | | | E | E |
      | `audit.view` | the audit log | | | | | E |
      | `exports.history` | every account's export history | | | | | E |
    - **Read as, for the owner to overrule:**
      - **Search, export, full usernames, NAT mappings and raw lines are the investigator's only.** The spec gives
        `platform_admin` "all of the above", but D-14 and ADRs 0032 and 0033 (decision 5 of each) give usernames
        and raw lines to investigators only, and a search without them shows nothing. A platform admin who must
        search needs the investigator role as well. **To decide before 2.6.**
      - **`device_admin` reads the operations pages:** the spec's row names neither, but it needs device status
        to manage routers and the alerts to act on them.
      - **Masked usernames are the viewer's only:** `device_admin`, `platform_admin` and `auditor` see no PPPoE
        username at all, as decision 5 of ADR 0032 has it for live logs.
    - **Tenants:** an assignment's tenant scopes it. One without a tenant means every tenant, those added later
      too, and is taken only for `platform_admin` and `auditor` (this decision's proposal). An account's
      assignments add up per permission.
    - **Grants nothing:** a role the table does not have (`unknown_role`), a tenant-less assignment of any other
      role (`no_tenant`), and a malformed one (`malformed`). Each is answered with its reason for 2.4c2 to log;
      the account's other assignments still grant theirs. A `platform_admin` or `auditor` for one tenant gets
      that tenant's permissions, not the platform's.
    - **Every query:** a scope becomes the condition on a tenant column: `tenant_id = ANY($n)` with the tenants as
      a query argument, `TRUE` for every tenant (rows without a tenant too), `FALSE` for none. A row without a
      tenant is seen only with every tenant.
    - **Read fresh:** `internal/accounts` reads an account's assignments as `api_identity`, oldest first, so 2.4c2
      can read them at each request and a change counts at once.
    - **Tests:** the table written out a second time by the permissions' names; assignments that add up; every
      case that grants nothing; the scope's condition run on PostgreSQL; the catalog's roles equal to the table's;
      the assignments query.
  - **2.4c2 (17 Dec 2026), decision 10's check and matrix** (`services/api-go/internal/auth/allow.go`,
    `cmd/isp-api/matrix_test.go`):
    - **Every route declares its permission:** `Public` (`public`: the login and logout), `AnySession`
      (`session`: any live session, also one that must change its password; the session's answer and the password
      change) or `Allow` with a permission of the role table. `server.New` refuses a route without one, and
      `openapi.yaml` gives each operation's as `x-isp-permission`, held to the routes by its test.
    - **`Allow`:** after the session, its state and the CSRF checks, it reads the account's assignments (a change
      counts at the next request), and lets the request through only when they grant the permission for at least
      one tenant. The handler gets the session, the account's rights and the permission's tenants, never none, for
      its queries' conditions and the fields that need another permission. Otherwise 403 `forbidden`, which names
      neither the permission nor a tenant, and the handler is not reached; assignments that cannot be read are 503
      `unavailable`, and nothing is let through.
    - **Seen:** the journal's `request forbidden` (warn; the account's id, the permission) and `role assignment
      ignored` (warn; the account's id, the role, the reason, at every request that reads it);
      `isp_api_forbidden_total{permission}` and `isp_api_role_assignments_ignored_total{reason}`. The audit rows
      come with the audit (2.5).
    - **The matrix:** every endpoint, the permission it declares, and whether each of eight callers may use it: no
      session, a session that must change its password (of a `platform_admin`), an account without a role, and
      each role alone (`viewer`, `investigator` and `device_admin` for one tenant; `platform_admin` and `auditor`
      for every tenant). A unit test fails when a route has no row, a row no route, or a row another permission;
      against PostgreSQL every cell is sent through the server `main` builds, each with a new session, and a
      refusal is told by its code. The same check is shown to find a cell that allows a role the permission
      refuses, and a route that declares a permission it never checks. Today's four endpoints are its first rows;
      each later part adds its own.
    - **Tested also:** each caller's tenants as the handler gets them, with a platform-wide permission only for an
      assignment for every tenant; the session, its state and the CSRF checks before the assignments; a role given
      and taken within one session; 503 without the assignments' table; every journal line and series.
  - **2.5 (owner's "proceed 2.5 without asking", 18 Dec 2026)** is built in parts, each pushed without a stop
    between them: 2.5a1 the table and its Go package; 2.5a2 `isp-api audit verify`; 2.5b a row for every action
    that exists, in four parts split at its start (2.5b1 logins, logouts and password changes; 2.5b2 throttled
    logins and CSRF refusals, with a limit per network; 2.5b3 bootstrap, recovery and session expiry; 2.5b4 the
    hourly chain head, `audit verify --heads` and `/ready` needing `audit_reader`), and a fifth added in 2.5b3
    (2.5b5 the recovery's alert email, which decision 3 and the 2.4b2 entry put in 2.5 and the split had left out);
    2.5c the auditor's view, in two parts split at its start (2.5c1 reading the rows, 2.5c2 the chain's check on
    request).
    Search, export, live-log and admin rows come with 2.6, 2.7 and 2.9.
  - **2.5a1 (18 Dec 2026), decision 12's table** (migration 20, `services/api-go/internal/audit`):
    - **`isp_audit.events`:** decision 12's columns, with `request_id` and `export_id` as text under the request
      ids' rule (1 to 64 characters of A-Z a-z 0-9 . _ : -), because nginx's and `isp-api`'s ids are not UUIDs.
      `user_id` refers to an account; the address must be a host's (/32 or /128); `outcome` is a short lower-case
      word; the name, reason, reference and criteria have ceilings (128, 1,000 and 200 characters, 16 KiB).
      Indexes for the auditor's filters: time, account, action and tenant.
    - **The chain:** `hash = SHA-256(prev_hash || encoding)`, with 32 zero bytes before the first row. The encoding
      is the tag `isp-audit-v1` and then every other column in table order, each as its text after the text's
      length in bytes (4 bytes, big-endian; -1 for NULL): the time as microseconds since 1970, the rest as their
      cast to text (the address with its /32 or /128, the criteria as jsonb's own normalised text).
    - **`isp_audit.append`** (`SECURITY DEFINER`, its search path fixed) takes the chain's advisory lock
      (7464321006), reads the newest hash, takes the next `seq`, sets the time (`clock_timestamp()`, the
      append's own) and inserts. `prev_hash` is unique: an append from a repeatable-read snapshot older than the
      newest row names an older predecessor, and fails (SQLSTATE 23505) instead of forking the chain. A
      rolled-back append leaves a gap in `seq`, never in the chain.
    - **Append-only:** triggers refuse `UPDATE`, `DELETE` and `TRUNCATE` to everyone, the owner included (SQLSTATE
      `ISA02`), while they are on: the owner (the migration role) may turn them off, as may a superuser. `api_identity`
      may only execute `append`; the new group role `audit_reader` may only read the table
      (the auditor's pages, `isp-api audit verify`, the hourly chain head). `isp_catalog.search_audit` keeps its
      rows (none) and loses every grant.
    - **`internal/audit`:** `Append` writes in the caller's transaction, so an action and its row commit
      together; it checks the action and the outcome first, and clips a failed login's name to valid UTF-8
      without NUL, at most 128 characters. `Verify` reads every row in one statement and checks each row's link,
      then its hash, itself, without the database's functions. Each row is checked against the hash stored in the
      row before it, so one changed row is one break. It reports the rows, the head (newest `seq` and hash), the
      number of breaks and the first.
    - **The limit, wider than decision 12 says:** the newest rows removed leave a shorter chain that verifies, and
      so does a row changed with every later hash recomputed: the chain has no key, and whoever can write the table
      directly (its owner, with the triggers off, or a superuser) can recompute it. The chain head kept elsewhere
      (the journal from 2.5b, the backup report) shows both: the recorded head is then missing or has another hash.
      A test shows the cut. A keyed chain (an HMAC whose key is kept outside the database) would make a recomputed
      chain fail as well; that is the owner's choice (handoff).
    - **Tests:** one row with every column; the table's actions the package's; malformed values refused; 8
      concurrent writers making one chain; a stale snapshot refused; a rolled-back append leaving no row; the
      append's own time; only `append` writing, and the owner stopped by the triggers; 13 changes each found at its
      row; Go's encoding the database's, byte for byte, and one row's written out by hand; the roles' exact
      privileges, and migration 20 applied by the non-superuser owner. 32 deliberate breaks, all caught.
  - **2.5a2 (18 Dec 2026), `isp-api audit verify`** (`services/api-go/cmd/isp-api/audit.go`,
    `internal/audit/verified.go`, `docs/runbooks/audit.md`):
    - **The read:** the whole chain in one statement, in a read-only transaction whose `statement_timeout` is raised
      to an hour, past the pool's 15 s, as the chain only grows. 1,000,000 search rows (698 MB) took 5.2 s on the
      development machine.
    - **The record:** the result on stdout; an `audit_verified` row without an account, its criteria the head, the
      number of breaks and the first break, its result count the rows checked (`audit.Verified`, which the
      auditor's check in 2.5c will use with the asking account); and a line in the system log (facility auth) with
      the head, a notice when intact and an error otherwise. No row's content goes to either.
    - **Exit codes:** 0 intact, 1 failed or not recorded, 2 usage, config or password file, 3 broken, which wins
      over a failure to record. Without the system log nothing is read, as for `bootstrap-admin`.
    - **Roles:** the read needs `audit_reader`, and the row `api_identity`; each failure names the one missing.
    - **Not yet:** comparing the chain with a head kept elsewhere is done by hand (the runbook's section 4) until
      2.5b adds `--head SEQ:HASH` along with the hourly head (built in 2.5b4b as `--heads FILE`, every head kept).
    - **Tests:** the arguments before anything opens; each check printed, recorded and logged with the head, for an
      empty chain and one with rows; the read's transaction; a changed and a removed row; each failure (a missing
      role, no system log or one that takes no line, a signal, PostgreSQL down, migration 20 missing) with its exit
      code and words. 23 deliberate breaks, all caught.
  - **2.5b1 (18 Dec 2026), the rows of logins, logouts and password changes** (`services/api-go/internal/auth`,
    `internal/sessions`, `internal/catalog`; `docs/runbooks/audit.md`, section 7):
    - **The rows:** `login` `ok` (criteria `with` and `state`); `login_failed` `wrong_password`, `unknown_account`,
      `not_active` or `sessions_full`, with the name that was tried, the account when the name is one, and
      `locked_minutes` when this failure locked the username; `logout` `ok`, only when a live session ended;
      `password_changed` `ok` (`forced`), `wrong_current_password` (`locked_minutes` when it locked) or `rejected`
      (`rule`). Each has the request id and the client's address, and none a password or a token.
    - **With the action:** a login's, a logout's and a password change's row is the last statement of the
      transaction that starts or ends the session (and uses the token, or sets the password), so the chain's lock
      is held only until the commit, and is always taken after the sessions' (7464321005). A refusal changes
      nothing, so its row has a transaction of its own.
    - **No row, no action:** when the row cannot be written, nothing is done (no session, no logout, no new
      password, no token used) and the answer is 503 `unavailable`, counted as an error in the metrics; a refusal is
      counted only once its row is in. A failed password check still counts in the throttle, so an audit outage
      cannot be used to guess faster. A refusal has happened once its password is checked, so its row is written
      even when the client has gone away (a context the client cannot end, at most 10 s).
    - **A logout no longer ends an expired session:** it ended when it expired, which 2.5b3 records.
    - **`/ready`** also asks whether the login may execute `isp_audit.append`: `missing_privileges` when not,
      `schema_not_ready` ("migration 20 is needed") when the function or its schema is missing (SQLSTATE 42883 is
      now classed with 3D000, 3F000 and 42P01).
    - **Documents brought up to date:** ADR 0017's role table and `docs/schema/catalog-v1.md` had not been given
      migration 20 in 2.5a1: `api_identity`'s `append`, `audit_reader`, `search_audit` without grants, and a section
      on `isp_audit`.
    - **Tests:** each row's fields and request id, against PostgreSQL, through isp-api's own server; a logout of an
      ended, an expired, an unknown or no session without a row; the lock in a login's and a password change's row;
      with `append` revoked, each action answered 503 with nothing changed, the throttle still counting, the
      journal's reason, the metrics, and the next login recorded once the grant is back; `EndWith` (the account
      given, nothing ended or counted when its function fails, nothing called for a session not live); `/ready`
      without the grant, the function or the schema; a refusal's row written after the client left. 28 deliberate
      breaks, all caught (one rewritten first, as it did not compile).
  - **2.5b2 (18 Dec 2026), the rows of cheap refusals** (`services/api-go/internal/auth/refusals.go`):
    - **Which:** a throttled login (`login_failed` `throttled`, with the username given; no account, as the throttle
      refuses before the account is read), a throttled password change (`password_changed` `throttled`), and a CSRF
      failure (`csrf_failed` with its reason, the account for `token`, and the route refused).
    - **Gathered, not written one by one:** each costs its sender nothing, not even a hash, while every row takes
      the chain's lock, so a row each would let anyone slow every audited action down. `isp-api` keeps them in
      memory by action, outcome, account, username, route and network (an IPv4 address or an IPv6 /64, as the
      throttle counts), and once a minute writes one row per group: criteria `count`, `first_at`, `last_at`,
      `network` and `route`; the first refusal's request id and address. The answer, 429 or 403, never waits for
      the database.
    - **Bounded:** at most 60 networks' groups a minute. Refusals from further networks join one group per action
      and outcome, without an address, a name or a route (criteria `folded`), so memory and rows stay bounded under
      a run from many addresses. A name is clipped to 128 characters before it is kept.
    - **Never silently lost:** a write the database refuses keeps its group and every later one for the next minute
      (logged by its class). When `isp-api` stops, it writes what it holds within 10 s, after the server has taken
      its last request; what it cannot write is counted (`isp_api_refusals_lost_total`) and logged with its number.
      A crash loses at most a minute's refusals, which the journal's `csrf check failed` lines still show.
    - **Metrics:** refusals pending, rows written and failed, refusals folded and lost.
    - **Tests:** unit (grouping by kind and network, IPv6 by /64; the cap and the folded rows; groups kept and joined
      after a failed write; ties in the order made; the stop, with and without the database), against PostgreSQL
      through the server (no row at once; one row per group with its count, first request id and client; a failed
      write kept, logged and written later), and the built binary (its CSRF refusal written at SIGTERM). 27
      deliberate breaks, all caught (one rewritten first, as it did not compile).
  - **2.5b3 (18 Dec 2026), the rows of `bootstrap-admin` and of session expiry** (`services/api-go/cmd/isp-api`,
    `internal/accounts`, `internal/sessions`, `internal/auth/expired.go`; no migration):
    - **`bootstrap`:** `created` and `recovered`, with the account, are the last statement of the command's change
      (`accounts.BootstrapWith` and `RecoverWith` run it last, with the account's id), so without the row no admin
      is made and nothing is recovered; the run then fails like any other database failure. `refused` is written on
      its own, with the username given and criteria `reason` (`admin_exists`, `username_taken`, `no_such_user`,
      `not_admin`) and `recover`; if it cannot be written, the refusal stands and its journal line says so. A run
      that could not use the database has only its journal line. Each journal line names its row's seq. No request
      id and no address: the command runs on the server. Its texts now say migration 20.
    - **`session_expired`:** `idle` or `absolute` (an idle expiry that reached the absolute one is `absolute`), with
      the account, the address the session started from, and criteria `state`, `started_at`, `last_seen_at` and
      `expired_at`. It is written in the transaction that deletes the session's row (`sessions.CleanupWith`), so a
      row goes once and each expiry has exactly one; if it cannot be written, the session stays for the next round.
    - **When:** at the cleanup that deletes the row, every 10 minutes for the sessions that expired more than a day
      ago, so the row comes a day after the expiry, with the expiry's own time in `expired_at`. Writing it sooner
      would need a mark on the session row, a migration (an `expired` end reason); the owner may want that.
    - **Nothing ends an expired session any more:** a password change and a recovery end only live sessions, as a
      logout has since 2.5b1, so an expired session is never ended later and lost to the expiry's row.
    - **In batches:** the cleanup deletes at most 500 rows a transaction, the first to expire first, until none is
      left: each expiry's row holds the chain's lock until its transaction ends, so a backlog goes in short
      transactions.
    - **Not built here:** the recovery's alert email (decision 3), left out of the split at 2.5's start; built in
      2.5b5.
    - **Tests:** against PostgreSQL, the command's six kinds of run with their exit codes, stderr, journal lines and
      rows; without `append`, a bootstrap that makes nothing, a recovery that changes nothing and a refusal whose
      line says it was not recorded; without the audit's schema, migration 20 named; `also` run last in the change,
      with the account, and its failure undoing it; the cleanup giving only the expired sessions, once, the first
      to expire first, in batches of 500, keeping them when the row fails; a password change and a recovery leaving
      an expired session; `isp-api`'s cleanup rounds (the row written, a failed round logged and tried again, the
      rounds stopping with their context). 42 deliberate breaks, 41 caught; the 42nd, a failed row ignored inside
      the cleanup's transaction, cannot change anything, since PostgreSQL ends a transaction at its first error and
      its commit then fails.
  - **2.5b4a (18 Dec 2026), the hourly chain head and `/ready` needing `audit_reader`**
    (`services/api-go/cmd/isp-api/heads.go`, `internal/audit`, `internal/catalog`; 2.5b4 is built in two parts,
    2.5b4b being `audit verify --heads`):
    - **The head:** `isp-api run` reads the newest row's seq and hash (`audit.ReadHead`, through the primary key) at
      its start and every hour, and writes `audit head: seq <n> hash <hex>`, or `audit head: none`, to the system
      log as a notice, facility auth, as `bootstrap-admin` and `audit verify` do, so `api.log_level` cannot turn it
      off. A head not written (the audit not read, or the system log not taking the line) is logged with its cause
      in `isp-api`'s own journal, counted (`isp_api_audit_heads_total{result}`) and tried again a minute later.
    - **`/ready`** also reads no row of `isp_audit.events`, so a login without `audit_reader` is
      `missing_privileges`, whose text now names it; the example config's comment on `api.user` names the three
      roles.
    - **Tests:** against PostgreSQL, an empty chain's head and a chain's, each line exact; a system log that cannot
      be opened or takes no line, and a login without `audit_reader`, each logged with its cause and counted; a
      failed head tried again after the retry, a written one waiting its round, the rounds stopping with their
      context; `/ready` without `audit_reader`; the built binary's warning and series without PostgreSQL. 14
      deliberate breaks, all caught.
  - **2.5b4b (19 Dec 2026), `isp-api audit verify --heads FILE`** (`services/api-go/cmd/isp-api/audit.go`,
    `internal/audit`, `docs/runbooks/audit.md` sections 2 to 4):
    - **Every head, not one:** a head shows what was done, after it was written, to the rows up to it, and the heads
      written after a cut or a rewrite describe the changed chain. The newest head can therefore be held when an
      older one is not, so the check takes every head kept, not the one `--head SEQ:HASH` first planned, and looks
      for all of them in its one read.
    - **The input:** a file, or `-` for what is piped in, such as `journalctl`'s lines: every `seq <n> hash <hex>`
      in them (the `audit head` and `audit verify` lines, and `seq <n>, hash <hex>` as the check prints it), each
      different head once, the rest of each line skipped. No head, a seq of 0, a line over 1 MiB, or more than
      100,000 different heads (a year of hourly heads is under 9,000) exits 2 before anything opens.
    - **The result:** each head is held (a row with its seq and the same hash), missing (no row with its seq: past
      the newest when the newest rows were cut off, inside when its row was removed) or changed (another hash: the
      chain was rewritten up to it). One head not held makes the check `broken`, exit 3, with the number not held
      and the first by seq on stdout, in the row's criteria (`heads`: `given`, `newest`, `not_held` and the first
      not held's seq, hash and state) and in the system log's line.
    - **Tests:** against PostgreSQL, heads held, cut off, removed, and rewritten up to, from and after a head; two
      hashes at one seq, a head given twice counted once, the first not held by seq, the report's own copies; the
      command reading a file and its own system log lines piped in, each output, row and line exact; each refused
      input, an empty `--heads` among them. 47 deliberate breaks, all caught; one first survived (the printed
      `seq <n>, hash` form not taken), since the test's line for it shared its head with another line; it now has a
      head of its own.
  - **2.5b5 (19 Dec 2026), the alert email of `bootstrap-admin --recover`** (`services/api-go/cmd/isp-api/recovery.go`,
    `internal/mail`, `internal/config/notice.go`; `docs/runbooks/accounts.md`, sections 3 to 5):
    - **The command sends it itself:** `isp-monitor` watches the services' metrics and cannot see a command that runs
      once.
    - **To whom:** the groups in `monitor.email.start_notify`, the people told at each start of `isp-monitor`, through
      the monitor's relay and as its sender. No new setting; a list of its own would need a schema change, and the
      owner may want one.
    - **When:** once the recovery is committed with its audit row and is in the system log, and before the token is
      shown. A run stopped in between leaves no one with the token, and the recovery is still in both records. A
      signal (^C) does not stop the email. It takes at most 20 s, each step at most `monitor.email.timeout_ms`, so a
      relay that hangs cannot keep the token back for longer.
    - **What it says:** the account and its id, the time in the configured zone and in UTC, the server, the audit
      row's seq, what the recovery did, until when the token is valid and that it is not in the email, and what to do
      if nobody on the team ran the command. The code that writes it is never given the token.
    - **When the relay does not take it** (no answer, a refusal, a refused address, no email settings), the recovery
      stands and the token is shown, because the admin must get in. The run exits 1, and stderr and an error line in
      the system log say why. A refused address does not keep the email from the others. "Handed to the relay" is all
      the command can know: the relay sends it on.
    - **Wrong email settings** (as against none) stop a recovery before anything is changed, exit 2. `isp-api
      check-config` finds them, and says who gets the email. `isp-api run` never reads them, so a mistake in the
      monitor's settings cannot stop the API.
    - **Plain SMTP on loopback** without TLS or a login, as for `isp-monitor` until D-26, with Go's own `net/smtp`: no
      new module. Failures are named in fixed words, since a relay's own may hold an address, and at most 64 KiB of
      its answers are read. SMTPUTF8 is not asked for, though Go's client would where the relay offers it: a server
      further on without it may then refuse the message, and the headers and addresses are all ASCII.
    - **Tests:** the email word for word; a fictional relay that refuses, hangs up or falls silent at each step, never
      stops answering, refuses one address or all, or is older than EHLO; a relay that cannot be reached; the checks
      of the settings held to the schema's. Against PostgreSQL: at the moment the relay is reached, the recovery
      committed, its line in the system log, nothing shown yet, and then a ^C that stops nothing; the recovery
      standing and its token live when the relay is down, refuses an address or is not set; one email for a bootstrap,
      a recovery and four refused runs together; no token in it; the built binary starting with wrong email settings.
      76 deliberate breaks, all caught.
  - **2.5c1 (19 Dec 2026), the auditor reads the audit: `POST /api/v1/audit/events`**
    (`services/api-go/internal/auditlog`, `audit.Page`; `docs/runbooks/audit.md`, section 8):
    - **Who:** `audit.view`, so the `auditor` alone; the authorization matrix has its row. The rows are limited to the
      tenants the permission is granted for, as every query will be, though only an assignment for every tenant grants
      it today.
    - **A POST that changes nothing:** a failed login's name may be a password typed in the wrong field, and the spec
      wants no sensitive data in URLs, so the filters are a form's fields. They are never logged, and no error repeats
      one. Being a POST, it also needs the session's CSRF token.
    - **The filters:** time, actions, outcome, account, exact name, tenant, request, export, case reference, client
      address or network. A row must meet all of them. A field that is unknown, given twice or not readable is refused:
      a search wider than the auditor asked for, or an empty one, would mislead.
    - **Pages** are cut by `seq` (`before`), newest first, at most 200 rows: rows are only ever added, each with a
      greater `seq`, so no page repeats or misses a row, also when the server's clock was set back.
    - **Two searches at once:** each holds a connection of the pool that the logins and `/ready` need, for up to the
      pool's 15 s. One more waits up to 10 s without one, then gets 503 `busy`.
    - **Planned for its own values each time, found by measuring:** a statement kept prepared, as `pgx` does by default,
      may get one plan for any value after five runs, and PostgreSQL then read all 1,000,000 rows for an action that has
      none (588 ms, against 0.7 ms through its index). `audit.Page` sends its statement without keeping it.
    - **Reading is not a row of the audit:** the spec's list of actions has none for it, and adding one needs a
      migration (for the owner to say). The journal has the account, the request and the number of rows read.
    - **Tests:** against PostgreSQL, each filter's rows, alone and together, and each field of the form changed to a
      value the row does not have; every column; pages while rows are added and with the clock set back; an answer byte
      for byte; nothing of the form or the rows in the journal; `audit_reader` taken away. Without it: each field's
      rule and its refusal, which repeats nothing sent; the two turns, given back after a failure and a panic too;
      `openapi.yaml`'s fields, actions and columns held to the code's. 108 deliberate breaks, all caught; three first
      survived and got tests, the worst a form whose unreadable field was dropped instead of refused.
  - **2.5c2 (19 Dec 2026), the chain checked on request: `POST /api/v1/audit/verify`**
    (`services/api-go/internal/auditlog`, `audit.VerifyWithin`; `docs/runbooks/audit.md`, section 9):
    - **Who:** `audit.view`, so the `auditor` alone, who need not have access to the server.
    - **One check, two ways to ask for it:** the read (read-only, its one statement given a limit of its own) and the
      system log's line are the same code as `isp-api audit verify`'s. Each check is an `audit_verified` row, here with
      the account, the request and the address, and a line with the chain's head and the account's id. Without the
      system log nothing is checked.
    - **The heads it looks for** are the hourly ones this `isp-api` has written to the system log since it started,
      which it keeps in memory: a cut or a rewrite since then shows to an auditor who cannot read that log. The command
      still looks for every head kept there (2.5b4b).
    - **Bounds:** one check at a time, another is 503 `busy` at once, since each reads the whole table and holds a
      connection. The read gets 45 s and the recording 10 s, below the 60 s an answer may take; past that the answer
      names the command, whose read may take an hour. A client that goes away, or a stop of `isp-api`, ends the check,
      and PostgreSQL's statement with it.
    - **A check that was made is always answered,** and recorded even when its client has gone: a break must not stay
      unknown because the database or the system log refuses its record. The answer says which of the two is missing.
    - **Tests:** against PostgreSQL, an empty chain, one with rows and heads held, one whose newest row was cut off,
      and one with a changed row too: the answer byte for byte, its row, its line and the journal's; the row, the line
      or both not written; `audit_reader` taken away; a client that leaves, whose statement PostgreSQL ends (a search's
      too); the built binary checking the chain with the head it wrote at its start, and a SIGTERM during a check.
      Without it: the limits, one check at a time, a stop, the recording without its client, what is refused, and
      `openapi.yaml` held to the code. 97 deliberate breaks, all caught.

## Context

Migration 1 already has `isp_catalog.users`, `roles` (viewer, investigator, device_admin, platform_admin,
auditor), `user_roles` with a tenant per assignment, and an append-only `search_audit` for searches only. Nothing
writes to them yet. Phase 2 adds passwords, sessions and an audit of every login, search, export, admin change,
role change, alert action and live-log session.

## Decision

### Passwords

1. **Argon2id**, with RFC 9106's second recommended setting: memory 64 MiB, 3 passes, 4 lanes, a 16-byte random
   salt and a 32-byte hash, stored as a PHC string.
   - **Hash time:** measured on the pilot (2.10d). The target is 0.2 to 0.5 s.
   - **Raising the setting:** the parameters live in each hash, so they can be raised later; a stronger hash is
     written at the next successful login.
   - **Memory bound:** at most 4 hashes at once (config), so logins cannot take more than about 256 MiB.
2. **Password rules:**
   - **Length:** at least 15 characters (NIST SP 800-63B for a password used alone) and at most 128.
   - **Composition:** no composition rules.
   - **Refused:** the username, and a short built-in list of common passwords.
   - **Logging:** never logged, never echoed, never in an error.

### Accounts

3. **No default password and no default account.** `isp-api bootstrap-admin --username <name>` is run as root on the
   server.
   - **What it does:** creates one `platform_admin` and prints a one-time token once. Only the token's hash is
     stored, valid for 30 minutes.
   - **First login:** with the token, then a forced password change.
   - **Refused when:** any active `platform_admin` already exists. A separate `--recover` exists for a lost admin;
     it is audited and noisy (journal and alert email).
4. **Password reset by an admin** also issues a one-time token. Admins never set or see another user's password.
5. **Lockout and throttling:**
   - **Backoff:** per username and per client address, after 5 failures in 15 minutes, doubling up to 60 s.
   - **Lockout:** after 10 failures in 15 minutes, for 15 minutes. An admin can unlock earlier (audited).
   - **Uniform answers:** the error text is the same for an unknown user and a wrong password, and an unknown user
     still costs one hash, so timing tells nothing.
6. **MFA (TOTP) plugs in later** as a second step between "password correct" and "session active". The session row
   already has a `pending_second_factor` state, and the credentials table has an empty, encrypted `totp_secret`
   column. Nothing is built for it in Phase 2.

### Sessions

7. **Sessions are server-side in PostgreSQL** (`isp_auth.sessions`).
   - **The cookie** holds a 32-byte random token. The table stores only its SHA-256, so a database read does not
     yield live sessions.
   - **Each row** holds the user, created, last seen, idle expiry, absolute expiry, a CSRF secret and the client
     address.
   - **Timeouts:** idle 30 minutes, absolute 8 hours (owner, 4 Dec 2026). Both are config values.
   - **Limits:** at most 3 sessions per user and a global cap (config). The oldest session of the user ends first.
     Sized for **10 accounts and 5 concurrent users**, because the owner has not given the number; every limit is a
     config value.
8. **Cookie:** `__Host-isp_session`, with `Secure`, `HttpOnly`, `SameSite=Strict`, `Path=/` and no `Domain`.
   - **New id:** at login, at a password change and on a privilege change.
   - **Ended sessions:** a role change or a disable ends all of that user's sessions.
   - **Expired session:** the user sees a clear "session expired" page, never a blank page or a raw 401.
9. **CSRF:**
   - **Token:** a per-session synchronizer token in every form and in the HTMX request header. It is set by an
     attribute on `<body>`, not by script.
   - **Other checks:** `Origin` and `Sec-Fetch-Site: same-origin` on every request that changes state.
   - **GET:** never changes state.
   - **Failure:** a 403 with a clear page, audited as `csrf_failed`.

### Authorization

10. **Deny by default.** Every endpoint declares its permission, and middleware checks role and tenant on the
    server, before the handler runs. Hiding a button is never the protection.
    - **Tenant scope:** every query is limited to the tenants of the user's role assignments. A `NULL` tenant in
      `user_roles` means "all tenants" and is allowed only for `platform_admin` and `auditor` (proposal).
    - **The matrix test:** every endpoint × every role (2.4c), failing when an endpoint has no row.

### Database roles

11. **Two group roles for `isp-api`,** created by migration 13 or later:
    - **`api_reader`:** `SELECT` on the catalog's searchable views, the inventory, and `isp_monitor`'s history and
      alerts.
    - **`api_identity`:**
      - on users, credentials and sessions: `SELECT`, `INSERT` and `UPDATE`;
      - on sessions only: `DELETE`;
      - `EXECUTE` on `isp_audit.append(...)`, and nothing else on audit.

    One login role `isp_api` is a member of both. A separate `audit_reader` group role (`SELECT` on audit) serves the
    auditor pages; who may see audit content is enforced by `isp-api` and tested in the matrix.

### What each role sees (owner, 4 Dec 2026)

- **`viewer`:**
  - no subscriber search, no export and no live logs;
  - wherever a PPPoE username appears on a page it can open, it is **masked** (first and last character, the rest
    replaced). The masking is done on the server; the full value never reaches the browser;
  - **no NAT mappings** (private to public address and port) at all.
- **`device_admin`:** never sees raw log lines.
- **Acknowledge and silence alerts:** `device_admin` and `platform_admin`.
- **`auditor`:** the audit log, the export history, and the operations pages **read-only** (no acknowledge, no
  silence, no edits).

### Audit

12. **One audit table, `isp_audit.events`.** It replaces the search-only `search_audit` from migration 1, which was
    never written to. That table stays, because migrations are forward-only, but its grants are removed.
    - **Columns:**
      - `seq` (identity) and `occurred_at` (UTC);
      - the actor's user id and username (the attempted name for a failed login, clipped);
      - `action` (a fixed list): `login`, `login_failed`, `logout`, `session_expired`, `password_changed`, `search`,
        `search_refused`, `export`, `export_downloaded`, `export_expired`, `user_changed`, `role_changed`, `device_changed`, `alert_acknowledged`, `alert_silenced`,
        `live_started`, `live_stopped`, `csrf_failed`, `bootstrap`, `audit_verified`;
      - `tenant_id`, `request_id` and `export_id`;
      - `case_reason` (mandatory free text for every search and export, at least 10 characters by default, a
        config value) and `case_reference` (optional, for example a ticket or court-order number; owner,
        4 Dec 2026). A search or export without a valid reason is refused before it reaches `isp-search`, and the
        refusal is audited;
      - `criteria` (jsonb: the query values) and `outcome`;
      - `result_count` and `client_addr`;
      - `prev_hash` and `hash`.
    - **Append-only:** triggers refuse `UPDATE`, `DELETE` and `TRUNCATE`, as in migration 1. No application role
      has `INSERT` on the table itself.
    - **Hash chain:** the only way in is `isp_audit.append(...)`, a `SECURITY DEFINER` function.
      - It locks the chain head, computes `hash = SHA-256(prev_hash || canonical encoding of the row)` and inserts.
      - The chain therefore has one writer order, even with several `isp-api` connections.
      - `isp-api audit verify` recomputes the whole chain and reports the first break.
    - **Write-before-read:** the audit row is written before the search results or the export are returned. If the
      audit write fails, the search fails (503), never silently unaudited.
    - **Limit of the chain:** it detects a changed or deleted row in the middle. It cannot detect the newest rows
      being cut off by a database superuser.
      - **Mitigation:** the chain head (seq and hash) is written to the journal every hour and into the backup
        report, so a cut is visible against those copies. `isp-api audit verify --heads` compares the chain with
        every head kept, in its one read (2.5b4b).
    - **Retention (owner, 4 Dec 2026):** at least 365 days, and **nothing is deleted automatically** until legal
      decides (D-04). No removal job is built in Phase 2.
      - **If removal is approved later:** a maintenance command, with its own role, would delete whole old months.
        It would first write a checkpoint row holding the last removed `seq` and hash, so the remaining chain still
        verifies.
    - **Export records** stay in the audit with the same retention, even after the export file expires (7 days,
      ADR 0030).
    - **Sensitive content:** query values are sensitive (spec 10.4). Only `auditor` reads them through the UI, and
      they are never written to the journal.
13. **Backups:** users, roles, credentials, sessions configuration and audit are in the backup plan (D-23), and a
    restore is tested (2.11).

## Options considered

| Option | Result |
|---|---|
| **Server-side sessions in PostgreSQL** | **Proposed.** Logout and disable take effect at once; nothing to sign or rotate in the browser |
| Signed stateless tokens (JWT) in a cookie | Not proposed: revocation needs a server-side list anyway, and a token leak lasts until expiry |
| bcrypt or scrypt | Not proposed: the spec names Argon2id |
| Audit without a hash chain, triggers only | Not proposed: a role with table rights could still change rows unnoticed |
| Audit in a file or journald only | Not proposed: no structured search for the auditor, and the journal rotates |

## Consequences

- PostgreSQL becomes a hard dependency for every page (it already is for search). When it is down, `/ready` fails and
  the UI shows a clear error.
- One serialized writer per audit row (the chain head lock). At a handful of users this is far below any limit;
  measured in 2.10d.
- Lost-admin recovery needs root on the server, by design.

## Owner answers applied (4 Dec 2026)

- **Sessions:** idle timeout 30 minutes, absolute limit 8 hours.
- **Case reason:** mandatory free text for every search and export, with an optional reference field.
- **Audit:** kept at least 365 days and never deleted automatically.
- **Viewer:** masked PPPoE usernames and no NAT mappings.
- **`device_admin`:** no raw lines.
- **Acknowledge and silence:** `device_admin` and `platform_admin`.
- **Auditor:** sees the operations pages read-only.

**Still open:** the number of users (designed for 10 accounts and 5 concurrent users until the owner gives it).
See `docs/phase2-design-gate.md` section 5.
