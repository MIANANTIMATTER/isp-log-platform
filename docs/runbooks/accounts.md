# Runbook: the first admin and a lost admin

**Purpose:** create the platform's first `platform_admin`, and give an admin who cannot log in a way back. Also
what the journal says about logins, sessions and roles (sections 6 and 7).

**Who:** root on the server that runs `isp-api`. **Safety:** there is no default account or password. A one-time
token is shown once and never logged, and every run writes one line to the system log.

**Until part 2.10** `isp-api` is not packaged or deployed: these commands are used in development and the tests. The
deploy (2.10) creates the `isp_api` login and its password file.

## 1. Before you start

- The catalog has migration 20 (`isp-catalog migrate`, `docs/runbooks/catalog-reconciliation.md`): every login,
  logout, password change and run of `bootstrap-admin` writes an audit row (`docs/runbooks/audit.md`).
- The login `api.user` (`isp_api`) exists and is a member of `api_identity` (`isp-api run` needs `api_reader` and
  `audit_reader` as well); its password is in `api.password_file`.
- `isp-api check-config --config /etc/isp-log-platform/platform.yaml` passes. Its second line says who gets the alert
  email of a recovered admin (section 3): `nobody` means that a recovery exits 1.

## 2. The first admin

```bash
sudo isp-api bootstrap-admin --config /etc/isp-log-platform/platform.yaml --username <admin-username>
```

- **The username** is 1 to 128 characters of `A-Z a-z 0-9 . _ @ -`.
- **The output** names the account and its id, and shows a one-time token, good for 30 minutes, shown only now.
- **Give the token to the admin** by a safe channel, never a ticket or a chat. They log in once with it in place of a
  password. The session then allows only setting a new password (part 2.4b3b2) and logging out.
- **Refused** while any active `platform_admin` exists. Further admins are made by an admin, not by this command.
- **Recorded:** a line in the system log, and a `bootstrap` audit row (`created`) written with the account: without
  the row, no account is made (part 2.5b3).

## 3. A lost admin

Use this when the admin forgot their password, was locked out or disabled, or the first token ran out before it was
used:

```bash
sudo isp-api bootstrap-admin --recover --config /etc/isp-log-platform/platform.yaml --username <admin-username>
```

- **What it does:** the account is made active, its password is cleared, every earlier one-time token and every
  live session of it ends, and a new token is shown (30 minutes). A session that had expired ended then, and its
  `session_expired` row is written a day later (part 2.5b3).
- **Only for an account that holds `platform_admin`.** Any other account is refused: an admin resets other users'
  passwords (later parts).
- **It is meant to be noticed:** a warning in the system log, a `bootstrap` audit row (`recovered`) written with the
  change, so without the row nothing changes (part 2.5b3), and an alert email (part 2.5b5).
- **The alert email** goes to the groups in `monitor.email.start_notify`, the people told at each start of
  `isp-monitor`, through the monitor's relay. It names the account, the time, the server and the audit row. It never
  holds the token. It is sent once the recovery is made and before the token is shown, so the token may take up to
  20 s to appear; ^C does not stop it.
- **If the email cannot be sent,** the recovery stands and the token is shown, but the run exits 1, and stderr and the
  system log say why (section 5). Tell the NOC and the other admins yourself.
- **An alert email that nobody on your team can explain** is a security incident: someone else can act as root on the
  server.
  - Tell whoever handles security incidents.
  - Read the run's lines on the server: `journalctl -t isp-api --facility=auth --since -1h`.
  - Recover the account yourself (the command above): it ends the other token and every session of the account. Root
    can do it again, so this only gains time.
  - Check the audit against the heads kept elsewhere (`docs/runbooks/audit.md`, sections 2 and 4).

## 4. Exit codes and the system log

| Exit | Meaning |
|---|---|
| 0 | Done: the token is on stdout |
| 1 | Refused (an active admin exists, the username is taken, no such account, not an admin); the catalog cannot be used, or the change's audit row could not be written; the system log cannot be opened or did not take the line; or a recovery's alert email was not handed to the relay for every address (the recovery stands, and the token is on stdout) |
| 2 | Bad usage or username, the config (with `--recover`, the monitor's email settings too), or the password file |

Read the lines with `journalctl -t isp-api --facility=auth`:

| Level | Line |
|---|---|
| notice | `bootstrap-admin: created platform_admin "<name>" (user <id>); a one-time token is valid until <UTC time>; recorded as audit row seq <n>` |
| warning | `bootstrap-admin --recover: recovered platform_admin "<name>" (user <id>): the account is active, its password is cleared and its earlier one-time tokens have ended; a one-time token is valid until <UTC time>; recorded as audit row seq <n>` |
| notice | `bootstrap-admin --recover: alert email handed to the relay for <n> addresses (<groups>)`: the relay sends it on |
| err | `bootstrap-admin --recover: alert email not sent: <reason>`, or `alert email handed to the relay for only <k> of <n> addresses (<groups>): <reason>` |
| notice or warning | `bootstrap-admin: refused: <reason>; recorded as audit row seq <n>` (or `--recover`), without the account; `not recorded in the audit: <failure>` in place of the row when it could not be written |
| err | `bootstrap-admin: failed: <reason>` |

- **No system log:** if it cannot be opened, nothing is changed.
- **The audit row** (`docs/runbooks/audit.md`, section 7) names the account; a refusal's row has the username given
  and the reason, which only an auditor reads. A failed run has no row: the database it would go to could not be
  used.
- **A line not taken:** if the system log did not take the line, the change was made and the token is shown, but
  the run exits 1. Write in the change log what was done.

## 5. When it fails

| stderr | What to do |
|---|---|
| `the login was refused` | The password in `api.password_file` is wrong, or the login does not exist |
| `the login lacks a privilege of api_identity (SQLSTATE 42501)` | `GRANT api_identity TO isp_api;` as the catalog's owner |
| `the database, schema or function is missing (migration 20 is needed)` | Run `isp-catalog migrate` |
| `the refusal could not be recorded in the audit: <failure>` | The run was refused all the same. Fix the failure as in the rows above; the journal's line has the refusal |
| `its alert email was not sent: the relay <address> does not answer` | Check the server's mail relay (`monitor.email.smtp`, such as Postfix). `isp-monitor` sends through it too, so no alert email goes out |
| `its alert email was not sent: the relay answered <code> to <step>`, `gave no answer to <step> in time` or `broke off at <step>` | Read the relay's own log |
| `the relay refused an address (<code>)` | The relay's own log names the address. The others have the email when the message says `for only <k> of <n>` |
| `its alert email was not sent: monitor.email is not set`, `... start_notify names no group` or `... have no address` | Set them in `platform.yaml`; `isp-api check-config` says who then gets the email |
| `monitor.email...` or `monitoring.notify_groups...` with exit 2 | That setting is wrong, and nothing was changed. Correct it, check with `isp-api check-config`, then run the recovery again |
| `PostgreSQL does not answer` | Check PostgreSQL and `catalog.host` and `catalog.port` |
| `no answer in time` | Check the database's load and locks, then run it again. If the first run's account was made after all, the second is refused and `--recover` gives its token |

## 6. Logins, sessions, password changes, CSRF and the throttle (parts 2.4b3b1 to 2.4b4b, audit 2.5b1 to 2.5b3)

- **A login** sends a username and a password; a one-time token from this command goes in the password field and
  works once. A session after a token, or after a password that must be changed, allows only setting a new
  password and logging out.
- **A password change** (part 2.4b3b2) ends every live session of the account and every one-time token not yet used,
  and gives the browser a new session. A chosen change needs the current password; the forced one after a token
  does not.
- **Limits** (`platform.yaml`, `api` section): `session_idle_minutes` (30), `session_absolute_hours` (8),
  `sessions_per_user` (3: a further login ends the account's oldest session) and `sessions_max` (30: a further
  login is refused with `sessions_full`, and nobody's session is ended for it).
- **Ending every session of an account:** disable it (its sessions end at their next use) or recover it with
  `--recover` (they end at once).
- **CSRF** (part 2.4b4a): every request that changes something, a login too, must come from the platform's own
  pages (the browser's `Sec-Fetch-Site: same-origin`, and `Origin` equal to `https://` and the address in the
  browser), and with a session it must carry the session's CSRF token. Otherwise it is refused, 403
  `csrf_failed`, and nothing changes. What a run of `csrf check failed` lines means:
  - **`origin` for everyone, logins included:** nginx does not pass the browser's `Host` on with its port
    (`proxy_set_header Host $http_host`), or the page sends `Origin: null` because of `Referrer-Policy:
    no-referrer` on a plain form (ADR 0031, 2.4b4a).
  - **`fetch_site` for one person:** a browser too old to send `Sec-Fetch-Site` (Safari before 16.4), or a script
    rather than a browser.
  - **`fetch_site` or `origin` with a `client` you do not know:** a page elsewhere trying to act for a user. The
    check stopped it; look for where the user was sent from.
  - **`token`:** a page loaded before the session changed (a login elsewhere or a password change); reloading it
    fixes it.
- **The throttle** (part 2.4b4b): failed passwords are counted per username and per client address over 15
  minutes, a wrong current password at a change too. From the 5th, each attempt waits (1 s, doubling, up to 60 s
  for an address); a username's 10th locks it for 15 minutes. A waiting attempt is answered 429
  `too_many_attempts` with `Retry-After`, and nothing is checked. Unknown usernames count the same way.
  - **Someone is locked out:** a `login locked` line names the account and the client. Wait 15 minutes; or give
    them a one-time token (`isp-api bootstrap-admin --recover` for the admin), which still logs in while the
    account is locked; or restart `isp-api`, which clears every lock and wait.
  - **Everyone waits:** nginx does not pass `X-Real-IP` (part 2.10a), so every login seems to come from one
    address.
  - **Many `login locked` lines, or `isp_api_login_locks_total` rising:** someone is guessing passwords. The
    `login failed` lines give the client of each failure.
- **The audit** (part 2.5b1): every login, failed login, logout that ended a session and password change, a
  refused one too, is a row of `isp_audit.events`, written with the action (`docs/runbooks/audit.md`, section 7).
  A throttled attempt and a CSRF failure are gathered instead, one row a minute per kind and network (part 2.5b2).
  If its row cannot be written, nothing is done and the answer is 503 `unavailable`; a failed password still counts
  in the throttle. A failed login's row keeps the username that was tried, which only an auditor reads; the journal
  never has it. A session that expired without being ended gets a `session_expired` row a day later, when the
  cleanup removes it (part 2.5b3); nothing ends an expired session, so each expiry has exactly one row.
- **The journal** (`journalctl -u isp-api`), JSON lines without passwords, tokens or typed usernames:

| Message | Level | Fields |
|---|---|---|
| `login` | info | `user_id`, `with` (`password` or `one_time_token`), `state`, `client` |
| `login failed` | warn | `reason` (`unknown_account`, `not_active`, `wrong_password`), `user_id` when the username named an account, `client` |
| `login refused: the platform has as many sessions as it allows` | warn | `user_id`, `client` |
| `logout` | info | `user_id` |
| `password changed` | info | `user_id`, `forced` (true after a token or a password that must be changed), `client` |
| `password change refused` | warn for `wrong_current_password`, info for `rule` (then `rule`: `too_short`, `too_long`, `not_text`, `contains_username`, `too_common`) | `reason`, `user_id`, `client` |
| `password change: the account database cannot be used` | error | `reason`, as for a login |
| `login locked` | warn | `user_id` when the username names an account, `minutes` (15), `client` of the failure that locked it |
| `csrf check failed` | warn | `reason` (`fetch_site`, `origin`, `token`), `user_id` when the request had a session (only for `token`: the other two are refused before the session is read), `client` |
| `logout: the account database cannot be used`, `session check: the account database cannot be used` | error | `reason`, as for a login (`session check` is any request with a session) |
| `login: the account database cannot be used` | error | `reason`, as in `/ready` (`docs/runbooks/metrics.md`, section 5) |
| `old sessions could not be removed` | warn | `reason`, as for a login: the cleanup (every 10 minutes) could not remove old sessions or write an expired one's audit row. They stay, and the next round tries again |

- **`client`** is the browser's address as nginx passes it in `X-Real-IP` (set from part 2.10a), otherwise the
  connection's.
- **Many `login failed` lines** for one account or address are a guessing run. The throttle slows it (above); to
  stop it, disable the account or block the address in nginx.

## 7. Roles and what each may use (parts 2.4c1 and 2.4c2)

- **Every endpoint declares who may use it** (`openapi.yaml`, `x-isp-permission`): no one (`public`, the login and
  logout), any session (`session`, its own answer and the password change), or a permission of the role table in
  ADR 0031, "Built so far": an active session whose account's roles grant it. Otherwise the answer is 403
  `forbidden`. The roles are read at every request, so a role given or taken counts at once.
- **Tenants:** a role is assigned for one tenant, and gives its permissions for that tenant's data only. Only
  `platform_admin` and `auditor` may be assigned without a tenant, which means every tenant, those added later
  too; users and roles, settings, server health, the audit log and the export history need that.
- **Giving a role:** until the users and roles page (part 2.9d), the first admin's role (section 2) is the only
  assignment, and there is no supported way to make another: a row added by hand would not be audited.
- **`request forbidden`** names the account and the permission it lacked. The platform's pages (from part 2.8)
  show only what a role may use, so a line comes from a page left open while a role was taken away, or from
  requests not made by the pages: a script, or someone trying addresses.
- **`role assignment ignored`** names the account, the role and why it gave nothing, at every request that reads
  it:
  - **`no_tenant`:** a `viewer`, `investigator` or `device_admin` assigned without a tenant. Assign it for each
    tenant instead.
  - **`unknown_role`:** a role in `isp_catalog.roles` that `isp-api`'s role table does not have, added by hand.
    Remove the assignment.
  - **`malformed`:** the catalog's own checks prevent it. Report it with the line.
- **The journal:**

| Message | Level | Fields |
|---|---|---|
| `request forbidden` | warn | `user_id`, `permission` |
| `role assignment ignored` | warn | `user_id`, `role`, `reason` (`no_tenant`, `unknown_role`, `malformed`) |
| `authorization: the account database cannot be used` | error | `reason`, as for a login; the request is answered 503 `unavailable` and nothing is let through |
