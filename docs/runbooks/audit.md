# Runbook: the audit chain and its check

**Purpose:** check that nobody has changed the audit (`isp_audit.events`, ADR 0031 decision 12), and what to do when
someone has.

**Who:** root on the server that runs `isp-api`, as for `bootstrap-admin`: the check reads `api.password_file`.
**Safety:** the check only reads the chain, then adds one row of its own. Never change the table: a break is
evidence.

**Until part 2.10** `isp-api` is not packaged or deployed: the command is used in development and the tests. The
deploy (2.10) creates the `isp_api` login and its password file.

## 1. Before you start

- The catalog has migration 20 (`isp-catalog migrate`, `docs/runbooks/catalog-reconciliation.md`).
- The login `api.user` (`isp_api`) is a member of `audit_reader`, to read the chain, and of `api_identity`, to record
  the check. As the catalog's owner: `GRANT audit_reader TO isp_api;`. From part 2.5b4a `isp-api run` needs it too,
  for the hourly head (section 4): without it, `/ready` says `missing_privileges`.
- `isp-api check-config --config /etc/isp-log-platform/platform.yaml` passes.

## 2. The check

```bash
sudo isp-api audit verify --config /etc/isp-log-platform/platform.yaml
```

- **What it does:** it reads every row in `seq` order, in one statement, and recomputes each row's link and hash
  itself, without the database's functions.
- **How long:** about 5 seconds per million rows (1,000,000 search rows, 698 MB, in 5.2 s on the development
  machine, 18 Dec 2026). The chain only grows, as nothing is removed (decision 12), so the read may run for up to an
  hour.
- **What it writes:**
  - the result, the newest row's `seq` and hash, and the first break, if any, on stdout;
  - an `audit_verified` row without an account. Its criteria hold the head, the number of breaks and the first
    break, and its result count the rows checked;
  - one line in the system log (section 3).
- **What it never writes:** any row's content, such as names or query values.

An intact chain (the hash is fictional):

```text
isp-api: the audit chain is intact: 1234 rows.
The newest is seq 1234, hash 9f2c...e41a.
This check is audit row seq 1235.
```

## 3. Exit codes and the system log

| Exit | Meaning |
|---|---|
| 0 | The chain is intact, and the check is recorded and in the system log |
| 1 | The check could not run; or it ran, but could not be recorded in the audit or in the system log (stderr says which) |
| 2 | Bad usage, the config, or the password file |
| 3 | The chain is broken, even if the check could not be recorded as well |

Read the lines with `journalctl -t isp-api --facility=auth --grep 'audit verify'`:

| Level | Line |
|---|---|
| notice | `audit verify: intact: <n> rows; head seq <seq> hash <hex>; recorded as seq <seq>` |
| err | `audit verify: broken at <n> of <m> rows, the first seq <seq> (link or hash); head seq <seq> hash <hex>; recorded as seq <seq>` |
| err | `audit verify: failed: <reason>` |

- **An empty chain** has `head none`.
- **A check not recorded:** `not recorded: <reason>` replaces `recorded as seq <seq>`.
- **No system log:** if it cannot be opened, nothing is checked.
- **A line not taken:** if the system log did not take the line, the check was made and recorded, but the run exits
  1. Write the printed head in the change log.

## 4. What the chain cannot show

- **The chain shows** a row changed, removed or added, when the rows after it were left as they were.
- **It cannot show** the newest rows cut off, or a row changed with every later hash recomputed. The chain has no
  key, so whoever can write the table directly can do either: its owner (the migration role), which may turn the
  triggers off, or a database superuser. What remains still verifies.
- **The heads kept elsewhere show both:** `isp-api run` writes the head to the system log at its start and every
  hour (part 2.5b4a), and each check writes it too. The newest head found there must still be in the chain, with the
  same hash. As a member of `audit_reader`:

  ```sql
  SELECT seq, encode(hash, 'hex') FROM isp_audit.events WHERE seq = <seq from the system log>;
  ```

  No row, or another hash, means rows were cut off or changed: treat it as a break (section 5).
- **The hourly heads** (`journalctl -t isp-api --facility=auth --grep 'audit head'`), notices written by `isp-api
  run` whatever `api.log_level` says:

  | Level | Line |
  |---|---|
  | notice | `audit head: seq <seq> hash <hex>`: the newest row's |
  | notice | `audit head: none`: the chain is empty |

  - **No line for more than an hour:** `isp-api` is not running, or could not write it. Its own journal
    (`journalctl -u isp-api`) then warns `audit head not written: the audit could not be read` (with `reason`, as in
    `/ready`) or `audit head not written: the system log did not take it`, and
    `isp_api_audit_heads_total{result="failed"}` rises. It is tried again a minute later.
  - **A head seq lower than an earlier line's,** with no restore of the database in between: rows were cut off.
    Treat it as a break (section 5).
  - **Keep the lines** as long as the audit (decision 12: at least 365 days). journald's own retention may be
    shorter (`journalctl --disk-usage`, `SystemMaxUse` in `journald.conf`): then keep them elsewhere too, such as
    where rsyslog writes facility `auth`. The backup report is to carry the head as well (decision 12).

## 5. A broken chain

- **Change nothing** in the database. The rows and the break are the evidence; a hash is never "repaired".
- **Keep the evidence** off the server:
  - the command's output and its system log lines;
  - a copy of the table, made as the catalog's owner:
    `pg_dump --data-only --table=isp_audit.events <catalog database> > audit-<date>.sql`.
- **Tell whoever handles security incidents.**
- **What the reasons mean:**
  - `hash`: the row's content, or its hash, was changed;
  - `link`: a row before it was removed or added, or its `prev_hash` was changed;
  - each row is checked against the hash stored in the row before it, so one changed row is one break.
- **Find what changed** by comparing the rows with the latest backup (D-23) and the heads in the system log.
- **New rows still link** to the newest row, so the chain goes on. The break stays in every later check, which
  exits 3. Compare each later check's number of breaks and first break with the investigated one: a higher number,
  or an earlier first break, is new.

## 6. When it fails

| stderr | What to do |
|---|---|
| `the chain could not be checked: the login is not a member of audit_reader (SQLSTATE 42501)` | `GRANT audit_reader TO isp_api;` as the catalog's owner |
| `the check could not be recorded in the audit: the login lacks a privilege of api_identity (SQLSTATE 42501)` | `GRANT api_identity TO isp_api;` as the catalog's owner. The check ran, and its result is printed |
| `the audit table is missing (migration 20 is needed)` | Run `isp-catalog migrate` |
| `the login was refused` | The password in `api.password_file` is wrong, or the login does not exist |
| `PostgreSQL does not answer` | Check PostgreSQL and `catalog.host` and `catalog.port` |
| `no answer in time` | The read ran for an hour, or the database did not answer. Check its load, then run it again |
| `interrupted` | A signal stopped it, and nothing was recorded. Run it again |
| `the system log cannot be opened, so the chain was not checked` | Check `systemd-journald` (or the syslog socket), then run it again |

## 7. What is recorded

Each row is written with its action, in the same transaction where the action changes something. **If the row
cannot be written, the action is not done** and the answer is 503 `unavailable`: nothing is ever done unaudited. A
refusal (a failed login, a refused password change) has its row even when the client has hung up.

| Action | Outcomes | Also in the row |
|---|---|---|
| `login` (2.5b1) | `ok` | the account; criteria `with` (`password` or `one_time_token`) and `state` (`active` or `password_change`) |
| `login_failed` (2.5b1) | `wrong_password`, `unknown_account`, `not_active`, `sessions_full` | the username that was tried, which may be a mistyped password, so only an auditor reads it; the account when the name is one; criteria `locked_minutes` when this failure locked the username |
| `logout` (2.5b1) | `ok` | the account. Only a logout that ended a live session has a row |
| `password_changed` (2.5b1) | `ok`, `wrong_current_password`, `rejected` | criteria `forced` for `ok`, `rule` for `rejected`, `locked_minutes` when a wrong current password locked the username |
| `login_failed` (2.5b2) | `throttled` | gathered (below): the username given; no account, as the throttle refuses before the account is read |
| `password_changed` (2.5b2) | `throttled` | gathered (below): the account |
| `csrf_failed` (2.5b2) | `fetch_site`, `origin`, `token` | gathered (below): the account for `token`; criteria `route`, the method and path refused |
| `bootstrap` (2.5b3) | `created`, `recovered`, `refused` | a run of `isp-api bootstrap-admin` (`docs/runbooks/accounts.md`): the account for `created` and `recovered`; for `refused`, the username given and criteria `reason` (`admin_exists`, `username_taken`, `no_such_user`, `not_admin`) and `recover` (true for `--recover`). No request id and no address: the command runs on the server |
| `session_expired` (2.5b3) | `idle`, `absolute` | the account and the address the session started from; criteria `state` (`active` or `password_change`), `started_at`, `last_seen_at` and `expired_at`. Written a day after the expiry (below) |
| `audit_verified` (2.5a2) | `intact`, `broken` | no account; the head and the first break in criteria, the rows checked as the result count |

- **Every row** of a request has its request id (`X-Request-Id`, also in the journal's lines) and the client's
  address. No row holds a password or a token.
- **`bootstrap-admin` (2.5b3):** a run that makes or recovers an admin writes its row in the change's transaction,
  so without the row nothing is made or changed, and the run fails as for any other database failure. A refused
  run writes its row on its own; if that row cannot be written, the refusal stands and its journal line ends `not
  recorded in the audit: <failure>`. A run that failed (the database could not be used) has only its journal line.
  Each journal line names its row: `recorded as audit row seq <n>`.
- **Session expiry (2.5b3):** a session that expired without being ended gets one `session_expired` row when
  `isp-api`'s cleanup removes its row, which happens every 10 minutes for the sessions that expired more than a day
  ago. The row is written in the transaction that removes the session, so each expiry has exactly one row; its own
  time is when it was written, and `expired_at` is when the session expired. If the row cannot be written, the
  session stays, the journal warns `old sessions could not be removed` with its reason, and the next round tries
  again. A session that was ended (a logout, a password change, a recovery) is recorded by that action's row, and
  none of them ends an expired session, so no expiry goes unrecorded.
- **Gathered refusals (2.5b2):** a throttled attempt or a CSRF failure costs its sender nothing, and every row takes
  the chain's lock, so these are not written one by one. Once a minute `isp-api` writes one row per kind, account,
  username, route and network (an IPv4 address or an IPv6 /64), with criteria `count`, `first_at`, `last_at` and
  `network`; its request id and address are the first refusal's. Refusals from more than 60 networks in a minute are
  written in one row per kind and outcome, without address, name or route (criteria `folded`). The answer (429 or
  403) never waits for the row. If the database refuses the write, the refusals are kept and tried again the next
  minute (`audit: refusals not recorded yet, tried again in a minute`); at a stop, `isp-api` writes what it holds,
  and what it cannot is counted as lost (`audit: refusals lost at stop`, with their number).
- **Still to come:** the alert email of a recovery (2.5b5); searches, exports, live logs and admin changes with
  their parts (2.6, 2.7, 2.9).
- **`isp-api`'s 503s while the audit is down:** its journal says `login: the account database cannot be used` (or
  `logout:`, `password change:`) with a `reason`: `missing_privileges` when `isp_api` lost `api_identity` or its
  grant on `isp_audit.append`, `schema_not_ready` when migration 20 is missing. `/ready` says the same.
