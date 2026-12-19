# Runbook: the audit chain and its check

**Purpose:** check that nobody has changed the audit (`isp_audit.events`, ADR 0031 decision 12), and what to do when
someone has. Section 7 lists what is recorded, section 8 how an auditor reads it, and section 9 how an auditor has it
checked.

**Who:** root on the server that runs `isp-api`, as for `bootstrap-admin`: the check reads `api.password_file`. An
auditor, who may have no access to the server, uses section 9.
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

With the heads kept in the system log (section 4), which the chain must still hold:

```bash
journalctl -t isp-api --facility=auth --grep 'audit (head|verify)' -o cat |
  sudo isp-api audit verify --config /etc/isp-log-platform/platform.yaml --heads -
```

- **What it does:** it reads every row in `seq` order, in one statement, and recomputes each row's link and hash
  itself, without the database's functions. With `--heads` (a file, or `-` for what is piped in) it also looks for
  each head given in the same read.
- **How long:** about 5 seconds per million rows (1,000,000 search rows, 698 MB, in 5.2 s on the development
  machine, 18 Dec 2026). The chain only grows, as nothing is removed (decision 12), so the read may run for up to an
  hour.
- **What it writes:**
  - the result, the newest row's `seq` and hash, and the first break, if any, on stdout;
  - an `audit_verified` row without an account. Its criteria hold the head, the number of breaks and the first
    break, and its result count the rows checked. With `--heads`, criteria `heads` holds the number of different
    heads given (`given`), the newest seq among them (`newest`), how many the chain does not hold (`not_held`), and
    the first of those by seq (`first_not_held_seq`, `first_not_held_hash`, and `first_not_held`: `missing` or
    `changed`);
  - one line in the system log (section 3).
- **What it never writes:** any row's content, such as names or query values.

An intact chain, with the heads given all held (the hashes are fictional):

```text
isp-api: the audit chain is intact: 1234 rows.
All 220 heads given, the newest seq 1229, are in the chain, with the same hash.
The newest is seq 1234, hash 9f2c...e41a.
This check is audit row seq 1235.
```

## 3. Exit codes and the system log

| Exit | Meaning |
|---|---|
| 0 | The chain is intact and holds every head given, and the check is recorded and in the system log |
| 1 | The check could not run; or it ran, but could not be recorded in the audit or in the system log (stderr says which) |
| 2 | Bad usage, the config, the password file, or the heads given (stderr says which) |
| 3 | The chain is broken, or does not hold a head given, even if the check could not be recorded as well |

Read the lines with `journalctl -t isp-api --facility=auth --grep 'audit verify'`:

| Level | Line |
|---|---|
| notice | `audit verify: intact: <n> rows; head seq <seq> hash <hex>; recorded as seq <seq>` |
| err | `audit verify: broken at <n> of <m> rows, the first seq <seq> (link or hash); head seq <seq> hash <hex>; recorded as seq <seq>` |
| err | `audit verify: failed: <reason>` |

- **With `--heads`:** `; heads given <g>, not held <k>` follows the finding, then `, the first seq <seq> (missing
  or changed)` when some are not held. A chain whose rows all verify but that does not hold a head given is an
  error line, `broken: <n> rows; heads given ...`.
- **An empty chain** has `head none`.
- **A check not recorded:** `not recorded: <reason>` replaces `recorded as seq <seq>`.
- **A check an auditor asked for** (section 9) has `; asked by user <user id>` before how it was recorded.
- **No system log:** if it cannot be opened, nothing is checked.
- **A line not taken:** if the system log did not take the line, the check was made and recorded, but the run exits
  1. Write the printed head in the change log.

## 4. What the chain cannot show

- **The chain shows** a row changed, removed or added, when the rows after it were left as they were.
- **It cannot show** the newest rows cut off, or a row changed with every later hash recomputed. The chain has no
  key, so whoever can write the table directly can do either: its owner (the migration role), which may turn the
  triggers off, or a database superuser. What remains still verifies.
- **The heads kept elsewhere show both:** `isp-api run` writes the head to the system log at its start and every
  hour (part 2.5b4a), and each check writes it too. Each head kept must still be in the chain, with the same hash:
  give them all to the check (section 2), which looks for every one in its one read.
  - **Every head, not only the newest.** A head shows what was done, after it was written, to the rows up to it.
    The heads written after a cut or a rewrite describe the changed chain, so the newest can be held when an older
    one is not. Rows newer than the newest head kept are covered by none.
  - **What it reads:** every `seq <n> hash <64 hex digits>` in the lines (the `audit head` and `audit verify`
    lines, and the check's own `The newest is seq <n>, hash <hex>.`), each different head once; the rest of each
    line is skipped. Lines from rsyslog's files or a copy kept elsewhere work as well. Refused, with exit 2 and
    nothing read from the database: no head at all, a seq of 0, a line over 1 MiB, more than 100,000 different
    heads (a year of hourly heads is under 9,000; give fewer, such as with `journalctl --since`).
  - **What it prints:**

    | Line | Meaning |
    |---|---|
    | `The head given, seq <n>, is in the chain, with the same hash.`, or `All <g> heads given, the newest seq <n>, are in the chain, with the same hash.` | The rows up to each head are as they were when it was written |
    | `... is past the chain's newest row, so the newest rows were cut off.` | No row has its seq, and none is newer |
    | `... is not in the chain, so its row was removed.` | No row has its seq, and newer rows were added since |
    | `... has another hash in the chain, so the chain was rewritten up to it.` | A row at or before it was changed and every later hash recomputed, or rows were cut off and written again under the same seq |

    Several heads not held: `<k> of the <g> heads given are not in the chain as given. The first, seq <n>, ...`,
    the lowest seq. Each exits 3: treat it as a break (section 5).
  - **First rule out the input.** Heads from another server's log, or mistyped, give the same answer. After a
    restore of the database (D-23), the heads written after the backup are missing by design: give only those up
    to the restored chain's head, which the backup report is to carry. Restart `isp-api` as well, or every check
    asked of it (section 9) says the same.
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
| `audit_verified` (2.5a2, 2.5c2) | `intact`, `broken` | the head, the first break and what was found of the heads given in criteria, the rows checked as the result count; the account of the auditor who asked (section 9), none for the command |

- **Every row** of a request has its request id (`X-Request-Id`, also in the journal's lines) and the client's
  address. No row holds a password or a token.
- **`bootstrap-admin` (2.5b3):** a run that makes or recovers an admin writes its row in the change's transaction,
  so without the row nothing is made or changed, and the run fails as for any other database failure. A refused
  run writes its row on its own; if that row cannot be written, the refusal stands and its journal line ends `not
  recorded in the audit: <failure>`. A run that failed (the database could not be used) has only its journal line.
  Each journal line names its row: `recorded as audit row seq <n>`. A recovery's alert email names it too (2.5b5).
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
- **Still to come:** searches, exports, live logs and admin changes, with their parts (2.6, 2.7, 2.9).
- **`isp-api`'s 503s while the audit is down:** its journal says `login: the account database cannot be used` (or
  `logout:`, `password change:`) with a `reason`: `missing_privileges` when `isp_api` lost `api_identity` or its
  grant on `isp_audit.append`, `schema_not_ready` when migration 20 is missing. `/ready` says the same.

## 8. Reading the audit (part 2.5c1)

- **Who:** an account with the `auditor` role, which is given for every tenant. Nobody else reads a row, not even a
  `platform_admin`: the answer is 403 `forbidden`.
- **How:** `POST /api/v1/audit/events`, with a form (`services/api-go/openapi.yaml` has every field). The auditor's
  page comes in part 2.8c.
- **The answer:** the rows with every column and their hash, newest first, 50 at a time or as many as `limit` says
  (at most 200). The next page is the same form with `before` set to the answer's `next_before`, which is null on
  the last page. Rows added meanwhile neither repeat a row nor hide one.
- **The filters:** the time (`from`, `to`), one or more actions (`action`), the outcome, the account (`user_id`), the
  exact name in the row (`username`), the tenant, the request, the export, the case reference, and the client's
  address or network (`client`). A row must meet all that are given. A field that is not known, or not readable, is
  refused with 400, never passed over: the rows would not be the ones asked for.
- **Find an account's rows by `user_id`.** A failed login's `username` is whatever was typed, which may be a password
  typed in the wrong field. For the same reason the filters go in the request's body, never in an address, and the
  journal never holds them.
- **How long:** on 1,000,000 fictional rows over a year (629 MB, the development machine, 19 Dec 2026):
  - by account, action or tenant, from a recent time, or without a filter: under 15 ms;
  - by any other filter, or a time that ended long ago: 0.1 to 0.3 s, up to 2.5 s when the rows are not in memory,
    and more as the audit grows. Adding the account, the action or a short time makes it fast.
- **Limits:** two searches run at once, so that slow ones cannot take the database connections that logins need. One
  more waits up to 10 s, then gets 503 `busy`. A search that takes longer than 15 s gets 503 `unavailable`, whose
  message says to narrow it.
- **What is recorded:** reading the audit is not itself a row of the audit. `isp-api`'s journal has who read it, and
  how many rows, without the filters (as long as `api.log_level` is `info` or `debug`):

  | Message | Level | Fields |
  |---|---|---|
  | `audit read` | info | `request_id`, `user_id`, `rows` |
  | `audit log: the audit cannot be read` | error | `request_id`, `reason`, as in `/ready` (`docs/runbooks/metrics.md`, section 5): `timeout` for a search over 15 s, `missing_privileges` when `isp_api` lost `audit_reader` |

## 9. Checking the chain on request (part 2.5c2)

- **Who:** the `auditor`, as for section 8, without access to the server.
- **How:** `POST /api/v1/audit/verify` with an empty form (`services/api-go/openapi.yaml`). The auditor's page comes in
  part 2.8c.
- **What it checks:** what the command checks (section 2), in the same way: every row's link and hash, and that the
  chain still holds the heads kept. Here those are the ones this `isp-api` has written to the system log since it
  started, one an hour. For every head the system log has, run the command with `--heads`.
- **The answer** is 200 for every check that was made, also of a broken chain:

  | Field | Meaning |
  |---|---|
  | `intact` | No row breaks the chain, and it holds every kept head. `false`: section 5 |
  | `rows`, `head` | The rows checked, and the newest one's `seq` and hash: note them, as a copy outside the server |
  | `breaks`, `first_break` | How many rows break the chain, and the first: its `seq`, and why (`link` or `hash`, section 5) |
  | `kept_heads` | How many different heads were looked for (`given`), the newest `seq` among them (`newest`), how many the chain does not hold (`not_held`), and the first of those (`first_not_held`: `missing` or `changed`, section 4); null when `isp-api` has written none yet |
  | `recorded_seq` | The check's own row; null when it could not be written |
  | `in_system_log` | Whether the system log took the check's line |

- **A check that was made is answered, and recorded, whatever happens next:** its row is written even when its client
  has gone, and a break is told even when neither the row nor the line could be written. The answer then says so, and
  `isp-api`'s journal why.
- **How long:** as the command, about 5 seconds per million rows. The read may take 45 s; a longer one is answered 503
  `unavailable`, `the audit could not be checked in time here: isp-api audit verify checks it on the server`, where it
  may take an hour. The read and the row (10 s at most) fit in `api.write_timeout_seconds` as shipped (60): with a
  shorter setting, a check that takes longer is recorded, but its answer is lost.
- **One check at a time:** it reads the whole table and holds a database connection, so another gets 503 `busy` at
  once.
- **It ends early,** PostgreSQL's statement too, when its client goes away or `isp-api` stops. Nothing is recorded then.
- **Without the system log** nothing is checked, as for the command: 503 `unavailable`.
- **`isp-api`'s journal:**

  | Message | Level | Fields |
  |---|---|---|
  | `audit checked` | info, or error for a broken chain | `request_id`, `user_id`, `intact`, `rows` |
  | `audit check not recorded` | error | `request_id`, `reason`, as in `/ready` (`docs/runbooks/metrics.md`, section 5) |
  | `audit check: the system log did not take its line` | error | `request_id` |
  | `audit check failed` | error | `request_id`, `user_id`, `reason`: as in `/ready`, or `system_log` (it could not be opened) or `stopping` (`isp-api` was stopped) |
  | `audit check ended: the client went away` | info | `request_id`, `user_id` |
