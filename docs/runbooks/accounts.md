# Runbook: the first admin and a lost admin

**Purpose:** create the platform's first `platform_admin`, and give an admin who cannot log in a way back.

**Who:** root on the server that runs `isp-api`. **Safety:** there is no default account or password. A one-time
token is shown once and never logged, and every run writes one line to the system log.

**Until part 2.10** `isp-api` is not packaged or deployed: these commands are used in development and the tests. The
deploy (2.10) creates the `isp_api` login and its password file.

## 1. Before you start

- The catalog has migration 18 (`isp-catalog migrate`, `docs/runbooks/catalog-reconciliation.md`).
- The login `api.user` (`isp_api`) exists and is a member of `api_identity`; its password is in `api.password_file`.
- `isp-api check-config --config /etc/isp-log-platform/platform.yaml` passes.

## 2. The first admin

```bash
sudo isp-api bootstrap-admin --config /etc/isp-log-platform/platform.yaml --username <admin-username>
```

- **The username** is 1 to 128 characters of `A-Z a-z 0-9 . _ @ -`.
- **The output** names the account and its id, and shows a one-time token, good for 30 minutes, shown only now.
- **Give the token to the admin** by a safe channel, never a ticket or a chat. They log in once with it in place of a
  password and then must set a new password (the login comes in part 2.4b3).
- **Refused** while any active `platform_admin` exists. Further admins are made by an admin, not by this command.

## 3. A lost admin

Use this when the admin forgot their password, was locked out or disabled, or the first token ran out before it was
used:

```bash
sudo isp-api bootstrap-admin --recover --config /etc/isp-log-platform/platform.yaml --username <admin-username>
```

- **What it does:** the account is made active, its password is cleared, every earlier one-time token ends, and a
  new token is shown (30 minutes). From part 2.4b3 the account's sessions end as well.
- **Only for an account that holds `platform_admin`.** Any other account is refused: an admin resets other users'
  passwords (later parts).
- **It is meant to be noticed:** a warning in the system log now. From part 2.5 there is also an audit row and an
  alert email.

## 4. Exit codes and the system log

| Exit | Meaning |
|---|---|
| 0 | Done: the token is on stdout |
| 1 | Refused (an active admin exists, the username is taken, no such account, not an admin); the catalog cannot be used; or the system log cannot be opened or did not take the line |
| 2 | Bad usage or username, the config, or the password file |

Read the lines with `journalctl -t isp-api --facility=auth`:

| Level | Line |
|---|---|
| notice | `bootstrap-admin: created platform_admin "<name>" (user <id>); a one-time token is valid until <UTC time>` |
| warning | `bootstrap-admin --recover: recovered platform_admin "<name>" (user <id>): the account is active, its password is cleared and its earlier one-time tokens have ended; a one-time token is valid until <UTC time>` |
| notice or warning | `bootstrap-admin: refused: <reason>` or `bootstrap-admin --recover: refused: <reason>`, without the account |
| err | `bootstrap-admin: failed: <reason>` |

- **No system log:** if it cannot be opened, nothing is changed.
- **A line not taken:** if the system log did not take the line, the change was made and the token is shown, but
  the run exits 1. Write in the change log what was done.

## 5. When it fails

| stderr | What to do |
|---|---|
| `the login was refused` | The password in `api.password_file` is wrong, or the login does not exist |
| `the login lacks a privilege of api_identity (SQLSTATE 42501)` | `GRANT api_identity TO isp_api;` as the catalog's owner |
| `the database, schema or function is missing (migration 18 is needed)` | Run `isp-catalog migrate` |
| `PostgreSQL does not answer` | Check PostgreSQL and `catalog.host` and `catalog.port` |
| `no answer in time` | Check the database's load and locks, then run it again. If the first run's account was made after all, the second is refused and `--recover` gives its token |
