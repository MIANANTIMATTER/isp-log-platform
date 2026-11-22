# Linux host log lines in the router archive

**Status:** observed in the first real sample (2026-11-21). **No parser is planned.** These are not
router logs and carry no NAT records.

## What they are

The rsyslog archive also receives the log server's **own operating system messages**. In the
920,806-line sample, 301 lines (0.03%) came from it.

| Program | Lines | Content |
|---|---:|---|
| `systemd` | 295 | Service start, stop, restart and failure messages |
| Other system programs, such as cron sessions | 6 | Session open and close |

No line in the sample looked like BNG, Cisco or Huawei output.

## Shape

Values are masked. `<host>` is the log server.

```text
<Mmm> <D> <HH:MM:SS> <host> systemd[<pid>]: Starting <service description>...
<Mmm> <D> <HH:MM:SS> <host> systemd[<pid>]: <unit>.service: Failed with result '<result>'.
<Mmm> <D> <HH:MM:SS> <host> systemd[<pid>]: <unit>.service: Main process exited, code=<code>, status=<n>/USER
<Mmm> <D> <HH:MM:SS> <host> <program>[<pid>]: pam_unix(<service>:session): session opened for user <user>
```

The program name sits where a router's name would be, so these lines do not match any inventory device.

## How the platform handles them

| Input | Result |
|---|---|
| Archive replay | Quarantined as `UNKNOWN_DEVICE`, original bytes kept |
| Live forward | The server is not in the inventory, so `UNKNOWN_DEVICE`. L2 can filter them before the forward |

Fixture: `tests/fixtures/malformed/collector-own-line`.
