# Runbook: device inventory

**Purpose:** add, disable or change a router, a NAT pool or an alert threshold, with no code change
and no restart of ingestion.

**Who:** a platform administrator. `configs/devices.yaml` holds real addresses, so it is git-ignored.
Never commit it.

## 0. Reserved: the deployment self-test (ADR 0028)

- **Ids starting with `_` are reserved.** The loader refuses any in `devices.yaml`.
- **`selftest.yaml`** next to `devices.yaml` is the deployment's own, installed by deploy's Stage 3, root-owned.
  Do not edit or copy it. It holds the one tenant and device `_selftest` at 198.51.100.254; that address and the
  pool 198.51.100.240/29 must not be used by a router.
- Its device never alerts and is not counted; its rows never appear in search or quarantine export.

## 1. Make a change

1. Copy the file: `cp configs/devices.yaml configs/devices.yaml.bak`.
2. Edit the device, using `configs/devices.example.yaml` as the reference.
3. **Raise the top-level `config_version` by 1.** A changed file with the same version is refused.
4. Preview it:

```bash
isp-catalog load-inventory --config configs/platform.yaml --inventory configs/devices.yaml \
  --actor <your-name> --dry-run --user <admin-role> --password-file <admin-password-file>
```

The preview lists each device and the exact fields that change. It writes nothing.

5. Run the same command without `--dry-run`.

The login must be a member of `catalog_admin`. Ingestion picks up the validated file through a
controlled reload. If the new file is invalid, the running version stays active.

| Task | Edit |
|---|---|
| Add a router | Add a device with its sender IP, `reported_name` and `nat_pools` |
| Add a BNG | `vendor: bng`, `parser: {parser_id: bng-nat-session, parser_version: "0.1.0"}`, `identity.reported_name` = its header hostname with `identity.reported_name_field: hostname`, and its `timestamp_policy.timezone` with `on_missing_timezone: use_device_timezone` (the session times in its lines have no offset). ADR 0033 |
| Disable a router | `enabled: false`. Its lines are quarantined as `DEVICE_DISABLED` |
| Change a NAT pool | `admission.nat_pools` |
| Change a silence alert | `monitoring.silence_alert_minutes` (1-1440) |
| Mute for maintenance | `monitoring.muted_until: "2026-11-22T06:00:00+05:00"` |
| Add a router with no parser yet | `parser: null`. Its lines are quarantined as `NO_PARSER` and replayed later |
| Remove a router | Delete it from the file. The catalog retires it and keeps its history |

## 2. Roll out admission safely

Keep `admission.mode: monitor` in `platform.yaml` until the network team confirms sender IPs and NAT
pools (D-30). In monitor mode, a record that fails a content check is kept, flagged, and never used
for a CGNAT answer.

To check a candidate inventory against an archive without changing anything:

```bash
nice -n 19 ionice -c 3 isp-parse --tenant <tenant> --inventory configs/devices.yaml \
  --admission enforce --input <minute-file-or-directory> \
  --out /private/dir/events.jsonl --quarantine /private/dir/quarantine.jsonl \
  --metrics-out /private/dir/metrics.txt
```

| Summary line | What to do |
|---|---|
| `NAT_POOL_MISMATCH` | Check the pool with the network team before enforcing |
| `UNKNOWN_DEVICE` | Add the router, or confirm it is not a router |
| `SRC_RANGE_UNEXPECTED` | Review. These lines are kept |
| `CLOCK_SKEW` | Fix the router's NTP or timezone |

These output files contain real data. Keep them outside the repository and delete them afterwards.

Switch to `mode: enforce` only when `NAT_POOL_MISMATCH` and `UNKNOWN_DEVICE` are explained.

## 3. Quarantine reasons

| Policy name | Schema reason | Meaning |
|---|---|---|
| `unknown_device` | `UNKNOWN_DEVICE` | Sender is not in the inventory |
| `device_disabled` | `DEVICE_DISABLED` | Device is disabled |
| `identity_mismatch` | `DEVICE_IDENTITY_MISMATCH` | Router name does not match the sender |
| `invalid_envelope` | `INVALID_ENVELOPE` | Sender or receive time is missing or invalid |
| `parser_mismatch` | `UNSUPPORTED_FORMAT` | Line is not in the assigned parser's format |
| `no_parser` | `NO_PARSER` | No parser exists yet. Replayed later |
| `nat_pool_mismatch` | `NAT_POOL_MISMATCH` | NAT IP is outside the device's pools |
| `clock_skew` | `CLOCK_SKEW` | Time is too far ahead, or behind the late window |
| `invalid_field` | `INVALID_FIELD`, `INVALID_IP_ADDRESS`, `INVALID_PORT`, `FIELD_TOO_LONG` | A field value is invalid |
| `oversized` | `MESSAGE_TOO_LARGE` | Line is above the size limit |
| `invalid_encoding` | `INVALID_UTF8` | Line is not valid UTF-8 |

Quarantined lines are never deleted.

## Rollback

Restore `configs/devices.yaml.bak`, **raise `config_version` again**, and load it. History is
append-only, so a rollback appears as a new version. Nothing in this step changes production.
