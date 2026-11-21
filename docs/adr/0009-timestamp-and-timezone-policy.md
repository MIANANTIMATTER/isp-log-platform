# ADR 0009: Timestamp and timezone policy

- **Status:** Proposed. **The default timezone `Asia/Karachi` (UTC+5) is a documented assumption,
  not confirmed** (D-05).
- **Date:** 2026-11-20

## Context

The real MikroTik logs use RFC 3164 timestamps: `Nov 19 00:17:04`, with no year, no timezone and no
sub-second precision. Router clocks may be skewed in either direction; files are not aligned to event
time (`docs/spec/MIKROTIK_LOG_FORMAT.md` sections 3-4). CGNAT lookups are only as correct as the
time they are anchored to. Spec 5.4 requires quarantining ambiguous timestamps rather than guessing.

## Decision

1. **Keep three times separately:** `source_timestamp` (exact text), `event_time_utc` (interpreted),
   `receive_time_utc` (collector clock). Windowing uses `event_time_utc`.
2. **Explicit offset wins.** RFC 5424 / ISO 8601 timestamps with an offset are converted directly;
   `source_timezone` stays empty; no inference flags.
3. **No offset:** use the device's `timestamp_policy.timezone` from inventory (IANA name, DST-aware
   via the tz database) and flag `TIMEZONE_FROM_DEVICE_CONFIG`.
   - If the device has no confirmed timezone (`timezone: null`, `on_missing_timezone: quarantine`),
     the record is quarantined as `AMBIGUOUS_TIMESTAMP`. Never guess.
   - A local time that occurs twice at a DST change is also `AMBIGUOUS_TIMESTAMP`; one that does
     not exist is `INVALID_TIMESTAMP`.
   - **Default for the current MikroTik fleet: `Asia/Karachi` (pending confirmation).**
4. **Missing year:** take the year of `receive_time_utc` converted to the device's timezone, then:
   if event month > receive month + 1 -> year - 1 (Dec record received in Jan); if event month <
   receive month - 10 -> year + 1 (Jan record received in Dec by a fast clock). Flag
   `YEAR_INFERRED`. Covered by `tests/fixtures/mikrotik/year-rollover`.
5. **Invalid values** (e.g. `Nov 31 25:61:00`) -> `INVALID_TIMESTAMP`.
6. **Skew:** if `event_time_utc` is later than `receive_time_utc` by more than the device's
   `clock_skew_tolerance_seconds` (default 300), flag `EVENT_TIME_IN_FUTURE`. If it is earlier by
   more than `ingest.allowed_lateness_seconds`, flag `LATE_ARRIVAL` (ADR 0011). The parser only
   sets these flags. **From step 1.6 the admission stage applies the owner's clock rule** (ADR 0010
   rule 9): records outside the allowed skew and late window are quarantined as `CLOCK_SKEW`.
7. **Precision:** stored at second precision when the source has seconds only; sub-second precision
   is kept when the source provides it.
8. **Long-term:** configure routers/collector to emit RFC 5424 with full date and offset, and keep
   routers NTP-synchronized (operational requirement, D-05).

## Alternatives

- **Assume UTC for offset-less timestamps.** Rejected: silently wrong by 5 hours if routers run
  local time.
- **Use receive time as event time.** Rejected: loses the router's own ordering, and lateness and
  skew become invisible.
- **Global platform timezone.** Rejected: devices may differ; must be per device.

## Consequences

- Every RFC 3164 MikroTik event carries `YEAR_INFERRED` and `TIMEZONE_FROM_DEVICE_CONFIG`; queries
  and exports can show that the time was interpreted.
- If the timezone assumption is wrong, all affected events are shifted. Because `source_timestamp`
  and `raw_message` are kept, they can be re-derived by reprocessing (spec 5.4).
- `Asia/Karachi` currently has no DST, but the policy uses the tz database, so DST zones work.
