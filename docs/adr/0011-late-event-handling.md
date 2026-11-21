# ADR 0011: Late-event handling

- **Status:** Proposed (allowed lateness 300 s is a starting value)
- **Date:** 2026-11-20

## Context

Events arrive out of order and late: the real archive contains 00:17:04 events in the minute-18
file, and router clocks are skewed (`MIKROTIK_LOG_FORMAT.md` section 3). Windows are by event time
(ADR 0007). The spec forbids silently discarding late events, and search must include corrections
without duplicate exports (spec 6.5).

## Decision

- **Allowed lateness** `ingest.allowed_lateness_seconds` (default 300 s): a window stays open until
  `window_end + allowed_lateness` by the writer's event-time watermark. The watermark is the highest
  `min(event_time, receive_time)` seen, so one router with a fast clock cannot close windows for
  the others.
- Events later than that are **never dropped**. They are written to **late-data segments** for
  their original event-time window (same partition path, `late=true` in the catalog, own sequence
  numbers), and flagged `LATE_ARRIVAL`.
- The catalog lists all segments of a window (on-time and late); searches always include both.
  Because event ids are unique per delivery (ADR 0008), merging cannot duplicate records.
- Compaction of late segments into the main window (optional, Phase 3) rewrites through the normal
  publication protocol and retires the old segments atomically in the catalog.
- **Upper limit (owner policy, ADR 0010 rule 9):** a record further behind than
  `ingest.late_window_seconds` is not accepted as late. It goes to quarantine as `CLOCK_SKEW`, where
  it is kept and can be replayed.
- Metrics: late events per device and lateness distribution (to tune the setting).

## Alternatives

- **Drop late events.** Forbidden by the spec.
- **Reopen and rewrite the finalized window file.** Rejected: breaks immutability and checksums.
- **Assign late events to the receive-time window.** Rejected: time-range searches would miss them.

## Consequences

- Windows with late data have more files; compaction may be needed for heavily skewed devices.
- `LATE_ARRIVAL` gives visibility per device; persistent lateness usually means a clock problem.
