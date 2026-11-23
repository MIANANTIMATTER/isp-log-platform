# ADR 0010: Tenancy and device identity from trusted identity only

- **Status:** Proposed. D-11 answered 2026-11-20: the header hostname is a name the ISP assigns
  itself and is not needed; the router name in the tag is what identifies the router. Revised
  2026-11-21 for the rsyslog -> Vector path (ADR 0014) and for the owner's **source admission
  requirement** (`docs/spec/SOURCE_ADMISSION_POLICY.md`, rule 9). L3-L5 are implemented in step 1.6
  (ADR 0018).
- **Date:** 2026-11-20

## Context

Spec 3.2: every event carries `tenant_id`; it is derived from trusted source identity and never
from an untrusted payload. The real MikroTik lines show two names in the header:
`<time> <syslog hostname> <tag>: <tag> forward: ...`, for example `SITE_ALPHA-CCR-0001` and
`EXAMPLE-SITEA-R36` (anonymized). The owner confirmed (D-11) that these are names the ISP assigns
itself; the hostname field is not needed. The tag (repeated as the log prefix in the body) is the
router name used operationally, so it is the name matched against inventory. If more than one
router ever shares one transport source, the source address alone cannot identify the router, so
the design keeps the `(source, router name)` pair.

## Decision

1. **Tenant** is resolved from the **transport source only**: the source address (or mTLS
   certificate identity) must be in the device inventory. A sender that reaches the pipeline but is
   not in inventory is **quarantined** as `UNKNOWN_DEVICE` (ADR 0016) with an empty `tenant_id`,
   stored under `quarantine/tenant=_unassigned/` and visible to platform administrators only. Never
   guessed. The firewall and rsyslog allowlists (L1/L2) are enforced only at the end of the safe
   rollout in rule 10.
2. **All devices behind the same source address belong to the same tenant** (enforced by
   `scripts/validate_configs.py`). This makes the tenant trustworthy even when the router name is a
   payload claim.
3. **Device** is resolved from `(source address, reported router name)`, where the reported name is
   the syslog tag (MikroTik: also the log prefix inside the body, which must equal the tag). The
   pair must match an inventory entry (`identity.source_addresses` + `identity.reported_name`).
4. A known source whose devices are all disabled -> `DEVICE_DISABLED`. A known source with no match,
   or a tag and body prefix that disagree -> `DEVICE_IDENTITY_MISMATCH`, with `tenant_id` from the
   source and no `device_id` (fixture `tests/fixtures/malformed/device-identity-mismatch`).
5. The reported router name (`syslog_tag`) is stored as received for evidence; the header hostname is
   not stored as a field (it stays in `raw_message`). The trusted names (`device_id`, `device_hostname`) come from inventory.
6. The API, catalog queries, exports and file access always filter by the caller's tenant from
   server-side identity (spec 10.2).
7. **File-archive input (D-12, Phase 1).** Archive lines carry no transport source address. The
   trusted source is then the configured archive itself: each archive location is mapped to exactly
   one tenant in configuration, and the device is resolved by router name within that tenant. An
   unknown router name -> `DEVICE_IDENTITY_MISMATCH`. `source_address` is filled from inventory
   for the resolved device, or `127.0.0.1` ("read from the local log server") when no device matched. This is only safe because the archive is written by the ISP's own
   log server; files of unknown origin must not be ingested this way. The L3 `fromhost-ip` check
   **cannot run** on this input. The name, disabled-device and L4/L5 checks still run, and the
   receive time is derived from the archive file's minute so old files are not all flagged as skew.
8. **Live input through the local rsyslog forward (ADR 0014, ADR 0020).** The receiver `isp-forward`
   sees every connection as `127.0.0.1`, so its peer address **must not** be used as the source. The rsyslog forward template
   carries rsyslog's own `fromhost-ip` and receive time in a fixed envelope, and that value becomes
   `source_address`. This is trusted only because port 5514 is loopback-only and restricted to the
   rsyslog service account (step 1.8). A forwarded record without a valid envelope is quarantined
   as `INVALID_ENVELOPE`, with no tenant or device.
9. **Source admission (owner requirement).** A line becomes searchable only if every layer passes:

   | Layer | Check | On failure | Built in |
   |---|---|---|---|
   | L1 firewall | Port 514 open only to inventory router IPs | Blocked, counted, rate-limited log | 1.8 generate, 1.12 pilot |
   | L2 rsyslog | Independent allowlist on `fromhost-ip` | Blocked and counted | 1.8 generate, 1.12 pilot |
   | L3 identity | Valid envelope; IP in inventory; device enabled; router name matches | `INVALID_ENVELOPE`, `UNKNOWN_DEVICE`, `DEVICE_DISABLED`, `DEVICE_IDENTITY_MISMATCH` | 1.6 |
   | L4 format | Parser assigned by inventory, never guessed; size; UTF-8 | `NO_PARSER` (none assigned or installed), `UNSUPPORTED_FORMAT`, parse reasons, `MESSAGE_TOO_LARGE`, `INVALID_UTF8` | 1.2, 1.6 |
   | L5 content | NAT IP inside this device's `admission.nat_pools` | `NAT_POOL_MISMATCH` | 1.6 |
   | L5 content | Source IP inside `admission.subscriber_ranges` (optional) | Kept, flag `SRC_RANGE_UNEXPECTED` | 1.6 |
   | L5 content | Event time vs receive time | `CLOCK_SKEW`, or accepted as late (below) | 1.6 |
   | L5 content | Valid IPs, ports, known protocol | `INVALID_IP_ADDRESS`, `INVALID_PORT`, `INVALID_FIELD` | 1.1, 1.6 |
   | L5 content | Per-device rate against `expected_eps_max` | **Alert only**, traffic is never dropped | 1.6, 1.10 |

   **Clock rule.** Ahead of the receive time by more than `admission.clock_skew_tolerance_seconds`:
   `CLOCK_SKEW`. Behind it by no more than the tolerance: normal. Behind it by more than the
   tolerance but inside `ingest.late_window_seconds` (added in step 1.6, proposed default 24 h,
   D-31): accepted and flagged `LATE_ARRIVAL`. Further behind: `CLOCK_SKEW`.

   Quarantined lines are never deleted. Platform administrators can review and replay them; normal
   users never see them in search.
10. **Safe rollout.** The existing rsyslog accepts everything, so an incomplete allowlist would
    silently stop collecting from real routers. Order: discover senders for 7+ days -> monitor mode
    (L3-L5 report only, firewall open) until unknown senders reach zero -> enforce in the platform
    -> enforce L1/L2 **last**, with owner approval and a rollback command ready.
    In monitor mode, an L5 failure is kept with the flag `ADMISSION_WOULD_QUARANTINE`, and search must
    never use it for a CGNAT answer. L3 and L4 failures are quarantined in both modes (ADR 0018).

## Alternatives

- **Trust `tenant_id` or hostname from the payload.** Rejected by the spec.
- **One device per source address only.** Simplest and strongest, but fails if routers log through
  relays. Remains the preferred deployment: with one device per source address, the reported name
  is a consistency check.
- **mTLS per router.** Strongest identity; not available while RouterOS logging is UDP-only
  (D-03). Adopt per device when possible (`identity.tls_identity`).

## Consequences

- A device that shares a source address with others could mislabel them **within its own tenant**,
  but cannot cross tenants. With one device per source address this risk disappears.
  This residual risk is listed in the threat model.
- Any process able to write to port 5514 could forge a source address, so that restriction is a
  security requirement (threat T27).
- UDP source IPs can still be spoofed. The IP, router-name and NAT-pool checks raise the bar but do
  not prove identity; only TLS client certificates do, where the device supports them (D-03).
- Each router's NAT pools must be exact. A missing address sends real records to quarantine.
- Inventory must list the reported name for each router; renaming a router without updating
  inventory sends its records to quarantine (visible, not lost).
