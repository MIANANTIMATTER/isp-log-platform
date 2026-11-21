# ADR 0010: Tenancy and device identity from trusted identity only

- **Status:** Proposed. D-11 answered 2026-11-20: the header hostname is a name the ISP assigns
  itself and is not needed; the router name in the tag is what identifies the router. Revised
  2026-11-21 for the rsyslog -> Vector path (ADR 0014).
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
   certificate identity) must be in the device inventory. The host firewall allows only router
   addresses on :514. A sender that still reaches the pipeline but is not in inventory is
   **quarantined** as `UNKNOWN_DEVICE` (ADR 0016) with an empty `tenant_id`, stored under
   `quarantine/tenant=_unassigned/` and visible to platform administrators only. Never guessed.
2. **All devices behind the same source address belong to the same tenant** (enforced by
   `scripts/validate_configs.py`). This makes the tenant trustworthy even when the router name is a
   payload claim.
3. **Device** is resolved from `(source address, reported router name)`, where the reported name is
   the syslog tag (MikroTik: also the log prefix inside the body, which must equal the tag). The
   pair must match an enabled inventory entry (`identity.source_addresses` +
   `identity.reported_name`).
4. No match, or tag and body prefix disagree -> quarantine `DEVICE_IDENTITY_MISMATCH`, with
   `tenant_id` from the source and no `device_id` (fixture
   `tests/fixtures/malformed/device-identity-mismatch`).
5. The reported router name (`syslog_tag`) is stored as received for evidence; the header hostname is
   not stored as a field (it stays in `raw_message`). The trusted names (`device_id`, `device_hostname`) come from inventory.
6. The API, catalog queries, exports and file access always filter by the caller's tenant from
   server-side identity (spec 10.2).
7. **File-archive input (D-12, Phase 1).** Archive lines carry no transport source address. The
   trusted source is then the configured archive itself: each archive location is mapped to exactly
   one tenant in configuration, and the device is resolved by router name within that tenant. An
   unknown router name -> `DEVICE_IDENTITY_MISMATCH`. `source_address` is filled from inventory
   for the resolved device. This is only safe because the archive is written by the ISP's own
   log server; files of unknown origin must not be ingested this way.

8. **Live input through the local rsyslog forward (ADR 0014).** Vector sees every connection as
   `127.0.0.1`, so its peer address **must not** be used as the source. The rsyslog forward template
   carries rsyslog's own `fromhost-ip` and receive time in a fixed envelope, and that value becomes
   `source_address`. This is trusted only because port 5514 is loopback-only and restricted to the
   rsyslog service account (step 1.8). A forwarded record without a valid envelope is quarantined.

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
- Inventory must list the reported name for each router; renaming a router without updating
  inventory sends its records to quarantine (visible, not lost).
