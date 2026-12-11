# ADR 0016: Schema extension for per-session and port-block NAT events

- **Status:** Accepted (approved by the owner on 2026-11-21; implemented in Phase 1 step 1.1)
- **Date:** 2026-11-21

## Context

MikroTik logs **per packet**. Cisco, Huawei and BNG CGNAT logs are often **per session** (create and
delete events) or **per port block** (one record for a port range allocated to a subscriber)
(`docs/spec/VENDOR_LOG_FORMATS.md` section 3). Schema v1 cannot represent them: it has no session
identity, start/end times, port range, VRF or BNG vendor, and its rules require a destination and
exact ports that these formats may not log. Adding this now avoids a breaking `canonical.v2` later.

## Decision

Additive changes to `canonical.v1` (no existing number, type or meaning changes):

| Addition | Number / value | Meaning |
|---|---|---|
| `EventType.EVENT_TYPE_NAT_SESSION` | 3 | One session lifecycle record |
| `EventType.EVENT_TYPE_NAT_PORT_BLOCK` | 4 | One port-block allocation record |
| `enum NatEventAction` | `UNSPECIFIED`, `CREATE`, `DELETE`, `UPDATE` | Lifecycle action (allocate = `CREATE`, release = `DELETE`) |
| `nat_event_action` | field 120 | Action of this record |
| `session_id` | field 121, optional string, at most 128 bytes | Vendor session id, if logged |
| `session_start_utc`, `session_end_utc` | fields 122, 123, Timestamp | Active period, if logged |
| `public_port_start`, `public_port_end` | fields 124, 125, optional uint32 | Inclusive port block, 0-65535, start <= end |
| `vrf` | field 126, string, at most 64 bytes | VRF or routing instance, if logged |
| `Vendor.VENDOR_BNG` | 4 | BNG source until its platform is known |
| `QuarantineReason.QUARANTINE_REASON_UNKNOWN_DEVICE` | 15 | Sender is not in inventory |

Validation depends on `event_type`:

| Rule | `NAT_TRANSLATION` (MikroTik) | `NAT_SESSION` | `NAT_PORT_BLOCK` |
|---|---|---|---|
| `public_ip`, `private_ip` | required | required | required |
| `public_port` | required for TCP/UDP | required for TCP/UDP | **must be absent** |
| `public_port_start/end` | absent | absent | **required** |
| `destination_ip/port` | required | if logged | if logged |
| `protocol` | required | required | may be unspecified if not logged |
| `nat_event_action` | unspecified | required | required |

Further rules fixed during implementation:

- `source_ip` is required for every model. A TCP/UDP session also requires `source_port`.
- `NAT_PORT_BLOCK` is source NAT only (`nat_type = SNAT`).
- `connection_state` is required for per-packet records and optional for sessions and port blocks.
- Session fields and `nat_event_action` must be absent on per-packet records.
- These checks are **producer-side** (`crates/common/src/validation.rs`). Consumers still tolerate
  enum values added by newer schema versions.

Other rules:

- **Raw evidence:** a record must have `raw_message` **or** `raw_archive_ref` (spec 5.2). Today's
  stricter test is relaxed. MikroTik keeps `raw_message` until compression is measured (D-20).
- **Search semantics (Phase 2):** per-packet = exact port; session = exact port and overlapping
  active time; port block = `public_port` **within** the block during its active time. A record
  missing an end time is never treated as ended. Built in Phase 2 parts 2.3b1 (sessions) and
  2.3b2 (port blocks, port ranges, ICMP, filters): see ADR 0030, "Built so far". A port block that
  logs no protocol matches TCP and UDP lookups; ICMP lookups match no port block.
- **Vendor syntax is not invented.** Tests in step 1.1 construct these records directly. Cisco,
  Huawei and BNG parsers and fixtures wait for real samples.
- RADIUS/AAA subscriber joins stay out of scope (D-22).

## Alternatives

- **Put these in the `extensions` map.** Rejected: search, indexing and validation need typed fields.
- **Separate messages per event model.** Rejected: storage and search would need several schemas.
- **Wait until Phase 3.** Rejected: late changes are more likely to be breaking, and old Parquet
  files would need migration.

## Consequences

- Existing fixtures stay valid. `buf breaking` must pass.
- Parquet columns for these fields are included from step 1.4; sparse columns compress to almost
  nothing, but this must be measured.
- The Phase 2 sidecar index (ADR 0012) must support port-range lookups.
