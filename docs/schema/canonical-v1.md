# Canonical schema v1

- **Contract:** [`proto/canonical/v1/event.proto`](../../proto/canonical/v1/event.proto), package
  `canonical.v1`
- **Status:** Proposed for review, with the ADR 0016 extension accepted. Decisions: ADR 0004 (format
  and evolution), ADR 0008 (identity), ADR 0009 (time), ADR 0010 (tenancy), ADR 0016 (event models).
- **Executable examples:** `tests/fixtures/**/*.expected.json` (proto3 JSON, proto field names).
  `cargo test` loads every one of them strictly and checks the rules in this document.
- **Shared rules:** [`crates/common/src/validation.rs`](../../crates/common/src/validation.rs).

## 1. Records

| Message | Produced when | Count rule |
|---|---|---|
| `CanonicalEvent` | A record was parsed and validated by a vendor adapter. | Every input record produces **exactly one** `CanonicalEvent` **or** one `QuarantineRecord`. Nothing is dropped, deduplicated or expanded. |
| `QuarantineRecord` | Anything else: empty, too large, invalid UTF-8, no header, unknown device, bad timestamp, unknown/malformed body, invalid IP/port. Keeps the original bytes. | |
| `IngestRef` | Embedded in both: where the record was read from. | |

"Required" below means: a valid record of that type always has a non-empty / non-default value.
Proto3 cannot express "required"; the rule is enforced by the shared producer-side validation. The
requirements of network and NAT fields depend on the event model (section 2.1).
"Absent" means empty string, unset `optional`, empty list, or enum `*_UNSPECIFIED`.

## 2. `CanonicalEvent` fields

### 2.1 Event models (ADR 0016)

| Rule | `NAT_TRANSLATION` (MikroTik, per packet) | `FIREWALL_CONNECTION` | `NAT_SESSION` | `NAT_PORT_BLOCK` |
|---|---|---|---|---|
| `source_ip` | required | required | required | required |
| `source_port` (TCP/UDP) | required | required | required | if logged |
| `destination_ip/port` | required | required | if logged | if logged |
| `protocol` | required | required | required | may be unspecified |
| `private_ip`, `public_ip` | required | must be absent | required | required |
| `public_port` (TCP/UDP) | required | must be absent | required | **must be absent** |
| `public_port_start/end` | absent | absent | absent | **required**, start <= end |
| `nat_type` | SNAT or DNAT | NONE | SNAT or DNAT | SNAT |
| `connection_state` | required | required | optional | optional |
| `nat_event_action` | unspecified | unspecified | required | required |
| `session_id`, session times | absent | absent | if logged | if logged |

### Identity

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `tenant_id` | string | yes | no | inventory tenant id `^[a-z][a-z0-9-]{1,62}$`; from trusted source only (ADR 0010) | `tenant-example` |
| `event_id` | string | yes | no | `= ingest_ref.stream + "@" + ingest_ref.position`; unique; never a payload hash (ADR 0008) | `kafka:raw.syslog:<topic-id>/3@1844674` |
| `schema_version` | uint32 | yes | no | `= 1` | `1` |

### Time

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `event_time_utc` | Timestamp | yes | no | interpreted per ADR 0009; UTC | `2026-11-18T19:20:00Z` |
| `source_timestamp` | string | yes | no | exact text from the record | `Nov 19 00:20:00` |
| `source_timezone` | string | no | yes, when the record had an explicit offset | IANA name from inventory; set **iff** flag `TIMEZONE_FROM_DEVICE_CONFIG` | `Asia/Karachi` |
| `receive_time_utc` | Timestamp | yes | no | collector clock, UTC | `2026-11-18T19:20:01Z` |

### Source (trusted context + reported claims)

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `device_id` | string | yes | no | inventory device id | `dev-bras-r6` |
| `device_hostname` | string | yes | no | inventory hostname (trusted) | `EXAMPLE-BRAS-R6` |
| `vendor` | enum `Vendor` | yes | no | from inventory | `VENDOR_MIKROTIK` |
| `model` | string | no | yes | from inventory | `CCR2116-12G-4S+` |
| `source_address` | string | yes | no | canonical IP of the sending device (transport peer, or as recorded by the log archive) | `192.0.2.12` |
| `collector_id` | string | yes | no | from platform config | `collector-dev-01` |
| `syslog_tag` | string | no | yes | header tag / RFC 5424 APP-NAME **as reported**: the operator-assigned router name; must match inventory `reported_name` (a BNG writes `NAT` here and is matched on its header hostname, ADR 0033) | `EXAMPLE-BRAS-R6` |

Field 26 (`syslog_hostname`) is reserved: the header hostname is an operator-assigned label that is not needed (D-11). It stays in `raw_message`.

### Classification

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `event_type` | enum `EventType` | yes | no | `NAT_TRANSLATION`, `FIREWALL_CONNECTION`, `NAT_SESSION` or `NAT_PORT_BLOCK` | `EVENT_TYPE_NAT_TRANSLATION` |
| `event_category` | enum `EventCategory` | yes | no | | `EVENT_CATEGORY_NETWORK` |
| `vendor_event_code` | string | no | yes | vendor message id where one exists (not MikroTik) | |
| `parser_id` | string | yes | no | `^[a-z][a-z0-9-]{1,62}$` | `mikrotik-firewall-nat` |
| `parser_version` | string | yes | no | semver | `0.2.0` |

### Network: the packet as logged, before translation

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `ip_family` | enum `IpFamily` | yes | no | equals the family of every IP field | `IP_FAMILY_IPV4` |
| `protocol` | enum `Protocol` | yes | port-block records only | `PROTOCOL_OTHER` + `protocol_number` for anything else | `PROTOCOL_UDP` |
| `protocol_number` | optional uint32 | when known | yes | IANA number 0-255; must match `protocol` | `17` |
| `source_ip` | string | yes | no | canonical IP (section 3) | `198.18.173.17` |
| `source_port` | optional uint32 | see 2.1 | yes for ICMP | 0-65535 | `57144` |
| `destination_ip` | string | see 2.1 | when not logged | canonical IP; private destinations are valid | `198.51.100.1` |
| `destination_port` | optional uint32 | see 2.1 | yes for ICMP | 0-65535; needs `destination_ip` | `443` |
| `icmp_type` / `icmp_code` | optional uint32 | ICMP | yes otherwise | 0-255 | `8` / `0` |

### NAT: the CGNAT search key is `public_ip + public_port + protocol + event_time_utc`

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `nat_type` | enum `NatType` | yes | no | `SNAT`, `DNAT`, or `NONE` (no translation) | `NAT_TYPE_SNAT` |
| `private_ip` | string | NAT events | if `NONE` | SNAT: equals `source_ip`. DNAT: translated destination. **Decided by position in the log, never by address range** (subscribers may use non-RFC1918 space) | `198.18.173.17` |
| `private_port` | optional uint32 | NAT + TCP/UDP | yes | 0-65535; SNAT: equals `source_port` | `57144` |
| `public_ip` | string | NAT events | if `NONE` | SNAT: translated source. DNAT: equals original `destination_ip` | `203.0.113.197` |
| `public_port` | optional uint32 | NAT + TCP/UDP | yes | 0-65535 | `57144` |
| `translation_direction` | enum | NAT events | if `NONE` | SNAT -> `OUTBOUND`, DNAT -> `INBOUND` | `TRANSLATION_DIRECTION_OUTBOUND` |

### Connection

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `connection_state` | enum | see 2.1 | sessions and port blocks | from `connection-state:` | `CONNECTION_STATE_NEW` |
| `tcp_flags` | repeated `TcpFlag` | no | yes | TCP only; order as logged; no unknown values | `[TCP_FLAG_ACK, TCP_FLAG_PSH]` |
| `input_interface` | string | no | yes | as logged; MikroTik `<...>` brackets removed, inner whitespace kept | `pppoe-xanoxy.141 ` |
| `output_interface` | string | no | yes | as logged | `ether4` |
| `firewall_chain` | string | no | yes | | `forward` |
| `packet_mark` | string | no | yes | | `icmp` |
| `source_mac` | string | no | yes | upper-case `AA:BB:CC:DD:EE:FF` | `F9:A6:07:BB:DB:89` |

### Subscriber: sensitive data (spec 10.4)

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `subscriber_ref` | string | no | yes | PPPoE name from `<pppoe-NAME>`: NAME trimmed, **case preserved**; or a BNG session's `USERNAME` (ADR 0033: investigators only, not shown to viewers even masked). Set **iff** source is `PPPOE_INTERFACE` or `BNG_USERNAME` | `xanoxy.141` |
| `subscriber_ref_source` | enum | yes | no | `NONE` when there is no subscriber hint (the interface is then the only hint) | `SUBSCRIBER_REF_SOURCE_PPPOE_INTERFACE` |

### Traffic

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `packet_length` | optional uint32 | if logged | yes | length of the single logged packet. **Not** a flow byte count | `1280` |
| `bytes` / `packets` | optional uint64 | flow sources only | yes | never derived from `packet_length` | |
| `repeat_count` | uint32 | yes | no | `>= 1`; `N` from "message repeated N times"; flag `REPEATED_MESSAGE_COLLAPSED` iff `> 1` | `5` |

### Provenance

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `raw_message` | string | this **or** `raw_archive_ref` | if a reference exists | the full original record, byte-for-byte; at most `ingest.max_message_bytes` | `Nov 19 00:20:00 EXAMPLE-BRAS-R2 ...` |
| `raw_archive_ref` | string | no | yes | durable pointer to raw evidence when `raw_message` is not the evidence | |
| `ingest_ref` | `IngestRef` | yes | no | `stream` + `position` (section 4) | `{stream: "kafka:raw.syslog:<topic-id>/3", position: "1844674"}` |

### Quality

| Field | Type | Req | Absent allowed | Validation | Example |
|---|---|---|---|---|---|
| `parse_status` | enum | yes | no | `OK_WITH_WARNINGS` iff `warnings` non-empty | `PARSE_STATUS_OK` |
| `validation_flags` | repeated enum | no | yes | sorted by enum number, unique; informational only, never a drop reason | `[YEAR_INFERRED, TIMEZONE_FROM_DEVICE_CONFIG]` |
| `warnings` | repeated string | no | yes | at most 8 entries x 256 bytes | |

Validation flags: `YEAR_INFERRED`, `TIMEZONE_FROM_DEVICE_CONFIG`, `REPEATED_MESSAGE_COLLAPSED`,
`HAIRPIN` (source = translated = destination address, a valid loop line), `LATE_ARRIVAL`,
`EVENT_TIME_IN_FUTURE`, `SUBSCRIBER_REF_TRIMMED`, `ADMISSION_WOULD_QUARANTINE` (monitor mode only; never usable for a CGNAT answer, ADR 0018),
`SRC_RANGE_UNEXPECTED` (source IP outside the
device's optional subscriber ranges; the record is kept).

### Extensions

| Field | Type | Validation | Example |
|---|---|---|---|
| `extensions` | map<string,string> | at most 16 entries; key `^[a-z][a-z0-9_.]{0,63}$`; value at most 256 bytes. Promote frequently used keys to real fields via ADR. | `{"syslog.facility": "16", "syslog.severity": "6"}` |

### NAT lifecycle (per-session and port-block sources)

| Field | Type | Req | Validation | Example |
|---|---|---|---|---|
| `nat_event_action` | enum `NatEventAction` | sessions and port blocks | `CREATE`, `DELETE` or `UPDATE` (allocate = `CREATE`, release = `DELETE`) | `NAT_EVENT_ACTION_CREATE` |
| `session_id` | optional string | if logged | 1-128 bytes | `session-0001` |
| `session_start_utc`, `session_end_utc` | Timestamp | if logged | start <= end; a record without an end is never treated as ended | `2026-11-18T19:20:00Z` |
| `public_port_start`, `public_port_end` | optional uint32 | port blocks | inclusive, 0-65535, start <= end | `1024`, `2047` |
| `vrf` | string | if logged | at most 64 bytes | `vrf-example` |

### General bounds

Timestamps must be from `2000-01-01T00:00:00Z` up to, but not including, `2100-01-01T00:00:00Z`, so
routers with an unset clock are caught. Ordinary text fields are at most 256 bytes.
`packet_length` is at most 65,535 for IPv4 and 65,575 for IPv6.

## 3. IP address representation (one representation for IPv4 and IPv6)

**Contract form: canonical text.** IPv4 as dotted quad without leading zeros (`203.0.113.7`);
IPv6 in RFC 5952 form (lower case, longest zero run compressed: `2001:db8::1`). IPv4 is never
written as IPv4-mapped IPv6 (`::ffff:203.0.113.7` is invalid). Every IP field in a record has the
family given by `ip_family`.

Why text in the contract:
- One field type for both families, and it is self-describing in Kafka, logs, fixtures and
  exports. The golden fixtures are reviewable by people, which matters most while parser
  correctness is being established.
- Canonicalization is enforced (parse, then re-format, and the result must be identical; tested in
  `crates/common/src/validation.rs`), which removes the usual text pitfalls (leading zeros, case,
  mapped forms) that would otherwise cause missed lookups.

Why not text in storage: storage and indexes (ADR 0005) use a derived 16-byte binary form so
equality and range predicates are fixed-width byte comparisons and columns compress well. The
conversion is lossless and done in exactly one place (the segment writer).

## 4. Event identity

`event_id = "<stream>@<position>"` (ADR 0008):

| Ingest path | `stream` | `position` |
|---|---|---|
| Kafka | `kafka:<topic>:<topic-incarnation>/<partition>` | offset |
| File archive import | `file:<archive path>` | byte offset of the line start |
| Test fixtures | `fixture:<path under tests/fixtures>` | byte offset of the line start |

Two byte-identical lines therefore get two ids (fixture `mikrotik/identical-duplicates`).

## 5. `QuarantineRecord`

| Field | Type | Req | Rule |
|---|---|---|---|
| `quarantine_id` | string | yes | same format as `event_id` |
| `tenant_id` | string | yes, except `UNKNOWN_DEVICE` and `INVALID_ENVELOPE` | from the transport source, even when nothing else is known |
| `schema_version` | uint32 | yes | `1` |
| `receive_time_utc` | Timestamp | yes, except `INVALID_ENVELOPE` | |
| `device_id` | string | when resolved | required for `DEVICE_DISABLED`, `NAT_POOL_MISMATCH` and `CLOCK_SKEW`; set **together with** `parser_id`/`parser_version`, except that a disabled device may have no parser |
| `source_address` | string | yes, except `INVALID_ENVELOPE` | canonical IP |
| `collector_id` | string | yes | |
| `vendor` | enum | yes, except `UNKNOWN_DEVICE` and `INVALID_ENVELOPE` | vendor expected for this source from inventory |
| `parser_id`, `parser_version` | string | when resolved | |
| `reason` | enum `QuarantineReason` | yes | never `UNSPECIFIED` |
| `reason_detail` | string | yes | machine-readable `key=value ...`, at most 512 bytes |
| `raw_payload` | bytes | yes | exact original bytes (may be invalid UTF-8) |
| `raw_payload_truncated` | bool | | true iff `raw_length` > `ingest.quarantine_payload_limit_bytes`; then `raw_payload` is the first `limit` bytes |
| `raw_length` | uint64 | yes | full original length |
| `raw_archive_ref` | string | when truncated | pointer to the complete evidence |
| `ingest_ref` | `IngestRef` | yes | |

### Processing order and reasons (first failing check wins)

| # | Check | Reason | Fixture |
|---|---|---|---|
| 0 | rsyslog envelope missing or invalid | `INVALID_ENVELOPE` | `parser-core` tests |
| 0 | sender is not in inventory (checked before the content) | `UNKNOWN_DEVICE` | `parser-core` tests |
| 1 | length 0 | `EMPTY_MESSAGE` | `malformed/empty-message` |
| 2 | length > `ingest.max_message_bytes` | `MESSAGE_TOO_LARGE` | `malformed/message-too-large` |
| 3 | not valid UTF-8 | `INVALID_UTF8` | `malformed/invalid-utf8` |
| 4 | no RFC 5424 / RFC 3164 header | `MISSING_SYSLOG_HEADER` | `malformed/missing-syslog-header` |
| 5 | all devices at this source are disabled | `DEVICE_DISABLED` | `parser-core` tests |
| 5 | known source, but `(source, tag)` matches no device | `DEVICE_IDENTITY_MISMATCH` | `malformed/device-identity-mismatch` |
| 6 | timestamp impossible | `INVALID_TIMESTAMP` | `malformed/invalid-timestamp` |
| 6 | no offset and no device timezone | `AMBIGUOUS_TIMESTAMP` | `malformed/ambiguous-timestamp` |
| 7 | body is not the vendor's log shape | `UNSUPPORTED_FORMAT` | `malformed/unsupported-format` |
| 7 | body log prefix != tag | `DEVICE_IDENTITY_MISMATCH` | |
| 8 | says snat/dstnat but no NAT clause | `MISSING_NAT_TRANSLATION` | `malformed/missing-nat-translation` |
| 8 | ends before the grammar completes | `TRUNCATED_MESSAGE` | `malformed/truncated-message` |
| 8 | other grammar violation; NAT tuple differs from the packet tuple | `MALFORMED_SYNTAX` | `malformed/bad-delimiters` |
| 9 | an IP field is not a valid canonical address | `INVALID_IP_ADDRESS` | `malformed/invalid-ip-address` |
| 9 | a port is > 65535 | `INVALID_PORT` | `malformed/invalid-port` |
| 9 | a field exceeds its bound | `FIELD_TOO_LONG` | (none yet) |
| 9 | another field value is invalid, e.g. unknown protocol | `INVALID_FIELD` | step 1.6 |
| 10 | NAT IP outside this device's NAT pools | `NAT_POOL_MISMATCH` | step 1.6 |
| 10 | event time outside the allowed skew and late window | `CLOCK_SKEW` | step 1.6 |

### Source admission policy names

[`SOURCE_ADMISSION_POLICY.md`](../spec/SOURCE_ADMISSION_POLICY.md) uses short reason names. Existing
schema names cannot be renamed (section 7), so the policy names map to them:

| Policy name | Schema reason(s) |
|---|---|
| `unknown_device` | `UNKNOWN_DEVICE` |
| `device_disabled` | `DEVICE_DISABLED` |
| `identity_mismatch` | `DEVICE_IDENTITY_MISMATCH` |
| `invalid_envelope` | `INVALID_ENVELOPE` |
| `parser_mismatch` | `UNSUPPORTED_FORMAT` |
| `no_parser` | `NO_PARSER` |
| `parse_error` | `EMPTY_MESSAGE`, `MISSING_SYSLOG_HEADER`, `TRUNCATED_MESSAGE`, `MALFORMED_SYNTAX`, `MISSING_NAT_TRANSLATION`, `INVALID_TIMESTAMP`, `AMBIGUOUS_TIMESTAMP` |
| `oversized` | `MESSAGE_TOO_LARGE` |
| `invalid_encoding` | `INVALID_UTF8` |
| `nat_pool_mismatch` | `NAT_POOL_MISMATCH` |
| `clock_skew` | `CLOCK_SKEW` |
| `invalid_field` | `INVALID_IP_ADDRESS`, `INVALID_PORT`, `FIELD_TOO_LONG`, `INVALID_FIELD` |

### `IngestEnvelope` (the `raw.syslog` record)

One received line, in Protobuf (ADR 0019). A record that fails these rules is quarantined as
`INVALID_ENVELOPE`.

| Field | Rule |
|---|---|
| `envelope_version` | Must be 1 |
| `receive_time_utc` | Required, valid timestamp |
| `collector_id` | Required identifier |
| `source_address` | Required canonical IP (`fromhost-ip`) |
| `device_id`, `tenant_id` | Both set or both empty. **Routing only**: the worker resolves identity again |
| `raw_payload` | Original bytes, at most `ingest.max_message_bytes`. May be invalid UTF-8 |
| `raw_length` | Original length, at least the payload length |
| `ingest_id` | Identity of this one receipt: 32 lowercase hex digits, assigned before the first retry (ADR 0020). A retried copy has the same id; two identical lines have different ids. Empty only on records written before this field existed |

## 6. Vendor mapping: MikroTik (`mikrotik-firewall-nat` 0.2.0)

Grammar: `docs/spec/MIKROTIK_LOG_FORMAT.md` section 2. The Phase 1 parser is a **token parser**;
the reference regexes there are a test oracle only.

| Log element | Canonical field | Notes |
|---|---|---|
| `Mmm D HH:MM:SS` (header) | `source_timestamp`, `event_time_utc` | ADR 0009: year inferred, device timezone |
| header hostname | (not stored; kept in `raw_message`) | operator-assigned label, not needed (D-11) |
| RouterOS topics between host and tag (`firewall,info`, optional) | `extensions["syslog.topics"]` | preserved |
| header tag | `syslog_tag` | must match inventory `reported_name` and the body prefix |
| `<prefix> <chain>:` | `firewall_chain` | prefix == tag |
| `in:<IN>` | `input_interface` (brackets removed) | `<pppoe-NAME>` -> `subscriber_ref` = trimmed NAME |
| `out:<OUT>` | `output_interface` | ends at the comma; may contain single spaces |
| `packet-mark:<m>` (optional, any position) | `packet_mark` | parse as key/value, not by position |
| other `key:value` token before `proto` | `extensions["mikrotik.<key>"]` | preserved, never ignored; `-` becomes `_` |
| `connection-state:<s>,<nat>` | `connection_state`, `nat_type` | `snat` -> `SNAT` + `OUTBOUND` |
| `src-mac <MAC>,` (optional) | `source_mac` | upper-cased |
| `proto <P> (<FLAGS>)` | `protocol`, `protocol_number`, `tcp_flags` | flags only for TCP |
| `A:pa->B:pb` | `source_ip/port`, `destination_ip/port` | |
| `NAT (A:pa->X:px)->B:pb` | `private_ip/port` = A:pa, `public_ip/port` = X:px | inner A:pa and B:pb must equal the packet tuple |
| `prio F->T` (optional, before `len`) | `extensions["mikrotik.prio"]` | preserved as written |
| `len N` | `packet_length` | per packet |
| `message repeated K times: [ ... ]` | `repeat_count` = K | inner body parsed; one record |
| ICMP: `proto ICMP (type T, code C), A->B, NAT (A->X)->B` | `icmp_type`, `icmp_code`, no ports | **shape unverified**: synthetic fixture only |
| `<PRI>` prefix (wire form) | `extensions["syslog.facility"/"syslog.severity"]` | |
| src = NAT = dst address | flag `HAIRPIN` | valid, kept |

Not yet mapped (no real samples): dstnat, IPv6, non-`forward` chains and lines without NAT. These go
to quarantine as `UNSUPPORTED_FORMAT` until samples exist. They are never dropped.

Known limit: a line cut inside its final `len` digits (`len 1280` -> `len 12`) is still a complete
line and cannot be detected as truncated. The raw line is kept as evidence.

## 7. Evolution and compatibility rules

1. Within `canonical.v1`, changes are **additive and optional only**: new fields with new numbers,
   new enum values.
2. **Never** change a field's number, type, name or meaning. **Never** reuse a number or name.
   Removed fields go into `reserved` (both number and name).
3. Consumers must accept unknown fields and unknown enum values (treat them as unspecified).
4. A meaning change is a new field; the old one is deprecated (comment) and later reserved.
5. Bounds (extensions, warnings, reason_detail) may be relaxed only via ADR, because they protect
   memory and storage.
6. Breaking changes need `canonical.v2`, a superseding ADR, a migration and dual-read plan
   (Kafka and Parquet), and tests. `buf breaking` (FILE rules) enforces 1-2 in CI.
7. Golden fixtures are updated in the same change as the schema, and reviewed.
