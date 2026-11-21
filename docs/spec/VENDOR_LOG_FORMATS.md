<!-- Repository copy. Real subscriber names, router/host names, interface names, MAC and IP
     addresses and the log-server path were replaced on 2026-11-21 using the same deterministic
     mapping as tests/fixtures. Public IPs -> RFC 5737; subscriber 100.x pools outside 100.64/10
     -> RFC 2544 198.18.0.0/15. Line endings normalized to LF. -->

# Vendor Log Formats: Multi-Vendor Parsing Overview (v0.1)

> Put this file in the repo at `docs/spec/VENDOR_LOG_FORMATS.md`.

## 1. The situation

The ISP receives NAT/CGNAT logs from **four sources**:

| # | Source | Format status | Parser adapter |
|---|---|---|---|
| 1 | **MikroTik** | ✅ Real samples analyzed. See `MIKROTIK_LOG_FORMAT.md` | `parser-mikrotik` |
| 2 | **BNG** (vendor/platform: _TBD_) | ⏳ Waiting for real samples | `parser-bng-<vendor>` |
| 3 | **Cisco** (platform: _TBD_, e.g. ASR / ISR / ASA) | ⏳ Waiting for real samples | `parser-cisco` |
| 4 | **Huawei** (platform: _TBD_, e.g. ME60 / NE / USG) | ⏳ Waiting for real samples | `parser-huawei` |

**All four carry the same information. Only the text layout differs.** Field order, delimiters, keywords, timestamp style and how NAT is written are all different. So there is **one adapter per vendor/format**, and every adapter outputs the **same canonical record**. Search, storage and UI never know which vendor a record came from, except through the `vendor` field.

```
MikroTik line ──► parser-mikrotik ──┐
BNG line      ──► parser-bng      ──┤
Cisco line    ──► parser-cisco    ──┼──► validation ──► canonical event ──► Parquet
Huawei line   ──► parser-huawei   ──┘          │
                                               └──► quarantine (unparsed + reason)
```

The parser is chosen by **device inventory**, using the trusted source IP → device → `parser_id`. It is never chosen by guessing from the line content. Content sniffing is allowed only as a sanity check. If the content does not match the parser assigned to that device, the line goes to quarantine.

## 2. The common target: every vendor must fill these

| Field | Meaning | Required |
|---|---|---|
| `event_time` | when the NAT event happened (normalized to UTC) | yes |
| `router` / `device_id` | which device logged it | yes |
| `subscriber` (pppoe/username) | customer identity, if the vendor logs it | if present |
| `src_ip` / `src_port` | customer's private/inside address | yes |
| `nat_ip` / `nat_port` | public/outside address after translation | yes |
| `dst_ip` / `dst_port` | destination | yes, if logged |
| `protocol` | TCP / UDP / ICMP / … | yes |
| `len` | packet length, if logged | if present |
| `vendor`, `parser_id`, `parser_version`, `raw_ref`, `parse_status` | provenance | yes |

Vendor-specific extras (TCP flags, interfaces, VRF, session ID, port-block range, event type create/delete, and so on) go in optional fields or the bounded `extensions` map.

## 3. Differences to expect (verify each one against real samples)

These are **known patterns to check for**, not assumptions. Each adapter is built **only from real samples**.

- **Event model:** MikroTik logs **per packet/connection** (`len` present). Cisco, Huawei and BNG CGNAT logs are often **per session** (create/delete events with start/end times) or **per port block** (one log for a range like `1024–2047` allocated to a subscriber). Port-block logs change the search: match when `nat_port` falls **within** the block during its active time.
- **Missing fields:** some formats omit the destination or `len`, or have no subscriber name, only an inside IP. In that case the subscriber must be joined from RADIUS/AAA. That is out of scope for now; note it as an open question.
- **Timestamps:** formats may differ (RFC3164, RFC5424, vendor-specific, epoch, millisecond precision). Timezones and clock sources also differ per device.
- **Transport: CONFIRMED by owner.** All four sources (MikroTik, BNG, Cisco, Huawei) send **text syslog through rsyslog**. There is no NetFlow/IPFIX/NEL path. One text ingress path serves all vendors.
- **Firmware variants:** the same vendor can log differently across firmware versions. Fixtures are keyed by vendor + model + firmware.

## 4. Status per vendor

### 4.1 MikroTik: done
See `MIKROTIK_LOG_FORMAT.md`. 11 real lines are parsed and verified, with edge cases documented.

### 4.2 BNG: waiting for samples
- Vendor / model / software version: _TBD_
- Event model (per-session / port-block / per-packet): _TBD_
- Transport: rsyslog text (confirmed)

### 4.3 Cisco: waiting for samples
- Transport: rsyslog text (confirmed)
- Model / IOS version: _TBD_
- Event model: _TBD_

### 4.4 Huawei: waiting for samples
- Transport: rsyslog text (confirmed)
- Model / VRP version: _TBD_
- Event model: _TBD_

## 5. Rules
- Do **not** write a Cisco, Huawei or BNG parser from memory or vendor docs alone. Build each one from real samples plus golden fixtures.
- Add adapters **one at a time**: MikroTik first (Phase 1), then the others in Phase 3, in an order agreed with the owner. Each gets its own fixtures and compatibility-matrix entry.
- Any line that fails parsing goes to quarantine with a reason. It is never dropped.
