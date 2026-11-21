<!-- Repository copy. Real router names, IP addresses and subscriber ranges were replaced on
     2026-11-21 using the same deterministic mapping as tests/fixtures. Public IPs -> RFC 5737;
     subscriber 100.x pools outside 100.64/10 -> RFC 2544 198.18.0.0/15. Line endings normalized
     to LF. -->

# Source Admission Policy: Which Logs Are Accepted (v0.1)

> Put this file in the repo at `docs/spec/SOURCE_ADMISSION_POLICY.md`. It extends ADR 0010 (tenancy from trusted identity) and Phase 1 Step 1.6 (device inventory).
> **Owner requirement:** only logs from **allowed devices** are accepted. Everything else is rejected, using the source IP and the other checks below.

## 1. Principle

A log line is accepted into the searchable dataset **only if every check passes**. Checks run in layers, so one misconfiguration does not let bad data in.

```
 Router ──► L1 Firewall ──► L2 rsyslog ──► L3 Identity ──► L4 Format ──► L5 Content ──► ACCEPTED
             (IP allow)     (IP allow)     (IP + name)     (parser)      (sanity)       (searchable)
                │               │               │              │              │
             blocked +       blocked +      QUARANTINE     QUARANTINE     QUARANTINE / flag
             counted         counted        (reason)       (reason)       (reason)
```

- **Not on the allowlist at all** (L1/L2): blocked at the door and **counted and logged** (rate-limited). These are not our devices.
- **Allowed device but something is wrong** (L3–L5): **quarantined with a reason**, never deleted. Platform admins can review and replay quarantined lines. Normal users never see them in search.

## 2. The layers

### L1: Host firewall (firewalld)
- Port 514 (UDP/TCP) is open **only** to router IPs from the device inventory, using an ipset generated from `devices.yaml`.
- All other sources are dropped, with a rate-limited log and counter so you can see who is trying.
- Ansible generates the ipset from the inventory. Adding a router updates the firewall. Nobody hand-edits rules.

### L2: rsyslog allowed senders
- A second, independent check inside rsyslog itself (`AllowedSender` / an input ruleset that filters on `fromhost-ip`), using the same generated list.
- It protects you if the firewall is ever flushed or misconfigured.

### L3: Device identity (ingest worker)
| Check | Fail → quarantine reason |
|---|---|
| `fromhost-ip` exists in the inventory | `unknown_device` |
| Device is `enabled: true` | `device_disabled` |
| The **router name in the log tag** (e.g. `EXAMPLE-BRAS-R6`) matches the name registered for that IP | `identity_mismatch` |
| The envelope from rsyslog is present and valid (fromhost-ip, receive time) | `invalid_envelope` |

The IP + router-name pair catches misconfigured routers, routers that moved IP, and naive spoofing.

### L4: Format matches the assigned parser
| Check | Fail → quarantine reason |
|---|---|
| The line parses with the parser assigned to this device in the inventory (never auto-guessed) | `parser_mismatch` / `parse_error` |
| Message size ≤ limit; valid UTF-8 (or safely escaped) | `oversized` / `invalid_encoding` |

### L5: Content sanity (strong CGNAT integrity checks)
| Check | Fail → result |
|---|---|
| **NAT IP is inside this router's configured public NAT pool(s)**. Example: R6 → `203.0.113.192/29` style range from the inventory | quarantine `nat_pool_mismatch` |
| Subscriber/private source IP is inside the router's configured subscriber ranges (optional per device) | flag `src_range_unexpected` (kept, flagged) |
| Event time within allowed clock skew of the receive time (default ±300 s, per device) | beyond the skew: quarantine `clock_skew`. Within the late window: accepted as a late event |
| Ports 0–65535, valid IPs, known protocol | quarantine `invalid_field` |
| Per-device rate is within the expected range | **alert only** (`rate_anomaly`). Never drop real traffic because of rate |

The **NAT-pool check is the most valuable one.** A record claiming that router X used a public IP that router X does not own is either a misconfiguration or forged. It must never appear in a CGNAT lookup answer.

## 3. Device inventory additions (`devices.yaml`)

```yaml
- device_id: dev-r6
  tenant_id: tenant-example
  enabled: true
  identity:
    source_addresses: [192.0.2.21]      # fromhost-ip as seen by rsyslog
    reported_name: EXAMPLE-BRAS-R6      # must match the tag in the log line
    tls_identity: null                  # certificate CN/SAN when TLS is used
  admission:
    nat_pools: [203.0.113.192/29]       # public IPs this router may translate to
    subscriber_ranges: [198.18.0.0/15]   # optional, flag-only
    clock_skew_tolerance_seconds: 300
    expected_eps_max: 5000              # alert threshold only
```

All lists are validated by JSON Schema (valid CIDR, no overlapping NAT pools between devices unless explicitly allowed).

## 4. Honest limits

- **UDP source IPs can be spoofed.** IP allowlisting stops misconfigured and random senders. It does not stop a determined attacker on a network path that can forge packets. The router-name and NAT-pool checks raise the bar further.
- **The real fix is authenticated transport:** syslog over **TCP + TLS with client certificates** on devices that support it, so each router proves its identity cryptographically. Check per vendor and firmware (D-03). Where TLS is used, the certificate identity must match the inventory (`tls_identity`). Where it is not available, document UDP as a residual risk.
- Put router management/syslog traffic on an isolated management VLAN wherever possible.

## 5. Safe rollout: don't cut off real routers

The existing rsyslog currently accepts **everything** and writes it to the archive. Turning on L1/L2 enforcement with an incomplete list would **silently stop collecting from real routers**.

1. **Discover:** run read-only commands on the server to list every sender IP and router name seen over 7+ days. Build `devices.yaml` from that list.
2. **Monitor mode:** the platform applies L3–L5 and **reports** unknown or mismatched sources, but the firewall stays open. Fix the inventory until the unknown count is zero.
3. **Enforce in the platform first:** quarantine unknown devices in the new platform. The archive is unchanged.
4. **Enforce at L1/L2 last**, with owner approval and a rollback command ready. Then watch the per-device counters to confirm every router is still arriving.

## 6. Metrics and audit

- Counters per layer and reason: `admission_blocked_total{layer}`, `admission_quarantined_total{reason,device}`, `admission_accepted_total{device}`.
- Alerts: new unknown sender seen; NAT-pool mismatches > 0; an enabled device silent for N minutes; quarantine rate spike.
- Every inventory change (add, enable, disable, NAT pool edit) is versioned (`config_version`) and audited: who changed it, when, and what.

## 7. Not the same as user login

This document covers **device/log authentication**. **User authentication** (login, roles, MFA, tenant isolation, audit for searches and exports) is a separate control. It is built with the Go API in Phase 2 (spec §10.2).
