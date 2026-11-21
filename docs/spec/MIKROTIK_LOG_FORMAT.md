<!-- Repository copy. Real subscriber names, router/host names, interface names, MAC and IP
     addresses and the log-server path were replaced on 2026-11-21 using the same deterministic
     mapping as tests/fixtures. Public IPs -> RFC 5737; subscriber 100.x pools outside 100.64/10
     -> RFC 2544 198.18.0.0/15. Line endings normalized to LF. -->

# MikroTik NAT Log Format — Field Extraction Spec (v0.1)

> Put this file in the repo at `docs/spec/MIKROTIK_LOG_FORMAT.md`. It is based on real logs from `<log-archive>/2026/11/19/00/18.log` and `19.log` (v0.2).
> ⚠️ Real logs contain real subscriber names and IPs. **Anonymize them before committing as fixtures** (see §6).

## 1. Fields to extract (the "keep" list)

| # | Output field | Source in log | Example | Required |
|---|---|---|---|---|
| 1 | `event_time` | line start `Nov 19 00:17:04` | `2026-11-19T00:17:04+05:00` (see §4) | yes |
| 2 | `router` | syslog tag before `:` | `EXAMPLE-SITEA-R36` | yes |
| 3 | `pppoe_user` | `in:<pppoe-XXX>` → `XXX` | `mlkbz.pdgyr.pef.0gr.ce` | no (null if `in:` is not pppoe) |
| 4 | `src_ip` / `src_port` | the first `A:p->B:p` | `10.146.99.133` / `16335` | yes |
| 5 | `nat_ip` / `nat_port` | inside `NAT (... -> X:p)` | `203.0.113.63` / `16335` | yes |
| 6 | `dst_ip` / `dst_port` | the first `->B:p` | `198.51.100.2` / `53` | yes |
| 7 | `protocol` | `proto UDP` / `proto TCP (...)` | `UDP` | yes |
| 8 | `len` | `len 1428` (packet length, **not** bytes) | `1428` | yes |

The user asked for "source IP / NAT IP with port / destination IP". **Keep all three ports.** A CGNAT lookup is `nat_ip + nat_port + protocol + time`. Without ports, one public IP maps to hundreds of subscribers.

Also store these. They are cheap and help investigations:

| Field | Example | Why |
|---|---|---|
| `relay_host` | `SITE_ALPHA-CCR-0001` | 2nd token; the box that relayed the log |
| `in_interface` / `out_interface` | `pppoe-mlkbz...` / `UPLINK_VLAN_A` | when there is no pppoe name, the interface is the only subscriber hint |
| `tcp_flags` | `SYN`, `ACK,PSH`, `ACK,RST` | spec §5.3 says to keep them |
| `connection_state` | `new` | |
| `nat_type` | `snat` (later `dstnat`) | |
| `src_mac` | `F9:A6:07:BB:DB:89` | optional; present on some lines only |
| `packet_mark` | `icmp` | optional |
| `repeat_count` | `1`, `2`, `5` | see §3 |
| `raw_ref` | file + byte offset, or the raw line | evidence/replay (spec rule) |

## 2. Line grammar

```
<Mmm> <D> <HH:MM:SS> <relay_host> <router>: <body>
body := <router> <chain>: in:<IN> out:<OUT>, [packet-mark:<m> ]connection-state:<state>,<nat_type> [src-mac <MAC>, ]proto <PROTO>[ (<FLAGS>)], <SRC>:<SP>-><DST>:<DP>, NAT (<SRC>:<SP>-><NATIP>:<NATP>)-><DST>:<DP>, len <N>
      | message repeated <K> times: [ <body> ]
```

Reference regex. It passed on every sample line. Use it as a test oracle only; the Rust parser should be a token parser:
```
HEADER: ^([A-Z][a-z]{2} {1,2}\d{1,2} \d{2}:\d{2}:\d{2}) +(\S+) +([^\s:]+): (.*)$
REPEAT: ^message repeated (\d+) times: \[ ?(.*)\]$
BODY:   ^(\S+) (\S+): in:(<[^>]*>|\S+) out:([^,\s]+), (.*?)proto ([A-Z0-9]+)(?: \(([^)]*)\))?, ([\d.]+):(\d+)->([\d.]+):(\d+), NAT \(([\d.]+):(\d+)->([\d.]+):(\d+)\)->([\d.]+):(\d+), len (\d+)$
```

## 3. Things in this data that will break a naive parser

1. **Double spaces:** `RELAYNET  EXAMPLE-SITEB-R37`. Split on runs of spaces. Day-of-month is space-padded (`Nov  9`).
2. **Optional tokens:** `packet-mark:…` and `src-mac …` appear on some lines only, and their order can vary. Parse them as key/value, not by fixed position.
3. **pppoe name:** it is inside `<…>` (a dynamic interface). Strip `<>` and the `pppoe-` prefix. Names contain dots and hyphens (`mlkbz.pdgyr.pef.0gr.ce`, `ar-ciqym`). Not every line has one (`in:sfp-sfpplus1`, `in:XX-vlan-Input-1001`), so in that case `pppoe_user = null`. **Never drop the line because of this.**
4. **"message repeated N times: [ … ]":** this comes from the syslog server's repeat-suppression, not from MikroTik. Parse the inner message, set `repeat_count = N`, and keep the row. Do not drop it, and do not invent N fake rows. **Best fix:** turn suppression off on the collector (`$RepeatedMsgReduction off` in rsyslog). Suppression hides real events from evidence.
5. **Identical lines repeat** (the `00:17:04 R36` line appears several times). Each one is a separate real event. **Never deduplicate.**
6. **Out-of-order / late lines:** `18.log` (minute 18) contains events stamped `00:17:04`. Keep `event_time` (from the log) and `receive_time` (when it arrived) as separate fields. Windowing uses `event_time` with allowed lateness.
7. **Hairpin / loop lines (R59):** `in` and `out` are the same VLAN, src = NAT = dst = `203.0.113.89`, and the ports chain together (475→125→418→…). These are valid lines. Parse them and add the validation flag `hairpin`. Don't drop them.
8. **Destination can be private** (`192.168.184.243`). That is valid.
9. **TCP flags** are only present for TCP. UDP has none.
10. **Space inside the pppoe brackets:** `in:<pppoe-xanoxy.141 >`. The name ends at `>`, not at the first space. Trim whitespace, giving `xanoxy.141`. Store the raw interface string unchanged too.
11. **pppoe names vary a lot:** uppercase (`Glsgz`, `Es74-xb`), leading digits (`8359d`, `68bprl`), dots, hyphens. Keep the case exactly as-is. Do not lowercase, because it is evidence. Optionally add a lowercase copy for search.
12. **Subscriber IPs are not always RFC-private:** the R6 subscribers use `100.x` addresses (anonymized to `198.18.0.0/15` in fixtures), which is **outside** the official CGNAT range `100.64.0.0/10`. Never decide "private vs public" by IP range. The position in the log decides it: the first IP is the source, the IP inside `NAT (…->X)` is the public one.
13. **NAT pool:** R6 maps subscribers onto `203.0.113.192–200`, a small public pool. This is exactly why the search key is **NAT IP + NAT port + protocol + time**.
14. **Event time ahead of file:** `19.log` contains `00:20:00` events, while `18.log` contains `00:17:04`. Files are not strictly aligned to event time, and router clocks can be skewed in either direction. Bucket by `event_time`, and record `receive_time` and the source file/offset.
15. **Same flow logged several times** with different `len` values (`xanoxy.141`: 1278 and 110; `Es74-xb`: 1278, 1278, 109). These are separate packets. Keep every one.
16. **Not seen yet but expected:** ICMP lines have no ports (`proto ICMP (type 8, code 0)`), plus `dstnat`, IPv6, and non-`forward` chains. Unknown shapes go to **quarantine with a reason** and are never discarded.

17. **RouterOS topics in the header (real sample, 2026-11-21):** some routers log
    `<ip> firewall,info <router>: <router> forward: ...`. A collapsed repeat then reads
    `firewall,info message repeated N times: [ <router>: <router> forward: ...]`.
18. **Spaces in the `out:` interface name:** for example `out:uplink 1,`. The name ends at the comma.
19. **Optional `prio F->T` clause** between the NAT clause and `len`, for example `prio 7->0`.
20. **Non-router lines in the same file:** the log server's own OS messages, and a stray Ctrl-Z byte
    after a Windows file copy. These are quarantined and never parsed as NAT records.

## 4. Timestamp rules (decision needed)

- The log has **no year and no timezone** (RFC3164).
- **Year:** take it from the receive time / file path (`/2026/11/19/`). Handle the Dec 31 → Jan 1 rollover: if the event's month is more than one month ahead of the receive month, use year−1.
- **Timezone:** confirm the routers' clock timezone. It is probably PKT (UTC+5). Store `event_time_utc`, and keep the original string as well.
- **Better long-term:** configure the routers or collector to send RFC5424 with the full date and timezone.

## 5. Example: one line → one record

Input:
```
Nov 19 00:18:37 MikroTik-EX100-SITEC EXAMPLE-SITEC-R59: EXAMPLE-SITEC-R59 forward: in:<pppoe-xhhoc.cya> out:XX-vlan-Input-1001, connection-state:new,snat proto TCP (SYN), 10.4.15.112:63219->198.51.100.4:443, NAT (10.4.15.112:63219->203.0.113.88:63219)->198.51.100.4:443, len 52
```
Output:
```json
{
  "event_time_local": "2026-11-19T00:18:37",
  "router": "EXAMPLE-SITEC-R59",
  "relay_host": "MikroTik-EX100-SITEC",
  "pppoe_user": "xhhoc.cya",
  "in_interface": "pppoe-xhhoc.cya",
  "out_interface": "XX-vlan-Input-1001",
  "protocol": "TCP",
  "tcp_flags": "SYN",
  "src_ip": "10.4.15.112",  "src_port": 63219,
  "nat_ip": "203.0.113.88", "nat_port": 63219,
  "dst_ip": "198.51.100.4", "dst_port": 443,
  "connection_state": "new",
  "nat_type": "snat",
  "len": 52,
  "repeat_count": 1,
  "parse_status": "ok"
}
```

## 6. Fixtures

- Copy 200–500 real lines into `tests/fixtures/mikrotik/raw/`. Then **anonymize** them: replace pppoe names with `user001…`, keep IP structure but change real public IPs to documentation ranges (`203.0.113.x`, `198.51.100.x`), and change MACs. Use a deterministic mapping so the same input always maps to the same output.
- Include at least one of each case: UDP, TCP SYN / ACK,PSH / ACK,FIN / ACK,RST, a space inside `<pppoe-… >`, an uppercase pppoe name, a non-RFC1918 subscriber IP (100.x outside 100.64/10), a non-pppoe interface, packet-mark, src-mac present/absent, double space, repeated message, an identical duplicate, an out-of-order line, a hairpin line, and a private destination.
- Add malformed cases: truncated line, port 70000, bad IP, a missing `NAT (...)`, invalid UTF-8, an empty line.
