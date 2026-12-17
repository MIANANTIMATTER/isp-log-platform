# ADR 0033: BNG NAT log parser

- **Status:** Accepted (owner, 9 Dec 2026). Built in parts B1 to B3; reconfirmed on the pilot with real BNG traffic
- **Date:** 2026-12-09
- **Decided by:** the owner, 9 Dec 2026 (decisions 1 to 5 below)
- **Related:** ADR 0010 (device identity and trust), ADR 0016 (schema v1, NAT session records), ADR 0023
  (quarantine store), ADR 0030 (`isp-search`), ADR 0031 (roles), D-11 (identity by the tag), D-14 (who sees
  subscriber names), D-41 (BNG IPv6, for the network team)
- **Changes (when built):** `parser-core` (MSGID and structured data passed to parsers; the per-device identity
  field), `inventory`, a new `parser-bng` crate, `search-core` (session intervals), the worker's per-vendor
  counters, an `isp-monitor` rule, fixtures, the pipeline gate

## Context

Until now only MikroTik lines were parsed; a BNG line was quarantined (`UNKNOWN_DEVICE`, `DEVICE_DISABLED`,
`NO_PARSER` or `DEVICE_IDENTITY_MISMATCH`), stored with its raw bytes, counted and alerted on, never dropped.

The BNG writes RFC 5424 lines. By field names only:

```
<PRI>1 ISO-UTC-time HOSTNAME NAT PROCID SADD|SDEL [nsess TRIG PROTO SSUBIX IATYP USERNAME ISADDR IDADDR ISPORT
IDPORT XATYP XSADDR XDADDR XSPORT XDPORT] time='YYYY-MM-DD HH:MM:SS'
```

One real sample (9 Dec 2026, one device, read in place outside the repository, counts only) showed:

- the APP-NAME is always `NAT`, so it cannot tell two BNGs apart; the HOSTNAME can;
- the header time is UTC; the `time='…'` field has no zone and is the device's local time;
- SADD and SDEL of one session carry the same header time: **both are written when the session closes**. SADD's
  `time` field is the session's start and SDEL's is its end;
- ICMP sessions have destination ports 0; all addresses were IPv4; inside addresses were in 100.64.0.0/10;
  usernames held dots, capitals and digits;
- a truncated line, a line from another application and a line with no syslog header were in the same file.

## Decision

1. **Identity by HOSTNAME, for BNG only (owner, 9 Dec 2026).** A device gets an identity field,
   `identity.reported_name_field`: `tag` (the default: the tag or APP-NAME, as D-11 decided for MikroTik) or
   `hostname`. BNG devices use `hostname`. Devices that share a source address use the same field, so a
   record's names can match only one way; archive and audit lookups, which have no sender address, try both
   fields and match nothing when the tag and the hostname name two different devices.
   - **This overrides D-11 for BNG only.** MikroTik is still identified by the router name in the tag.
   - **The source IP is still checked**, as for every device (ADR 0010): the hostname only chooses among the
     devices behind a known source; an unknown source is `UNKNOWN_DEVICE` whatever it reports, and a hostname that
     does not match is `DEVICE_IDENTITY_MISMATCH`.
   - The hostname is used for the lookup only. It is not stored as a field (field 26 stays reserved).
2. **Time (owner, 9 Dec 2026).**
   - `event_time_utc` is the header time (UTC, when the device wrote the line). The lateness and clock-skew checks
     compare it with the receive time, so a long session's SADD, written at close, is not taken for a late line.
   - `session_start_utc` (SADD) and `session_end_utc` (SDEL) come from the `time` field, read in the device's
     configured time zone. No zone configured: quarantined, as for any zoneless time. A repeated local hour:
     `AMBIGUOUS_TIMESTAMP`; a skipped local hour: `INVALID_TIMESTAMP`.
   - **Cross-check:** if an SDEL's end differs from its header time by more than 5 minutes, or an SADD's start is
     more than 5 minutes after its header time, the line is quarantined as `INVALID_TIMESTAMP`. A wrong zone then
     quarantines that device's lines and raises the alerts, instead of storing wrong times.
3. **Sessions are paired at search time, not at ingest.** Each SADD and SDEL is stored as its own `NAT_SESSION`
   record (`CREATE` with a start, `DELETE` with an end), so the parsers stay stateless and nothing changes in Kafka,
   the checkpoints or exactly-once. A search pairs them by the full address and port tuple and by time order, not
   arrival order. An SDEL with no SADD is an interval with an unknown start; an SADD with no SDEL is never treated
   as ended (ADR 0016). The vendor logs no session id, so `session_id` stays unset.
   - **Field mapping:** `source_ip`/`private_ip` = ISADDR, `source_port`/`private_port` = ISPORT, `destination_ip`
     = IDADDR, `destination_port` = IDPORT, `public_ip` = XSADDR, `public_port` = XSPORT, `protocol` = PROTO (6
     TCP, 17 UDP, 1 ICMP), `nat_type` SNAT, `vendor_event_code` = the MSGID. Extensions: `bng.trig`, `bng.ssubix`,
     `bng.time_zone` (the zone the session time was read in), and `bng.xdaddr`/`bng.xdport` only when the
     translated destination differs from the original.
   - **ICMP:** schema v1 has no ports on ICMP records. The BNG writes the ICMP query id in the inside and outside
     source ports and 0 in the destination ports; the ids are kept as `bng.icmp_inside_id` and
     `bng.icmp_outside_id`. An ICMP session is therefore found by public IP, protocol and time, not by port.
   - **Not set:** `VALIDATION_FLAG_TIMEZONE_FROM_DEVICE_CONFIG`, because the schema ties it to the header time,
     which carries its own offset (`bng.time_zone` records the zone instead).
   - **A session can be written long after it started (owner, 9 Dec 2026).** A lookup at time T must therefore read
     rows written up to **T + a maximum session length**, not only T ± the tolerance. **The owner set it to 24 hours
     by default (11 Dec 2026)**, configurable as `search.max_session_hours` up to 7 days (part 2.3b1).
     - **What it costs:** session records are read from T ± (tolerance + 24 h + 5 min), about 580 five-minute
       windows per tenant and writer shard, cut down by the catalog's public-IP ranges.
     - **What a longer session misses:** a session longer than 24 hours is still found, with its start or end
       unknown. One longer than about 48 hours that spans T has neither record in that window, and is missed.
4. **IPv6 is flagged, not parsed (owner, 9 Dec 2026).** A line whose address type is not IPv4 is quarantined as
   `UNSUPPORTED_FORMAT`, stored and counted per vendor, until a real sample shows how the BNG writes IPv6 (D-41,
   a question for the network team). Its syntax is not guessed.
5. **USERNAME is personal data (owner, 9 Dec 2026).** It is stored in `subscriber_ref` with the source
   `SUBSCRIBER_REF_SOURCE_BNG_USERNAME`, because "who had public IP X port Y at time T" needs it.
   - **Only investigators see it, and viewers do not see it even masked, until the owner decides.** This differs
     from D-14, where the viewer sees masked PPPoE usernames: the BNG username is stricter.
   - It appears in no list, export, log, metric label, alert or rejection detail; tests check this. 2.4c enforces
     the role rule in its authorization matrix. The raw line (`raw_message` and the quarantine store) also holds
     it, so the same rule covers raw lines.
6. **Unparsed lines** go to quarantine with a reason (ADR 0023), never dropped and never a crash. The worker counts
   records per vendor and outcome (`isp_worker_vendor_records_total{vendor,outcome}`), and unparsed records per
   vendor and reason (`isp_worker_vendor_quarantine_reason_total{vendor,reason}`). The `isp-monitor` check
   `vendor_unparsed` alerts when one vendor's quarantined share in a window passes a threshold (shipped: above 20%
   in 5 minutes, at least 100 records, for 5 minutes; to be tuned on the pilot). `QuarantineSpike` suppresses it
   while the overall share is high, so it speaks when one vendor fails while the others keep the total low.
7. **Pairing at search time is `search_core::sessions` (B2).** It follows decision 3: the full tuple and the ICMP
   query ids as the key, session-time order, a `DELETE` paired with the latest unpaired `CREATE` at or before it,
   exact duplicates merged with every record id kept, and an unknown bound matched as unbounded. A session record
   with no session time is kept with both bounds unknown and counted, never dropped.

## The real sample, measured (B2, 10 Dec 2026, counts only)

`isp-parse --measure --vendor bng --strip-cr` on the one sample (read in place, nothing kept):

- 42 lines, 41 ending in CR LF (a copy through Windows). Without `--strip-cr` every line is `MALFORMED_SYNTAX`.
- 39 parsed, 3 quarantined (2 `MISSING_SYSLOG_HEADER`, 1 `TRUNCATED_MESSAGE`). Their masked shapes are lines cut or
  split in the copy: one ends inside its structured data, two start without a whole header. A fresh export
  should show whether they exist on the server.
- TCP 20, UDP 17, ICMP 2. No IPv6, no other protocol, no `INVALID_TIMESTAMP` with the zone `Asia/Karachi`.
- Every SDEL's time field is within 1 s of its header time; every SADD's is 2 s to 5 min before it, as expected
  for a start written at close. All 39 events carry a username.

## Proven in the pipeline gate (B3, 10 Dec 2026)

The scenario "golden fixtures end to end" (`make test-pipeline`, a CI gate) sends the 24 fictional BNG lines from
the BNG's own address through rsyslog, the forward, Kafka, the worker, the segment writer and the catalog, with
their times moved to the run's clock. It checks exactly: 10 events and 14 quarantined records by reason (the
worker's BNG counters equal the golden files), 10 `nat_session` rows in the segments, 5 with a session start and
5 with a session end, and, as for every fixture, one output per archive line and every row byte-exact against the
archive. Nothing is lost.

**The forward had to change first.** The first B3 run quarantined all 24 lines as `MISSING_SYSLOG_HEADER`: the
forward rebuilt every line in rsyslog's traditional file format, which drops the MSGID and the structured data,
so no BNG session field reached the worker. The forward now sends RFC 5424 lines as received and every other
line exactly as before (ADR 0020, decision 11), and the test archive does the same. The one RFC 5424 MikroTik
fixture now parses as its golden file expects instead of being quarantined; no RFC 3164 line changed.

## The real file's header shapes (B3, 10 Dec 2026, counts only)

One flat export of about 1 GB with mixed devices, read in place and streamed, no value recorded. It is not the
per-minute archive, so it is not used for the byte-exact check.

| Device type | Lines | Header shape |
|---|---:|---|
| BNG | 3,222,465 | 100% RFC 5424 with its `<PRI>` (`<PRI>1 <ISO time>`); all times end in `Z`, 95% with 3 fraction digits, 5% with 2 |
| MikroTik | 182,694 | 89.7% `<PRI>` followed by a traditional header; 10.3% bare RouterOS topic lines with no syslog header |
| Other | 124 | 100% `<PRI>` followed by a traditional header |

No line ends in CR. Every line keeps the `<PRI>` its device sent, and MikroTik lines keep their RFC 3164 header:
of the three candidate archive templates only "as received" (`%rawmsg%`) gives that, since the traditional format
drops the `<PRI>` and `RSYSLOG_SyslogProtocol23Format` would rewrite MikroTik lines in RFC 5424 form. The export
may not have been written by the archive's template. **The forward's `%rawmsg%` for RFC 5424 lines is therefore
UNCONFIRMED** (owner, 10 Dec 2026: the working choice, with no production rsyslog server to check); the pilot-day
check in `docs/runbooks/deploy.md` decides it.

## Not proven

- **Real throughput.** BNG traffic at production rates has not been measured: the gate sends 24 lines. In the
  real export, BNG lines outnumber MikroTik lines about 18 to 1 (counts above, not a rate); D-02's sizing covers
  MikroTik only.
- **The production archive template for RFC 5424 lines.** The forward sends them as received; that equals the
  archive only if the archive also stores them as received. UNCONFIRMED: it rests on the header shapes of two
  exports (`bng.txt`, `test.log`), not the archive; proven only by the pilot-day BNG line check
  (`docs/runbooks/deploy.md`, section 3).
- **Other vendors.** Cisco and Huawei have no parser and no sample.
- **IPv6.** Not seen in the sample. IPv6 lines are quarantined as `UNSUPPORTED_FORMAT` and counted per vendor
  until a real sample shows the format (D-41).
- **The maximum session length** for search (2.3b, not decided). The sample's SADD lines were written 2 s to 5 min
  after their session started; real sessions can be much longer.
- **The format beyond one sample.** 42 lines of one device and one firmware: other firmware, port-block messages
  and a busy hour are not seen. Three lines of the sample were cut or split, apparently in the copy.
- **USERNAME access.** Investigators only (decision 5) is in the role table since 2.4c1 (ADR 0031: `subscriber.data`
  and `raw_lines` are the investigator's only). Each endpoint that could answer with it applies it as it is built
  (search 2.6, export 2.7, live logs 2.9c, quarantine samples 2.9d).

## Consequences

- Adding a vendor still means a crate that implements the `Parser` trait, registered where parsers are
  registered (the worker and `isp-parse`), with inventory entries, fixtures and fuzzing. Parsers now also receive
  the RFC 5424 MSGID, the structured data and the device's time zone.
- The inventory gains a per-device identity field. Its default keeps every existing device unchanged.
- **For every vendor:** an RFC 5424 record that ends inside its structured data is now `TRUNCATED_MESSAGE`,
  attributed to its device, instead of `MISSING_SYSLOG_HEADER`; and an RFC 5424 record with structured data but
  no message is read (RFC 5424 allows it) and left to the vendor parser.
- The fuzz target `parse_record` sends `NAT`-tagged lines to the BNG parser and the rest to MikroTik, so both are
  fuzzed in the same time budget; its corpus is seeded from every fixture.
