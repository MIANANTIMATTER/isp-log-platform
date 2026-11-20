<!-- Repository copy. Sample identifiers (IP addresses, router hostnames, PPPoE/subscriber name) were
     replaced with RFC 5737 / RFC 2544 reserved values (subscriber 100.x outside 100.64/10 -> 198.18.0.0/15) and placeholders on 2026-11-20. Structure and
     semantics are unchanged; line endings normalized to LF. -->


Phase 0 Kickoff Prompt — ISP Log Platform
Before you start: put the spec in the repo at docs/spec/ISP_Log_Platform_Spec_v1.0.md (a markdown copy is next to this file). Then paste everything below the line into your coding agent (Claude Code, Codex, etc.).

You are the lead engineer on a new, self-hosted ISP Log Management and CGNAT Search Platform. The full specification is at docs/spec/ISP_Log_Platform_Spec_v1.0.md. Read all of it before you do anything else. It is the source of truth. If this prompt and the spec disagree, follow the spec and tell me about the conflict.

What the system is (short version)
Routers (MikroTik first, then Cisco, Huawei and others) send syslog. → A collector (Vector) attaches trusted tenant_id/device_id based on the source. → Kafka acts as the durable buffer. → Rust parser workers use one adapter per vendor/format and normalize every record to a versioned Protobuf canonical event. Records that fail parsing go to quarantine. → Rust segment writers write time-windowed Parquet + Zstd files, with checksums and atomic publication, plus a sidecar index. → PostgreSQL holds the catalog and metadata only. → A Go API runs DataFusion/Arrow selective queries and serves a web UI with CSV export.

The main query is: public_ip + public_port + protocol + timestamp → which subscriber/private IP:port.

Hard rules (never violate)
Work only on Phase 0. Do not start Phase 1 until I approve it explicitly.
Never silently drop malformed, unsupported, repeated-looking or late records.
Never deduplicate by payload hash alone. Identical lines can be separate, real events.
PostgreSQL stores metadata and control-plane data only, never raw or high-volume events.
Always keep the raw evidence, or a durable reference to it, so records can be replayed.
Use bounded queues, batches, exports and concurrency everywhere. No unbounded anything.
Never expose incomplete segments as searchable.
Never add Elasticsearch, OpenSearch or ClickHouse.
Never claim throughput, SLAs or zero loss over UDP without end-to-end evidence.
Never commit secrets. Example configs use obvious placeholders.
Any architecture change needs an ADR first.
Do not create empty modules for future phases. Create only what Phase 0 needs, and keep the repo buildable.
Phase 0 scope: requirements freeze + repository foundation
Step 1: Inspect and report
Inspect the current repository and report its state: files, tooling, and anything already present. Then state the active phase, your scope, the files you plan to create, the risks, and the acceptance checks. Wait for my "go" before you write files.

Step 2: Repository skeleton
Create only what Phase 0 needs:

README.md                      # purpose, architecture diagram (text), phase status, how to run checks
docs/architecture/overview.md  # components, data flow, tenancy, failure model (from spec §3, §11)
docs/adr/                      # ADRs (see Step 3)
docs/schema/canonical-v1.md    # human-readable schema doc
docs/threat-model/threat-model.md
docs/capacity-plan.md
docs/open-questions.md
docs/phase-plan.md             # phases 0–4 with exit criteria, Phase 1 broken into small PR-sized steps
proto/canonical/v1/event.proto
configs/devices.example.yaml
configs/platform.example.yaml
tests/fixtures/mikrotik/       # raw .log inputs + expected .json canonical outputs
tests/fixtures/malformed/
.github/workflows/ci.yml (or equivalent)
CI must be reproducible and must at least: lint the proto (buf lint + buf breaking baseline), validate the example YAML configs against a JSON Schema, and check that every fixture has a matching expected output. If you need a minimal Rust workspace to prove the proto compiles (for example one crates/common crate using prost plus a test that loads the expected fixture JSON), that is allowed. Nothing more.

Step 3: ADRs
Write each ADR as Context / Decision / Alternatives / Consequences / Status. Mark open items as Proposed, never Accepted.

0001 Record architecture decisions
0002 Rust data plane, Go API
0003 Kafka as durable buffer (acks, replication, min.insync.replicas, idempotent producer, partition key, offset-commit-after-durable-write)
0004 Canonical schema in Protobuf + schema registry, with compatibility rules
0005 Parquet + Zstd storage, with path layout and catalog as the authority
0006 PostgreSQL is catalog/metadata only
0007 Segment window (configurable 1/5/15 min) and size-based rotation (256–512 MiB target, to be benchmarked)
0008 Event identity and idempotency (source identity + Kafka topic/partition/offset or ingest ID, never payload hash)
0009 Timestamp and timezone policy (source vs. receive time; missing year; ambiguous timestamps go to quarantine)
0010 Tenancy from trusted device identity only
0011 Late-event handling
0012 Sidecar index: open, to be benchmarked in Phase 2
0013 UI choice (HTMX vs. React): open
Step 4: Canonical schema v1
Define it from spec §5.2: field groups Identity, Time, Source, Classification, Network, NAT, Connection, Subscriber, Traffic, Provenance and Quality. For every field, give the type, required/optional, nullability, validation rule and an example. Requirements:

IPs must handle both IPv4 and IPv6. Use a single representation and justify it in the doc.
Ports must be 0–65535. Use enums for protocol, nat_type, event_type, parse_status and similar fields.
Include schema_version, parser_id and parser_version.
Include a bounded extensions map for unknown vendor fields.
packet_length is per packet. Keep it separate from flow bytes/packets.
Write down the compatibility and evolution rules: additive optional fields only, reserved tags, no tag reuse.
Step 5: MikroTik fixtures
Use this real sample (spec §5.3):

in:<pppoe-subscriber01> out:ether4, connection-state:new,snat proto UDP, 198.18.173.17:57144->198.51.100.1:443, NAT (198.18.173.17:57144->203.0.113.197:57144)->198.51.100.1:443, len 1280
Expected mapping: event_type=nat_translation, vendor=mikrotik, input_interface=pppoe-subscriber01, output_interface=ether4, connection_state=new, nat_type=snat, protocol=UDP, private=198.18.173.17:57144, public=203.0.113.197:57144, destination=198.51.100.1:443, packet_length=1280. The device hostname (e.g. EXAMPLE-BRAS-R2) comes from device inventory, not from the payload.

Build these fixtures:

Valid: UDP snat; TCP with flags (SYN, ACK/FIN, ACK/RST); dstnat if MikroTik emits it; full syslog envelope (RFC3164 and RFC5424 headers); IPv6 if applicable.
Edge: two identical lines that must produce two events; a late-arriving record; a timestamp with no year; a timestamp with no timezone.
Malformed (each one goes to quarantine with a reason): truncated line, bad delimiters, port 70000, invalid IP, invalid UTF-8, oversized message, empty message, an unknown vendor format.
Mark clearly which fixtures are synthetic and which are real. Do not invent vendor syntax for Cisco or Huawei. List them as missing instead.

Step 6: Config examples
devices.example.yaml must cover: device_id, tenant_id, hostname, source IPs / cert identity, vendor/model/firmware, parser_id/version, transport and ports, timezone/timestamp policy, enabled, config_version. Use the example topology from the spec: 1 tenant, 4 routers, ~400 users each, mixed vendors.

platform.example.yaml must cover: segment window, file size target, Zstd level, queue bounds, Kafka settings, retention, and storage paths.

Write a JSON Schema for both files.

Step 7: Capacity plan and open questions
Capacity: the spec is inconsistent. The cover and §6.2 say 2 GB/min ≈ 33.33 MB/s, but the §2 table says 4 GB/min and its derived numbers don't add up (for example, 4,000 MB ÷ 60 is 66.67 MB/s, not 70.33). Recompute both scenarios correctly in decimal units: per second, hour, day, 30 days, 90 days, and year. Recompute the compression table for each. Write out the full storage formula from §13.1. Flag this inconsistency as decision D-02 for me to confirm. Define how we will measure average, busy-hour and burst MB/s and EPS, and the event-size distribution.
Open questions: cover D-01 through D-10 from the spec, plus anything else you find. For each, say who must answer, what is blocked until it's answered, and a proposed default.
Missing inputs: list the vendor samples and measurements I still need to collect.
Step 8: Threat model
Write a short STRIDE-style threat model covering: device ingress (UDP spoofing, oversized messages, parser DoS), Kafka, storage, the catalog, the API/UI (auth, tenant isolation, CSRF/XSS, CSV formula injection, path traversal), exports, and audit. Map each threat to a control from spec §10.

Explicitly OUT of scope for Phase 0
No Kafka/Vector deployment, no parser implementation beyond fixtures, no segment writer, no Go API, no UI, no Ansible/systemd.

How to report when done
List every file created, with a one-line purpose for each.
Paste the output of all CI/lint/test commands, run locally.
Show the Phase 0 exit-criteria table from spec §15 with pass/fail per item and the evidence.
List the decisions you need from me, numbered, with your recommended default for each.
Propose the Phase 1 breakdown as small PR-sized steps, each with its own acceptance test. Then stop and wait for my approval.
