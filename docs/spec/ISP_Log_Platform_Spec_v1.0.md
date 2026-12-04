<!-- Repository copy. Sample identifiers (IP addresses, router hostnames, PPPoE/subscriber name) were
     replaced with RFC 5737 / RFC 2544 reserved values (subscriber 100.x outside 100.64/10 -> 198.18.0.0/15) and placeholders on 2026-11-20. Structure and
     semantics are unchanged; line endings normalized to LF. -->

> **Repository note (4 Dec 2026, Phase 2 part 2.0a).** The mentions of Prometheus and Grafana in sections 3, 12
> and 14 are superseded by the owner's decision (25 Nov and 2 Dec 2026, ADR 0022): no Prometheus, Alertmanager,
> Grafana or exporters. Monitoring is `isp-monitor`, and every chart, status page and alert view is our own UI. The
> owner's text below is otherwise unchanged.


SOFTWARE ARCHITECTURE &
IMPLEMENTATION SPECIFICATION

ISP Log Management, Multi-Vendor Normalization,
Compressed Storage & CGNAT Search Platform

**Codex-ready phased engineering handoff
**Version 1.0 | 19 November 2026
Self-hosted on ISP-owned infrastructure
Status: implementation baseline; capacity and SLAs require validation

Document control Value

Source baseline ISP Syslog Collection, Compression, Retention and Search Platform SRS v1.0 (13 Nov 2026)

Confirmed raw input 2 GB/minute before compression ≈ 33.33 MB/s

Working assumptions Continuous syslog/text arrival; 90-day retention is a planning assumption

Primary use case CGNAT lookup by public IP + public port + protocol + timestamp

Core design Vendor parsers → canonical schema → Parquet/Zstd → index/catalog → selective search
Important: this is not a final hardware bill of materials or a throughput guarantee. Final capacity must be proven by end-to-end tests on actual hardware and representative logs.

1. Executive summary
Build a self-hosted ISP log management platform with Graylog-like collection and investigation capabilities, optimized for CGNAT/NAT translation searches. Routers from MikroTik, Cisco, Huawei and other vendors may emit different syntax, delimiters, field names and timestamps. Each supported format must have its own parser adapter. Valid records are normalized into one versioned canonical schema.

Normalized records are written to time-partitioned Parquet segments compressed with Zstandard. A catalog and rebuildable lookup index narrow searches to candidate files and row groups. Apache DataFusion/Arrow is the candidate query engine. PostgreSQL stores metadata and control-plane data only, never the high-volume raw event stream.

1.1 Scope and exclusions
Collect syslog and network events from ISP routers and servers.

Identify device and tenant from trusted configuration/source identity.

Parse vendor-specific formats into one common schema; preserve unparsed records.

Durably buffer, normalize, segment, compress, index, search and export authorized results.

Provide authentication, authorization, audit, metrics, retention and recovery.

Not an ISP billing/CRM/RADIUS replacement; no public cloud dependency for core ingest/storage.

Do not promise 3--7 GB/s on initial deployment; this remains a future scale-out target.

1.2 Non-negotiable principles
No silent event loss; reconcile counts across pipeline stages.

Preserve raw evidence or a durable raw reference for reprocessing.

Never decompress/recompress the entire historical file for each query.

Use bounded queues, backpressure, idempotent processing and atomic segment publication.

Keep data plane, storage, query/control plane and UI independently scalable.

Security, observability and recovery are Phase 1 requirements.

2. Workload and capacity baseline
Measure Planning value Basis

Raw input 4 GB/min User-confirmed, before compression

Average raw throughput ≈70.33 MB/s 4,000 MB ÷ 60

Raw per hour 240 GB Continuous arrival

Raw per day 6 TB 24 hours

Raw per 30 days 120.4 TB Decimal units

Raw per 90 days 400.2 TB Before compression

Raw per year ≈2.05 PB 365 days
Assumes continuous 24/7 input. If 4 GB/min is peak rather than average, revise the model. Measure both MB/s and events/second (EPS), event-size distribution, busy-hour rate and burst rate.

2.1 Compression scenarios (illustrative only)
Ratio Compressed/day Compressed/90 days

3:1 960 GB 86.4 TB

5:1 576 GB 51.84 TB

10:1 288 GB 25.92 TB

20:1 144 GB 12.96 TB

30:1 96 GB 8.64 TB
Do not assume any ratio. Benchmark raw archive, normalized Parquet, indexes, Kafka backlog, replication, temporary compaction space and backup copies separately.

2.2 Working assumptions and open measurements
Item Current assumption / decision

Ingress Live syslog; TCP/TLS preferred; UDP only if device cannot use TCP

Format Text/syslog with vendor-specific syntax

Retention 90 days for planning; owner approval required

Segment window Configurable 1/5/15 minutes; test 5-minute logical window

Peak/EPS Not yet measured

Search SLA Seconds for indexed lookups; numeric p95/p99 target TBD

RPO/RTO Must be agreed before production

Topology Self-hosted; one host is development/pilot only, not HA
Example topology: one ISP client has four routers with about 400 users each (1,600 users). Each router may emit a different format. Device identity and tenant ownership are attached at ingress. All records share one logical tenant dataset, but physical files are split into manageable segments.

3. Logical architecture
NETWORK DEVICES: MikroTik / Cisco / Huawei / other

| Syslog TCP/TLS preferred; UDP only where required

v

COLLECTOR / INGRESS GATEWAY (Vector evaluated)

| trusted device + tenant + receive timestamp

v

DURABLE BUFFER (Kafka; replicated in production)

|

+--> raw-event preservation / replay reference

v

RUST PARSER WORKERS

vendor detection -> vendor adapter -> validation -> normalization

| |

| +--> quarantine/unparsed stream

v

NORMALIZED EVENT STREAM (versioned Protobuf contract)

v

RUST SEGMENT WRITERS

event-time window -> bounded sort/batch -> Parquet + Zstd

|

+--> finalized files + checksums

+--> sidecar lookup indexes

+--> PostgreSQL catalog

v

SEARCH API (Go) + DataFusion/Arrow selective query

v

WEB UI / API / CSV EXPORT

OPERATIONS: Prometheus | Grafana (Phase 2) | OpenTelemetry

JSON logs | Linux/systemd | Ansible

Component Responsibility Baseline

Collector Receive syslog, Vector evaluated; identify source, rsyslog/syslog-ng alternatives validate envelope,
forward

Kafka Durable decoupling, 3-node production starting burst absorption, cluster; dev may use one replay

Rust workers Vendor parsing, Independent parser adapters; normalization, bounded async/batch validation, quarantine

Schema Versioned canonical Protocol Buffers + schema registry contract

Storage Compressed normalized Parquet + Zstandard historical events

Catalog/index Locate candidate PostgreSQL metadata + benchmarked segments and track sidecar integrity

Query Selective columnar DataFusion + Arrow candidate reads

API/UI Auth, search, export, Go API; HTMX or React/TypeScript admin UI

Observability Metrics, traces, Prometheus/Grafana/OpenTelemetry structured logs
3.1 Deployment topology
The SRS proposes a provisional starting topology: two collectors, three Kafka brokers, two segment writers/storage nodes and one Search/API + PostgreSQL node. This is not validated sizing. Actual topology must be based on 33.33 MB/s average raw input, bursts, replication, storage layout, network and query concurrency. One physical host or one Kafka broker is a single failure domain, not HA.

3.2 Tenancy
Every event and segment carries tenant_id from day one.

Map device source address/certificate/configuration to tenant_id; never trust tenant_id in an untrusted payload.

Enforce tenant boundaries in API, catalog queries, exports and file access.

Device inventory is the source of truth for vendor, model, parser and enabled state.

4. Ingestion and device onboarding
Accept syslog over TCP; support UDP only where required.

Prefer TLS and mTLS where supported. UDP has no inherent delivery guarantee or confidentiality; isolate it and document residual risk.

Firewall allowlist only configured source devices and ports.

Attach trusted tenant_id, device_id, source address, receive_time, collector_id and transport metadata.

Do not block collector receive loops on disk/database operations.

Expose received, accepted, rejected and broker-acknowledged counters.

4.1 Device inventory fields
Field Purpose

device_id / tenant_id Stable source identity and ownership boundary

hostname / display name Operator identity

source IPs / certificate identity Trusted source mapping

vendor / model / firmware Parser selection and compatibility

parser_id / parser_version Adapter selection

transport / allowed ports Ingress policy

timezone / timestamp policy Correct event-time interpretation

enabled / config_version Controlled activation and audit
Adding or disabling a device must be possible through validated configuration/database changes and controlled reload, without code changes. Configuration must be backed up/versioned and validated before activation.

4.2 Acknowledgement and Kafka
Do not report durable acceptance until the configured broker acknowledgement succeeds.

Document replication factor, min.insync.replicas, producer acks, idempotence, unclean leader election, retention and consumer offset strategy.

Partition with a stable key that balances load; avoid a single hot router partition unless ordering requires it.

Commit offsets only after downstream data is durably accounted for; make replay safe.

Size Kafka retention for outage/backlog absorption and recovery rate; do not put multi-GB files in one Kafka message.

5. Multi-vendor parsing and canonical schema
5.1 Parser architecture
Trusted device identity

-> parser registry (vendor + model + format/version)

-> vendor adapter (MikroTik / Cisco / Huawei / ...)

-> typed intermediate representation

-> shared validation + normalization

-> canonical event (schema_version)

-> normalized stream -> segment writer

Parse/validation failure:

-> unparsed/quarantine stream with original payload,

source metadata, parser version and failure reason

Each vendor adapter handles its own delimiters, token positions, key/value syntax, NAT expressions and timestamp conventions. Avoid one giant regex or a universal parser that assumes all vendors share syntax. Shared validation/normalization follows adapter extraction.

5.2 Proposed canonical event v1
Field group Proposed fields Rules

Identity tenant_id, event_id, Required; event_id must schema_version not collapse legitimate repeated records

Time event_time_utc, Preserve source and source_timestamp, ingestion time source_timezone, separately receive_time_utc

Source device_id, hostname, Trusted device context vendor, model,
source_address,
collector_id

Classification event_type, Versioned event event_category, taxonomy vendor_event_code,
parser_id/version

Network protocol, IPv4/IPv6; validate source_ip/port, ports destination_ip/port

NAT nat_type, Core CGNAT lookup private_ip/port, fields public_ip/port,
translation_direction

Connection connection_state, Optional vendor details tcp_flags,
input_interface,
output_interface

Subscriber subscriber_ref, Only if source provides username/interface it and policy allows

Traffic packet_length, bytes, Do not confuse packet packets length with flow counters

Provenance raw_message or Preserve raw_archive_ref, source evidence/replay sequence/offset reference

Quality parse_status, Data-quality diagnosis validation_flags,
warnings
5.3 Supplied MikroTik example mapping
Raw sample contains:

in:<pppoe-subscriber01> out:ether4, connection-state:new,snat proto UDP,

198.18.173.17:57144->198.51.100.1:443,

NAT (198.18.173.17:57144->203.0.113.197:57144)->198.51.100.1:443, len 1280

Normalized:

event_type = nat_translation

vendor = mikrotik

device_hostname = EXAMPLE-BRAS-R2

router_name = EXAMPLE-BRAS-R6 (if confirmed/configured)

input_interface = pppoe-subscriber01

output_interface = ether4

connection_state = new

nat_type = snat

protocol = UDP

private_ip:port = 198.18.173.17:57144

public_ip:port = 203.0.113.197:57144

destination = 198.51.100.1:443

packet_length = 1280

Preserve TCP flags such as SYN, ACK/FIN and ACK/RST. Do not deduplicate repeated-looking lines: they may be distinct events. Identical content alone is not proof of duplicate delivery.

5.4 Parser safety and evolution
Golden fixtures for every supported vendor/model/firmware/log family.

Test timestamp formats/timezones; quarantine ambiguous timestamps rather than silently guessing.

Validate IP family, ports 0--65535, protocol mapping and numeric bounds.

Preserve unknown vendor values in bounded extensions or raw reference.

Unit, property and fuzz tests for malformed delimiters, truncation, oversized fields, invalid UTF-8 and adversarial payloads.

Bound message size, allocations and parser execution; avoid catastrophic regex backtracking.

Use Protobuf + schema registry; additive optional changes preferred; maintain compatibility and migration rules.

Keep raw input so old data can be reprocessed with newer parsers/schema.

6. Storage, segmenting and compression
6.1 Data representations
Representation Purpose Policy

Raw archive Original Immutable; separate evidence/reprocessing retention/access policy

Normalized Parquet Search and analytics Typed columns, event-time sorted within bounded segment

Sidecar index Prune files/row groups Rebuildable from for IP/port/time Parquet; versioned/checksummed

PostgreSQL catalog Metadata and control No high-volume raw plane events

Kafka Short/medium-term Retention tied to durable buffer/replay outage/recovery objective
6.2 Time windows and file sizing
The SRS v1.0 specifies sorted compressed 15-minute event-time segments. The current product discussion considers 1- or 5-minute windows. Make the interval configurable (1/5/15 minutes) and benchmark. Proposed experiment: 5-minute logical windows with size-based physical rotation. At 2 GB/minute, five minutes represents about 10 GB raw input; do not create one 10 GB file.

Benchmark a starting target around 256--512 MiB per finalized compressed Parquet file. This is a tuning range, not a guarantee. Avoid tiny-file explosion and multi-GB files. Use writer shards to scale file creation.

data/tenant=<tenant>/event_type=nat_translation/

year=YYYY/month=MM/day=DD/hour=HH/window_start=YYYYMMDDTHHmm/

part-<writer>-<sequence>.parquet

index-<writer>-<sequence>.idx

raw/tenant=<tenant>/device=<device>/date=YYYY-MM-DD/...

quarantine/tenant=<tenant>/date=YYYY-MM-DD/...

The catalog is authoritative; paths are not the only identity. Keep storage URI abstractions so local disk can later be replaced by distributed/object storage.

6.3 Parquet/Zstd rules
Choose Zstd level by measuring ratio, CPU, write throughput and query decompression cost.

Benchmark Parquet row-group/page sizes and sort order; do not assume one layout is optimal.

Use column pruning, row-group statistics and catalog pruning.

Do not rely on min/max statistics alone for selective IP/port queries.

Store codec/level, schema, row count, time bounds, size, writer/parser versions and checksum in metadata.

6.4 Safe segment publication
Write to unique temporary/in-progress path; incomplete files are never searchable.

Finish writer, flush and fsync where supported; validate Parquet readability, row count and time bounds.

Calculate cryptographic checksum (SHA-256 or approved stronger hash).

Atomically rename/publish on same filesystem or use equivalent object-store commit protocol.

Commit catalog and index metadata; mark searchable only after all required artifacts are finalized.

On restart, reconcile temp files, orphan files, missing indexes and catalog records.

6.5 Late events and retention
Define allowed lateness. Either keep a bounded window open, write correction segments or route late records to late-data segments. Never silently discard late events. Search must include corrections without duplicate exports. Retention is configurable; 90 days is a planning assumption pending approval. Raw archive, normalized data, indexes, Kafka, audit and backups may have separate policies. Deletion must consistently expire data, indexes and catalog references.

7. Search and lookup design
7.1 Primary CGNAT query
Primary lookup: public_ip + public_port + protocol + timestamp or bounded time range. Time tolerance must be explicit/configurable; never silently broaden the requested time range.

7.2 Query execution path
Authenticate and resolve tenant from server-side identity.

Validate IP family, port, protocol and permitted time range.

Use PostgreSQL catalog to prune tenant/time/event-type candidate segments.

Use IP range metadata, Parquet statistics and a benchmarked sidecar index to narrow candidate row groups.

Use DataFusion/Arrow to selectively read required columns/row groups and apply exact filters.

Return matching event, router/device, customer/interface, private/public endpoints, destination and timestamp where present.

Audit actor, tenant, criteria, outcome, result count, request ID and export ID.

7.3 Index strategy
Layer Contents Purpose

PostgreSQL segments tenant, time range, Tenant/time pruning and URI, count, size, lifecycle checksum, schema,
status

IP metadata address family, IP Coarse IP pruning range/prefix/min-max

Sidecar index public IP+port+protocol Fast candidate and time → discovery file/row-group
reference

Parquet statistics column min/max/null Skip irrelevant row count, row-group groups metadata
The sidecar structure (sorted sparse index, hash structure, B-tree-like design or other) is an open engineering decision. Benchmark on actual cardinality and query distribution. It must be rebuildable from Parquet; it is not the evidence store.

7.4 Additional search and exports
Additional filters: private IP/port, destination, TCP flags, protocol, customer/interface, router/device, vendor, tenant, event type and time range.

Pagination, query timeout/cancellation, result limits and per-user concurrency limits.

Stream CSV or use bounded export jobs; never load unbounded results into API memory.

Escape spreadsheet formula-leading cells (=, +, - and @) in CSV output.

Audit export creation, download, cancellation, expiry and failure.

8. PostgreSQL metadata catalog
Entity Key purpose

tenants tenant_id, status, retention policy, config version

devices device_id, tenant_id, source identity, vendor/model, parser, enabled

parser_versions parser ID, vendor/format version, release and activation state

segments segment ID, tenant, event type, schema, time bounds, URI, count, size, checksum, codec, status

segment_ip_ranges segment IP metadata for pruning

users/roles Identity references, role and tenant assignments

search_audit Actor, time, tenant, criteria, result count, outcome, request/export ID

exports Owner, query, status, expiry, file reference and checksum

retention_jobs Policy, execution, deletion counts and errors
Do not store raw NAT event payloads in PostgreSQL.

Use migrations, least-privilege DB roles, TLS between hosts and encrypted backups.

Batch segment/catalog updates; avoid one database write per event.

Test query plans, indexes and restore procedures.

9. API and user interface
Go API handles authentication, authorization, device inventory, parser config, search, export lifecycle, health/readiness and audit.

Initial UI: login, CGNAT lookup form, advanced filters, paginated results, CSV export, device/parser health and audit view.

Keep UI separate from ingestion; choose small HTMX/server-rendered HTML or React + TypeScript.

Use request timeouts, concurrency limits, streaming responses and structured logs.

10. Security specification
10.1 Network and transport
Separate device-ingress, broker/data-plane, storage, management and user/API network zones.

Firewall allowlist only approved device sources and service-to-service paths.

Expose UI/API only to approved management networks or authenticated reverse proxy/VPN.

TLS 1.2 minimum; prefer TLS 1.3. Use mTLS for device/service identity where practical.

UDP is not encrypted/reliable by itself; isolate it and document risk.

Disable unused ports, default accounts and unnecessary services.

10.2 Identity and access
Require authentication for every search, export and administrative action; deny by default.

Enforce tenant and role authorization server-side for every API, catalog and file operation.

Suggested roles: viewer/searcher, investigator/exporter, device administrator, platform administrator, auditor.

Hash passwords with Argon2id using reviewed parameters; never store plaintext/reversible passwords.

Use Secure, HttpOnly, SameSite cookies; rotate session IDs after login/privilege changes; set idle and absolute expiry.

Add MFA/SSO in production/product phase; protect emergency admin access.

10.3 Secrets, encryption and application security
Never commit credentials, tokens, keys or production secrets; use secrets manager or protected root-owned files and rotate them.

Encrypt data volumes and backups (for example LUKS on Linux); protect keys separately.

Use parameterized SQL; never concatenate untrusted input into SQL or shell commands.

Validate/bound IP, port, timestamp, range, filename and export parameters.

Protect browser sessions against CSRF; encode output against XSS; restrictive CORS and security headers.

Rate-limit login/search; cap query time, concurrency and export size.

Use server-generated segment IDs and catalog-resolved paths; prevent path traversal.

Defend against oversized messages, decompression bombs, parser exhaustion and malformed files.

Never log passwords, tokens, cookies or unnecessary full sensitive payloads.

10.4 Audit and host security
Audit actor, tenant, time, query criteria, outcome, result count, request ID and export ID.

Protect audit records from ordinary user modification; define retention and access review.

Treat subscriber identifiers, IP addresses and NAT mappings as sensitive operational data.

Run services as dedicated non-root Linux accounts; apply systemd hardening and filesystem permissions.

Patch OS/dependencies; pin component versions; scan dependencies/images; review CI and release artifacts.

Restrict SSH/admin access, use named accounts and auditable privileged access.

11. Reliability, durability and recovery
11.1 No silent loss and bounded resources
Expose received, accepted, rejected, parsed, unparsed, committed, indexed, searchable and exported counters with device and Kafka partition/offset or equivalent correlation context. Use bounded queues/batches and backpressure. Alert on queue lag, disk high-water marks and stalled writers. Absolute zero loss cannot be claimed for UDP-only senders.

11.2 Idempotency and replay
Use source identity plus Kafka topic/partition/offset or stable ingest ID for idempotency.

Do not deduplicate by payload hash alone; identical lines can be legitimate separate events.

Make segment publication safe across retries, rebalances and restarts.

Commit consumer offsets only after durable output is accounted for.

Keep replay and reconciliation procedures documented.

11.3 Failure behavior
Failure Required behavior

Collector restart/loss Restart/reconnect; source gaps visible in counters

Kafka broker loss Configured replication/ISR handles documented fault model

Parser crash Replay from durable buffer; no silent offset advance

Writer crash mid-file Temp file not searchable; recovery reconciles safely

Disk full Backpressure, alerts and safe admission policy; no RAM exhaustion

PostgreSQL unavailable Do not publish searchable state without catalog commit

Network interruption Backoff, bounded queues, visible lag and replay

Corrupt segment/index Checksum/read validation; quarantine and rebuild index

Restore Restore catalog/config and segment data against defined RPO/RTO
11.4 Backup and DR
Back up PostgreSQL, device/config inventory, schema registry, parser registry and control-plane state.

Define segment backup/replication separately from metadata backup; catalog-only backup is incomplete.

Encrypt backups; restrict access; maintain off-host/off-site copies where required; test restores regularly.

Agree RPO/RTO with ISP; do not invent values.

Runbooks for node replacement, broker recovery, DB restore, segment reconciliation and site recovery.

12. Observability and operations
Area Required metrics

Ingress Bytes/sec, events/sec, per-device rate, connections, received/accepted/rejected

Parsing Parsed/unparsed/invalid counts, latency and throughput by parser/vendor

Kafka Produce errors, broker health, under-replicated partitions, consumer lag, disk

Writers Records/sec, bytes/sec, batch size, flush latency, active files, publish errors

Storage Raw/normalized bytes, compression ratio, free space, IOPS, file count

Index/catalog Index build time, catalog latency, missing index and reconciliation errors

Search Query rate, p50/p95/p99, scanned bytes/row groups, results, timeouts

API/security Auth failures, rate limits, active sessions, exports, audit failures
Structured JSON logs with service/version/correlation ID; avoid sensitive payloads.

OpenTelemetry traces where useful across collector → broker → parser → writer → catalog → search.

Metrics exposed in Phase 1; Grafana dashboards and alert rules introduced in Phase 2 per SRS.

Runbooks: onboarding, parser failure, backlog, disk full, corrupt segment, certificate expiry, restore and node replacement.

13. Performance and capacity validation
Measure average, busy-hour and burst MB/s and EPS.

Measure event-size distribution and vendor/log mix.

Measure parser throughput and CPU per vendor adapter.

Measure Kafka replication, disk and network load.

Measure raw-to-normalized size and Parquet/Zstd compression ratio and CPU cost.

Measure segment write rate, file-size distribution, row groups and index overhead.

Measure search p50/p95/p99, scanned bytes, candidate segments, concurrency and tail latency.

Record CPU, RAM, disk I/O, network, file descriptors and queue lag.

13.1 Storage model
normalized_retained =

raw_ingest_bytes_per_day / measured_compression_ratio * retention_days

total_capacity =

normalized_retained

+ raw_archive_retained

+ index_and_catalog_overhead

+ Kafka_backlog

+ compaction_and_recovery_space

+ replication_and_backup_copies

+ operational_free-space headroom

Every benchmark report must state hardware model/count, CPU, RAM, storage type/layout, network, versions, Kafka settings/replication, event sizes, vendor mix, compression, retention and concurrent query load. End-to-end acceptance is mandatory; a component microbenchmark is insufficient.

14. Technology baseline
Layer Recommendation Validation

Collector Vector; evaluate Format support, UDP behavior rsyslog/syslog-ng and delivery semantics

Buffer Apache Kafka 3-node production start; test replication and failure

Data plane Rust Parser, normalization, sort, compression, writer/index

Schema Protobuf + schema Compatibility and migration registry rules

Storage Parquet + Zstandard Row groups, compression and selective retrieval

Query DataFusion + Arrow Prove IP/port/time latency and concurrency

Metadata PostgreSQL Metadata/catalog/users/audit only

API Go Concurrency, timeouts, streaming, structured logs

UI HTMX or React + Separate from ingestion TypeScript

Monitoring Prometheus; Grafana Metrics from Phase 1 Phase 2

Tracing OpenTelemetry Avoid sensitive payload logging

Deployment Linux/systemd + Repeatable Ansible; containers install/config/rollback optional

Testing Rust tests/fuzz; Go Python not in critical path tests; Python optional unless benchmarked harness
Pin versions, track security updates, test upgrades in staging and maintain rollback. Do not add Elasticsearch/OpenSearch/ClickHouse by default. Add another serving index only if representative benchmarks prove Parquet/catalog cannot meet agreed SLA; it must be rebuildable from durable data.

15. Phased implementation plan
Codex must work only on the currently approved phase. Every phase ends with a buildable milestone, tests, documentation, demo and acceptance review. Do not attempt the whole platform in one change.

Phase 0 -- Requirements freeze and repository foundation
Goal: remove ambiguity before data-plane implementation.

Collect anonymized samples from each initial vendor/model/firmware and log family.

Confirm TCP/TLS/UDP per device, source identities, sustained/peak MB/s, EPS, event sizes and timezone.

Approve canonical schema v1, event taxonomy, required/optional fields and timestamp policy.

Create golden parser fixtures including malformed, repeated-looking and late-arriving examples.

Inspect repository; define modules, CI, coding standards, threat model, config schema and ADRs.

Document hardware inventory and benchmark plan.

Deliverable Exit criteria

Sample corpus Each supported format has representative fixtures

Canonical schema v1 Fields/types/nullability/time/compatibility reviewed

Repo skeleton + CI Reproducible build/test/lint

Capacity plan Method to measure average, peak, EPS and storage documented
Phase 1 -- Basic durable ingestion and first parser
Device inventory and trusted source→tenant mapping.

TCP collector first; UDP only where required; source allowlists.

Kafka durable buffer with explicit ack, retention, partition and offset policy.

Rust adapter for first agreed vendor (MikroTik sample is available); common validation/normalization.

Unparsed/quarantine stream with raw payload, source context and reason.

Bounded Rust segment writer: Parquet/Zstd, configurable time window, size rotation, checksum and atomic publication.

PostgreSQL metadata schema for devices, parsers, segments, IP metadata and audit identity.

Reconciliation counters and health/metrics endpoints.

Acceptance Pass condition

Parser Golden fixtures map expected fields; invalid records quarantined

No silent loss Received/accepted/parsed/unparsed/committed counters reconcile

Durability Restart/worker crash replay tests; broker policy documented

Segments Readable, compressed, checksummed, catalogued only after finalization

Recovery Interrupted write never searchable; orphan reconciliation works

Metrics Ingress, parse, queue, write, disk and error metrics exposed
Phase 2 -- CGNAT search, index and minimal UI/API
Catalog pruning by tenant/time/event type.

Prototype sidecar index and Parquet row-group pruning; benchmark alternatives.

Integrate DataFusion/Arrow selective query.

Go API with auth, tenant authorization, validation, limits, audit and export lifecycle.

Minimal web search, pagination and bounded CSV export.

Test exact lookup, time tolerance, IPv4/IPv6, TCP/UDP, repeats and late arrivals.

Acceptance Pass condition

Accuracy Expected records only for fixture searches

Selective reads Candidate files/row groups and scanned bytes measured

Security Unauthenticated/cross-tenant denied; audit written

Export CSV matches query, streams and enforces limits

Performance Numeric SLA agreed and demonstrated on stated hardware
Phase 3 -- Multi-vendor and production hardening
Add Cisco, Huawei and further adapters one at a time with fixtures and compatibility matrix.

Automate retention and lifecycle; add capacity alerts, dashboards and runbooks.

Introduce role-based access, access reviews, credential/certificate rotation and stronger audit controls.

Automate backups/restores and run recovery drills.

Run seven-day soak with 100+ devices and realistic vendor mix; reconcile end-to-end events.

Phase 4 -- Scale-out and product-grade capabilities
Scale collectors, Kafka, parsers, writers and search independently.

Multi-site resilience, tenant isolation hardening, SSO/MFA, rolling upgrades and DR.

Add storage tiers/object storage only after lifecycle/performance validation.

Consider a rebuildable serving index only if benchmark evidence requires it.

Benchmark toward SRS 3--7 GB/s long-term target on documented hardware; not an initial guarantee.

16. Test and acceptance matrix
ID Test Acceptance evidence

AT-01 Device onboarding Add/disable through config/table and controlled reload

AT-02 TCP/UDP ingress Supported traffic received; counters correct; UDP limitations documented

AT-03 Parser correctness Golden vendor samples map to expected canonical fields

AT-04 Malformed retention Unknown/invalid messages retained with reason and source

AT-05 Durability Restart/broker/worker failures and reconciliation tested

AT-06 Segment output Finalized Parquet readable, compressed, time-bounded and versioned

AT-07 Catalog integrity Catalog matches count, bounds, size and checksum

AT-08 Search accuracy IP+port+protocol+time returns expected records only

AT-09 CSV export Correct result set, limits and formula injection handled

AT-10 Security/audit Unauthenticated/unauthorized denied; audit records exist

AT-11 Soak 100+ devices for seven days; no unexplained event loss

AT-12 Performance End-to-end throughput and p50/p95/p99 on specified hardware

AT-13 Restore Catalog/config/segments restored and checksums verified

AT-14 Retention Expired data/index/catalog removed consistently

AT-15 Upgrade Staging upgrade and rollback demonstrated
17. Open decisions and risks
ID Open item Required resolution

D-01 Vendor/model/firmware Collect samples; and log variants approve parser support matrix

D-02 2 GB/min average or Measure sustained, peak; EPS busy-hour and burst MB/s + EPS

D-03 Ingress transport Confirm TCP/TLS/UDP per router

D-04 Retention/compliance Approve 90 days and export/audit policy

D-05 Timestamp Confirm source timezone timezone/precision and sub-second precision

D-06 Search SLA/concurrency Set p95/p99 targets after prototype

D-07 RPO/RTO/failure domains Define production recovery objectives

D-08 Raw archive retention Choose same or separate policy

D-09 Window/file target Benchmark 1/5/15-minute and 256--512 MiB target

D-10 Sidecar index Benchmark alternatives on real queries
17.1 Rules Codex must never violate
Do not implement all phases at once; obtain approval before phase transition.

Do not change schema or segment format without ADR, compatibility plan and tests.

Never silently drop malformed, unsupported, repeated-looking or late records.

Never deduplicate only by payload hash.

Never use PostgreSQL as raw event store.

Never decompress/recompress entire historical files for each search.

Never expose incomplete segments as searchable.

Never use unbounded queues, exports or query concurrency.

Never claim zero loss from UDP or production throughput without end-to-end tests.

Never add OpenSearch/Elasticsearch/ClickHouse without benchmark justification.

Never commit secrets or weaken security to make tests pass.

Every change includes tests, observability, configuration docs and rollback notes.

18. Suggested repository layout
isp-log-platform/

README.md

docs/architecture/ docs/adr/ docs/schema/ docs/runbooks/ docs/threat-model/

proto/canonical/ proto/registry/

configs/devices.example.yaml configs/platform.example.yaml

crates/common/

crates/parser-core/

crates/parser-mikrotik/

crates/parser-cisco/

crates/parser-huawei/

crates/normalizer/

crates/segment-writer/

crates/sidecar-index/

crates/ingest-worker/

services/api-go/

web/

migrations/

tests/fixtures/{mikrotik,cisco,huawei,malformed}/

tests/{integration,load,recovery}/

deploy/{systemd,ansible,firewall}/

Suggested layout only. Do not create empty modules for every future phase. Create only what is needed for the current phase and keep each milestone buildable.

19. Codex project handoff prompt
You are implementing a self-hosted ISP Log Management and CGNAT Search Platform.

Read this specification before changing code.

WORKING RULES

1. Work phase by phase; ask approval before advancing.

2. At task start, state active phase, scope, files, risks and acceptance tests.

3. Do not replace architecture without proposing an ADR.

4. Keep repository buildable after every milestone.

5. Never silently drop malformed, unsupported, repeated-looking or late records.

6. Never deduplicate only by payload hash.

7. PostgreSQL is metadata/control-plane only, not raw event storage.

8. Preserve raw evidence or a durable raw reference for replay.

9. Use bounded queues/batches, timeouts, concurrency limits and backpressure.

10. Segment publication is idempotent, checksummed and recoverable.

11. Never expose partial segments as searchable.

12. Do not claim throughput/search SLA without end-to-end benchmarks.

13. Do not add another search database without benchmark justification.

14. Never commit credentials, tokens, keys or production secrets.

15. Include tests, config examples, metrics/logging, docs and rollback notes.

INITIAL AUTHORIZATION: PHASE 0 ONLY

- Inspect repository and report current state.

- Propose repository structure and ADR list.

- Define canonical schema v1 from SRS and supplied MikroTik sample.

- Create parser fixture/test plan.

- List missing vendor samples and capacity measurements.

- Do not implement Kafka, production deployment or full UI yet.

After Phase 0 review and approval, implement Phase 1 in small,

testable, reviewable steps.

20. Source alignment and change log
This document is based on the uploaded SRS v1.0 (13 November 2026), the user's later clarification of 2 GB/minute raw input and multi-vendor normalization, and the supplied MikroTik-style NAT log sample.

Area SRS v1.0 baseline This specification

Initial rate 200 MB/s provisional/unverified 2 GB/min ≈33.33 MB/s raw, user-confirmed; peak/EPS still require measurement

Segments 15-minute event-time windows Configurable 1/5/15-minute; benchmark; size-based file rotation

Vendors Initially one or two formats, expand later Adapter architecture from day one; add formats phase by phase

Schema Tenant/schema/time/IP/port/destination/protocol/event/source Expanded envelope with NAT, connection, provenance and quality

Search Public IP + port + time Public IP + port + protocol + timestamp primary; additional filters

Storage/query Parquet+Zstd; DataFusion candidate; PostgreSQL catalog Retained; benchmark sidecar index for selective lookup

Reliability Kafka durability, bounded buffers, idempotent publication, Retained and checksums expanded with failure tests and Codex guardrails

Security TLS, allowlists, auth, least privilege, secrets, audit Expanded network, identity, application, host, encryption and export controls
The SRS long-term 3--7 GB/s figure remains a future scale-out engineering target, not an initial deployment guarantee. Hardware sizing, numeric search SLA, peak rate, RPO/RTO and final retention remain open decisions.

Document status: ready to guide Phase 0 and subsequent approved implementation phases.

