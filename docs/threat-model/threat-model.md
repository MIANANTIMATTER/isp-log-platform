# Threat model (STRIDE, Phase 0)

Scope: the single-server architecture in `docs/architecture/overview.md` (ADR 0014). Controls refer to spec section 10
(10.1 network/transport, 10.2 identity/access, 10.3 secrets/encryption/appsec, 10.4 audit/host) and
to ADRs. Status: proposed; to be revisited at the end of each phase.

STRIDE: **S**poofing, **T**ampering, **R**epudiation, **I**nformation disclosure, **D**enial of
service, **E**levation of privilege.

## Assets

Subscriber identity mappings (PPPoE name <-> private IP <-> public IP:port <-> time) are the most
sensitive data in the system (spec 10.4). Others: raw evidence, the catalog, audit records, exports,
credentials and keys, device inventory.

## Trust boundaries

1. Routers -> collector / log archive (untrusted network input, often UDP).
2. rsyslog -> Vector on loopback -> Kafka -> workers -> writers (internal data plane on one host).
3. Writers/query -> storage and catalog.
4. Users -> API/UI (authenticated, multi-tenant).
5. Operators -> hosts (SSH, config, backups).

## Threats and controls

| # | Area | STRIDE | Threat | Control (spec / ADR) | Residual risk / status |
|---|---|---|---|---|---|
| T1 | Device ingress | S | UDP source address spoofing injects fake NAT records attributed to a real router | Layered source admission (firewall and rsyslog allowlists, IP + router name, NAT-pool check; `SOURCE_ADMISSION_POLICY.md`); separate ingress zone; anti-spoofing (uRPF) at the network edge; prefer TCP/TLS, mTLS where supported (10.1); counters per device | **UDP cannot be authenticated.** Documented residual risk while RouterOS logging is UDP (D-03) |
| T2 | Device ingress | S | A router claims another router's name in its syslog tag | Device = (source, reported name) from inventory; all devices behind a source share one tenant; mismatch -> quarantine (ADR 0010) | Only possible between devices sharing one source address, and only within one tenant |
| T3 | Device ingress | D | Oversized messages / floods exhaust memory | `ingest.max_message_bytes`; bounded receive buffers; rate counters per source; back-pressure; quarantine payload cap (10.3) | Floods can still cause collector-side drops of UDP; they are counted and alerted |
| T4 | Parser | D | Parser DoS: pathological input, catastrophic regex backtracking, huge allocations | Token parser (no backtracking regex), bounded field lengths, fuzz + property tests, per-record time/alloc limits (5.4, 10.3) | Fuzzing is a Phase 1 acceptance test |
| T5 | Parser | T | Malformed or invalid UTF-8 input corrupts records | Strict validation; invalid -> quarantine with original bytes; never "fixed up" silently | |
| T6 | Kafka | T/I | Access to topics reads or injects records | Loopback-only listener, firewalld, dedicated service accounts, SELinux; TLS + ACLs in the multi-node path (10.1, ADR 0014). The validator rejects plaintext off loopback | A local process with enough privilege can still reach the broker; see T27 and T30 |
| T7 | Kafka | D | Broker disk full or single-copy loss | Separate volume, retention sized per capacity plan, disk alerts; archive reconciliation and backfill (ADR 0003, 0014) | Acknowledged records can be lost on power or disk failure until backfilled |
| T8 | Storage | T | Segment files modified or replaced after publication | SHA-256 in catalog, verified on read/restore; immutable files; dedicated service accounts; filesystem permissions (6.4, 10.4) | Root on the storage host can still tamper; mitigated by checksums + off-host backups |
| T9 | Storage | I | Disk or backup theft exposes subscriber mappings | LUKS volume encryption; encrypted backups with separately protected keys (10.3) | |
| T10 | Storage | D | Disk full stops writers | `min_free_space_percent` back-pressure + alert; retention jobs (11.1) | |
| T11 | Catalog | T/E | SQL injection; over-privileged DB users | Parameterized SQL only; least-privilege roles (writer/reader/admin/auditor); TLS `verify-full` (ADR 0006, 10.3) | |
| T12 | Catalog | I | Catalog query leaks other tenants' segments | Every catalog query filtered by server-side tenant; tests for cross-tenant denial (10.2, AT-10) | |
| T13 | API/UI | S | Credential stuffing, session hijack | Argon2id; rate-limited login; Secure/HttpOnly/SameSite cookies; session rotation; idle + absolute expiry; MFA/SSO later (10.2) | MFA not in Phase 2 |
| T14 | API/UI | E | Cross-tenant access via crafted tenant/segment ids | Tenant from authenticated identity only; server-generated segment ids; deny by default (10.2) | |
| T15 | API/UI | T | CSRF / XSS in search and audit views | CSRF tokens, output encoding, restrictive CSP, CORS closed, security headers (10.3) | Choice of UI tech (ADR 0013) affects the controls |
| T16 | API/UI | D | Expensive searches / unbounded results | Validated, bounded time ranges; query timeouts, cancellation, per-user concurrency limits, result caps (7.4, 10.3) | |
| T17 | API/UI | T/E | Path traversal through file/segment parameters | Catalog-resolved paths only; no user-supplied paths (10.3) | |
| T18 | Exports | T | CSV formula injection (`=`, `+`, `-`, `@`) when opened in spreadsheets | Prefix/escape formula-leading cells (7.4, AT-09) | |
| T19 | Exports | I/D | Export files leaked or huge exports exhaust memory | Streaming or bounded export jobs; owner-only access; expiry; checksum; audit of create/download (7.4) | |
| T20 | Audit | R | User denies running a search or export | Audit actor, tenant, criteria, outcome, result count, request id, export id (7.2, 10.4) | |
| T21 | Audit | T | Audit records altered or deleted by users/admins | Separate auditor role; append-only table with revoked UPDATE/DELETE; off-host copy; access review (10.4) | DB superuser remains trusted |
| T22 | Logs/telemetry | I | Subscriber data or secrets leak into application logs and traces | Never log passwords, tokens or full sensitive payloads; structured logs with ids only (10.3, 12) | |
| T23 | Secrets | I | Credentials committed or put in config | Configs reference `*_file` paths only (schema forbids inline secrets); CI PII guard; `.gitignore` for keys (10.3) | |
| T24 | Test data | I | Real subscriber data committed as fixtures | Anonymizer runs outside the repo; mapping and key never committed; human review; CI PII guard (`scripts/check_fixtures.py`) | The guard checks IPs only; names rely on review + anonymizer |
| T25 | Hosts | E | Service compromise escalates to root | Dedicated non-root accounts, systemd hardening, patching, named SSH accounts (10.4) | |
| T26 | Supply chain | T | Malicious or vulnerable dependency or CI action | Pinned versions (Cargo.lock, hash-pinned Python, actions by tag), cargo-deny advisories + licenses (10.4) | Actions are pinned by tag, not commit SHA (consider SHA pinning) |

### Added for the single-server design (ADR 0014)

| # | Area | STRIDE | Threat | Control (spec / ADR) | Residual risk / status |
|---|---|---|---|---|---|
| T27 | Local forward | S/T | A local process connects to `127.0.0.1:5514` and forges records with any source address, gaining a false device or tenant identity | The port is loopback-only and an nftables owner-match rule allows only rsyslog's account (tested: another user and a remote client are blocked). SELinux port type. Malformed frames are quarantined and the worker re-resolves identity (ADR 0010, ADR 0020) | Rocky runs rsyslog as root, so the rule cannot separate it from other root processes. SELinux enforcement is proven only at the pilot (1.12). Root remains trusted |
| T28 | Forward queue | D/R | A receiver or Kafka outage fills the queue, or rsyslog restarts during one, and forwarded lines are lost, leaving evidence gaps in the platform | Bounded queue, discards counted, pre-restart check, `isp-kafka audit` finds every missing range exactly, the archive stays complete (ADR 0020). Range backfill in step 1.10 | Search is incomplete until backfilled. A restart without the check can lose up to 8,192 in-flight lines from the forward |
| T39 | Forward queue disk | D/R | The queue's filesystem fills before its limit, so rsyslog loses lines without counting them and slows the archive | Pre-flight refuses a limit above the filesystem size, dedicated filesystem, disk alert, and reconciliation reports the loss as unexplained (ADR 0020) | Between checks only the disk alert and rsyslog's error log show it |
| T40 | Ingest id | T/R | A local writer reuses another line's ingest id, so the receiver treats a new line as a retry and suppresses it | Same port restriction as T27, ids from rsyslog's UUID generator, suppression only on an exact id match, retained for a bounded window, counted in `isp_forward_retries_suppressed_total` | Anyone able to write to the port can suppress a line. The archive still holds it and reconciliation reports it missing |
| T41 | Writer offsets | T/R | A second writer process, or a stale one, moves a shard's offsets, so rows are skipped or written twice | One PostgreSQL session lock per shard, offsets advanced only by compare-and-set inside the transaction that registers the segments, and a refused checkpoint changes nothing (ADR 0021, tested) | Someone with the catalog owner role can still edit the offsets |
| T42 | Replay | T/R | A consumer reset or a raw-topic replay re-emits events that are already searchable | Per-stream highest committed position: a replayed row is skipped and counted; reconciliation reports any row stored twice (ADR 0021, tested with a full replay) | A replay into a new output partition layout needs a migration plan |
| T43 | Segment disk | D | Superseded work after crashes, or a full data disk, fills the segment filesystem | The writer stops reading below `min_free_space_percent` and Kafka keeps the input; `.superseded/` is visible and counted (ADR 0021) | Nothing cleans `.superseded/` automatically, and Kafka keeps input for only 24 h |
| T29 | Shared host | D | The platform starves rsyslog or fills the archive disk, damaging the current evidence store | Separate volumes or quotas, systemd `MemoryMax`/`CPUQuota`, disk alerts, simple rollback (ADR 0014) | Must be proven under load in the pilot |
| T30 | Shared host | E/I | One compromised service reaches every data store, because zones are not physically separate (spec 10.1) | Per-service accounts, systemd sandboxing, SELinux enforcing, `ReadWritePaths`, management-network-only UI | Larger blast radius than multi-server; accepted risk |
| T31 | Availability | D | Server, power or RAID failure stops collection and search | UPS, RAID, hardware alerts, off-server backups, tested restores (ADR 0014) | **No HA**; UDP logs during an outage are lost |
| T32 | CGNAT integrity | S/T | A forged or misconfigured record claims a public NAT IP the router does not own, producing a wrong subscriber in a lookup answer | NAT-pool admission check: quarantine `NAT_POOL_MISMATCH`, alert on any mismatch; such records are never searchable (ADR 0010) | A spoofer that also knows the router's name and pool can still pass over UDP (T1) |
| T33 | Admission rollout | D | An incomplete allowlist silently cuts off real routers | Discover, monitor, enforce in the platform, then L1/L2 last with owner approval and rollback; silent-device alerts (ADR 0010 rule 10) | Requires a complete inventory (D-30) |
| T34 | Inventory | T/D | A wrong or malicious `devices.yaml` admits a forged router, hides real ones or stops ingestion | Schema and cross-record validation before activation; atomic reload keeps the running version on error; higher `config_version` required; append-only audit of who changed what (ADR 0018) | Someone with write access to the file and the admin role can still make a valid but wrong change |
| T35 | Metrics | D | Forged senders create unbounded metric series and exhaust memory | Label values come only from the inventory; all other senders share one `unknown` series (ADR 0018) | The `unknown` series hides which sender is noisy; L1/L2 logs show it |
| T36 | CGNAT integrity | T | A record kept in monitor mode is used for a lookup answer | Flag `ADMISSION_WOULD_QUARANTINE`; no search exists yet; **Phase 2 must filter it and test it** (ADR 0018) | Depends on the Phase 2 filter |
| T37 | Kafka | S/T | A forged or stale envelope assigns a record to the wrong device or tenant | The envelope's identity is for routing only; the ingest worker resolves identity again from the inventory; invalid envelopes are quarantined (ADR 0019) | Anyone able to write to the loopback Kafka port can still inject records. Kafka has no authentication on loopback |
| T38 | Kafka | D | A long consumer outage or a full budget makes retention delete unread records | Size and time limits are explicit; the rsyslog archive is the recovery source; lag alerts in Step 1.10 (ADR 0019) | Backfill is needed after such an outage |

## Open security questions

- D-03: can RouterOS send TCP/TLS syslog in the deployed firmware? (affects T1)
- Retention and legal hold requirements for subscriber mappings (D-04) and who may see
  `subscriber_ref` (role design, Phase 2).
