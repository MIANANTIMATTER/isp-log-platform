# Handoff: Phase 2, part 2.5c2 (the chain checked on request), the last of 2.5; next a stop for the owner's "go",
# then 2.6

## Exact state (19 Dec 2026)

- **2.2a2b (`a313e05`):** CI green on every job (run 48346297457), reported in the conversation.
- **2.2a3 (`fb90f68`):** CI green on every job (run 48352940486), reported in the conversation.
  - **The report:** `docs/measurements/2026-12-09-lookup-index-report.md` closes part 2.2a.
  - **ADR 0012: accepted by the owner on 9 Dec 2026, to be reconfirmed on the pilot** (BNG data and real disks may
    change it). Recorded in ADR 0012, D-06 and D-10 (docs only, in the B1 push).
    - **Decided:**
      - no sidecar index and no bloom filters;
      - the Parquet page index, with the writer at 1,024-row pages and `public_port` delta-encoded without a
        dictionary;
      - search reads the page index of the four sort columns selectively, caches it, and merges nearby reads;
      - fallbacks that are never wrong or empty;
      - **the catalog stores a checksum of each file's page-index region**, checked when search loads it;
      - **the SLA is a pilot target, not a client promise:** ± 60 s cold at peak ingest p95 ≤ 2 s and p99 ≤ 5 s;
        ± 3,600 s p95 ≤ 30 s. Concurrency stays open (design: 5 concurrent).
  - **Measured in this part:**
    - **The proposed writer settings,** on a third copy of the 2.2a1 dataset:
      - an exact lookup reads 0.43 MB (8.4 MB with the dictionary) and decodes 0.27 M rows;
      - warm p95 27 ms; p95 312 ms with the dataset dropped from the VM's cache;
      - files 0.9% bigger;
      - 0 differences from the full scan.
    - **The full SHA-256:** 683 MB/s on one core. Per query it would add about 0.8 s and 530 MB per lookup
      (inferred), which confirms ADR 0030's choice. This was promised in `segment-v1.md` section 5a.
  - **Code (dev-only):**
    - `rewrite --port-delta yes`;
    - the lookup report gives the dictionary page bytes per sort column and the SHA-256 timing.
    - The integration test checks that the copy has no `public_port` dictionary.
  - **Docs updated:**
    - ADR 0012 (rewritten as the proposal); ADR 0030's reference to it;
    - `docs/open-questions.md` (D-06, D-10) and `docs/schema/segment-v1.md` 5a;
    - the 2.2a2b measurement; the design gate (rows 2.2a3, B, 2.2b); dev-setup.
- **Data on disk, outside the repository (fictional):**
  - `~/isp-bench/lookup-2026-12-07` (2.1 GB), the original;
  - `~/isp-bench/lookup-2026-12-09-bloom-p1024` (2.2 GB);
  - `~/isp-bench/lookup-2026-12-09-p1024-portdelta` (2.1 GB).
  - Each holds its `lookup-report*.json` and, for copies, `rewrite-report.json`.
- **Next: Part B (BNG NAT log support), statement accepted (owner, 9 Dec 2026).** It comes before 2.2b and 2.3.
  - **Decisions, in ADR 0033:** BNG identified by the header hostname, overriding D-11 for BNG only, the source IP
    still checked; the time field read in the device's zone with a 5-minute cross-check against the header time;
    IPv6 quarantined as `UNSUPPORTED_FORMAT` and counted per vendor (D-41, for the network team); the BNG username
    seen by investigators only, not even masked for viewers, until the owner decides (stricter than D-14); sessions
    paired at search time, which must read rows written up to T + a maximum session length (a 2.3b setting, not
    decided).
  - **How it runs (owner, 9 Dec 2026, with CI minutes back):** B1, B2 and B3 one at a time. Each is tested locally
    first, then pushed on its own with its CI result reported (gate and not-gate jobs separately), then a stop for
    the owner's "go". This replaces "one push at the end".
  - **B1 (`3f83dd8`, 9 Dec 2026):** CI green on every job (run 48384713841), reported in the conversation. The parser. `parser-core` passes the RFC 5424 MSGID, the
    structured data and the device's zone to parsers, and quarantines a record cut inside its structured data as
    `TRUNCATED_MESSAGE` (all vendors); the inventory's `identity.reported_name_field` (`tag` by default,
    `hostname` for BNG; one field per source; archive and audit lookups try both); the new crate `parser-bng`
    (`bng-nat-session` 0.1.0) registered in the worker and `isp-parse`; `SUBSCRIBER_REF_SOURCE_BNG_USERNAME`;
    fictional fixtures `tests/fixtures/bng/` from `scripts/gen_bng_fixtures.py`; the fuzz target sends `NAT` lines
    to the BNG parser; `dev-bng-01` in the example inventory is enabled with the BNG parser.
  - **B2 (`fa3f386`, 10 Dec 2026):** CI green on every job (run 48558975458), reported in the conversation.
    - `search_core::sessions`: `NAT_SESSION` `CREATE`/`DELETE` records paired into intervals at search time (ADR
      0033 decision 7): full tuple and ICMP query ids as the key, session-time order, unknown bounds unbounded,
      duplicates merged. Not yet called by a search: 2.3b does that, with the maximum session length.
    - Worker counters per vendor (`isp_worker_vendor_records_total{vendor,outcome}`,
      `isp_worker_vendor_quarantine_reason_total{vendor,reason}`) and the monitor check `vendor_unparsed`, shipped
      in `configs/alert-rules.example.yaml` (20% in 5 minutes, at least 100 records; `QuarantineSpike` suppresses
      it).
    - `isp-parse --measure --vendor bng`, with `--strip-cr` and a count of CR LF lines, session-time offsets and
      events with a username (no values). Run once on the real sample; the counts are in ADR 0033.
  - **B3 (this part, 10 Dec 2026):** the BNG fixtures in the pipeline gate, from the BNG's own address, with
    exact counts (ADR 0033, "Proven in the pipeline gate"); `isp-replay send` finds each device by its own name
    field; `verify-raw` also counts rows per event type and rows with a session start or end. ADR 0033's "Not
    proven" lists what is left: real throughput, other vendors, IPv6 (D-41), the maximum session length (2.3b),
    the format beyond one sample, and the USERNAME role rule (2.4c).
    - **The rsyslog forward changed (owner's go, 10 Dec 2026):** RFC 5424 lines are forwarded as received, every
      other line exactly as before (ADR 0020, decision 11); the test archive does the same. The traditional
      format had dropped every BNG session field. **`%rawmsg%` is UNCONFIRMED** (owner, 10 Dec 2026: no production
      rsyslog server to check; the working choice). It rests on the header shapes of the owner's exports `bng.txt`
      and `test.log`, which are not the archive. **Pilot day:** the BNG line check in `docs/runbooks/deploy.md`
      (section 3, `verify-raw --event-type nat_session`) must pass before the forward stays on; if the lines
      differ, the template changes.
    - **The real file** (`test.log`, about 1 GB, mixed devices) is read in place, streamed, counts only; its header
      shapes are in ADR 0033. It is a flat export, never used for the byte-exact archive check.
  - **Part B is done:** B3 `a68d65a`, CI run 48601074393 green on every job.
- **2.2b (owner's go, 10 Dec 2026), in three sub-parts, each pushed and stopped for the owner's "go":**
  - **2.2b1 (`42adf9a`, CI run 48614746627 green on every job):** the writer writes data pages of at most `segments.data_page_rows` rows (default 1,024)
    and `public_port` delta-encoded without a dictionary; the manifest and the catalog (migration 14) record the
    page-index region's SHA-256, and `verify_segment` checks it. Details in ADR 0012, "Built in part 2.2b1".
  - **2.2b2 in two parts (owner's go, 10 Dec 2026).**
    - **2.2b2a (`05ca96a`, CI run 48621655332 green on every job):** migration 15, the checked loader and its
      cache (`search-core`, `page_index.rs`; ADR 0012, "Built in part 2.2b2a"). Local `make ui-seed` could not
      run while the owner's own UI stack held its container name; CI's UI job ran it.
    - **2.2b2b (`fa47b9a`, CI run 48785262041 green on every job, owner's go 11 Dec 2026):** the lookup read path (`search-core`, `lookup.rs`): row
      groups by footer statistics, pages by the checked page index, planned reads merged within 64 KiB and read
      before decoding, every row tested, matching rows' positions and the cost returned (ADR 0012, "Built in part
      2.2b2b"). **Owner, 10 Dec 2026, decision B:** a segment with no region hash (written before 2.2b) is read
      with row-group statistics only, never its unchecked page index; the test
      `a_segment_without_a_region_hash_is_read_by_statistics_only_and_equals_a_full_scan` shows its answers equal
      a full scan.
  - **2.2b3 (`176ca12`, CI run 48791673890: every gate job green, the not-gate job failed in setup as below;
    owner's go 11 Dec 2026):** `search-core` `metrics.rs` (searches, segment reads by path and fallback reason,
    unavailable segments, the page-index cache, checksum failures, the scrub) and `scrub.rs`
    (the whole-file SHA-256 of every searchable segment in resumable passes within segment, byte and rate limits;
    it only reports). ADR 0012, "Built in part 2.2b3". No new binary, unit or deploy change: `isp-search` serves
    the metrics and runs the scrub on a timer from part 2.3b, which also decides what search does with a segment
    the scrub found changed.
  - **Not-gate failure on CI 176ca12 (run 48791673890, 11 Dec 2026): cause found, outside the code; diagnostics
    in place (job 150006090152's log).** `crash and outage (not a gate)` failed in its setup step, before any
    scenario ran: `sudo apt-get update` got `403 Forbidden` from the runner image's preinstalled Microsoft package
    repository (`packages.microsoft.com/ubuntu/26.04/prod`) and apt exited with 100. No scenario ran, so no data
    was lost and nothing was discarded. The other jobs that run `apt-get update` (`make check`, forward, pipeline,
    UI) passed it in the same run, so the repository's refusal was intermittent. Not re-run. **If it recurs,
    and on a gate job:** a CI change for the owner to decide, such as removing that preinstalled repository
    before `apt-get update`, because the build needs only Ubuntu's own `musl-tools`.
  - **The real sample** is read in place, outside the repository, with counts only.
- **2.3a (owner's go, 11 Dec 2026), in two sub-parts.** **Owner decisions, 11 Dec 2026 (ADR 0030):** Parquet is
  read directly, no DataFusion; the stable row id is the event id; the Unix-socket HTTP is hand-written and bounded.
  - **2.3a1 (`717c52d`, CI run 48799455730: every job green, gate and not-gate; owner's go 11 Dec 2026):** the
    exact lookup in `search-core` (`search.rs`, `Searcher::exact`): only
    `nat_translation` segments (sessions and port blocks are 2.3b); the output columns' page locations are decoded
    with the page index, so only the matching rows' pages are read. Details in ADR 0030, "Built so far".
  - **A flaky 2.2b3 test, fixed in 2.3a1:** the scrub test changed the byte at half the file's size, meaning to
    change the data. In its small test files the footer is more than half the file, so that byte was in the
    footer, and whether the footer still opened depended on which footer byte it hit (segment ids and times change
    from run to run). It failed once in a local full run. The test now changes a byte halfway through the part
    before the footer. No code changed.
  - **2.3a2 (`119fe0c`, CI run 48808106197: every job green, gate and not-gate; owner's go 11 Dec 2026):** the
    `isp-search` binary, crate `search-service`, with the `search` section of `platform.yaml`:
    - **Socket and HTTP:** a Unix socket, mode 0660; the caller's uid checked by `SO_PEERCRED`; hand-written
      bounded HTTP/1.1; `X-Request-Id` on every call.
    - **Endpoints:** `POST /v1/lookup`, `/health` and `/ready`.
    - **Search slots:** each with its own catalog connection; a full set answers `busy` with `Retry-After`.
    - **Database:** migration 16 adds the search-only role `search_reader`.
    - Details in ADR 0030, "Built so far".
    - **Not in this part:** the systemd unit and the socket's group, `/metrics`, the scrub timer, sessions and port
      blocks (2.3b). The RPM and deploy role gain `isp-search` in 2.10.
- **2.3b (owner's go, 11 Dec 2026), in three sub-parts.**
  - **Owner decisions, 11 Dec 2026 (ADR 0030, items 4 and 5):**
    - The maximum session length is 24 hours by default, configurable up to 7 days.
    - A segment the scrub found changed is treated as unavailable until an operator acts (built in 2.3b3).
  - **2.3b1 (`5add6d0`):** sessions in the exact lookup, pruning by the catalog's public-IP ranges, and the page
    locations of every column. CI green on every job (run 48817153075). Details in ADR 0030, "Built so far".
  - **2.3b2 (`b53b664`, CI run 48825719626: every job green, gate and not-gate; owner's go 11 Dec 2026):** port
    blocks, port ranges, ICMP and ICMPv6, filters (destination, PPPoE user, private IP:port, router), IPv4 and
    IPv6. Details in ADR 0030, "Built so far".
    - **No vendor writes port blocks yet:** the tests construct them, as ADR 0016 says. A real block format needs a
      parser and real samples first.
    - **Filters narrow the answer, not the reads;** a record that does not log a filtered field does not match it.
  - **2.3b3 (`49aeb43`, CI run 48859428490: every job green, gate and not-gate; owner's go 12 Dec 2026):** details
    in ADR 0030, "Built so far", and `docs/runbooks/search.md`.
    - **Metrics:** `/metrics`, `/health` and `/ready` on `search.metrics_listen` (`127.0.0.1:9640`).
      `docs/runbooks/metrics.md` section 4 lists every series.
    - **The scrub on a timer:** paced, resumable passes (`search.scrub`); a pass stops within one hashed chunk at
      shutdown.
    - **Changed segments (owner decision 5):** a segment the scrub found changed is not read again until a
      restart; answers that need it say `segment_unavailable` with `checksum_differs`. The journal has a
      `segment_changed` line for each.
    - **`isp-monitor`:** polls `isp-search` whenever `platform.yaml` has a `search` section, and ships the rules
      `search_down` and `segments_changed` (a new built-in check, the eleventh).
    - **The unit:** `deploy/systemd/isp-search.service`, below ingestion's CPU and I/O weight, `CPUQuota=200%`,
      `MemoryMax=2G`, `/data/parquet` read-only.
    - **Read access (owner decision 6, 11 Dec 2026):** the group `isp-data-read`. Segment files are 0640 and
      partition directories 0750; manifests, `.inprogress` and `.superseded` stay private. The writer's unit has
      `UMask=0027`.
    - **Found while writing the docs:** `make test-deploy` (local only, not in CI) has failed since 2.3a2. The
      example `platform.yaml` names `search-password`, which the deploy preflight requires and the test never
      created. The test now leaves out the `search` section, as a deploy must until 2.10. `docs/runbooks/deploy.md`
      says so.
  - **Left for 2.10, with the RPM and the deploy role:**
    - the RPM gains `isp-search` and its unit; the account `isp-search`, the groups `isp-search-clients` and
      `isp-data-read`, its secret and its PostgreSQL login (`docs/runbooks/search.md`, section 2);
    - Ansible makes `/data/parquet` `isp-writer:isp-data-read` mode 2750 (today 0700, in
      `roles/configure_host`), and `e2e_deploy.py`'s `data_private` check changes with it;
    - `isp-monitor`'s `isp-search` target and the `search` section are deployed together with `isp-search`;
    - `status.sh` and the SELinux policy cover `isp-search`;
    - the deploy test keeps the `search` section again.
- **2.3c (owner's go, 12 Dec 2026), in two sub-parts:** the oracle tests. 2.3c1 is the Rust oracle; 2.3c2 runs the
  oracle over `isp-search`'s socket in the pipeline suite and the counts-only real-sample check in memory-only
  containers.
  - **2.3c1 (`474698a`, CI run 48982856314: every job green, gate and not-gate; owner's go 12 Dec 2026):**
    `crates/search-core/tests/oracle.rs`, run by `make test-integration`. Details in ADR 0030, "Built so far".
    - **What it proves:** each exact lookup equals a brute-force scan of the same files, read whole without the
      catalog's pruning or the page index. The expected answer is computed by the test's own code from the ADRs.
    - **Datasets:** a seeded generated one (about 24,000 rows; `ISP_ORACLE_SEED` replays another seed) and the
      golden fixtures.
    - **Default seed:** 1,209 lookups, every answer equal. Every case the test is meant to meet was met: rows left
      out from quarantined, uncatalogued, superseded and self-test files, flagged and late rows, unknown starts,
      open ends, merged duplicates and untimed records.
    - **Seed 7:** also every answer equal.
    - **No search bug found.** One fault was in the test's generator: two reuses of one session key could overlap.
      It is fixed there.
    - **Cost:** about 4 minutes and 650 MB in a debug build, so the catalog integration job in CI takes longer.
    - **`support/mod.rs`:** `TestDb` moved out of `tests/postgres.rs` so both test files share it, with one
      addition: `write_with` takes the writer's settings.
  - **2.3c2 (`884335c`, CI run 48997271128: every job green, gate and not-gate; owner's go 12 Dec 2026):** the
    oracle against `isp-search` over its socket. Details in ADR 0030, "Built so far". In CI's pipeline job every
    answer was equal: clean 600, golden fixtures 404, identical lines 600, writer killed mid-file 560.
    - **`crates/search-oracle`** (development only, never packaged): the oracle model moved out of 2.3c1's test, so
      both use one copy, plus `isp-search-oracle`, built by `make build-static` for the pipeline suite. Since the
      scan now reads files in sorted order, 2.3c1's default seed plans 1,189 lookups, every answer still equal.
    - **The pipeline suite** runs it once the data is final, in the clean, identical-lines, writer-kill and
      golden-fixtures scenarios (gates) and on the real sample. The lookups go through a child running as the allowed
      uid (985), never root.
    - **Found: a Phase 1 test-data date that has gone stale.** `isp-replay synth` stamps every line "Nov 19". Weeks
      later that is beyond the 1-day late window, so monitor-mode admission flags every synthetic row and search
      rightly returns none.
      - The three synth scenarios that check search now move the lines to two hours before the run.
      - The other scenarios keep the fixed date, which none of their checks depends on.
      - The golden MikroTik fixtures keep their dates too (some test the clock checks), so the oracle there checks
        that their flagged rows are left out.
    - **Real sample (counts only, memory-only containers):**
      - **Monitor mode:** all 920,504 stored rows are flagged as late beyond the 1-day window. The oracle's 600
        lookups gave every answer equal to the scan, with each sampled row left out and counted. 0 unexplained;
        20,000 of 20,000 rows byte-exact.
      - **Enforce mode:** even the 30-day maximum window no longer admits the sample's lines, so all 920,806 are
        quarantined (919,898 `CLOCK_SKEW`, 606 `NAT_POOL_MISMATCH`, 302 `UNKNOWN_DEVICE`), with 0 unexplained.
        Nothing is searchable, so the oracle only checks that `_selftest` is refused.
        - **This run reports failed**, in both 2.3c2 runs: with nothing stored, the archive byte check has no row to
          sample, and `verify-raw` passes only when it sampled at least one. The data's age causes it, not 2.3c2's
          code, and the real sample runs only locally, never in CI. The check is left strict, because it is the
          archive check.
      - **Open for the owner:** a real row found by its own lookup, and a passing enforce run, need a sample younger
        than the late window: either a fresh export, or the sample's dates moved to the run's clock inside the
        memory-only containers. Until then the real sample shows equality and exclusion only.
- **2.4a (owner's go, 12 Dec 2026), in three sub-parts:** the Go API skeleton (prompt's 2.4a), bigger than one
  part. 2.4a1 is the service without a database. 2.4a2 (owner's go, 13 Dec 2026) was split again, being bigger than
  one part: 2.4a2a adds the database roles and `isp-monitor`'s polling, and 2.4a2b connects `isp-api` to PostgreSQL.
  - **2.4a1 (`ccfb236`, CI run 49017924411: every job green, gate and not-gate; owner's go 13 Dec 2026):**
    `services/api-go`. Details in ADR 0002, "Built so far", and `docs/runbooks/metrics.md` section 5.
    - **Go:** `toolchain go1.27.5` in `go.mod` (1.27.4 is installed; `go` fetched 1.27.5 into the module cache,
      checksum-verified, nothing system-wide). One module, `go.yaml.in/yaml/v3` v3.0.6.
    - **Config:** the `api` section in the example, the schema (8 new self-test cases, all rejected) and the same
      checks in Go.
    - **The service:** `isp-api run`, `check-config` and `version`; the API on `127.0.0.1:9660` with no endpoint
      yet (every path answers 404 in the error format), and `/metrics`, `/health`, `/ready` on `127.0.0.1:9650`.
      Request ids, logs without request data, connection, body, header and time bounds with metrics, and a
      graceful shutdown.
    - **Tests:** 25 Go tests: 7 config, 15 server, and 3 for the binary, one of which builds it and stops it with
      SIGTERM. Ten deliberate breaks (eight in the server, two in the config checks) were each caught by its test.
    - **Found on the way: every Rust binary carries the platform schema.** `inventory::PlatformSettings` builds
      `platform.schema.json` into each binary and checks the whole file at start, so the forward suite and the
      deploy test failed locally on binaries built before the schema had `api` ("'api' was unexpected"; 14 of 15
      forward scenarios, 8 of 18 deploy cases). With the binaries rebuilt they were run again (below). CI builds
      its own binaries in every job, so it was never affected. A test now holds `isp-api`'s own checks equal to the
      schema's `api` rules, since `isp-api` does not carry the schema itself.
    - **`openapi.yaml`:** held to the served routes and error codes by a test.
    - **CI:** `make go-check` inside `make check`; `make govulncheck` (v1.11.0) in the `make check` job.
    - **`deploy/firewall/check-internal-ports.sh`** now also checks 9640 (`isp-search`, missing since 2.3b3),
      9650 and 9660.
    - **Not yet:** no RPM, unit or SELinux policy (2.10a).
    - **Pushed on 13 Dec 2026** after the owner's "push it now" (committed the night before, owner: push when back).
      - **Local tests passed before it** with the rebuilt binaries:
        - `make check`: 430 Rust tests and the Go checks;
        - `make govulncheck`;
        - the forward suite (20 of 20);
        - the pipeline gate (18 of 18);
        - the crash and outage scenarios (3 of 3);
        - `make test-integration` (61 of 61);
        - `make test-rpm`, which also rebuilt `target/rpm` from the new binaries;
        - the deploy test (18 of 18, 41 minutes; it installs the RPMs from `target/rpm`).
      - **The UI seed** was not run locally: it uses the owner's UI-stack container name `isp-ui-postgres`. CI's UI
        job runs it.
  - **2.4a2a (`6af7331`, CI run 49118554580: every job green, gate and not-gate; owner's "proceed" 13 Dec 2026):**
    migration 17 and `isp-monitor` polling `isp-api`. Details in ADR 0031, "Built so far".
    - **Migration 17 (`0017_api_roles.sql`):** the group roles `api_reader` (the searchable views, the inventory
      and its history, every `isp_monitor` table; read-only) and `api_identity` (users: read, create, and change
      `status` only; roles and assignments: read). Credentials and sessions come with their tables in 2.4b, the
      audit function in 2.5. The login `isp_api` comes from the deploy in 2.10; the tests create it.
    - **Tests (`crates/catalog/tests/postgres.rs`):** one lists every privilege each role holds (database, schemas,
      every table, view, column, sequence and function, role attributes, memberships) and fails on any difference.
      The other runs on a catalog with Phase 1 data as a login holding both roles: it reads what the owner reads,
      creates, disables and enables a user, and is refused 31 other statements; each role alone is refused the
      other's half. Four deliberate grant breaks (a renamable user, segment rows readable, the device history
      left out, quarantined records granted to PUBLIC) were each caught by both tests.
    - **`isp-monitor`:** the target `isp-api` from `api.metrics_listen`, loopback only, and the shipped rule
      `api_down` (`service_not_ready` for 120 s, warning, inhibits nothing).
    - **Left out where `isp-api` does not run:** the deploy test drops the `api` section with `search` (and fails
      if either is still there), and the pipeline suite drops the section and the rule, because it requires every
      rule to have its data.
    - **Found on the way:** the catalog suite's CLI test still expected `schema_version=16`. A search for the old
      number had missed that form; `make test-integration` caught it locally.
    - **Local tests before the push (13 Dec 2026),** with the static binaries and the RPMs rebuilt:
      - `make check`: 430 Rust tests, the Go checks and the config validator;
      - `make test-integration`: 63 of 63 (catalog 32 with the two new tests, oracle 2, search-core 21,
        search-service 1, Kafka 7);
      - `make test-rpm`, which also rebuilt `target/rpm`;
      - the pipeline gate, 18 of 18 (22 minutes), and the crash and outage scenarios, 3 of 3, with the monitor
        running without `api` and `api_down` and every other rule having its data;
      - the deploy test, 18 of 18 (40 minutes): migration 17 applied by the non-superuser migrator, schema
        version 17;
      - the leak scan: no hits.
      - **Not run, not affected:** the forward suite (it uses no migration, no rules and no real `isp-monitor`, and
        the platform example did not change) and the fuzz smoke (no parser changed). The UI seed uses the owner's
        container name locally; CI's UI job runs it.
  - **2.4a2b (`81e42a1`, CI run 49126041145: every job green, gate and not-gate; `pgx` v5 approved with the owner's
    "proceed", 13 Dec 2026):** `isp-api` on PostgreSQL as `isp_api`. Details in ADR 0002, "Built so far", and
    `docs/runbooks/metrics.md` section 5.
    - **Modules:** `github.com/jackc/pgx/v5` v5.13.0 and the five it brings (`docs/dev-setup.md`); `govulncheck`
      finds no vulnerability.
    - **Config:** `api.user`, `api.password_file` and `api.db_max_connections` in the example, the schema and
      `isp-api`'s own checks. The host, port, database and sslmode come from the `catalog` section, under the Rust
      catalog's rules (loopback, `disable`). `api.user` may not be `catalog.user`, checked by `isp-api` and by the
      config validator (3 new self-test cases, all rejected).
    - **The service:** a bounded pool whose connections ignore the `PG*` environment, set their session limits,
      and read the password file for each new connection. `/ready` checks both roles every 2 s and gives one of a
      fixed list of reasons; metrics for the check and the pool. A bad password file at the start is exit 2.
    - **Tests:** without PostgreSQL in `make check` (the password-file rules, every error's reason, the environment
      ignored, the binary with no catalog, an unsafe password file at the start). Against PostgreSQL in
      `make test-integration` and CI's catalog job, which now installs Go: 3 catalog tests (ready with both roles
      and the session settings; 7 failure cases each with its reason and no password in a reason, log line or
      metric; recovery without a restart after a grant and after a password change) and the binary ready on the
      example config. `openapi.yaml` lists every `/ready` answer, held to the reasons by a test. Eight deliberate
      breaks (the `api.user` pattern, a SQLSTATE's reason, the mode check, a session limit, the `users` or the
      `isp_monitor` part of the check, a reason's words, an answer left out of `openapi.yaml`) were each caught.
    - **The test helper (`internal/testpg`)** creates a database per test from the migration files, as the
      catalog's runner applies them, and serializes its changes across test processes with an advisory lock,
      because roles belong to the whole server.
    - **The deploy runbook** now says to leave out the `api` section, like `search`, until 2.10 packages `isp-api`.
    - **Local tests before the push (13 Dec 2026),** with the static binaries rebuilt (the schema changed):
      - `make check`: 430 Rust tests, the Go checks (`go mod verify` included) and the config validator (78 of 78
        broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 67 of 67 (catalog 32, oracle 2, search-core 21, search-service 1, Kafka 7, and
        `isp-api`'s 4);
      - the forward suite, 20 of 20 (it runs the example config, `api` section included, through the binaries);
      - the leak scan: no hits.
      - **Not run, not affected:** the pipeline gate, the crash and outage scenarios and the deploy test leave out
        the `api` section, the only part of the schema that changed, and no Rust code changed. `make test-rpm`
        checks installation, accounts, `--version`, units, modes and removal, none of which reads the schema's
        `api` rules. The fuzz smoke: no parser changed. The UI seed uses the owner's container name locally; CI's
        UI job runs it.
- **2.4b (owner's "proceed", 13 Dec 2026), in four sub-parts:** login and sessions (prompt's 2.4b; ADR 0031
  decisions 1 to 9): 2.4b1 passwords; 2.4b2 migration 18 and `isp-api bootstrap-admin`; 2.4b3 sessions; 2.4b4 CSRF,
  throttling and lockout. The owner approved `golang.org/x/crypto` v0.61.0 for Argon2id, the split, and the choices
  listed in ADR 0031, "Built so far".
  - **2.4b1 (`5e4f44d`, with the fix `4cb1f2e`; CI run 49137001877: every job green, gate and not-gate):**
    `services/api-go/internal/password`. Details in ADR 0031, "Built so far".
    - **Modules:** `golang.org/x/crypto` v0.61.0 (only `argon2` and `blake2b` compiled in) with `golang.org/x/sys`
      v0.51.0 (`cpu`); `golang.org/x/text` raised to v0.45.0 and used directly for NFKC; `golang.org/x/sync` raised
      to v0.25.0. `govulncheck`: no vulnerability.
    - **Hashing:** Argon2id at 64 MiB, 3 passes and 4 lanes; about 74 ms per hash on the development machine
      (i7-1185G7, `BenchmarkTheRecommendedSetting`), under ADR 0031's 0.2 to 0.5 s target, which is measured on
      the pilot (2.10d).
    - **Config:** `api.password_hashes_at_once` (1 to 16, default 4) in the example, the schema, `isp-api`'s checks
      and the validator (one new self-test case, rejected). `/metrics` has the hasher's series; nothing hashes
      until the login in 2.4b3.
    - **Tests:** four known answers from the reference C implementation (Ubuntu's `argon2` 0~20190702+dfsg-5 in a
      throwaway container: two at the production setting, ASCII and not, and two older settings that are to be
      written again); 23 refused stored hashes; NFKC; an overlong input never hashed; the limit at once with a
      waiting and a cancelled hash; 40 rule cases. Thirteen deliberate breaks (the setting, strict Base64,
      NFKC, the compare, the rehash flag, the wait count, two ceilings, the minimum length, control characters,
      runs, look-alikes at the edges, the username) were each caught.
    - **Found on the way:** a look-alike at the edge of a common word (`@dministrator2026!!`) was trimmed away with
      the digits around it; the rules now try up to four look-alike characters at each edge.
    - **Local tests before the push (13 Dec 2026),** with the static binaries rebuilt (the schema changed):
      - `make check`: 430 Rust tests, the Go checks (`go mod verify` included) and the config validator (79 of 79
        broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `isp-api`'s integration tests against PostgreSQL (`make test-integration`'s Go line), 4 of 4, because the
        binary's wiring changed;
      - the forward suite, 20 of 20 (it runs the example config, `api` section included, through the binaries);
      - the leak scan: no hits.
      - **Not run, not affected:** `make test-integration`'s Rust parts, the pipeline gate, the crash and outage
        scenarios and the deploy test (no Rust code, migration or rule changed, and those suites leave out the
        `api` section, the only part of the schema that changed); `make test-rpm` (it reads no schema rule); the
        fuzz smoke (no parser changed). The UI seed uses the owner's container name locally; CI's UI job runs it.
    - **CI run 49133799430 (`5e4f44d`): one gate test failed;** every other job passed, the not-gate job
      included.
      - **What failed:** in the catalog integration tests, `search-service`'s
        `lookups_over_the_socket_return_the_callers_rows_with_their_ids_and_window` (part 2.3b3). It read
        `/metrics` between a scrub pass marking the changed segment (`isp_search_segments_changed 1`) and the same
        pass adding its counts, so the failure counts it checks were still 0.
      - **The service is right:** the segment is excluded at once, and a pass's counts come at its end. The test now
        waits for both, within the same 30 s.
      - **Proof:** with a 500 ms pause put between the two for the check only, the old test failed at the same line
        every time and the new one passed.
      - **What the local tests missed:** nothing in 2.4b1's code. The race is in a 2.3b3 test and had passed every
        earlier run, locally and in CI.
      - **Fixed** in `4cb1f2e`, after `make check`, the whole `make test-integration` and the leak scan. Its CI run,
        49137001877, passed every job, gate and not-gate.
  - **2.4b2 (`d3ab5ee`; CI run 49151061808: every job green, gate and not-gate):** migration 18 and
    `isp-api bootstrap-admin`. Details in ADR 0031, "Built so far",
    `docs/schema/catalog-v1.md` ("Accounts: `isp_auth`") and the new `docs/runbooks/accounts.md`.
    - **Migration 18 (`0018_auth_credentials.sql`, schema `isp_auth`):** `credentials` and `one_time_tokens`, with
      checks on a hash's form and on a token's length, purpose and 30 minutes. `api_identity` reads and adds rows,
      changes only a password's columns and a token's end, and deletes nothing.
    - **Changed from the plan:** the design gate's row said `api_identity` may add the first role assignment. It may
      not, which is stricter:
      - `user_roles` stays read-only to it;
      - the first `platform_admin` comes only from the function `isp_auth.bootstrap_admin`, which runs with its
        owner's rights and a fixed search path, may be called only by `api_identity`, refuses while an active admin
        exists, and takes the advisory lock 7464321004;
      - so the login cannot give any account a role, even when there is no admin.
    - **`isp-api bootstrap-admin --config PATH --username NAME [--recover]`** (`cmd/isp-api/bootstrap.go`,
      `internal/accounts`):
      - logs in as `api.user`, as `isp-api` does;
      - prints a one-time token (32 random bytes, 43 characters) on stdout once; the database keeps its SHA-256;
      - **`--recover`:** for an existing `platform_admin`: active again, password cleared, earlier tokens ended, a
        new token;
      - **the system log:** every outcome is one line there (facility auth): a notice for a bootstrap, a warning
        for a recovery, an error for a failure. A refusal's line does not name the account. No token is in any
        line, and without the system log nothing is changed;
      - **exit codes:** 0 done; 1 refused or failed; 2 usage, username, config or password file.
    - **Tests without PostgreSQL (`make check`):**
      - bad usernames are refused before the database;
      - the token's form and its hash; each database answer's refusal;
      - the command's arguments, config and password file (exit 2, the system log never opened);
      - no PostgreSQL (exit 1 and an error line);
      - the real syslog writer: facility auth, with the three severities.
    - **Tests against PostgreSQL (`make test-integration` and CI's catalog job):**
      - **7 accounts tests:**
        - the bootstrap's rows, with the token nowhere in the database (a search of every table);
        - only the first bootstrap makes an admin; a disabled admin and a viewer do not count; a taken username is
          refused;
        - four at once make one admin;
        - recovery's effects, twice;
        - recovery only for admins, including an admin made by hand without credentials;
        - 13 statements refused to the login;
        - 21 rows as the superuser, well-formed and malformed, each accepted or refused by the right check.
      - **2 command tests:**
        - exit codes, stdout, stderr and every system-log line for a bootstrap, a refused one, a recovery and a
          refused one, with no token outside stdout;
        - a login without `api_identity`, no system log, a system log that takes no line, and a catalog without
          migration 18.
      - **The Rust catalog suite:**
        - `api_identity`'s exact privilege list now has migration 18's grants;
        - the login is refused 40 statements (31 before), the reader alone 6 (3 before);
        - schema version 18;
        - on a catalog migrated by a non-superuser owner, as the deploy's migrator is, the function runs with that
          owner's rights: called by a login holding `api_identity`, it makes the first admin and refuses a second
          (SQLSTATE `ISA01`). The Go tests migrate as the development superuser, so they could not show this.
    - **Deliberate breaks: 19, of which 18 were caught:**
      - in the migration: no advisory lock, disabled admins counted, a 29-minute token, a whole-table `UPDATE`, the
        function left to PUBLIC;
      - in the function's rights: run with the caller's rights; its owner without the right to add a role
        assignment. The Go tests pass with the second, because their owner is the superuser; the Rust test with a
        non-superuser owner catches it;
      - in `Recover`: old tokens kept, the password kept, the account left disabled, any account recovered;
      - in the token and its refusals: the hash of the raw bytes, any unique violation taken for a taken username;
      - in the command: the token in the system log, the token on stderr, the change made before the system log's
        failure was noticed, a system-log line not taken ignored, no SQLSTATE in a failure.
      - **The 19th changes nothing:** leaving out `REVOKE ALL ON SCHEMA isp_auth FROM PUBLIC`. PostgreSQL gives
        PUBLIC no right on a schema made by `CREATE SCHEMA`. The statement stays, as in migration 4.
    - **For 2.4b3 (done in 2.4b3a):** `/ready`'s check should then also read `isp_auth`, which the login needs,
      with "migration 19 is needed" in its reason.
    - **Local tests before the push (13 and 14 Dec 2026),** with the static binaries and the RPMs rebuilt
      (`isp-catalog` carries the migrations):
      - `make check`: 430 Rust tests, the Go checks (`go mod verify` included) and the config validator (79 of 79
        broken configs rejected), run again after the last change;
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 76 of 76 (catalog 32, oracle 2, search-core 21, search-service 1, Kafka 7, and
        `isp-api`'s 13, 9 of them new); the owner test again after it was extended;
      - `make test-rpm`, which also rebuilt `target/rpm`;
      - the pipeline gate, 18 of 18 (22 minutes), and the crash and outage scenarios, 3 of 3 (8 minutes, no
        discard, nothing unexplained), with migration 18 applied by the new `isp-catalog`;
      - the deploy test, 18 of 18 (38 minutes): migration 18 applied by the non-superuser migrator, schema
        version 18;
      - the leak scan: no hits.
      - **Not run, not affected:** the forward suite (it uses no migration, and neither the platform example nor
        the schema changed) and the fuzz smoke (no parser changed). The UI seed uses the owner's container name
        locally; CI's UI job runs it.
  - **2.4b3 (owner's "proceed", 16 Dec 2026), in three sub-parts,** each pushed and stopped for the owner's "go":
    2.4b3a migration 19 and the session store, with no HTTP; 2.4b3b1 the login, logout and session endpoints, the
    cookie, the limits in config, and the store's wiring into `isp-api`; 2.4b3b2 the password change. 2.4b3b was
    split in two at its start (the owner's second "proceed", 16 Dec 2026), being more than one part. 2.4b4 (CSRF,
    throttling, lockout) stays as planned.
  - **2.4b3a (`f0cb6f3`; CI run 49820495660: every job green, gate and not-gate):** migration 19 and the session
    store. Details in ADR 0031, "Built so far", and
    `docs/schema/catalog-v1.md` ("Accounts: `isp_auth`").
    - **Migration 19 (`0019_auth_sessions.sql`):** `isp_auth.sessions`, keeping only a token's SHA-256, with checks
      on the state, the expiry (idle never past absolute, absolute at most 24 hours) and the end with its reason.
      `api_identity` reads, adds and deletes rows, and changes only the last use, the idle expiry and the end.
    - **`internal/token`:** the one-time token's code moved out of `internal/accounts`, now shared with sessions; a
      token is valid only as exactly 43 unpadded URL-safe Base64 characters (Go's decoder skips line breaks, so
      they are refused first).
    - **`internal/sessions`:** `Start`, `Replace` (a new id, with an optional change in the same transaction),
      `Check`, `End`, `Cleanup` and the metrics. Defaults: idle 30 minutes, absolute 8 hours, 3 per user (the
      oldest ends), 30 in all (a new one is refused), with advisory lock 7464321005. Not yet used by `isp-api`.
    - **`bootstrap-admin --recover`** now ends every session of the account (`recovered`) in its transaction, after
      the same lock.
    - **`/ready`** also reads no row of each `isp_auth` table; its reasons now say "migration 19 is needed", and so
      does `bootstrap-admin`'s for a missing function.
    - **Tests without PostgreSQL (`make check`):** the limits' checks, a malformed token never reaching the
      database, the exact metrics text, a token's randomness, hash and form (line breaks included).
    - **Tests against PostgreSQL (`make test-integration` and CI's catalog job):**
      - **10 session tests:** a session started and checked (an IPv4-mapped address kept as IPv4, no address, the
        token nowhere in the database); idle and absolute expiry, with use never moving idle past absolute; 3 per
        user; the platform's cap; 10 users logging in at once under a cap of 5; ending, and a disabled account's
        session; `Replace` with a failing change rolled back; cleanup of only old rows; 8 statements refused to the
        login; 16 malformed rows refused by the table;
      - **accounts:** a recovery ends the account's 2 sessions, and their checks then fail;
      - **`/ready`:** a login without `isp_auth`'s grants (missing privileges) and a catalog without migration 19
        (schema not ready);
      - **the Rust catalog suite:** `api_identity`'s exact privilege list with migration 19's grants; the login is
        refused 44 statements (40 before), the reader alone 7 (6 before); schema version 19.
    - **Deliberate breaks: 15, all caught,** after two test gaps they showed were closed:
      - in the migration: the whole table updatable, no 24-hour ceiling, a reason without an end;
      - in the store: no advisory lock (caught by the logins at once), the per-user limit one higher, expired
        sessions counted for it, the cap one higher, use moving idle past absolute, a disabled account keeping its
        session, `Replace`'s change outside the transaction, cleanup ignoring the time kept;
      - elsewhere: a recovery keeping sessions, `/ready` not reading `sessions`;
      - **the two gaps:** expiry not checked passed at first, because the expired sessions in the test had not been
        used for 30 s and the use's own condition refused them; a session used 10 s ago now catches it. A token
        form not checked passed, because Go's strict Base64 decoder still skips line breaks; tokens with them are
        now in the test.
    - **Local tests before the push (16 Dec 2026),** with the static binaries and the RPMs rebuilt (`isp-catalog`
      carries the migrations):
      - `make check`: 430 Rust tests, the Go checks (`go mod verify` included) and the config validator (79 of 79
        broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 86 of 86 (63 Rust, and `isp-api`'s 23, 10 of them new);
      - `make test-rpm`, which also rebuilt `target/rpm`;
      - the pipeline gate, 18 of 18 (23 minutes), and the crash and outage scenarios, 3 of 3 (9 minutes, no
        discard, nothing unexplained), with migration 19 applied by the new `isp-catalog`;
      - the deploy test, 18 of 18 (44 minutes): migration 19 applied by the non-superuser migrator, schema
        version 19;
      - the leak scan: no hits.
      - **Not run, not affected:** the forward suite (it uses no migration, and neither the platform example nor
        the schema changed) and the fuzz smoke (no parser changed). The UI seed uses the owner's container name
        locally; CI's UI job runs it.
    - **For 2.4b3b (done in 2.4b3b1, `Require`):** `Check` answers a session in any state the table allows, so the
      endpoints must allow everything only to `active`, and only the password change and logout to
      `password_change`; a `pending_second_factor` row (none is made before MFA) must get nothing.
  - **2.4b3b1 (`5d23e1a`; CI run 49838104808: every job green, gate and not-gate):** the login, logout and session
    endpoints. Details in ADR 0031, "Built so far",
    `openapi.yaml` and `docs/runbooks/accounts.md`, section 6.
    - **`internal/auth`:** `POST /api/v1/auth/login`, `POST /api/v1/auth/logout`, `GET /api/v1/auth/session`, and
      `Require` for every later endpoint. The route table is now assembled in `cmd/isp-api` (`apiRoutes`), where
      the OpenAPI test moved; `server.ReadBody`, `WriteError` and `WriteJSON` serve other packages.
    - **Login:** a password, or a one-time token in the password field, used up in the session's transaction
      (`accounts.UseToken`); a stronger hash written at the login (`accounts.Rehash`); every failure 401
      `login_failed` with one message and one hash (moved forward from 2.4b4); the browser's earlier session ended
      as `replaced` (`sessions.Start` now takes it, and the login's own change, in its transaction).
    - **Cookie:** `__Host-isp_session; Path=/; HttpOnly; Secure; SameSite=Strict`, cleared at logout and for any
      session that is over or never was.
    - **Config:** `api.session_idle_minutes`, `api.session_absolute_hours`, `api.sessions_per_user`,
      `api.sessions_max` in the example, the schema, `isp-api`'s checks and the validator (three new broken configs,
      82 in all).
    - **In `isp-api`:** the store and the handler with their series on `/metrics`, and the removal of old rows
      every 10 minutes. The start computes one hash (the one unknown accounts are checked against).
    - **To check in 2.10a:** nginx must set `X-Real-IP` to `$remote_addr`; the client address in the journal and
      the session row comes from it.
    - **Tests without PostgreSQL (`make check`):** the cookie's exact flags; one cookie of the name or none; the
      client address (nginx's header, two headers, a zone, garbage); 12 bodies that are not one username and one
      password in a UTF-8 form, refused before the database; `Require` and logout without a session; the routes;
      the metrics text; 7 config refusals and three broken configs in the validator; the OpenAPI match (now in
      `cmd/isp-api`); the binary without PostgreSQL answers a login 503 `unavailable`.
    - **Tests against PostgreSQL (`make test-integration` and CI's catalog job), 11 new:**
      - **9 in `internal/auth`, through a real server:** a password login with its cookie, row (client address
        from `X-Real-IP`), answer, logout and journal lines; 11 failed logins with one answer and one hash each
        (none for a password over 512 bytes) and no typed value in the journal; a one-time token once, then
        `password_change` only, another account's and an expired token refused; eight logins with one token at
        once make one session; a must-change password and an older hash replaced; no fixation (a failed login ends
        nothing, a login ends the browser's session as `replaced`, a made-up token never becomes one); the two
        limits; an expired session, a disabled account's and a `pending_second_factor` one; a login without
        `SELECT` on the credentials answers 503 with the failure's class only. Each test ends by checking that no
        password or token is in any log line or in `/metrics`.
      - **`internal/sessions`:** a login ends the browser's session before counting the account's, so it ends no
        other; a failed change ends nothing.
      - **`internal/accounts`:** `FindLogin`, `TokenOwner`, `UseToken` (also two transactions at once: the second
        waits and finds the token used) and `Rehash`.
      - **The binary:** a bootstrap token logs in to `isp-api run` on the example config, the session answers and
        logs out, with the series on `/metrics` and the journal lines in order.
    - **Deliberate breaks: 20, all caught** after one test was added and three breaks rebuilt:
      - in the login: no hash for an unknown account, a token giving a full session, must-change ignored, the
        token not used up, the browser's session kept, no rehash, an unknown account's own answer, the typed
        username or the secret in a journal line, `X-Real-IP` ignored, JSON taken as a form;
      - in the cookie and `Require`: no `HttpOnly`, `SameSite=Lax`, `password_change` on a full route, another
        state served, an over session's cookie kept; logout ending nothing;
      - in the store, the accounts and the config: `Start` leaving the browser's session, a used token used again,
        a cap below the per-user limit accepted;
      - **what they showed:** "a used token used again" passed at first, because the token check before the
        transaction already refuses a used token and the eight logins at once never met inside it; a direct test
        with two open transactions now catches it. Three breaks did not compile and were rebuilt; a form sent as
        `text/plain` was added so the content-type check is tested on its own.
    - **Local tests before the push (16 Dec 2026),** with the static binaries rebuilt (the schema changed):
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 97 of 97 (63 Rust, and `isp-api`'s 34, 11 of them new);
      - the forward suite, 20 of 20 (13 minutes; it runs the example config, `api` section included, through the
        binaries);
      - the leak scan: no hits.
      - **Not run, not affected:** the pipeline gate, the crash and outage scenarios and the deploy test (no Rust
        code or migration changed, and those suites leave out the `api` section, the only part of the schema that
        changed); `make test-rpm` (it reads no schema rule); the fuzz smoke (no parser changed). The UI seed uses
        the owner's container name locally; CI's UI job runs it.
  - **2.4b3b2 (`f8cdd29`; CI run 49847348178: every job green, gate and not-gate):** the password change.
    Details in ADR 0031, "Built so far", `openapi.yaml` and
    `docs/runbooks/accounts.md`, section 6.
    - **`POST /api/v1/auth/password`** (`internal/auth`): a `password_change` session sends `new_password` alone;
      an active one also `current_password` (one hash; 403 `wrong_password` changes nothing). The rules of 2.4b1
      apply (400 `password_rejected`, naming the rule).
    - **`sessions.Replace`** now takes the asking session's token and refuses (`ErrEnded`, nothing changed) unless
      it is a live session of the account, checked after the sessions' lock, so a change from another browser
      meanwhile is never undone. In its transaction `accounts.SetPassword` stores the hash, clears must-change,
      sets `password_changed_at` and ends the account's unused tokens; then every session of the account ends as
      `password_changed` and a new, active one starts, whose cookie is the answer's.
    - **New:** two error codes (`wrong_password`, `password_rejected`), `isp_api_password_changes_total{result}`,
      and the journal lines `password changed` and `password change refused`.
    - **Tests against PostgreSQL:**
      - **2 in `internal/auth`:** the forced change after a token (a refused short password, then the change: the
        asking session over, a new active one, the hash, must-change cleared, every token ended, the new password
        logging in); the chosen change (no current password, a wrong one costing one hash and changing nothing,
        two rule refusals, then the change: both of the account's sessions over, another account's not, the old
        password refused, the new one logging in, the metrics and journal lines, nothing typed in the journal);
      - **`internal/sessions`:** `Replace` refused for another account's session, an ended one, none and a
        malformed one, changing nothing;
      - **the binary:** a token login, the forced change, the old session over, logout, and a login with the new
        password, with the series and the journal lines in order.
    - **Deliberate breaks: 11, all caught** (one rebuilt so it compiled): the current password not required or
      not checked; the rules not applied; the account's sessions kept; unused tokens kept; must-change kept; the
      new session keeping the old state; an ended or another account's session allowed to change; no new cookie;
      the new password in the journal.
    - **Local tests before the push (16 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 99 of 99 (63 Rust, and `isp-api`'s 36, 2 of them new and two extended);
      - the leak scan: no hits.
      - **Not run, not affected:** no config, schema, migration or Rust code changed, so the static binaries are
        the same and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. The UI seed uses the owner's container name
        locally; CI's UI job runs it.
  - **2.4b4 (owner's "proceed", 16 Dec 2026), in two sub-parts,** split at its start, each pushed and stopped for
    the owner's "go": 2.4b4a CSRF; 2.4b4b throttling and lockout (in memory, keyed by an HMAC of the username with
    a key made at start, so no migration), with a check that every test the prompt asks of 2.4b is there.
  - **2.4b4a (`5510969`; CI run 49862153769: every job green, gate and not-gate):** CSRF (ADR 0031 decision 9). Details in ADR 0031, "Built so far", `openapi.yaml` and
    `docs/runbooks/accounts.md`, section 6.
    - **`internal/auth/csrf.go`:** every request that may change state, the login included, needs
      `Sec-Fetch-Site: same-origin` and `Origin` equal to `https://` and its `Host`, each exactly once, checked
      before the database. With a session it also needs the session's token: the session answer's `csrf_token`
      (the 32-byte secret of migration 19 under a new random mask each time, 86 characters), in `X-CSRF-Token` or
      a form's `csrf_token` (the header first; a form read for it is put back for the handler). `Require` checks
      it for every such route, after the session; logout asks it only of a live session.
    - **New:** the error code `csrf_failed` (403), `isp_api_csrf_failures_total{reason}` (`fetch_site`,
      `origin`, `token`) and the journal warning `csrf check failed` (the reason; the account's id for `token`;
      the client). The runbook's journal table also gained the `logout` and `session check` database lines,
      there since 2.4b3b1.
    - **For 2.10a:** the origin is the request's `Host` as nginx passes it, so nginx must use
      `proxy_set_header Host $http_host` and answer only the platform's own name. Both checks are required, as
      the ADR says, so a browser without `Sec-Fetch-Site` (Safari before 16.4) cannot log in.
    - **Open, with ADR 0029:** its `Referrer-Policy: no-referrer` makes browsers send `Origin: null` on the
      platform's own plain form posts (HTMX requests keep their origin), which the check refuses. Proposed:
      `Referrer-Policy: same-origin`, which still sends no `Referer` to other sites. Needed before the UI posts a
      plain form (an export's download, for instance). For the owner.
    - **Tests:**
      - **unit (no database):** the token (100 masks all different; every kind of wrong token refused, each of
        the three length checks needed); where a request came from (20 cases); which methods are checked; where
        the token is read from (11 cases, the body put back, a broken body answered); every route that may change
        state refusing a request from elsewhere before the database, with its journal line and metric.
      - **against PostgreSQL:** logins from elsewhere or without the headers refused, with no hash and no session;
        a new mask in each answer; a password change refused six ways, the password unchanged and the session
        going on; the token in a form field; an old session's token refused by the new session; a live session's
        logout refused without its token, an ended one's not; 16 journal lines and the three series.
      - **the binary:** every request from the same origin with the session's token, a logout without it refused,
        and the series on `/metrics`.
      - The integration helpers send what the platform's own pages send, with the token from each session's
        answer; `send` sends exactly the headers given.
    - **Deliberate breaks: 29, all caught**, one only after a test was added:
      - the mask left out or all zeros; any token of the right form fitting; each of the three length checks
        removed;
      - `Sec-Fetch-Site` not checked or allowed twice; `Origin` not compared with `Host`, allowed over HTTP,
        allowed twice, or matched with no `Host`; GET checked, PUT not;
      - the header ignored or the first of two taken; a form read without its type, not put back, its token taken
        from a malformed form or from two fields;
      - the failure not counted or the account not named; the login's check, logout's origin or token, and
        `Require`'s origin or token left out; the answer's token from no secret; `csrf_failed` answered 400.
      - **The one first missed:** the decoded length. A token with one line break leaves a length the decoder
        refuses anyway; one with two decodes to 63 bytes, which without the check would panic. That case is now
        tested.
    - **Local tests before the push (16 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 100 of 100 (63 Rust, and `isp-api`'s 37: 1 new, and every other one now sending
        the browser's headers and the session's token);
      - the leak scan: no hits.
      - **Not run, not affected:** no config, schema, migration or Rust code changed, so the static binaries are
        the same and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. Nothing in the UI calls the API yet; the UI
        seed uses the owner's container name locally, and CI's UI job runs it.
  - **2.4b4b (`80c1dba`; CI run 49874994085: every job green, gate and not-gate):** throttling and lockout (ADR 0031
    decision 5); with it 2.4b is complete. Details in ADR
    0031, "Built so far", `openapi.yaml` and `docs/runbooks/accounts.md`, section 6.
    - **Read as:** the backoff per username and per client address, the 15-minute lock per username only (an
      address is shared behind a NAT, and the decision's early unlock is an account's). From the 5th failure in
      15 minutes each attempt waits 1 s, doubling: up to 16 s for a username before its 10th failure locks it,
      up to 60 s for an address.
    - **`internal/auth/throttle.go`:** every password check goes through it, a login's and a chosen change's
      current password. A refused attempt is 429 `too_many_attempts` with `Retry-After`, before the account is
      read, without a hash, unknown usernames alike. An attempt counts when let in and is taken back if it
      succeeds or ends without an answer (database, `sessions_full`); a success clears its username, never its
      address. While a username waits, a secret in a token's form is still checked, as a token only.
    - **In memory:** HMACs of usernames under a key made at start; an IPv6 client by its /64; at most 100,000 keys
      of a kind, a random one forgotten beyond. A restart clears every lock: the interim early unlock until the
      admin endpoints and the audit (2.5) bring the decision's audited one.
    - **New:** the error code `too_many_attempts` (429), the result `throttled` in `isp_api_logins_total` and
      `isp_api_password_changes_total`, `isp_api_login_locks_total`, `isp_api_login_throttle_keys{kind}`,
      `isp_api_login_throttle_evictions_total`, and the journal warning `login locked`.
    - **The spec's tests for 2.4b** are all there; ADR 0031 names each one's test.
    - **Tests:**
      - **unit, on a clock of their own:** a username waiting 1 to 16 s then locked for 15 minutes from any
        address; an address waiting up to 60 s and never locked; the window's edge; a success clearing its
        username only; 50 attempts at once letting 5 in; an abandoned attempt taken back with its lock; a token
        going on while its username waits, not while its address does; the keys; a full table and the sweep;
        `Retry-After` rounded up.
      - **against PostgreSQL:** the waits and the lock through the API, with no hash for a refused attempt and
        `login locked` naming the account; the bootstrap token logging in while locked, with no hash, clearing
        the username and not the address; an unknown username answered the same; a session's wrong current
        passwords making the change and the logins wait; a login refused at the cap or without the database
        counting nothing.
      - **Changed for the throttle:** each case of `EveryFailedLoginHasOneAnswer` starts in a new window, and
        `LoginsAtOnceWithOneToken` allows the logins beyond the first 5 to wait.
    - **Deliberate breaks: 30, all caught** (one rebuilt so it compiled):
      - no backoff, from the 6th failure, without doubling or without the 60 s cap; no lock, a lock of one
        minute, addresses locked too; the window never ending or a tick longer; failures not counted;
      - a success clearing the address or keeping the username; an abandoned attempt kept, or keeping its lock;
        a token never going on, or going on while its address waits;
      - one key for every username; an IPv6 address by itself; a full table never forgetting; no sweep; the lock
        not reported;
      - the login or the password change not throttled; a hash while only a token may be checked; a login's or
        a change's success not reported; a failed login taken back; a login refused at the cap or without the
        database counted; `Retry-After` rounded down.
    - **Local tests before the push (16 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 102 of 102 (63 Rust, and `isp-api`'s 39, 2 of them new and four changed);
      - the leak scan: no hits.
      - **Not run, not affected:** no config, schema, migration or Rust code changed, so the static binaries are
        the same and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. Nothing in the UI calls the API yet; the UI
        seed uses the owner's container name locally, and CI's UI job runs it.
- **2.4c (owner's "proceed", 17 Dec 2026), in two sub-parts,** split at its start, each pushed and stopped for the
  owner's "go": 2.4c1 the role table and tenant scopes, with no HTTP; 2.4c2 every route's permission, the check
  before the handler and the authorization matrix (prompt's 2.4c; ADR 0031 decision 10).
  - **2.4c1 (`cdee9a8`; CI run 50067955473: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", which has the whole table.
    - **`internal/roles`:** sixteen permissions; which role grants which; what an account's assignments grant,
      per permission, as a scope of tenants. An assignment without a tenant means every tenant and is taken only
      for `platform_admin` and `auditor`; the five platform-wide permissions (users, settings, server health,
      audit, export history) need it. An unknown role, a tenant-less assignment of another role and a malformed
      one grant nothing and are answered with their reason. A scope is a query's condition:
      `tenant_id = ANY($n)`, `TRUE` for every tenant, `FALSE` for none.
    - **`internal/accounts.Assignments`:** an account's assignments, read as `api_identity`, oldest first.
    - **Read as, for the owner:** search, export, full usernames, NAT mappings and raw lines are the
      investigator's only, against the spec's "platform admin: all of the above" (D-14 and ADRs 0032 and 0033
      give names and raw lines to investigators only); `device_admin` reads the operations pages it needs; masked
      usernames are the viewer's only.
    - **Tests:**
      - **unit:** the table written out a second time by the permissions' names, each role for one tenant and
        for every tenant; assignments adding up (tenants once and sorted, every tenant taking in the rest, a
        `platform_admin` for one tenant without the platform's permissions); 16 assignments that grant nothing,
        each with its reason; the scope (a copy, rows without a tenant); the condition, its argument's number and
        copy, and a panic for anything but a column's name.
      - **against PostgreSQL:** the catalog's roles equal to the table's; the condition on rows of three tenants
        and none, after a query's own argument; the assignments query (order, every tenant, none, another
        account's rows, a malformed id refused).
    - **Deliberate breaks: 36, all caught** (one rebuilt so it compiled):
      - the table: the investigator without search or full names; the viewer searching or seeing full names;
        `platform_admin` searching or reading the audit; `device_admin` seeing raw lines; the auditor managing
        users or acting on alerts; the viewer for every tenant; the auditor never; a platform-wide permission for
        one tenant, or `server.view` not platform-wide; a permission left out of the list;
      - what grants nothing: an unknown role not reported; both a tenant and every tenant, any tenant text, a
        64-character tenant; no tenant on any role;
      - the scopes: tenants not sorted; every tenant not taking in the rest; rows without a tenant seen with
        every tenant or with some; `Tenants` not a copy; `Can` for any tenant; `Empty` for every tenant;
      - the condition: every tenant as none and none as every; the wrong placeholder; the argument not a copy;
        any column, or an unanchored column rule;
      - the query: every row for every tenant; the roles newest first; another account's rows; the tenant
        dropped.
    - **Local tests before the push (17 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 105 of 105 (63 Rust, and `isp-api`'s 42, 3 of them new);
      - the leak scan: no hits.
      - **Not run, not affected:** no config, schema, migration or Rust code changed, and nothing serves the new
        package yet, so the static binaries are the same and the forward suite, the pipeline gate, the crash and
        outage scenarios, the deploy test, `make test-rpm` and the fuzz smoke cannot see the change. Nothing in
        the UI calls the API yet; the UI seed uses the owner's container name locally, and CI's UI job runs it.
  - **2.4c2 (`68a396c`; its CI run 50080750874 failed in the forward suite, as below; fixed in `225fb92`, CI run
    50304834078: every job green, gate and not-gate):** with it 2.4c is complete. Details in ADR 0031, "Built so
    far", `openapi.yaml` and `docs/runbooks/accounts.md`, section 7.
    - **Every route declares its permission:** `Public` (the login and logout), `AnySession` (the session's answer
      and the password change, also for a session that must change its password) or `Allow` with a permission of
      the role table; `server.New` refuses a route without one, and `openapi.yaml` gives each as
      `x-isp-permission`. `Require` is now the package's own `require`.
    - **`internal/auth/allow.go`:** after the session, its state and the CSRF checks, `Allow` reads the account's
      assignments at every request and lets it through only for a permission granted for at least one tenant,
      giving the handler the session, the rights and those tenants; otherwise 403 `forbidden`, and 503
      `unavailable` when the assignments cannot be read.
    - **New:** the error code `forbidden` (403); `isp_api_forbidden_total{permission}` and
      `isp_api_role_assignments_ignored_total{reason}`; the journal warnings `request forbidden` and `role
      assignment ignored`; `roles.Reasons`.
    - **The matrix (`cmd/isp-api/matrix_test.go`):** every endpoint × eight callers (no session, a password to
      change, no role, and each role alone). Its rows are held to the routes in `make check`; against PostgreSQL
      every cell goes through the server `main` builds, each with a new session. The same check is shown to find a
      wrong cell and a route that never checks. Four rows now, one per endpoint; each later part adds its own.
    - **Tests:**
      - **unit:** a route without a permission refused; each route's permission; `Allow` taking only the role
        table's permissions; the matrix's rows against the routes, and the gaps it finds (a route without a row,
        a row without a route or with another permission, two rows, a malformed row); the series.
      - **against PostgreSQL:** eight accounts on four `Allow` routes (one for every tenant only): the tenants the
        handler gets, 403 and the handler not reached otherwise, every journal line and series; the session, its
        state and both CSRF checks before the assignments; a role given and taken within one session; 503 without
        the assignments' table; the matrix.
    - **Deliberate breaks: 24, all caught:**
      - `Allow`: without the role check; letting a password change through; taking any permission; checking
        another permission; the handler not given the tenants; the assignments read once per account; a database
        error refused as forbidden; an ignored assignment or a refusal not logged or not counted; a refusal with
        another code;
      - the routes: `Public` declaring a session; `AnySession` refusing a password change, or without a session; a
        route without a permission served; `forbidden` as 401; a reason left out of the series;
      - the matrix: its gaps missing an endpoint without a row or another permission; its check counting every
        answer as allowed, or not knowing `forbidden`; a wrong cell; and `openapi.yaml` giving the password change
        as public.
    - **Local tests before the push (17 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 107 of 107 (63 Rust, and `isp-api`'s 44, 2 of them new);
      - the leak scan: no hits.
      - **Not run, not affected:** no config, schema, migration or Rust code changed, so the static binaries are
        the same and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. Nothing in the UI calls the API yet; the UI
        seed uses the owner's container name locally, and CI's UI job runs it.
    - **CI failure on 68a396c (run 50080750874, 17 Dec 2026): a harness race, now fixed.** The gate job `forward
      end to end` failed in `kafka-down` (19 of 20 scenarios passed); every other job passed, the not-gate one
      included. The restarted Kafka exited 1, and the 15 log lines the harness quoted were only its orderly
      shutdown. No data was involved.
      - **Cause, shown locally:** the test Kafka listens on `127.0.0.1:59092`, inside the kernel's ephemeral port
        range (32768 to 60999). While Kafka is down, the receiver and the harness's readiness check keep
        connecting to 59092 from the collector's network namespace, and the kernel can give such a connection
        59092 itself as its own port. It then connects to itself and holds the port, even once closed
        (TIME_WAIT), so the restarted Kafka cannot bind its listener and exits 1.
      - **Two experiments in throwaway containers:** with the ephemeral range narrowed to 59090 to 59095, 4 of
        300 connections to 59092 connected to themselves, and 0 of 300 with the port reserved. A Kafka restarted
        while such a socket held the port, open or closed, exited 1 with `Socket server failed to bind to
        127.0.0.1:59092: Address in use`, its last lines the same as CI's; with the port free it restarted.
      - **Fixed in `scripts/e2e_forward.py`:** the collector container reserves the port
        (`net.ipv4.ip_local_reserved_ports`), and every container that reaches Kafka shares its network
        namespace, in the forward and the pipeline suites. A stopped Kafka's last error lines are now quoted as
        well, so a failed start names its cause.
      - **Production is not exposed:** its ports (5514, 9092, 9598 to 9660) are below the range.
      - **Why the local tests missed it:** 2.4c2 changed Go only, so the forward suite was not run locally, and
        a connection lands on the port only by chance: `kafka-down` had passed in every earlier CI run, so a
        local run would most likely have passed too.
      - **Local tests of the fix (17 and 18 Dec 2026):**
        - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs
          rejected);
        - the forward suite: 20 of 20, `kafka-down` with 50,000 lines sent, archived and in Kafka, 0 missing and
          0 extra; the reservation seen from the collector and from Kafka's container;
        - the pipeline gate: 18 of 18;
        - the crash and outage scenarios: 3 of 3, each 50,000 records, 0 copies, 0 discards, 0 unexplained, no
          stall;
        - the new error lines on a real failed start: they name the bind failure;
        - the leak scan: no hits.
        - **Not run, not affected:** `make test-integration`, the deploy test, `make test-rpm`, the fuzz smoke
          and the UI tests. No code, config, schema or UI changed, and the deploy and RPM harnesses use this
          module's helpers but neither `Stack` nor an `apache/kafka` container.
- **2.5 (owner's "proceed 2.5 without asking", 18 Dec 2026), in sub-parts,** each pushed, without a stop between
  them (2.5a split in two and 2.5b in four at their starts): 2.5a1 the audit table and its Go package; 2.5a2
  `isp-api audit verify`; 2.5b1 to 2.5b4 a row for every action that exists, the hourly head and `--heads`; 2.5c the
  auditor's view (prompt's 2.5; ADR 0031 decision 12). Search, export, live-log and admin rows come with 2.6, 2.7
  and 2.9. After 2.5, a stop for the owner's "go" before 2.6.
  - **2.5a1 (`e0c5079`; CI run 50335160145: every job green, gate and not-gate):** details in ADR 0031, "Built so far".
    - **Migration 20:** `isp_audit.events` with decision 12's columns; a SHA-256 chain that only
      `isp_audit.append` (`SECURITY DEFINER`) writes, under the chain's advisory lock (7464321006), with a unique
      `prev_hash` so that no snapshot can fork it; triggers refusing `UPDATE`, `DELETE` and `TRUNCATE` to everyone,
      the owner included while they are on (SQLSTATE `ISA02`); `api_identity` may only call `append`; a new group role
      `audit_reader` only reads; `search_audit`'s grants removed. Request and export ids are text with the request
      ids' rule, since they are not UUIDs.
    - **`internal/audit`:** `Append` in the caller's transaction; `Verify` checks every link and hash itself and
      reports the rows, the head, the number of breaks and the first.
    - **The chain's limit is wider than decision 12 says (found in 2.5a1):** it cannot show the newest rows
      removed, nor a row changed with every later hash recomputed. The chain has no key, so whoever can write the
      table directly (its owner, which may turn the triggers off, or a superuser) can do either. The chain head kept
      in the journal (2.5b) and the backup report shows both. A keyed chain would close the second: for the owner,
      below.
    - **Tests:**
      - **unit:** the 20 actions; a name clipped by characters to valid UTF-8 without NUL; an unknown action, a
        malformed outcome and criteria that are not JSON refused before the database; every value sent, an empty
        one as NULL, an address unmapped and without its zone; one row's encoding written out by hand.
      - **against PostgreSQL:** one row with every column; the table's actions the package's; 17 malformed values
        refused; 8 writers of 25 appends each making one chain; a stale snapshot refused instead of forking; a
        rolled-back append leaving no row; the time the append's own, not its transaction's; only `append`
        writing (the writer and the reader refused, the owner stopped by the triggers); 13 changes each found at
        its row, and the newest row removed verifying, as decided; Go's encoding the database's, byte for byte;
        an empty chain; `Verify` needing `audit_reader`.
      - **catalog (Rust):** migration 20 applied by the non-superuser owner, its appends verifying and the
        owner's change refused; `api_identity`'s and `audit_reader`'s exact privileges; what each role is refused.
    - **Deliberate breaks: 32, all caught:**
      - the migration: no chain lock; the newest hash read, or `seq` taken, before the lock (each caught 3 times
        in 3); `prev_hash` not unique; the hash without `prev_hash`; the encoding without the outcome, with NULL
        as an empty text, or the time in milliseconds; the transaction's time; no `UPDATE`/`DELETE` trigger, or no
        `TRUNCATE` trigger; the writer allowed to read; anyone allowed to append; the reader without the schema;
        an action missing from the table; a network taken as an address; `search_audit` keeping its grants;
        `audit_reader` also allowed to insert;
      - `Verify`: without the link check, or the hash check; linking to the recomputed hash; the last break kept
        as the first; the first row named the head;
      - the Go encoding: lengths little-endian; NULL as an empty text; the time in milliseconds;
      - `Append`: empty values sent as text; a name clipped by bytes; NUL kept; a mapped address kept; the
        outcome, or the action, not checked.
    - **Local tests before the push (18 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 119 of 119 (63 Rust, and `isp-api`'s 56, 12 of them new). Its first run failed on
        a stale local build: the break helper had put the migration back with its old modification time, so cargo
        kept a test binary with the last break in it. With the files touched, `make check` and `make
        test-integration` were run again and passed;
      - the static binaries rebuilt in the pinned container, and `make test-rpm`;
      - the pipeline gate: 18 of 18;
      - the crash and outage scenarios: 3 of 3, each 50,000 records, 0 copies, 0 discards, 0 unexplained, no stall;
      - the deploy test: 18 of 18 in 40 minutes, with migration 20 applied by the non-superuser migrator;
      - the leak scan: no hits.
      - **After the Docker suites,** migration 20's header comment was corrected (the chain's wider limit). Its text
        is checksummed once applied, so it had to be right before the push. Comments only, so the Docker suites were
        not run again; `make check` and `make test-integration` were, on the final text.
      - **Not run, not affected:** the forward suite (no PostgreSQL in its path), the fuzz smoke (no parser change)
        and the UI tests (no UI change; the UI seed, which applies migration 20 too, uses the owner's container
        name locally, and CI's UI job runs it).
  - **2.5a2 (`761a260`; CI run 50339882260: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and the new `docs/runbooks/audit.md`.
    - **`isp-api audit verify --config PATH`:** reads the whole chain in one statement, in a read-only transaction
      whose `statement_timeout` is raised to an hour (the pool's is 15 s), and checks it with `Verify`. 1,000,000
      search rows (698 MB) took 5.2 s on the development machine; appending them took 4 minutes.
    - **What it writes:** the result, the newest row's `seq` and hash and the first break, in words, on stdout; an
      `audit_verified` row without an account (`audit.Verified`: the head, the number of breaks and the first in
      its criteria, the rows checked as its result count); one line in the system log (facility auth) with the
      head, a notice when intact and an error otherwise. No row's content goes anywhere.
    - **Exit codes:** 0 intact; 1 failed, or not recorded in the audit or the system log; 2 usage, config or
      password file; 3 broken, even when the check could not be recorded as well. Without the system log nothing
      is read.
    - **Failures in fixed words, with the SQLSTATE:** a login not in `audit_reader`, or without `api_identity`'s
      privilege (the check is still printed); migration 20 missing; PostgreSQL down; a signal (`interrupted`).
    - **`isp_api` must be a member of `audit_reader`** for the check (`GRANT audit_reader TO isp_api;`, in the
      runbook). From 2.5b4 `isp-api run` needs it too, for the hourly head: `/ready` will check it, and the example
      config's comment on `api.user` will name it.
    - **Moved to 2.5b4:** `--head SEQ:HASH`, which compares the chain with a head kept elsewhere; until then the
      runbook's section 4 does it by hand. Built in 2.5b4b as `--heads FILE`, every head kept.
    - **Tests:**
      - **unit:** the arguments checked before anything is opened (seven usages, a missing config, an unsafe
        password file); PostgreSQL down, in fixed words and logged; no system log; `audit.Verified` for an empty,
        an intact and a broken chain, holding copies.
      - **against PostgreSQL:** an empty chain, then four rows, each check printed, recorded without an account and
        logged with the head, the read read-only with `statement_timeout` at an hour; one row in the singular; a
        changed row (`hash`) and a removed one (`link`): exit 3, the first break in words, recorded and logged as
        errors; a login without `audit_reader` (nothing read or recorded) or without `api_identity` (printed, not
        recorded, exit 1, and 3 when broken); no system log (nothing read); a system log that takes no line
        (recorded, exit 1); a signal (`interrupted`, nothing recorded); migration 20 missing.
    - **Deliberate breaks: 23, all caught:**
      - the command: the timeout not raised; the read not read-only; a broken chain exiting 1; a check not
        recorded exiting 0, or hiding a break; a line not taken exiting 0; a break logged as a notice; the line
        without the head; the read's and the row's failures in each other's words; an interruption not named; the
        reasons' words swapped; an empty chain's head printed; "1 rows"; a break without the advice; the chain read
        without the system log;
      - `audit.Verified`: a broken check recorded as intact; an empty chain given a head; the breaks as the result
        count; the row pointing into the report;
      - `main`: `audit` not dispatched; the usage without it; the failures without their SQLSTATE.
    - **Local tests before the push (18 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 122 of 122 (63 Rust, and `isp-api`'s 59, 3 of them new);
      - the leak scan: no hits.
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are
        the same, and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. The UI does not call `isp-api` yet.
  - **2.5b split in four at its start (18 Dec 2026),** because each kind of row needs its own care:
    - **2.5b1:** logins, failed logins, logouts and password changes, each with its action.
    - **2.5b2:** throttled logins and CSRF refusals. They cost an attacker nothing, and every row takes the chain's
      lock, so they get at most one row a minute per IPv4 address or IPv6 /64, carrying the count, under a
      platform-wide cap.
    - **2.5b3:** `bootstrap-admin` and `--recover` (their texts move to migration 20) and session expiry, if
      possible without a migration.
    - **2.5b4:** the chain head in the journal every hour; `audit verify --head SEQ:HASH`; `/ready` needing
      `audit_reader`, and the example config's comment on `api.user` naming it. Built in two parts (split at its
      start): 2.5b4a the head and `/ready`; 2.5b4b `--head` (built as `--heads`, every head kept).
    - **2.5b5 (added in 2.5b3):** the alert email of `bootstrap-admin --recover`. ADR 0031's decision 3 and its
      2.4b2 entry put it in 2.5; the split above had left it out. Alert emails come from `isp-monitor`, which
      watches services' metrics and cannot see a one-shot command, so its design is settled at its start.
  - **2.5b1 (`32ece9e`; CI run 50347584283: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/audit.md`, section 7.
    - **The rows:** `login` `ok`; `login_failed` for each failed password check (`wrong_password`,
      `unknown_account`, `not_active`) and for `sessions_full`, with the name that was tried and `locked_minutes`
      when it locked the username; `logout` only when a live session ended; `password_changed` `ok` (`forced`),
      `wrong_current_password` and `rejected` (`rule`). Each has the request id and the client's address.
    - **With the action, or nothing:** a login's, a logout's and a password change's row is the last statement of
      the session's transaction, so the chain's lock is held only until the commit and always after the sessions'
      lock. A refusal's row has a transaction of its own. When a row cannot be written, nothing is done and the
      answer is 503 `unavailable`; a failed password still counts in the throttle.
    - **Changed on the way:**
      - a logout no longer ends an expired session (2.5b3 records the expiry);
      - a refused login or password change is counted in the metrics only once its row is in, otherwise as an
        error, so each request has one result;
      - `Start` and `Replace` run their extra statements last, after the new session's row.
    - **`/ready`** also asks whether the login may execute `isp_audit.append`: `missing_privileges` without the
      grant; `schema_not_ready`, now "migration 20 is needed", without the function (SQLSTATE 42883, newly
      classified) or its schema. `bootstrap-admin`'s texts still say migration 19 until 2.5b3.
    - **Found on the way:** 2.5a1 had not brought ADR 0017's role table or `docs/schema/catalog-v1.md` up to
      migration 20; both now have `api_identity`'s `append`, `audit_reader`, `search_audit` without grants and, in
      the schema, a section on `isp_audit`.
    - **Tests (against PostgreSQL, through `isp-api`'s own server):**
      - every row of a run of logins, failures, changes and logouts, its fields, request id and address; a logout
        of an ended, an expired, an unknown or no session without a row; no row holding a password or a token;
      - the 10th failure's row with `locked_minutes`, for a login's and for a password change's;
      - with `append` revoked: a login, a token's login, a failed login, three password changes and a logout each
        answered 503, with no session, token, password or row changed; the throttle still counting both failures;
        the journal's reason `missing_privileges`; the metrics as errors only; with the grant back, the next login
        recorded;
      - `EndWith`: its function in the session's transaction with the account; when it fails, the session still
        live and not counted; never called for an ended, expired, unknown or malformed session, and an expired one
        left as it is;
      - `/ready` without `append`'s grant (`missing_privileges`), without the function or without its schema
        (`schema_not_ready`), and 42883 classified;
      - a refusal's row written when the request's context has already ended (the client hung up).
    - **Deliberate breaks: 28, all caught.** One, the logout's row not written, first did not compile (it left
      two variables unused), so it proved nothing; rewritten, it is caught.
      - the handler: the login's row not written, or without its criteria; the token's use skipped; a failed login
        not recorded, or counted before its row; the lock missing from a login's or a change's row;
        `sessions_full` not recorded, or without the name; the logout's row not written, or without the name; a
        wrong current password or a rejected one not recorded, or counted before its row; the rule missing; the
        change's row not written; a forced change recorded as chosen; rows without the request id or the client;
        a failed row answered as written; a refusal's row ended with the client;
      - the session store: `EndWith` calling its function when nothing ended, counting when it fails, or giving no
        account; a logout ending an expired session;
      - `/ready`: the grant ignored; 42883 not classified; another function asked about.
    - **Also found:** a refusal's row was written with the request's context, so a client that hung up right
      after a wrong password left no row (the throttle and the journal still had it). It now has a context of its
      own, at most 10 s.
    - **Local tests before the push (18 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 127 of 127 (63 Rust, and `isp-api`'s 64, 5 of them new);
      - the leak scan: no hits.
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are
        the same, and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. The UI does not call `isp-api` yet.
  - **2.5b2 (`598d5d1`; CI run 50352163573: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/audit.md`, section 7.
    - **The rows:** a throttled login (`login_failed` `throttled`, with the username given), a throttled password
      change (`password_changed` `throttled`) and a CSRF failure (`csrf_failed` with its reason and route).
    - **Gathered:** these cost the sender nothing while each row takes the chain's lock, so `isp-api` keeps them in
      memory by kind, account, name, route and network (IPv4 address or IPv6 /64) and writes one row per group a
      minute, with the count, the first and last time and the first request id and address. Past 60 networks in a
      minute, refusals join one row per kind and outcome without address, name or route (`folded`). The 429 or 403
      never waits for the database.
    - **Never silently lost:** a refused write keeps the groups for the next minute; at SIGTERM `isp-api` writes
      what it holds (within 10 s, after the last request) and counts and logs what it cannot. A crash loses at most
      a minute of them, still in the journal's `csrf check failed` lines (throttled attempts have no line of their
      own, by 2.4b4b's choice; their count is in `isp_api_logins_total{result="throttled"}`).
    - **Metrics:** `isp_api_refusals_pending`, `isp_api_refusal_rows_total{result}`,
      `isp_api_refusals_folded_total`, `isp_api_refusals_lost_total`.
    - **Tests:**
      - **unit:** grouping by kind and network, IPv6 by /64; the 60 networks' cap and the folded rows; groups kept
        and joined after a failed write; ties written in the order made; the stop with and without the database;
        the fixed list of series;
      - **against PostgreSQL, through the server:** no row at once; one row per group with its count, first request
        id and client, for throttled logins and changes, CSRF failures with and without a session, and IPv6; a
        failed write kept, logged and written later;
      - **the built binary:** its rows in order, the CSRF refusal's written at SIGTERM.
    - **Deliberate breaks: 27, all caught.** One, ties left in map order, first did not compile (it left an
      import unused); rewritten, it is caught.
      - the gatherer: no grouping; IPv6 by address; no cap; folded groups keeping the address; networks not
        counted; the count not added; the first refusal taken from the later; the last not moved; ties in map
        order; newest first; a failed write dropping the groups, or still writing the rest; pending not lowered;
        rows not counted; the row without its count, network, route, first request or client; a folded row not
        marked; a stop without the database not counted as lost; a failed write not logged as a warning;
      - the handler: a throttled refusal or a CSRF failure not gathered; a throttled change recorded as a login; a
        token failure without the account's name;
      - `isp-api run`: no write at the stop.
    - **Local tests before the push (18 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 129 of 129 (63 Rust, and `isp-api`'s 66, 2 of them new; the binary's test checks
        its audit rows too);
      - the leak scan: no hits.
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are
        the same, and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. The UI does not call `isp-api` yet.
  - **2.5b3 (`3e98b70`; CI run 50361714780: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/audit.md`, section 7. No migration.
    - **`bootstrap` rows:** `created` and `recovered`, with the account, are the last statement of the command's
      change, so without the row nothing is made or recovered and the run fails as for any database failure;
      `refused` is written on its own, with the username given and its reason (`admin_exists`, `username_taken`,
      `no_such_user`, `not_admin`) and whether it was `--recover`. If a refusal's row cannot be written, the refusal
      stands, and stderr and its journal line say so. Every journal line names its row's seq. The command's texts
      say migration 20.
    - **`session_expired` rows:** `idle` or `absolute`, with the account, the address the session started from, its
      state and its times. Written in the transaction that deletes the session's row, at the cleanup a day after
      the expiry, so each expiry has exactly one row; if it cannot be written, the session stays and the next round
      (10 minutes) tries again. The cleanup goes in batches of 500 rows, the first to expire first.
    - **Changed on the way:** a password change and a recovery end only live sessions, as a logout has since 2.5b1:
      before, they also marked expired sessions as ended, and those expiries would have had no row. `isp-api`'s
      cleanup round takes its interval as an argument, so a test can run it.
    - **Found on the way:** the recovery's alert email (above, 2.5b5); and the cleanup rounds in `isp-api` had no
      test, so a break there went unseen. A test now runs them.
    - **Tests (against PostgreSQL):**
      - the command: a bootstrap refused for a taken name, the bootstrap, a refused second one, a recovery, and
        recoveries refused for an unknown name and for an account that is not an admin, each with its exit code,
        output, journal line and row; no token in stderr, the journal or the database;
      - without `append`: a bootstrap that makes no account, a recovery that changes nothing (each a failure), and a
        refusal whose line and stderr say it was not recorded; without the audit's schema, migration 20 named;
      - `BootstrapWith` and `RecoverWith`: `also` run last in the change with the account, its failure undoing it;
      - the cleanup: only the sessions that expired without being ended given, once, the first to expire first,
        with their fields; 1,201 removed in transactions of 500, 500 and 201; a failing row keeping the
        transaction's sessions, the ended one too; the series counting what was removed;
      - a password change and a recovery leaving an expired session as it is;
      - the rows through the handler (fields, no request id, once; without `append` the session kept, then written);
      - `isp-api`'s rounds: a failed round logged with its reason and the session kept, the row written once the
        grant is back, the rounds stopping with their context.
    - **Deliberate breaks: 42, 41 caught.** The 42nd ignores a failed row inside the cleanup's transaction; it
      cannot change anything, since PostgreSQL ends a transaction at its first error, so its commit fails and
      nothing is removed all the same.
      - the store: an ended session given as expired; a failed row ignored at the store; only the first batch; the
        batches' count not added; removed rows not counted; given newest first; batches newest first; `absolute`
        read as `idle`; the expiry as the absolute limit; no client, state or username; start and last use
        swapped; a password change ending expired sessions;
      - accounts: a recovery ending expired sessions; `also` not run, its failure ignored, or given no account (a
        bootstrap); `also` not run, or run before the new token (a recovery);
      - the expiry rows: always `idle`; without the client, the account, the expiry or the state; not written; the
        keep not passed on;
      - the command: `created` and `recovered` written as other outcomes; the row without the account or the name;
        a refusal not recorded, or without its name, reason, `recover`, or with `username_taken` unnamed; an
        unrecorded refusal not on stderr or in its line; the line without the seq; the old migration's text;
      - `isp-api`'s rounds: the sessions kept; a failed round not logged; the rounds stopping at the first failure.
    - **Local tests before the push (18 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 137 of 137 (63 Rust, and `isp-api`'s 74, 8 of them new);
      - the leak scan: no hits.
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are
        the same, and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. No suite outside `make test-integration` runs
        `bootstrap-admin` (the Rust catalog test calls its database function), and the UI does not call `isp-api`
        yet.
  - **2.5b4a (`9c9d07a`; CI run 50365750325: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/audit.md`, section 4.
    - **The head:** `isp-api run` writes `audit head: seq <n> hash <hex>` (or `audit head: none`) to the system log,
      a notice at facility auth like `bootstrap-admin`'s and `audit verify`'s lines, at its start and every hour.
      `api.log_level` cannot turn it off. A head not written (the audit not read, or the system log not taking the
      line) is a warning in `isp-api`'s own journal with its cause, counted in `isp_api_audit_heads_total{result}`,
      and tried again a minute later.
    - **`/ready`** needs `audit_reader` as well: without it, `missing_privileges`, whose text now names all three
      roles. The example config's comment on `api.user` names them; the deploy (2.10) must grant it.
    - **Tests (against PostgreSQL):** the heads of an empty chain and of a chain, each line exact; a system log that
      cannot be opened or takes no line, and a login without `audit_reader`, each logged with its cause and
      counted; a failed head tried again after the retry, a written one waiting its round, the rounds stopping with
      their context; `/ready` without `audit_reader`; the built binary's warning and series without PostgreSQL
      (its first head read runs beside the first catalog check, so the test takes their lines in either order).
    - **Deliberate breaks: 14, all caught:** the audit left out of `/ready`'s check; the oldest row read as the
      head; no head at the start; no retry after a failure; a written head tried again soon; an empty chain written
      as seq 0; the head as an error line; a refused line counted as written, or not logged; a failed read not
      logged or not counted; a written head not counted; the heads not run by `isp-api`, or their series not
      reported.
    - **Local tests before the push (18 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - `make test-integration`: 139 of 139 (63 Rust, and `isp-api`'s 76, 2 of them new);
      - the leak scan: no hits.
      - **Not run, not affected:** no Rust code, migration or schema changed, and in the example config only the
        comment on `api.user`, so the static binaries are the same, and the forward suite, the pipeline gate, the
        crash and outage scenarios, the deploy test, `make test-rpm` and the fuzz smoke cannot see the change. The
        UI does not call `isp-api` yet.
  - **2.5b4b (`f5cb73f`; CI run 50500994457: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/audit.md`, sections 2 to 4.
    - **`--heads FILE`, not `--head SEQ:HASH`:** a head shows what was done, after it was written, to the rows up to
      it, and the heads written after a cut or a rewrite describe the changed chain. Checking the newest head alone
      misses every cut or rewrite made before it was written, and one read per head costs about 5 s per million
      rows each. So the check takes every head kept, from a file or piped in (`journalctl ... -o cat | sudo isp-api
      audit verify --config ... --heads -`), and looks for all of them in its one read. Found while building it;
      the part took longer than 40 minutes for it.
    - **The input:** every `seq <n> hash <hex>` in the lines (the `audit head` and `audit verify` lines, and the
      check's printed `seq <n>, hash <hex>`), each different head once, the rest skipped. Exit 2 before anything
      opens for no head, a seq of 0, a line over 1 MiB or more than 100,000 different heads.
    - **The result:** each head held, missing (past the newest: cut off; inside: removed) or changed (rewritten up
      to it). One not held makes the check `broken`, exit 3: stdout gives the number and the first by seq, the
      row's criteria `heads` (`given`, `newest`, `not_held`, the first's seq, hash and state), and the system log
      line `; heads given <g>, not held <k>, the first seq <n> (missing|changed)`.
    - **Tests:** against PostgreSQL, heads held, cut off, removed, and rewritten up to, from and after a head; two
      hashes at one seq; a head given twice counted once; the first not held by seq; the report's own copies; the
      command reading a file and its own system log lines piped in, each output, row and line exact; each refused
      input, an empty `--heads` among them; the lines `readHeads` takes and skips.
    - **Deliberate breaks: 47, all caught.** One first survived: dropping the printed `seq <n>, hash` form changed
      nothing, as the test's line shared its head with another line; it now has a head of its own. One did not
      compile and was rewritten.
      - `Verify`: the heads ignored by `Intact`; a head held without its hash compared; each head given counted, not
        each different one; the last head given as the newest; the first not held as the first met, or the highest;
        missing heads not counted; seen seqs counted as missing too; `Heads` for no heads; the heads given not
        copied; a changed head called missing;
      - `audit.Verified`: the heads, or the first not held, left out of the criteria; the count as the newest;
        heads not held recorded as intact;
      - the input: a longer hash, a word ending in `seq`, or seq 0 taken; the printed form or an upper-case hash
        not taken; a head taken twice; `seq 007` not seq 7; an upper-case hash another head; one head too many; a
        longer line taken, or not said so; no head taken; `-` opened as a file; a bad heads file exiting 1; heads
        read without `--heads`; an empty `--heads` taken as none;
      - the command: the heads not read or not checked; a removed row called a cut, and the reverse; a missing head
        called rewritten; the singular and plural swapped three ways; one head not held called every head; heads not
        held printed or logged as intact; the heads, or the first not held, not printed or not logged; no advice;
        exit 0.
    - **Local tests before the push (19 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - the integration tests: 134 of 134 (56 Rust, and `isp-api`'s 78, 2 of them new), as `make
        test-integration`'s own PostgreSQL steps, run one by one;
      - the leak scan: no hits.
      - **Not run here: the 7 `kafka-io` tests of `make test-integration`.** After a restart of the development
        machine, Windows had reserved TCP ports 59016 to 59115, so Docker could not publish the dev Kafka's 59092
        (`make dev-up`: `ports are not available`). This part changes no Rust or Kafka code, they passed in the
        night's full run on the same Rust code, and all 7 passed in this part's CI run. Freeing the port needs a
        Windows administrator (below, open for the owner).
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are
        the same, and the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test,
        `make test-rpm` and the fuzz smoke cannot see the change. The UI does not call `isp-api` yet.
  - **2.5b5 (`d134f13`; CI run 50504526437: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/accounts.md`, sections 3 to 5.
    - **The email:** `isp-api bootstrap-admin --recover` sends it itself, as `isp-monitor` watches metrics and cannot
      see a command that runs once. It goes out once the recovery is committed and in the system log, and before the
      token is shown, through the monitor's relay on loopback. It names the account, the time, the server and the
      audit row, and says what to do if nobody on the team ran the command. The code that writes it is never given
      the token.
    - **To whom:** the groups in `monitor.email.start_notify`, the people told at each start of `isp-monitor`. No new
      setting (below, open for the owner). `isp-api check-config` now says who gets it.
    - **When the relay does not take it,** or there are no email settings: the recovery stands and the token is
      shown, the run exits 1, and stderr and an error line in the system log say why. It takes at most 20 s, and ^C
      does not stop it.
    - **Wrong email settings** stop a recovery before it changes anything (exit 2). `isp-api run` never reads them.
      For 2.10a: `isp-api`'s unit must not run `check-config` before its start (no unit does), or a mistake in the
      monitor's email settings would stop the API.
    - **New packages:** `internal/mail` (one email to a loopback relay, Go's own `net/smtp`, bounded in time and in
      what it reads, failures in fixed words) and `internal/testsmtp` (a fictional relay, for tests only);
      `internal/config` gains `Notice`. No new module.
    - **Found on the way:** Go's `net/smtp` asks for SMTPUTF8 whenever the relay offers it, as Postfix does, and a
      server further on without it may then refuse the message. `internal/mail` sends `MAIL FROM` without it: the
      headers and addresses are all ASCII.
    - **Tests:**
      - **unit:** the email word for word, in the configured zone and for an unknown one; what each outcome writes to
        the system log and stderr; a silent relay ended by the 20 s bound (shortened in the test); `check-config`'s
        answers; wrong email settings stopping a recovery before the password file is read, and not a bootstrap; the
        built binary starting with them;
      - **`internal/mail`,** against the fictional relay: the whole conversation and message; a refusal, a hang-up
        and a silence at each step; one address refused, or all; a relay without EHLO; endless answers; a relay that
        cannot be reached; each read and write bounded; headers with a line break or beyond ASCII refused;
      - **`internal/config`:** the example's groups; nobody to tell; each wrong setting, which `isp-api run` still
        takes; the checks held to the schema's rules;
      - **against PostgreSQL:** when the relay is reached, the recovery is committed with its row and in the system
        log and nothing is shown yet, and a ^C then stops nothing; with no relay, a refused address or no email
        settings, the recovery stands, its token is live and shown, and the run exits 1; a bootstrap, a recovery and
        four refused runs send one email, the recovery's, without a token in it.
    - **Deliberate breaks: 76, all caught.**
      - the settings: each check left out or moved by one; no reason for nobody; an address told twice or unsorted;
        milliseconds read as seconds;
      - the conversation: reads, writes, connecting or the whole without their bound; endless answers; a refusal
        stopping the others, or not told; the relay's last word not read; headers not checked; the relay's words
        told; a silence called a hang-up, and the reverse; SMTPUTF8 asked for; 8BITMIME not said, or said to a relay
        without it;
      - the email: stopped by ^C; without its bound; not logged, logged as a notice, or not on stderr; a failure
        taken as told; the zone, the times or the server's name wrong;
      - the command: the token before the email; the email before its line or before the commit; a bootstrap
        emailed; a recovery not emailed, or exiting 0 without its email; the token in the email;
      - `check-config` taking wrong settings, and `run` reading them.
    - **Local tests before the push (19 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - the integration tests: 136 of 136 (56 Rust, and `isp-api`'s 80, 2 of them new), as `make
        test-integration`'s own PostgreSQL steps, run one by one;
      - the leak scan: no hits.
      - **Not run here: the 7 `kafka-io` tests of `make test-integration`:** the dev Kafka still cannot start (port
        59092, below, open for the owner). This part changes no Rust or Kafka code, and CI runs them.
      - **Not run, not affected:** no Rust code or migration changed; only a comment in the example config and a
        description in the schema, which nothing evaluates. So the forward suite, the pipeline gate, the crash and
        outage scenarios, the deploy test, `make test-rpm` and the fuzz smoke cannot see the change. The UI does not
        call `isp-api` yet.
  - **2.5c1 (`6ee9611`; CI run 50508106535: every job green, gate and not-gate):** details in ADR 0031, "Built so
    far", and `docs/runbooks/audit.md`, section 8. 2.5c was split in two at its start, as the two together are more than
    40 minutes.
    - **What it is:** `POST /api/v1/audit/events`, for the `auditor` alone (`audit.view`): the audit's rows filtered by
      time, actions, outcome, account, exact name, tenant, request, export, case reference and client address or
      network; newest first; pages of at most 200 cut by `seq`, so that none repeats or misses a row. No migration, no
      setting, no new module.
    - **A POST that changes nothing:** a failed login's name may be a mistyped password, so no filter is part of an
      address. None is logged, and no error repeats one. A field that is unknown or not readable is refused.
    - **Two searches at once;** one more waits up to 10 s for its turn, then 503 `busy`. Each holds a connection of the
      pool that logins and `/ready` need, for up to 15 s.
    - **Measured** on 1,000,000 fictional rows over a year (629 MB): under 15 ms by account, action, tenant or recent
      time; 0.1 to 0.3 s by any other filter or a time that ended long ago, up to 2.5 s when not in memory.
    - **Found by measuring:** `pgx` keeps statements prepared, and after five runs PostgreSQL may plan one for any
      value: an action without rows then took 588 ms, the whole table, where its index answers in 0.7 ms. `audit.Page`
      sends its statement without keeping it, and a test holds it to that.
    - **Found while writing the runbook:** nothing said who had read the audit. `isp-api`'s journal now has an `audit
      read` line with the account and the number of rows, without the filters. A row of the audit for it would need a
      migration (below, open for the owner).
    - **Found by the tests:** an IPv6 address with a zone was taken and its zone dropped; it is now refused.
    - **Moved:** the reading of a form from `internal/auth` to `internal/server` (`ReadForm`), for both.
    - **Tests:**
      - **against PostgreSQL:** each filter's rows, alone and together, and a scope of one tenant; pages while rows are
        added and with the server's clock set back; every column; no statement kept prepared; an answer byte for byte,
        with the token in the header and in the form; every page followed to the end; each field of the form changed to
        a value the row does not have; what is refused; `audit_reader` taken away; nothing of the form or the rows in
        the journal; the authorization matrix's new row;
      - **unit:** each field read and each refused, in words that repeat nothing sent; what each failure answers and
        logs; two searches at once, the third waiting, and a turn given back after a failure and a panic; the caller's
        tenants in the query; `openapi.yaml`'s fields, actions and columns held to the code's.
    - **Deliberate breaks: 108, all caught.** Three first survived, and got tests: an unreadable field of a form
      dropped instead of refused, which would have searched wider than asked; the wait for a turn bounding the search as
      well; the wording of a search's error before it reached the database. Seven did not compile and were rewritten.
      - the rows: each filter left out or its bound moved by one; the scope left out; the order, the page's end and its
        next page wrong; columns swapped or left out; a statement kept prepared;
      - the form: each rule taken away or moved by one; an unknown field, a field given twice or an unreadable value
        passed over; `from` and `to` swapped, or in the wrong order taken; another body type or charset taken;
      - the searches: one, three, or no bound on the wait; a turn never given back, or not after a panic; a client that
        has gone waited for or answered;
      - what is said: the form or the database's words logged or answered; a timeout not named; a failure, or who
        read the audit, not logged;
      - the route: another permission, one declared and not checked, a GET, or not served; the description without a
        field, an action or a column.
    - **Local tests before the push (19 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected); the Go
        checks once more after the last edit of a Go file;
      - `make govulncheck`: no vulnerability;
      - the integration tests: 144 of 144 (56 Rust, and `isp-api`'s 88, 8 of them new), as `make
        test-integration`'s own PostgreSQL steps, run one by one;
      - the leak scan: no hits.
      - **Not run here: the 7 `kafka-io` tests of `make test-integration`:** the dev Kafka still cannot start (port
        59092, below, open for the owner). This part changes no Rust or Kafka code, and CI runs them.
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are the
        same: the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test, `make test-rpm`
        and the fuzz smoke cannot see the change. The UI does not call `isp-api` yet.
  - **2.5c2 (this part), the last of 2.5:** details in ADR 0031, "Built so far", and `docs/runbooks/audit.md`,
    section 9.
    - **What it is:** `POST /api/v1/audit/verify`, for the `auditor` alone: the whole chain checked on request, as
      `isp-api audit verify` does it on the server, and that it still holds the hourly heads this `isp-api` has written
      to the system log since it started. No migration, no setting, no new module.
    - **Recorded as the command's checks are:** an `audit_verified` row, here with the account, the request and the
      address, and a line in the system log with the chain's head and the account's id; without the system log nothing
      is checked. A check that was made is answered even when neither could be written, and recorded even when its
      client has gone.
    - **Bounds:** one check at a time, another is 503 `busy`; 45 s for the read, and past that the answer names the
      command. A client that goes away, or a stop of `isp-api`, ends the check and its statement in PostgreSQL.
    - **Moved:** the read's transaction and the system log's line, from the command to `internal/audit` (`VerifyWithin`,
      `Report.Line`), so that both checks are the same code.
    - **To know on the server:** after a restore of the database (D-23), restart `isp-api`; until then each check asked
      of it finds that the heads it wrote before the restore are missing (runbook, section 4).
    - **Tests:**
      - **against PostgreSQL:** an empty chain, one with rows and heads held, one whose newest row was cut off (which
        only a kept head shows), and one with a changed row as well, each with its answer byte for byte, its row, its
        system log line and the journal's; the row, the line or both not written; `audit_reader` taken away; a client
        that leaves during a check or a search, whose statement PostgreSQL then ends; the heads kept, and not those that
        were not written; the built binary checking the chain with the head it wrote at its start, and a SIGTERM that
        ends a check and answers it; the authorization matrix's new row; the command's tests as before;
      - **unit:** each failure's answer and journal line, without the database's words; one check at a time, its turn
        given back after a failure and a panic; the client's leaving, a stop and the limits; the recording without its
        client; what the form may have; the system log's line for each finding; `openapi.yaml` held to the code.
    - **Deliberate breaks: 97, all caught.** Six did not compile at first and were rewritten. Listing them showed two
      gaps, which got tests before the run: a head not held without any break, and a second check answered at once.
      - the read: not read-only, without its limit or with another, its transaction left open, the heads not looked for;
      - the check: two at once, a second one waiting, its turn never given back; not ended by its client, its limit or a
        stop; made without the system log;
      - the record: without the account, the name, the request or the address; ended with its client; not bounded; a
        failure to record not told, not logged, or answered in place of the result;
      - what is said: a break or a missing head called intact, a notice, or no error in the journal; each part of the
        answer and of the line wrong or left out; the database's words logged or answered;
      - the heads: none kept, only the newest, an empty chain's, one that was not written, or given away to be changed;
      - the route: another permission, a GET, not served; the matrix without its row, or letting an admin check; the
        description without a field, a column or a word;
      - `main` and the command: a stop that ends no check; no heads for it; the command's read with another limit or
        without its heads.
    - **Local tests before the push (19 Dec 2026):**
      - `make check`: 430 Rust tests, the Go checks and the config validator (82 of 82 broken configs rejected);
      - `make govulncheck`: no vulnerability;
      - the integration tests: 150 of 150 (56 Rust, and `isp-api`'s 94, 6 of them new), as `make
        test-integration`'s own PostgreSQL steps, run one by one;
      - the leak scan: no hits.
      - **Not run here: the 7 `kafka-io` tests of `make test-integration`:** the dev Kafka still cannot start (port
        59092, below, open for the owner). This part changes no Rust or Kafka code, and CI runs them.
      - **Not run, not affected:** no Rust code, migration, config or schema changed, so the static binaries are the
        same: the forward suite, the pipeline gate, the crash and outage scenarios, the deploy test, `make test-rpm`
        and the fuzz smoke cannot see the change. The UI does not call `isp-api` yet.
- **CI changes (in the B1 push, owner, 9 Dec 2026):** a newer push cancels the older run (already set, now
  commented), and the fuzz job caches cargo-fuzz. With the minutes back, the crash and outage job stays in `ci.yml`
  and runs on every push as before; the manual-dispatch workflow planned for it was dropped before it was ever
  pushed. Each job builds its own binaries. Path filters stay a proposal.
- **Open for the owner:**
  - ADRs 0030, 0031 and 0032 are still marked Proposed.
  - The development machine's port 59092 (found in 2.5b4b): Windows has reserved 59016 to 59115 since a restart, so
    the dev Kafka does not start and `make test-integration` stops at `make dev-up`. `netsh interface ipv4 show
    excludedportrange protocol=tcp` shows the ranges. Restarting Windows' NAT service as an administrator (`net stop
    winnat`, then `net start winnat`) should free it; not tried, as it changes the host.
  - Who gets a recovery's alert email (chosen in 2.5b5): the groups in `monitor.email.start_notify`, since a setting
    of its own needs a schema change. Not needed for 2.5 to go on.
  - Whether reading the audit should itself be a row of the audit (found in 2.5c1): the spec's list of actions has none
    for it, and one needs a migration. Today `isp-api`'s journal has each read, with the account and the number of
    rows. Not needed for 2.5 to go on.
  - Whether the audit chain should have a key (found in 2.5a1): today whoever can write `isp_audit.events`
    directly (its owner, with the triggers off, or a database superuser) can change a row and recompute every later
    hash, and the chain still verifies; only the heads kept in the journal and the backup report show it (checked
    with `isp-api audit verify --heads`, 2.5b4b). An HMAC whose key `isp-api` keeps outside the database would make
    such a chain fail, at the cost of keeping and backing up that key. Not needed for 2.5 to go on.
  - When a `session_expired` row is written (found in 2.5b3): a day after the expiry, at the cleanup that deletes the
    session's row, so no migration was needed; the row carries the expiry's own time. A row within 10 minutes of
    the expiry would need a mark on the session row, an `expired` end reason (a migration). Not needed for 2.5 to
    go on.
  - Whether `platform_admin` may search and export (found in 2.4c1): the role table gives subscriber search,
    export, full usernames, NAT mappings and raw lines to the investigator only. To decide before 2.6.
  - `Referrer-Policy` (ADR 0029 against ADR 0031 decision 9, found in 2.4b4a): `same-origin` proposed in place of
    `no-referrer`, so the platform's own plain form posts keep their `Origin`.
  - The dataset's shape is an assumption (D-30, D-34). Real pool sizes, subscriber counts or tenant counts can be
    passed to the generator as parameters.
- **Still open for the owner:**
  - the number of users (designed for 10 accounts and 5 concurrent);
  - the production TLS certificate source;
  - D-05 (router timezone and NTP).
- **Dev-only tools installed with approval:** fonttools 4.69.1 + brotli 1.2.1 in `~/.local/share/isp-dev/venv`.
- **Docker images pulled:**
  - `mcr.microsoft.com/playwright/mcp:v0.0.86` (pinned by digest);
  - `mcr.microsoft.com/playwright:v1.65.2-noble`;
  - `nginxinc/nginx-unprivileged:1.31.7-alpine`;
  - `postgres:18.7` (pinned by digest).
- **Mockup screenshots:** in `~/isp-handoff/phase-2.0a3/screenshots/`, never committed.

## History of Phase 2 so far

**2.2a2b (9 Dec 2026, `a313e05`, CI green):** bloom filters, smaller pages and cold reads on rewritten copies.
- **Measured, 0 differences from the full scan:**
  - 1,024-row pages cut the page index's rows decoded from 2.33 M to 0.27 M per exact lookup (warm p95 132 → 42 ms);
  - bloom filters remove 26% of row groups and none for port blocks;
  - a key-to-row-group sidecar would hold 0.98 entries per row, so it was not built.
- **Details:** `docs/measurements/2026-12-09-lookup-bloom-pages.md`.

**2.2a2a (9 Dec 2026, `1ef439f`, CI green):** the lookup harness (`make bench-lookup`).
- **Lookups:** exact, port-block and random, with row-group statistics and the page index after catalog pruning.
- **Checked:** every answer against one full scan; 0 differences in 900 lookups.
- **Measured:** the page index reads 13.1 MB and 2.3 M rows per exact lookup, against 35.7 MB and 5.9 M with
  row-group statistics. Statistics prune by time, not by address (inferred).

**2.2a1 (8 Dec 2026, `c3d9a55`, CI green):** the lookup benchmark's fictional dataset (`make bench-data`).
- **How:** fictional MikroTik NAT lines in a production shape, through the real parser and the real segment writer
  at production settings, with sampled lines that a lookup must find.
- **Measured:** one 5-minute window at 2 GB/min is 36,510,000 rows in 10 files and 734 row groups, 57.9 bytes per
  row. Estimate for 90 days: 946 billion rows, about 19 million row groups, 21 to 55 TB.
- **With it, `12b82ad`:** serde_json 1.0.154 → 1.0.157 for RUSTSEC-2026-0649 and RUSTSEC-2026-0650 (not exposed:
  the `raw_value` feature is off).

**2.1b (5 Dec 2026, `611fea3`, CI green):** a pruned segment is opened only below the data root and checked against
the catalog.
- **Path and opening:** the path is checked before any system call, then opened with `openat2` and `RESOLVE_BENEATH`.
- **Checked against the catalog row:** the size and the footer (the `isp.*` keys, rows, row groups, codec, exact
  event-time statistics, column chunks inside the file).
- **Returned:** per row group, the rows, exact event-time range and bytes. The SHA-256 is checked on request.
- **Tests:** 2 unit, 7 on files and 1 against PostgreSQL, plus three mutation checks.
- **Footers:** about 6.3 KB per row group.

**2.1a (5 Dec 2026, `3265335`, CI green):** catalog pruning in `crates/search-core`, and migration 13.
- **`prune()`:** lists the segments of the caller's tenants and event types that overlap an inclusive event-time
  window.
  - **Source:** `searchable_segments`, in one read-only `REPEATABLE READ` snapshot whose time is returned.
  - **Refusals:** more matches than allowed is an error; `_selftest` and malformed ids are refused before any
    query.
- **Migration 13:** a segment's events span less than its window, so the index scan is bounded on both sides.
  - **EXPLAIN** on 77,760 synthetic rows: 5 buffer blocks, against 156 without the lower bound.
- **Tests:** 3 unit, 10 against PostgreSQL, and 1 catalog test for migration 13.
- **Version 13 elsewhere:** the catalog tests expect it. `scripts/e2e_deploy.py` reads the newest migration from
  `migrations/`; that is the Step 1.12c deploy test, not run locally or in CI.

**2.0b3 (5 Dec 2026, `079a065`):** the Playwright MCP for the agent.
- **Image:** the official `mcr.microsoft.com/playwright/mcp:v0.0.86`, pinned by digest, registered in Claude Code's
  local scope (`~/.claude.json`, not in the repository). The command is the one the owner approved, re-approved with
  one fix (the `/home/node` tmpfs belongs to uid 1000; otherwise Chromium aborts at launch).
- **Boundary:** `make ui-stack` creates the internal Docker network `isp-ui-mcp`; from it only `http://ui:8080`
  answers.
- **Probe:** with the approved command, it opened a mockup, saved a screenshot to `~/isp-handoff/mcp-output` and
  refused outside addresses. Details are in `docs/dev-setup.md`.

**2.0b2 (5 Dec 2026), split in two:**
- **2.0b2a (`85201e3`, CI green):** `scripts/ui_seed.py` makes the fictional UI seed, about 55 s at full size.
  - 3 tenants, 20 routers, 300,001 lines over 24 h ending 2026-12-04 10:00 UTC.
  - The lines go through `isp-parse` (in a container, so the ids say `/seed/...`) and `isp-segment`. `isp-catalog`
    runs `migrate`, `add-tenant`, `load-inventory` and `reconcile --apply` on the pinned PostgreSQL.
  - Result: 298,512 events in 192 segments.
  - New make targets: `make ui-seed`, `make ui-stack` and `make ui-stack-down`. The CI job `UI end to end` runs the
    seed.
- **2.0b2b (`5a327b1`):** the dev-only `crates/ui-seed` (`isp-ui-seed`).
  - **Quarantine:** 1,489 records in 25 files, written by the store's own writer and registered by
    `catalog::quarantine::register`; `quarantine-export` verified them.
  - **Alerts:** a fictional 24-hour timeline played through the monitor's own `Lifecycle` and `History`. Result: 10
    events (5 fired, 2 resolved, 2 acknowledged, 1 silenced) and 3 open.
  - **Negative tests fail the seed:** a tenant's quarantine left out, and an extra alert row.
  - `isp_monitor.alert_events` refuses DELETE, even for the admin role.
  - **Limits:**
    - no `raw_archive_ref` on records from `isp-parse`;
    - no monitor samples (they come with 2.9);
    - no users, sessions or audit (2.2 and 2.3).

**Phase 2 state on 2026-12-04.** Phase 1 closed with CI green on 4b531fb; owner "go" for Phase 2. Part **2.0a**
(documents only) is done: the prompt is in `docs/spec/PHASE2_PROMPT.md`; the gaps, conflicts and the owner's questions
are in **`docs/phase2-design-gate.md`**; ADRs 0029 (UI), 0030 (search), 0031 (authentication, sessions, audit) and
0032 (live logs, alert actions) are **Proposed**. The prompt's ADR numbers 0028 to 0031 moved to 0029 to 0032 and its
"migrations 12 and later" to 13 and later, because ADR 0028 and migration 12 exist. Stale Prometheus, Alertmanager and
Grafana references were corrected. **Start condition 2** (the `kafka-restart` stall closed) is not met as written; the
owner accepted the stall on 3 Dec, and is asked whether that suffices. **Next:** the owner's answers and approval of
the ADRs, then 2.0b (UI test harness; a Linux Node install needs the owner's approval). Phase 2 runs one part at a
time and stops for "go" after each.

**2.0b1 (5 Dec 2026):** the owner accepted ADR 0029 option A and approved `fonttools`. The fonts are cut to Latin
(318 KB to 92.1 KB). `make test-ui` runs Playwright 1.65.2 in its pinned image against nginx with the product's security
headers: 29 tests on the four mockups (headers, CSP 0, no other origin, no console error, axe WCAG 2.1 AA in both themes,
screenshots at three sizes, page weight, refused paths). A new CI job `UI end to end` (a gate, like every job except
crash and outage). axe found three real problems, fixed: invalid `aria-selected` on the alert tabs, the time picker's
label, and Chrome's COOP warning over plain HTTP (accepted only while the stack is HTTP). Screenshots were not stable
at first (charts drawn before the fonts loaded); fixed, then 3 runs of 29 of 29. **2.0b was split:** 2.0b2 (the
fictional seed and `make ui-stack`) and 2.0b3 (the Playwright MCP) follow.

**2.0a3 (4 Dec 2026):** the four mockups are in `web/mockups/` (fictional data; 0 CSP violations on every page),
the vendored uPlot, Inter, JetBrains Mono and Lucide are in `web/static/vendor/`, checked by `make check-vendor`. 15
screenshots are in `~/isp-handoff/phase-2.0a3/screenshots/` (never committed). Fonts are 318 KB, over the proposed 250 KB
budget. **Next:** the owner looks at the screenshots and decides ADR 0029; 2.0b waits for that.

**2.0a2 (4 Dec 2026, after the owner's review):** the owner accepted the CI failure analysis, answered 9 of the 12
questions (open: number of users, production TLS certificate, D-05) and asked for a Wazuh- and Graylog-style UI
(layout ideas only). Done: answers in `docs/phase2-design-gate.md` section 5 and in ADRs 0030 to 0032 (exports are
files that expire after 7 days; absolute session 8 h; mandatory case reason); the design direction in section 6;
ADR 0029 rewritten as option A (Go templates, HTMX, uPlot 1.6.32) against option B (React 19, TypeScript) with sizes
measured from the npm packages. **Next: 2.0a3, the four mockups and screenshots** (headless Chrome on the Windows
side, no install). 2.0b waits until the owner has seen them and decided ADR 0029.

**CI failure on 378bb04 (2.0a, documents only), 4 Dec 2026:** the gate job `pipeline end to end` failed in
`range`. **Not a pipeline defect: a harness race.** The scenario's injected-defect check runs `reconcile-range
--require-reconciled`, which prints its JSON report on stdout and then, as designed, an error line on stderr (exit 4).
The harness read the Docker exec stream with stdout and stderr merged in arrival order. They are separate pipes, so the
error line landed inside the JSON, and parsing it failed before any check ran. No data was involved. Fixed:
`execute(..., streams=(1,))` keeps stdout only, used for `reconcile-range`; every other call is unchanged. **Why the
local tests missed it:** documents-only parts run no scenario locally, and the race is timing-dependent (every earlier
run passed). After the fix, `range` passed locally (208 s; the defect check gave exit 4 with 1 missing, 1 extra, 1
unexplained, as expected).

## Phase 1 (closed)

**State on 2026-12-04.** Pushed and CI green up to 3177ec8 (1.12c3b). **1.12d is done** (commit after ebef20c):
Stage 6 (`deploy.sh --connect-logs`: typed CONNECT, 120 s watchdog, automatic rollback), `rollback.sh
--disconnect-logs` (typed DISCONNECT) and `rollback.sh --to X --bundle DIR` (no migration added: that release's
RPMs, ordered restarts with `/ready`, a kept backup; a migration added: refused by preflight against the bundle's
`SCHEMA_VERSION`; nothing restores a dump or rewinds offsets). `docs/runbooks/deploy.md` has the manual procedure
for going back across a migration; two pilot items are in `docs/acceptance/phase1.md`. **Deploy tests:** the last
full suite 16 of 17 (the connect case failed on a false rollback by the test's own watchdog check, which summed
files modified in a moving 3-minute window); after the fix, the three cases 1.12d can affect passed 3 of 3 (healthy
host 505 s, connect with disconnect 342 s, version rollback 743 s). The 12 negative cases passed in that full suite
and 1.12d did not change their paths. **1.12d ran well over its 40-minute limit.** The overrun came from the two
features added inside the part (disconnect, then the version rollback the owner decided), **the false-rollback
bug in the watchdog's growth check, found only by the full suite**, and **58 minutes in which the deploy suite
printed nothing**, because it reported only at the end (it now prints each case as it finishes).
**1.12d follow-up (4 Dec 2026, owner):** the watchdog's decisions moved to `connect_watch.py` with unit tests in
`make check` (growth: a file ageing out or removed never counts as the archive stopping); a 30 s baseline before the
restart, so a quiet archive is no reason to roll back; the main queue fails only when it keeps growing. The Stage 6
container case is rerun after the full-size suite, so as not to load the machine under it.
**1.12e done (4 Dec 2026):** the full-size suite at 200,000 lines per scenario passed 45 of 45 (pipeline gate 18,
crash and outage 3, forward 24; binaries at 34873f5, no Rust change after it). The Stage 6 watchdog rerun in
containers: connect 390 s passed; the new watchdog case 580 s passed (a healthy archive connects, 82 s; an archive
quiet before the restart is not rolled back, 78 s; an archive that stops after the restart is rolled back, 122 s).
`docs/acceptance/phase1.md` is updated, and **`docs/acceptance/phase1-closing-report.md`** lists what is proven
here, what only on the pilot, and every accepted open item. **Phase 1 is complete on the laptop and in CI.**
**Next: the pilot Rocky 9 VM** (D-18), with the owner's "go".

**Before 1.12c2 (CI failure, 29 Nov 2026):** `kafka-restart` stalled in CI: the worker made no progress for six
minutes after Kafka came back. Locally the watchdog fired in 2 of 30 runs, both on `send_offsets_to_transaction`
(D-39); no run stalled. Changed: a session's Kafka clients now close under the watchdog, and the worker shows each
thread's current call; the test waits for Kafka's group and transaction coordinators and records how long they
took. Not changed (owner's decision B): the revocation wait; a possible deadlock there is recorded as an open
question. ADR 0021 decision 16 has the details.
**2 Dec 2026:** the CI log suggests repeated 32-second session failures in `seed`, not one hung call (inferred,
not proven; the change above would not fix that). Locally `make check` (302 passed), `clean`, `repeated-ids`,
`rebalance` and `kafka-restart` 10 of 10 passed. 1.12c2a starts only after CI is green.

**Tests (working rule 3, owner, updated 30 Nov 2026; also in `CLAUDE.md`).** CI runs the whole pipeline quick
profile and the forward quick suite on every push. Locally only `make check`, the leak scan and the scenarios a
change can affect run, each named with the reason. The next part may be built while CI runs, but is pushed only
after that CI is green. The full-size suite runs once, at 1.12e.

**Full-size suite deferred to 1.12e (owner's rule, 28 Nov 2026, working rule 3).** It runs only once in Phase 1,
at Step 1.12e before the pilot acceptance, not at the end of each step. Step 1.10 ended with the quick profile
(17 of 17), `make check` (300 passed), the leak scan and CI. A full-size run that had been chained after the
1.10e3 gates was stopped before it started.

> **Do not apply anything under `deploy/` to production** without the owner's approval. No production system
> or live router has been touched.

## Where things are

| Topic | Location |
|---|---|
| Worker, writer and segment format v2: decisions and numbers | [ADR 0021](adr/0021-ingest-worker-and-segment-writer-service.md) |
| Phase 1 acceptance table (spec §15) | [Acceptance](acceptance/phase1.md) |
| Which test proves each failure behaviour (spec §11.3) | [Failure coverage](failure-coverage.md) |
| Range reconciliation design (Step 1.10e) | [ADR 0024](adr/0024-range-reconciliation.md) |
| Run, reconcile, verify, recover, roll back | [Ingest pipeline runbook](runbooks/ingest-pipeline.md) |
| Measurements | [2026-11-25 ingest pipeline](measurements/2026-11-25-ingest-pipeline.md) |
| Metrics, `/health` and `/ready` of every service | [Metrics reference](runbooks/metrics.md) |
| `isp-monitor` and its alert rules | [ADR 0022](adr/0022-isp-monitor.md), [metrics reference](runbooks/metrics.md) section 3, `configs/alert-rules.example.yaml` |
| Forward path (Step 1.8) | [ADR 0020](adr/0020-forward-receiver-and-ingest-id.md), [forward runbook](runbooks/rsyslog-forward.md) |
| Owner decisions | [Open questions](open-questions.md): D-13, D-18, D-23, D-24, D-26, D-30, D-33 to D-36 open; D-20 and D-37 decided 2026-11-25 |
| Build and test commands | [Dev setup](dev-setup.md) |

## Most important open items

1. **Throughput is below 2 GB/min on the laptop (8 vCPU).** Best measured: 94,538 lines/s (worker, two
   processes, lz4, real sample) and 101,494 rows/s (writer, 4 shards), against 121,700 needed
   ([measurements](measurements/2026-11-27-worker-pipeline.md)). 8 threads do not help; the machine is
   saturated. lz4 about doubles `normalized.events` on disk. Two worker processes are a safety trade-off (ADR
   0021: the id memory is per process), so they need an owner decision. Measure on the pilot (Step 1.12, D-35).
2. **`raw_message` is still written** in every row, by the owner's decision, until D-08 (archive checksums,
   backup and retention) is settled. The target stays Parquet with `raw_archive_ref` only (D-20, D-37).
3. **Quarantine records are kept durably** by `isp-quarantine-store` (ADR 0023).
   - **Admins:** list and export them with `isp-catalog`.
   - **Reconcile:** it counts the store.
   - **Replay:** `isp-segment-writer quarantine-replay` puts them back through the worker after a fix, exactly
     once.
   - **Not replayed:** truncated originals wait for D-08.

## 1.12c2a done (2 Dec 2026)

Stage 2, dependencies (ADR 0027 addendum): pins in `deploy/ansible/artifacts.json`, one verifier, and the role
`dependencies`. `scripts/deploy_image.py` builds the deploy test image, the only place anything is downloaded, under
the owner's conditions (listed in the addendum). `make test-deploy` 13 of 13; CI green on 6d7d956.

**Open decisions (owner, 2 Dec 2026):**
- **Signing our own RPMs:** deferred to the Phase 3 release pipeline. Until then Stage 2 installs them unsigned,
  after the bundle's SHA-256 check, with every repository disabled.
- **Stage 2's download path on a real target is untested:** only installation from a prepared directory is tested.

**Next: 1.12c2b**, Stage 3 (configure). The owner's go (2 Dec 2026) sets: a strictly labelled `systemctl`
stand-in, `systemd-analyze verify` on the units, nothing claimed as tested that was not, stop and tell if a step
needs more. Systemd and SELinux are proven only on the pilot machine.

**Split agreed (owner, 2 Dec 2026).**
- **1.12c2b1 done:** host configuration, no service started (ADR 0027, second addendum): accounts including the
  missing `isp-monitor-ops`, directories and permissions, SELinux (offline in the test), firewalld 514 in monitor
  mode and the port check, CPU-cap drop-ins, `kafka.service` and `server.properties`, `systemd-analyze verify`.
  Stand-ins only for `systemctl`, `firewall-cmd`, `getenforce`, `chronyc`. **Pilot only:** systemd, SELinux
  enforcement, a live firewalld. Before the first deploy, check for runtime-only firewall rules: the reload drops
  them.
- **1.12c2b2 done:** Kafka formatted once and its topics; PostgreSQL 18 initialised once, loopback only; a
  non-superuser migration role, the service login roles, migrations 1 to 11 and the inventory (ADR 0027, third
  addendum). Preflight now refuses a firewall whose running and saved rules differ, and recognises the platform's
  own listeners by socket owner. `make test-deploy` 14 of 14. The `systemctl` stand-in starts only Kafka and
  PostgreSQL, without their units. **Pilot only:** both under systemd, a live firewalld, SELinux on running services.
- **CI on 03d53cb failed:** `kafka-restart` stalled again. Investigated 2 to 3 Dec (ADR 0021): the worker's
  committed offsets stay unstable in Kafka after a hard broker kill; a worker restart does not help; Kafka's abort
  works but leaves copies in `normalized.events`. Added: the `OffsetsUnstable` alert, its metric and a runbook
  entry. **The cause moves to the pilot** (owner, 3 Dec 2026; acceptance table open item). CI green on e7d3a6a.
- **`kafka-restart` split (owner, 3 Dec 2026):** `kafka-restart` kills Kafka while the worker is idle and must
  pass strictly; `kafka-crash` kills it mid-transaction and must lose and duplicate nothing, and may end in a
  stall the worker detects and reports. It never aborts a transaction.
- **CI rule (owner, 3 Dec 2026), also in `CLAUDE.md`:** gate = every CI job except `crash and outage (not a
  gate)`; a gate failure blocks everything. `kafka-restart`, `kafka-crash` and `long-outage` run on every push in
  that job; a failure there is investigated and recorded, and blocks nothing only if no data was lost, every
  discard was counted, and the cause or "unexplained" is written here with diagnostics in place. Never re-run CI
  to get green, never a skip token. The remaining parts run without waiting for "go" between them.
- **`long-outage` on CI 7a20e8b: unexplained, diagnostics in place, watching (3 Dec 2026).** rsyslog discarded and
  **counted** 69 forwarded lines during the two-minute outage. The archive kept all 20,000, the platform's own
  reconcile attributed the 69 to rsyslog's counted discards, and no data was lost silently. **Not reproduced
  locally:** 3 runs (owner's 15-minute cap) at CI's 20,000 lines with 2 CPUs per container, 0 discards in every
  queue; the in-memory action queue peaked at 4,413 to 4,484 of its 5,000 lines (a test setting; production has
  500,000). Hypothesis, unproven: on a slower runner that queue reaches `queue.size`, an enqueue waits
  `queue.timeoutEnqueue` (rsyslog's documentation: 2 s by default) and the line is then discarded and counted as
  `discarded.full`. No production queue setting changes on this evidence. The scenario now records each queue's
  `discarded.full` and `discarded.nf` and rsyslog's queue messages, and its range reconcile now has statistics
  for the whole range: it reported discards as unknown before, because the range began before rsyslog's first
  statistics sample. Any discard still fails it. Real proof: the pilot item "forwarded-copy discards during an
  outage on real disks".
- **`repeated-ids`: unexplained, diagnostics in place, watching (owner, 3 Dec 2026).** CI on effba0f failed it 8 s
  into its set-up: one of its test containers had stopped, and the error gave only a container id. Not
  reproduced; it passed on the next CI run (ab8dacf) and locally. Since ab8dacf the harness names the stopped
  container, its image, exit code, out-of-memory kill and, for PostgreSQL and Kafka, its last log lines, so a
  recurrence shows the cause. Not fixed.
- **1.12c3a done (3 Dec 2026):** Stage 4, start in order, each `/ready` before the next (ADR 0027, Stage 4
  addendum). `make test-deploy` 14 of 14, with the labelled `systemctl` stand-in. The pilot needs a mail relay on
  `127.0.0.1:25`.
- **1.12c3b done (3 Dec 2026):** the deployment self-test and Stage 5 (ADR 0028). A deploy-owned `selftest.yaml`
  (tenant and device `_selftest`, 198.51.100.254, root-owned), loaded by every service with the shared loader;
  ids starting with `_` refused in `devices.yaml`; migration 12; excluded from allowlists, device counts,
  alerts, search and quarantine export; `isp_inventory_info{sha256,selftest}` on forward, worker and monitor.
  Stage 5 sends two fixed-id lines to `isp-forward` on loopback only after a strict catalog lookup, and reloads
  `isp-monitor` when its inventory is behind. Preflight blocks without a mail relay. `make test-deploy` 15 of 15.
  **Found and fixed:** the shared envelope validation refused `_selftest` (both lines quarantined as
  `INVALID_ENVELOPE`); `isp-monitor` does not reload a changed inventory by itself.
- **1.12d done (4 Dec 2026):** see the top of this file.
- **1.12e done (4 Dec 2026):** see the top of this file.
- **Was: 1.12c3,** Stage 4 (enable and start in order, each healthy before the next) and Stage 5 (smoke test).
  The platform's services cannot run under the stand-in as they would under systemd; how much of Stage 4 a
  container can show needs deciding first.

## Step 1.12c2, as planned on 29 Nov

- **1.12a1 ✅** every unit: `CPUWeight`/`IOWeight` 50, `Nice=5`, `OOMScoreAdjust=300` (rsyslog keeps the defaults,
  so it wins), `MemoryHigh` below `MemoryMax`, `CPUQuota` caps (placeholders until the cores are known, D-18;
  Ansible overrides them in 1.12c), `SystemCallFilter=@system-service`, `UMask=0077`, `ProtectProc=invisible`.
  `systemd-analyze verify` is clean and the exposure score went from 3.1 to 1.4 on every unit; the forward
  suite's `config` scenario fails above 2.0. Not run under systemd yet: proven in 1.12e (ADR 0025).
  The deployment specs `SINGLE_SERVER_DEPLOYMENT.md`, `DEPLOYMENT_AUTOMATION_SPEC.md` and
  `PRODUCTION_DEPLOYMENT_PLAN.md` are now in `docs/spec`, leak-scanned, with `<log-archive>`.
- **1.12a2 ✅** `deploy/selinux/install.sh` and `remove.sh`: modules `isp_forward` (rsyslog may connect to 5514) and
  `isp_platform` (`isp_data_t` for `/data/parquet` and `/data/quarantine`, `isp_secret_t` for the secrets, default
  types for binaries, config and logs), port 5514 labelled. They refuse to run with SELinux disabled and never
  disable it. Checked: both modules install into Rocky 9's targeted policy store offline, the port and contexts
  appear, removal leaves nothing. `deploy/firewall/check-internal-ports.sh`: no zone opens an internal port and
  every internal listener is on loopback; the test proves it finds both. The server also needs
  `policycoreutils-python-utils` (semanage): Ansible's dependency stage, 1.12c. Not yet on a running SELinux
  kernel: 1.12e.
- **1.12b ✅** `packaging/rpm/isp-log-platform.spec`: `isp-log-platform-common`, `isp-forward`, `isp-ingest-worker`,
  `isp-segment-writer`, `isp-monitor`, `isp-log-platform-cli`, from the tested static binaries (no stripping).
  `make test-rpm`: all install in a fresh Rocky 9 container, accounts in `isp-platform`, binaries answer, units
  verify, config dirs `0750 root:isp-platform`, **nothing enabled** (a shipped preset; `%systemd_post` alone
  enabled four services in the test container), uninstall leaves no package file and keeps configs, secrets,
  data, logs and accounts.
- **1.12c1 ✅** `deploy/deploy.sh` (builds the bundle, copies it over SSH, runs it on the server with Rocky's own
  `ansible-core`; the owner chose this on 29 Nov) and `deploy/ansible/` (roles preflight, backup, report).
  `make test-deploy`: 9 of 9 cases; preflight blocks SELinux permissive, a missing mount, a port in use, data on
  the archive's filesystem, a bad config, a bad checksum and a stale archive, and lists every problem in one run.
  The example config's secret files moved to `/etc/isp-log-platform/secrets/` to match the RPMs and SELinux.
- **1.12c2** Stage 2 (pinned dependencies: Java 21, chrony, `policycoreutils-python-utils`, PostgreSQL 18 from
  PGDG, Kafka 4.3.2 checksum-verified, our RPMs) and Stage 3 (SELinux, firewalld, unit drop-ins with CPU caps from
  the cores, Kafka KRaft and topics, PostgreSQL roles, migrations and inventory, configs). **Open owner question:**
  may the 1.12c2 and 1.12c3 test containers have internet access to fetch PGDG and the Kafka tarball?
- **1.12c3** Stage 4 (start in order, each healthy before the next) and Stage 5 (smoke test); then a re-run that
  changes nothing.

Done in 1.11 (`docs/failure-coverage.md`, `docs/acceptance/phase1.md`):
- **1.11a1** `hostile-input`: clock-skew burst, NAT-pool storm and its alert, garbage, binary and oversized lines;
  found and fixed the quarantine store stopping on reasons with digits (migration 11).
- **1.11a2** `long-outage`: replay from rsyslog's disk queue, 0 discards, `PipelineDown` fired and resolved.
- **1.11b** `fixtures` end to end, and the real sample in both modes: 0 unexplained, 20,000 of 20,000 rows byte
  for byte; the Phase 1 acceptance table.

Done in 1.10e (ADR 0024):
- **1.10e1** migration 10: each segment's receive-time bounds from the Parquet footer (NULL = always read), and
  an index on `quarantined_records.receive_time`.
- **1.10e2** `isp-segment-writer reconcile-range` (runbook section 5): archive minute files against segments,
  the quarantine store minus replayed originals, and what is still queued; matched by line hash with a
  one-minute tolerance; discards per range from rsyslog's timed statistics; bounded per minute, which lifts the
  20 million cap for ranges.
- **1.10e3** e2e scenario `range`: whole and partial ranges, a line one minute off, a missing and an extra
  output detected (exit 4), and the range still reconciling after Kafka retention deleted every topic's
  records; the replay scenario's range check with 350 replayed originals replaced.

Decisions for the owner from 1.10d (measurement file):
- lz4 for Kafka: faster worker, but about twice the disk for `normalized.events` on the real sample.
- Two worker processes: measured, not recommended without a shared or per-partition id memory.

The profile driver used in 1.10d is `~/isp-handoff/phase-1.9/tools/profile_1_10d.py`, outside the repo
(`--workers`, `--threads`, `--shards`, `--compressions`, `--real-log`, `--real-inventory`).

Done in 1.10d (ADR 0021 decision 16): the pipelined worker, the per-thread watchdog, and the before and after
measurements.

Done in 1.10c (ADR 0023):
- the durable quarantine store, `isp-quarantine-store`;
- admin listing and sample export;
- reconcile counting the store;
- replay with an envelope replay generation, which makes the worker's receipt key distinct;
- the D-40 fix: readers of transactional topics commit their position, which is past the commit markers.

`isp-monitor` is complete for Phase 1 (ADR 0022).

## Working rules

- One step at a time. Stop for the owner's "go" after each step.
- Every commit runs CI (owner, 29 Nov 2026: never `[skip ci]`, and never quote that token in a message). Wait
  for each push's CI and report it before going on.
- Show any `sudo` or host install command and wait for approval. Pin every tool version.
- Real logs are read-only and never enter the repo or a report. Use memory-only containers.
- The leak scan must be empty before every push.
- Local first (owner, 9 Dec 2026): before every push, `make check`, the leak scan and every local suite the change
  can affect (`make test-pipeline`, `make test-e2e`, `make test-ui`, ...), named with the reason. One push per
  finished part. CI runs the gate jobs and the not-gate scenarios on every push. The full-size suite runs once,
  at 1.12e.
- Do not delete anything, run `cargo clean` or prune Docker unless the owner says so.

## Commands

```bash
cd ~/projects/isp-log-platform
source ~/.cargo/env
H=~/isp-handoff/phase-1.8
bash $H/tools/leak_scan.sh                            # must be empty before every push
python3 $H/tools/dkapi.py run $H/tools/musl_spec.json # static build without musl-tools on the host
make check
make test-e2e E2E_BIN_DIR=target/docker-musl/x86_64-unknown-linux-musl/release
make test-pipeline E2E_BIN_DIR=target/docker-musl/x86_64-unknown-linux-musl/release
```

`~/isp-handoff/` is outside the repository and holds real identifiers and results from the real sample. Never
commit it. The Docker CLI does not work in the Claude tool shell, so use `$H/tools/dkapi.py` and
`$H/tools/compose.sh`.
