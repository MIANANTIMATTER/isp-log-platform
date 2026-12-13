# ADR 0002: Rust for the data plane, Go for the API

- **Status:** Proposed
- **Date:** 2026-11-20

## Context

The data plane must parse, validate, normalize, sort, compress and write a sustained raw input of
about 33 MB/s (2 GB/min; possibly 67 MB/s, see D-02), on the order of 100,000-250,000 events per
second at the measured ~274-byte mean line size. That requires predictable latency, bounded memory
and safe handling of adversarial input. The API/UI layer is I/O-bound: authentication, authorization,
validation, audit, streaming CSV export. Spec section 14 recommends Rust for the data plane and Go
for the API.

## Decision

- **Rust** for every component on the event path: parser adapters, normalizer, segment writer,
  sidecar index builder, ingest workers, and the selective query engine (DataFusion/Arrow are Rust
  libraries).
- **Go** for the search/admin API service (spec section 9). The API calls the Rust query component
  over a defined boundary (in-process FFI is not planned; a local gRPC/HTTP service boundary is the
  default, to be fixed in Phase 2).
- Shared contracts are Protobuf (`proto/`), not language-specific types.
- Python is allowed only for helper tooling (config/fixture validation, anonymization), never in
  the data path (spec section 14).

## Alternatives

- **All Rust (API in axum or similar).** Viable; one toolchain fewer. Not chosen because the spec
  names Go for the API, and Go's standard library is a strong fit for auth/session/streaming HTTP.
  Can be revisited by a superseding ADR if the Rust/Go boundary proves costly.
- **All Go.** Rejected for the data plane: GC pauses and less control over memory layout, and the
  Arrow/DataFusion/Parquet stack is most mature in Rust.
- **JVM (Kafka Streams / Flink).** Rejected: heavier operational footprint on self-hosted nodes;
  the spec baseline is Rust.

## Consequences

- Two toolchains (pinned in `rust-toolchain.toml` and `docs/dev-setup.md`) and two CI paths.
- A clear process boundary between the API and the query engine must be designed in Phase 2
  (latency, cancellation, result streaming, back-pressure).
- Parser safety is easier to achieve: no unchecked memory access, explicit bounds.

## Built so far

- **The boundary (ADR 0030, parts 2.3a2 to 2.3b3):** `isp-search` answers `isp-api` with JSON over a Unix socket,
  with the caller's uid checked by the kernel. `isp-api` never opens Parquet.
- **2.4a1 (12 Dec 2026), the `isp-api` skeleton** in `services/api-go` (module `isp-log-platform/services/api-go`):
  - **Go pinned:** `go 1.27.0` with `toolchain go1.27.5` in `go.mod`, the same release in CI (`GO_VERSION`). One
    module beyond the standard library, `go.yaml.in/yaml/v3` v3.0.6 (the YAML project's maintained line of
    `gopkg.in/yaml.v3`), pinned in `go.sum`. No HTTP framework and no metrics library: `net/http`, `log/slog`
    and our own text-format writer.
  - **Config:** the `api` section of `platform.yaml`, optional, in `configs/schema/platform.schema.json`. Every
    Rust service checks the whole file against that schema when it starts (built into each binary by
    `inventory::PlatformSettings`), and so does the deploy's preflight. `isp-api` carries no JSON Schema validator:
    it checks its own section with the same rules (every key required, unknown keys refused, every bound in
    range, both listeners on 127.0.0.1 or ::1, on different ports), and a test fails when its rules and the
    schema's differ. `isp-api check-config` checks a file without starting.
  - **Because the schema is in every binary,** a `platform.yaml` with an `api` section is refused by binaries
    built before 2.4a1 ("'api' was unexpected"). Config and binaries come from the same release, as the deploy's
    preflight already enforces.
  - **Two loopback listeners:** `api.listen` (`127.0.0.1:9660`) for nginx, and `api.metrics_listen`
    (`127.0.0.1:9650`) for `/metrics`, `/health` and `/ready`, never proxied. Whether nginx reaches the API by
    this port or a Unix socket is part 2.10a's decision (the prompt allows either).
  - **No endpoint yet.** Every API path answers 404 in the error format; login and logout come with
    authentication in 2.4b, and no endpoint is served without authentication and an authorization check.
  - **Routing:** an exact-path route table (no path cleaning, no redirects, so no answer leaves the error
    format). The route table, the metrics labels and `services/api-go/openapi.yaml` use the same paths; a test
    fails when a served route or error code is not described, or a described one is not served.
  - **Errors:** `{"request_id", "error": {"code", "message"}}`, the shape `isp-search` uses; a message never
    repeats a request value. Two answers come from Go's server before any handler and stay plain text: 400 for a
    malformed request line and 431 for headers over `api.max_header_bytes`.
  - **Request ids:** one sent by nginx is kept when it is 1 to 64 characters of `A-Z a-z 0-9 . _ : -`, otherwise
    `api-` and 24 random hex digits. It is in `X-Request-Id`, every error body and every log line.
  - **Logs:** JSON lines on stderr for the journal. A request line has exactly the request id, the method from a
    fixed list, the route from the table (or `unmatched`), the status, the size and the time. No path, query,
    header or body is logged, and a panic logs where it happened, never its value.
  - **Bounds, each a config value with a metric when hit:** connections at once (one more is answered 503 `busy`
    and closed, never queued), body size (413), header size, header, request, answer and idle timeouts, and the
    shutdown time. Every API answer has `Cache-Control: no-store` and `X-Content-Type-Options: nosniff`.
  - **Shutdown:** at SIGTERM, `/ready` turns 503 at once, no new connection is accepted, and in-flight requests
    get `api.shutdown_seconds`; what is still running then is closed and the exit code is 1.
  - **CI:** `make go-check` in `make check` (gofmt, `go mod tidy -diff`, `go mod verify`, `go vet`, tests with the
    race detector) and `make govulncheck` (v1.11.0) in the `make check` job.
- **2.4a2b (13 Dec 2026), `isp-api` on PostgreSQL:**
  - **Driver:** `github.com/jackc/pgx/v5` v5.13.0 and its pool, `pgxpool`, with the modules they bring
    (`jackc/pgpassfile`, `jackc/pgservicefile`, `jackc/puddle/v2`, `golang.org/x/sync`, `golang.org/x/text`), pinned
    in `go.sum` and under `govulncheck`. No ORM.
  - **Config:** `api.user`, `api.password_file` and `api.db_max_connections` (1 to 64). The host, port, database
    and sslmode are the `catalog` section's, under the Rust catalog's rules: loopback only, `sslmode: disable` until
    TLS is implemented. `api.user` must not be `catalog.user` (the writer's login); `isp-api` and the config
    validator both refuse it.
  - **The password file** follows the Rust services' rules: a regular file (a link is followed), no access for
    other users, at most 1024 bytes, trailing line ends removed, not empty. It is read at the start (a bad file is
    exit 2) and again for every new connection, so a changed password needs no restart. An error names the file
    and the rule, never the content.
  - **The environment is ignored.** pgx reads `PG*` variables, service files and password files; `isp-api` sets
    every connection setting itself and clears the rest (fallback hosts, TLS, Kerberos), so only `platform.yaml`
    decides where and as whom it connects. A test sets each of those variables and checks that nothing changes.
  - **Every session** starts with `application_name` `isp-api`, `statement_timeout` 15 s, `lock_timeout` 5 s and
    `idle_in_transaction_session_timeout` 30 s; a connection gets 5 s to open. The pool opens connections when
    needed, keeps none idle on purpose, and holds at most `api.db_max_connections`.
  - **`/ready`:** a check every 2 s, at most 2 s each, reads no row from one table of each kind the pages need: the
    searchable view and the open alerts (`api_reader`) and `users` (`api_identity`). Every table's privileges are
    checked even though no row is read, so a missing role, grant or migration shows. When it fails, `/ready` is 503
    `catalog unavailable: <reason>`, from a fixed list (`docs/runbooks/metrics.md` section 5) that holds no secret
    and no server message. `openapi.yaml` lists every answer, and a test holds that list to the code. A log line
    at each change gives the reason and the SQLSTATE.
  - **Metrics:** `isp_api_catalog_up`, `isp_api_catalog_checks_total{result}`, the last check's time, and the
    pool's limit, open and in-use connections and waits.
  - **Tests:** without PostgreSQL, the password-file rules, the reason of each error, the environment ignored, and
    an unreachable catalog in the binary. Against PostgreSQL, in `make test-integration` and CI's catalog job:
    ready with both roles and the session settings; each reason (one role only, `api_reader` without
    `isp_monitor`, a wrong password, no such login, no migrations, no such database), with the password in no
    reason, log line or metric; recovery without a restart after a grant and after a password change; and the
    binary ready on the example config, then stopping cleanly.
- **2.4b1 (13 Dec 2026), the modules for passwords:** `golang.org/x/crypto` v0.61.0 for Argon2id (the owner's
  "proceed", 13 Dec 2026), because Go 1.27's standard library has none and security code is not written here. Only
  its `argon2` and `blake2b` packages are compiled in, with `golang.org/x/sys` v0.51.0 for CPU features.
  `golang.org/x/text` (already compiled in for pgx) rises to v0.45.0 and is used directly for NFKC, and
  `golang.org/x/sync` to v0.25.0. `x/crypto`'s other requirements (`x/net`, `x/term`) are pruned from the module
  graph and not in `go.sum`. `govulncheck` covers what is compiled in. The hashing itself is in ADR 0031, "Built so
  far".
