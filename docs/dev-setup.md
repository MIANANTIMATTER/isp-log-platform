# Development environment setup

The reference dev environment is **Windows + WSL2 Ubuntu**, with VS Code connected through the
Remote-WSL extension. Everything below runs inside WSL.

Last verified: **2026-11-20**.

## Pinned tool versions

| Tool | Version | Installed from | Location |
|------|---------|----------------|----------|
| Ubuntu (WSL2) | 26.04 LTS, kernel 6.18.33.2-microsoft-standard-WSL2 | Microsoft Store / `wsl --install` | — |
| rustup | 1.29.3 | https://sh.rustup.rs | `~/.cargo/bin` |
| Rust (rustc/cargo) | **1.100.0** (pinned in `rust-toolchain.toml`) | rustup | `~/.rustup` |
| rustfmt | 1.11.0-stable (ships with 1.100.0) | rustup component | |
| clippy | 0.1.100 (ships with 1.100.0) | rustup component | |
| cargo-deny | **0.20.2** | `cargo install --locked` | `~/.cargo/bin` |
| Go | **1.27.4** installed; the repository builds with **1.27.5** (pinned by `toolchain go1.27.5` in `services/api-go/go.mod`) | official go.dev tarball; 1.27.5 fetched by `go` itself, checksum-verified, into the module cache | `/usr/local/go`; `~/go/pkg/mod/golang.org/toolchain@v0.0.1-go1.27.5.linux-amd64` |
| govulncheck | **v1.11.0** | `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0` (`make govulncheck`), nothing installed | module cache |
| buf | **1.75.0** | GitHub release binary, sha256 verified | `/usr/local/bin/buf` |
| protoc | **36.2** (libprotoc 36.2) | GitHub release zip, sha256 verified | `/usr/local/bin/protoc`, `/usr/local/include/google` |
| Python | 3.14.4 (Ubuntu system) + python3-venv 3.14.3-0ubuntu2 | apt | helper scripts only, not in the critical path |

Project dependencies (pinned in the repo, installed per checkout):

| Dependency | Version | Pinned in | Purpose |
|---|---|---|---|
| prost / prost-build / prost-types / prost-derive | **0.14.4** | `Cargo.toml` (`=`), `Cargo.lock` | Protobuf codegen for `crates/common` |
| pbjson / pbjson-build / pbjson-types | **0.9.0** | `Cargo.toml`, `Cargo.lock` | proto3 JSON (golden fixtures) |
| serde / serde_json | **1.0.229 / 1.0.154** | `Cargo.toml`, `Cargo.lock` | JSON in tests |
| go.yaml.in/yaml/v3 | **v3.0.6** | `services/api-go/go.mod`, `go.sum` | `isp-api` reads `platform.yaml` (the YAML project's maintained line of `gopkg.in/yaml.v3`) |
| github.com/jackc/pgx/v5 | **v5.13.0** | `services/api-go/go.mod`, `go.sum` | `isp-api`'s PostgreSQL driver and pool (part 2.4a2b). It brings `jackc/pgpassfile` v1.0.0, `jackc/pgservicefile` v0.0.0-20240606120523-5a60cdf6a761, `jackc/puddle/v2` v2.2.3 and `golang.org/x/sync` (v0.25.0 since 2.4b1) |
| golang.org/x/crypto | **v0.61.0** | `services/api-go/go.mod`, `go.sum` | Argon2id for account passwords (part 2.4b1, owner's "proceed" 13 Dec 2026); Go 1.27's standard library has none. Only its `argon2` and `blake2b` packages are compiled in, with `golang.org/x/sys` v0.51.0 (`cpu`). Its other requirements (`x/net`, `x/term`) are pruned: not in `go.sum` |
| golang.org/x/text | **v0.45.0** | `services/api-go/go.mod`, `go.sum` | Unicode NFKC for passwords (`unicode/norm`), already compiled in for pgx's SCRAM login; raised from v0.41.0 by `x/crypto` |
| jiff / jiff-tzdb | **0.2.39 / 0.1.9** | `Cargo.toml`, `Cargo.lock` | Time conversion with a timezone database bundled into the binary. `chrono` is not used directly because RustSec lists it as unmaintained |
| parquet / arrow-array / arrow-schema | **60.2.0** (RUSTSEC-2026-0595 fixed) | `Cargo.toml`, `Cargo.lock` | Segment files |
| zstd / zstd-safe / zstd-sys | **0.14.3 / 8.2.0 / 2.1.2** | `Cargo.lock` | Compression; RUSTSEC-2026-0391 requires zstd >= 0.14.3 |
| sha2 | **0.11.1** | `Cargo.toml`, `Cargo.lock` | Segment checksums |
| proptest | **1.12.0** | `Cargo.toml`, `Cargo.lock` | Property tests only |
| criterion | **0.8.2** | `Cargo.toml`, `Cargo.lock` | Benchmarks only |
| rdkafka | **0.40.0** (librdkafka 2.16.0, static, no TLS or SASL) | `Cargo.toml`, `Cargo.lock` | Kafka client (ADR 0019) |
| kafka-protocol | **0.18.0** | `Cargo.toml`, `Cargo.lock` | Reads Kafka topic IDs |
| socket2 | **0.6.5** | `Cargo.toml`, `Cargo.lock` | `isp-replay` binds each router's source address |
| postgres | **0.19.14** | `Cargo.toml`, `Cargo.lock` | Catalog client (ADR 0017) |
| jsonschema | **0.62.0** (no HTTP resolver) | `Cargo.toml`, `Cargo.lock` | Validates the inventory at load time (ADR 0018) |
| serde_yaml_ng | **0.10.0** | `Cargo.toml`, `Cargo.lock` | Loads the device inventory and YAML fixtures |
| signal-hook | **0.4.6** | `Cargo.toml`, `Cargo.lock` | Clean SIGTERM shutdown of the worker and the writer (ADR 0021) |
| rustix | **1.1.6** (`fs` only) | `Cargo.toml`, `Cargo.lock` | Free-space check that pauses the writer |
| mimalloc | **0.1.52** (optional `mimalloc` feature, off by default) | `Cargo.toml`, `Cargo.lock` | Allocator benchmark only (D-29) |
| libfuzzer-sys | **0.4.13** | `fuzz/Cargo.toml`, `fuzz/Cargo.lock` | Fuzz target only |
| PyYAML | **6.0.3** (cp314 manylinux x86_64 wheel) | `scripts/requirements.txt` (sha256) | YAML loading in helper scripts |
| fastjsonschema | **2.22.3** | `scripts/requirements.txt` (sha256) | JSON Schema validation (pure Python, no compiled deps) |

> prost 0.14.5/0.14.6 were released days before Phase 0; 0.14.4 is pinned deliberately (same rule
> as cargo-deny: avoid brand-new releases). The PyYAML hash is for CPython 3.14 on x86_64 Linux, so
> CI pins Python 3.14.

apt packages (Ubuntu 26.04 archive versions at install time):

| Package | Version |
|---------|---------|
| git | 1:2.53.0-1ubuntu1.1 |
| curl | 8.18.0-1ubuntu2.8 |
| build-essential | 12.12ubuntu2.26.04.2 (gcc 15.2.0) |
| pkg-config | 2.5.1-4 |
| libssl-dev | 3.5.5-1ubuntu3.7 |
| make | 4.4.1-3 |
| unzip | 6.0-29ubuntu1 |
| ca-certificates | 20260816ubuntu0.26.04.2 |
| jq | 1.8.1-4ubuntu2 |
| python3-venv | 3.14.3-0ubuntu2 |
| tree | 2.3.1-1 |

> apt versions follow the Ubuntu archive and are recorded, not hard-pinned. The tools that affect
> build output (Rust, cargo-deny, Go, buf, protoc) are pinned exactly.

### Verified checksums (sha256)

| Artifact | sha256 |
|----------|--------|
| `go1.27.4.linux-amd64.tar.gz` | `7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840` |
| `buf-Linux-x86_64` (v1.75.0) | checked against the release's `sha256.txt` |
| `protoc-36.2-linux-x86_64.zip` | `121f6c7afe1d4d0e3ea6aab9432038599250134cbf4474cb1167d2c7decd4278` |

## Reproducing on a new machine

### 1. WSL2 and Ubuntu (Windows side, PowerShell as admin)

```powershell
wsl --install -d Ubuntu
wsl -l -v            # VERSION column must show 2
```

Then install VS Code on Windows with the **WSL** extension, open an Ubuntu terminal and run
`code .` inside the project.

> Keep the project **inside the Linux filesystem** (`~/projects/...`, under `/home/`), never under
> `/mnt/c/...`. Cross-filesystem I/O is very slow, and file permissions and line endings break.

### 2. System packages

```bash
sudo apt-get update
sudo apt-get install -y git curl build-essential pkg-config libssl-dev make unzip \
  ca-certificates jq python3-venv tree
```

### 3. Rust + cargo-deny

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal \
  --default-toolchain 1.100.0 --component rustfmt,clippy
source ~/.cargo/env
cargo install --locked cargo-deny@0.20.2
```

Inside the repo, `rust-toolchain.toml` selects 1.100.0 automatically; `rustup toolchain install`
installs it if missing. `crates/common` needs `protoc` (step 6) at build time.

### 4. Go (official tarball; do not use the apt `golang` package)

```bash
curl -fsSLO https://go.dev/dl/go1.27.4.linux-amd64.tar.gz
echo "7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840  go1.27.4.linux-amd64.tar.gz" | sha256sum -c -
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go1.27.4.linux-amd64.tar.gz
echo 'export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin' >> ~/.bashrc
```

`isp-api` (`services/api-go`, part 2.4a1) pins its own release with `toolchain go1.27.5` in `go.mod`. With the
default `GOTOOLCHAIN=auto`, the installed `go` downloads exactly that release on first use, verifies it against
the Go checksum database, and keeps it in the module cache; nothing system-wide changes. `make go-check` (part of
`make check`) runs gofmt, `go mod tidy -diff`, `go mod verify`, `go vet` and the tests with the race detector.
`make govulncheck` checks for known vulnerabilities in the code paths `isp-api` uses, in its modules and in the Go
release; it needs the network.

### 5. buf

```bash
curl -fsSLO https://github.com/bufbuild/buf/releases/download/v1.75.0/buf-Linux-x86_64
curl -fsSLO https://github.com/bufbuild/buf/releases/download/v1.75.0/sha256.txt
grep ' buf-Linux-x86_64$' sha256.txt | sha256sum -c -
sudo install -m 0755 buf-Linux-x86_64 /usr/local/bin/buf
```

### 6. protoc

```bash
curl -fsSLO https://github.com/protocolbuffers/protobuf/releases/download/v36.2/protoc-36.2-linux-x86_64.zip
echo "121f6c7afe1d4d0e3ea6aab9432038599250134cbf4474cb1167d2c7decd4278  protoc-36.2-linux-x86_64.zip" | sha256sum -c -
unzip -q protoc-36.2-linux-x86_64.zip -d protoc-36.2
sudo install -m 0755 protoc-36.2/bin/protoc /usr/local/bin/protoc
sudo cp -r protoc-36.2/include/google /usr/local/include/
```

### 7. Verify

Open a new shell (or `source ~/.bashrc`), then:

```bash
rustc --version && cargo --version && cargo deny --version
go version && buf --version && protoc --version && python3 --version
make check
```

### 8. Git identity (once per machine)

```bash
git config --global user.name  "<your name>"
git config --global user.email "<your email>"
```

## Python helpers

Python is used only for helper scripts (config validation, fixture checks, anonymization), never
in the data path. `make venv` creates the git-ignored `.venv` and installs the hash-pinned
dependencies:

```bash
make venv     # = python3 -m venv .venv && .venv/bin/pip install --require-hashes -r scripts/requirements.txt
```

Scripts are run isolated (`.venv/bin/python -I ...`), as the Makefile does.

## UI tests and front-end tools (Phase 2, ADR 0029)

Nothing front-end is installed on the host: **Node exists only inside the official Playwright image.** The server
never runs Node, a browser or Playwright.

| Tool | Version, pin | Where |
|---|---|---|
| Playwright image | `mcr.microsoft.com/playwright:v1.65.2-noble@sha256:d25b33f3d4d72b7cdc149823ebe8ced8df5d9cd2ceb543cfc92e1bfac071d2e5` | `scripts/ui_test.sh` |
| `@playwright/test`, `@axe-core/playwright` | 1.65.2, 4.14.1 (exact, `web/e2e/package-lock.json` with integrity hashes) | `web/e2e/` |
| nginx for the test stack | `nginxinc/nginx-unprivileged:1.31.7-alpine@sha256:b5047b9b76845eac124358373c6852377c52e4b05834a47647e955dd91cb8f1e` | `scripts/ui_test.sh`, `web/e2e/stack/nginx.conf` |
| fonttools + brotli (font subsetting only) | 4.69.1, 1.2.1, in `~/.local/share/isp-dev/venv` (owner approval, 5 Dec 2026) | `scripts/subset_fonts.sh` |

```bash
make test-ui                                   # the whole UI suite (also a CI job)
scripts/ui_test.sh --grep search               # a subset
scripts/ui_test.sh --grep baseline --update-snapshots   # only after an intended visual change; review the PNGs
python3 -m venv ~/.local/share/isp-dev/venv && ~/.local/share/isp-dev/venv/bin/pip install fonttools==4.69.1 brotli==1.2.1
```

### The UI stack with fictional data (part 2.0b2a)

`make ui-stack` runs, on 127.0.0.1 only:
- **PostgreSQL** (the pinned image, port 55433) with the catalog migrated, 3 fictional tenants (`isp-demo`,
  `isp-demo-east`, and `isp-demo-empty` with no routers), 20 fictional routers and the seed's segments;
- **nginx** (port 8088) serving `web/` with the product's security headers.

The seed is made on the first run (about a minute) by `scripts/ui_seed.py`. Its parts:
- **Lines:** it writes 24 hours of fictional RouterOS NAT lines, ending at the mockups' fixed "now",
  2026-12-04 10:00 UTC, in the archive's minute-file layout.
  - The busiest routers match the mockups' top-N.
  - `EXAMPLE-SITEB-R07` falls silent 12 minutes before the end.
  - `EXAMPLE-SITEE-R19` sends malformed lines in the last 10 minutes.
  - Two routers are not in the inventory.
  - One known mapping is planted: `sub-ex-04417` behind `203.0.113.45:40112` TCP at 09:31:21 UTC.
- **Real tools:** the lines go through `isp-parse`, `isp-segment` and `isp-catalog` (`migrate`, `add-tenant`,
  `load-inventory`, `reconcile --apply`).
- **Quarantine and alerts (2.0b2b):** `isp-ui-seed` (`crates/ui-seed`) is a **dev-only** tool. It is never
  packaged and never built by `make build-static`; `make ui-seed` builds it with `cargo`. It does two things:
  - It writes the parser's quarantined lines as quarantine-store files, using the store's own writer, and registers
    them with the catalog's own function.
  - It plays a fictional 24-hour alert timeline through the monitor's own alert lifecycle and history writer:
    - a firing `DeviceSilent` for `dev-0007`;
    - an acknowledged `DiskWarning`;
    - a silenced `UnknownSenderSeen`;
    - a resolved `WorkerLag` and a resolved `PipelineDown`.
- **Count checks:** the seed fails if any of these does not hold:
  - lines = events + quarantined, per reason;
  - the catalog's rows = events;
  - the stored quarantine records = the parsed ones, per reason;
  - `isp-catalog quarantine-export` verifies the files;
  - the alert history holds exactly the timeline's transitions and open alerts.
  - `isp-parse` runs in a container that sees the seed as `/seed`, so no dev-machine path enters the data.

The seed goes to `UI_SEED_DIR` (default `~/.cache/isp-ui-stack`, outside the repository). It is never deleted by
the tools: for a fresh seed, give a new dir.

```bash
make build-static                     # or the docker-musl build; then pass E2E_BIN_DIR=...
make ui-stack                         # seed if missing, then PostgreSQL + nginx; prints the URLs
make ui-stack-down                    # stop both; the data stays
make ui-seed UI_SEED_DIR=/new/dir     # a fresh seed only (the CI job does this)
```

### The Playwright MCP, for the agent (part 2.0b3, owner approval 5 Dec 2026)

The agent uses the Playwright MCP to look at and click through the UI while building it. **It is a dev-machine
tool only.**
- **Image:** the official `mcr.microsoft.com/playwright/mcp:v0.0.86`, pinned by digest
  `sha256:2dfc17e08e8db54678ec965ce9ffb4100be0aa68135774d761bac9035ceb6668`. That is `@playwright/mcp` 0.0.86,
  released 18 Nov 2026, with Playwright 1.66.0-alpha-2026-11-18.
- **Registration:** in Claude Code's **local** scope for this project (`~/.claude.json`), never in the repository.

The command, exactly as the owner approved it:

```bash
claude mcp add playwright --scope local -- \
  docker run -i --rm \
    --network isp-ui-mcp \
    --cap-drop ALL --security-opt no-new-privileges \
    --read-only --tmpfs /tmp --tmpfs /home/node:uid=1000,gid=1000,mode=0700 \
    --shm-size 512m --memory 2g --pids-limit 512 \
    --volume /home/thispc/isp-handoff/mcp-output:/out --workdir /out \
    mcr.microsoft.com/playwright/mcp:v0.0.86@sha256:2dfc17e08e8db54678ec965ce9ffb4100be0aa68135774d761bac9035ceb6668 \
    --isolated --ignore-roots --output-dir /out \
    --allowed-origins http://ui:8080 --block-service-workers \
    --viewport-size 1366x768
```

- **The boundary is the internal Docker network `isp-ui-mcp`**, which `make ui-stack` creates; nginx joins it as
  `ui`. From that network only `http://ui:8080` answers.
  - Tested unreachable: the internet, the network's gateway, the default bridge, `host.docker.internal`, and the
    host's published ports (PostgreSQL and nginx).
  - `--allowed-origins` is a second limit only; its own documentation says it is not a security boundary.
  - Without `make ui-stack` the network does not exist, and the MCP's container does not start.
- **Hardening:** the browser runs headless as the image's `node` user. It has no capabilities and a read-only root,
  and its profile stays in memory (`--isolated`). Memory and process counts are capped.
- **The home tmpfs must belong to `node`** (uid 1000 in the image). Mounted root-owned, Chromium's crash handler
  cannot create its folder, and the browser aborts at launch (`chrome_crashpad_handler: --database is required`,
  then SIGTRAP). That was found, tested and re-approved on 5 Dec 2026.
- **Output:** screenshots, page snapshots (`page-*.yml`) and console logs go to `~/isp-handoff/mcp-output`, outside
  the repository. Nothing from there is committed unless it is reviewed as a fictional baseline and leak-scanned.
- **Never** point it at the pilot or production, at real data, or with real credentials.
- **Remove it** with `claude mcp remove playwright -s local`.

- Screenshot baselines are in `web/e2e/tests/__screenshots__/` (fictional data only). They are made in the same
  image that CI uses, so they match there. Retries are 0: a flaky test is a bug, never re-run to get green.
- `web/e2e/test-results/` and `playwright-report/` are git-ignored; traces and videos are off. CI keeps the failure
  images for 7 days only.

## Real log samples (anonymization)

Raw logs contain real subscriber data. Keep them **outside** the repository (e.g. `~/isp-samples/`,
mode 700), anonymize there, review the output, and only then copy fixture lines into
`tests/fixtures/`:

```bash
# Inputs: files (*.log, *.log.gz) or whole archive directories (YYYY/MM/DD/HH/MM.log), recursively.
.venv/bin/python -I scripts/anonymize_mikrotik.py \
  --key ~/isp-samples/.anon-key --overrides ~/isp-samples/anon-overrides.json \
  --out ~/isp-samples/anonymized ~/isp-samples/raw

# Statistics + example locations per line shape (run on the ANONYMIZED output before sharing):
.venv/bin/python -I scripts/corpus_stats.py --json ~/isp-samples/stats.json \
  ~/isp-samples/anonymized/logs ~/isp-samples/anonymized/needs-review
```

Output layout: `logs/` (known NAT shape, same file layout as the input), `needs-review/` (other
shapes such as ICMP, dstnat or IPv6, anonymized with generic rules; review by eye before use),
`skipped.txt` (line numbers only), `summary.json` (counts), `mapping.json` (**real values**).
Measured on a synthetic 1M-line (237 MB) archive: anonymizer about 5 minutes and 750 MB RAM (worst
case, 1.9M distinct IPs); corpus statistics about 25 s and 25 MB RAM.

The key, the overrides file and `mapping.json` contain or reveal real values: never commit them
(`.gitignore` blocks the usual names). `make check-fixtures` runs an IPv4 + IPv6 PII guard over
committed files.

## Static binary for Rocky Linux 9

`rust-toolchain.toml` installs the `x86_64-unknown-linux-musl` target. `isp-segment` links the Zstandard
C library, so the static build also needs `musl-gcc`:

```bash
sudo apt-get install -y musl-tools   # once
make build-static                    # isp-parse, isp-segment, isp-catalog, isp-kafka, isp-inventory, isp-replay,
                                     # isp-forward, isp-ingest-worker, isp-segment-writer
```

`isp-ingest-worker` and `isp-segment-writer` are built with their `mimalloc` feature, because musl's own
allocator gets slower as threads are added (D-29, ADR 0021).

Without `musl-tools` on the machine, run the same `make build-static` in a throwaway container. The Step 1.4
binaries were built this way, with the repository and the pinned Rust toolchain mounted, then verified on
Rocky Linux 9.9:

| Item | Pinned value |
|---|---|
| Image | `ubuntu:26.04@sha256:d66b366dac61b575bee2aef07e9c26e8070096fbe84a3d4d3eb0da069b5d76db` |
| Packages inside the container | `musl-tools` 1.2.5-3build1, `musl` 1.2.5-3build1, `gcc` 4:15.2.0-5ubuntu1, plus `g++`, `make`, `perl` and `python3` to build librdkafka |

Verified on `rockylinux:9.9-minimal@sha256:a406c7ac6e6e07e390e3168ba5ec5a76de7c35e9c8ba23331a78ed684f6c6097`
as a non-root user, with no network, a read-only root filesystem and read-only input.
To measure real logs, follow [`docs/runbooks/measure-real-logs.md`](runbooks/measure-real-logs.md).

## Parser benchmark and fuzzing

```bash
make bench                       # lines per second on one core
rustup toolchain install nightly-2026-11-01 --profile minimal
cargo install --locked cargo-fuzz@0.13.2
make fuzz-smoke FUZZ_SECONDS=60  # seeded from tests/fixtures
```

The pinned nightly is used **only** for fuzzing. All production code builds with the stable
toolchain in `rust-toolchain.toml`. A crash is saved under `fuzz/artifacts/` (git-ignored).

## The lookup benchmark's dataset (Phase 2 part 2.2a, ADR 0012)

```bash
make bench-data                                   # one 5-minute window at 2 GB/min, into ~/isp-bench/lookup
make bench-data BENCH_DIR=$HOME/isp-bench/small BENCH_ARGS="--lines-per-second 20000 --seconds 600"
make bench-lookup                                 # lookups on that data (part 2.2a2a), about 4 minutes
make bench-lookup LOOKUP_ARGS="--queries 50 --tolerance 300"
make bench-rewrite REWRITE_ARGS="--page-rows 1024"  # a copy with bloom filters and smaller pages (2.2a2b), ~1.5 min
make bench-lookup BENCH_DIR=$HOME/isp-bench/lookup-bloom LOOKUP_ARGS="--cold 50"
```

`isp-lookup-bench generate` (`crates/lookup-bench`, development only) writes fictional MikroTik NAT lines in a
production shape, parses them with the real parser and writes them with the real segment writer at its production
settings.
- **Output:** `devices.yaml`, `data/` (the segments), `probes.jsonl` (sampled lines that a lookup must find) and
  `report.json`.
- **Location:** it refuses an output inside the repository and never writes over a dataset. It reads no real data,
  and all its addresses are documentation or benchmark addresses.
- **Shape:** each parameter and why it was chosen is in `docs/measurements/2026-12-07-lookup-dataset.md`.
- **Lookups:** `isp-lookup-bench lookup` runs exact, port-block and random lookups with row-group statistics and
  the page index, checks every answer against one full scan, and writes `lookup-report.json` next to the data. It
  fails if any answer differs. Results: `docs/measurements/2026-12-09-lookup-statistics.md`.
- **Copies with other writer settings:** `isp-lookup-bench rewrite` copies a dataset with the same rows and row
  groups, adding bloom filters on `public_ip` and `public_port` (`--bloom-fpp`, 0 for none) and at most
  `--page-rows` rows per data page, and with `--port-delta yes` writes `public_port` delta-encoded without a
  dictionary. Each copy must pass `verify_segment`. `lookup` then also runs the bloom methods.
- **Cold reads:** `lookup --cold N` runs the first N exact lookups again, each after the dataset's own files are
  dropped from the page cache with `posix_fadvise(POSIX_FADV_DONTNEED)`. It needs no root and never drops the
  system's caches. Under WSL2 the Windows host may still cache the virtual disk, so these are not server-disk
  numbers. Results: `docs/measurements/2026-12-09-lookup-bloom-pages.md`; the summary and ADR 0012's proposal:
  `docs/measurements/2026-12-09-lookup-index-report.md`.

## Docker (dev Kafka and PostgreSQL, ADR 0015)

Docker Desktop on Windows with WSL integration enabled for the `Ubuntu` distro.

| Component | Version / pin |
|---|---|
| Docker client and engine | 29.9.3 (Docker Desktop updates itself) |
| Docker Compose | 5.7.0 |
| Kafka image | `apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7` |
| PostgreSQL image | `postgres:18.7@sha256:eb63372c1e05c755f55fa30cbd07aecc443676fc6c0fa90b9002d01537841e1a` |

Setup: in Docker Desktop, open **Settings -> Resources -> WSL Integration** and enable `Ubuntu`, then
open a **new** terminal or reload the VS Code window so your shell gets the `docker` group. Check
with `docker version`. Docker Desktop does not auto-start here, so start it before integration
tests. `make check` does not need Docker.

```bash
make dev-up            # PostgreSQL on 127.0.0.1:55432, Kafka on 127.0.0.1:59092
make test-integration  # catalog, search, isp-api and Kafka tests, including a broker crash
make dev-down          # stop it and keep its data
```

## Forward end-to-end test (ADR 0020)

`scripts/e2e_forward.py` runs rsyslog, `isp-forward`, Kafka and a sender in throwaway containers on an
internal Docker network with no route out. It uses only the Python standard library and the Docker
Engine API, and it applies nothing to a real host.

```bash
make build-static
make test-e2e                # the CI scenarios, with fictional data

# Longer runs on a real machine:
python3 scripts/e2e_forward.py --only rates --rate-lines 2400000
python3 scripts/e2e_forward.py --only rate-ladder --rate-lines 3600000
python3 scripts/e2e_forward.py --only archive-impact --impact-lines 2400000

# Real sample: memory-only containers, counts only, never inside the repository.
python3 scripts/e2e_forward.py --only config \
  --real-log ~/isp-samples/rsys.log --real-inventory ~/isp-samples/derived-inventory.yaml
```

A run removes only the containers it created. If a run is killed, its containers stay and must be
stopped by hand. The comparison benches behind ADR 0020 are in `scripts/bench/forward/`.

These versions are installed only inside throwaway test images, never on the host:

| Component | Version / pin | Used for |
|---|---|---|
| Rocky Linux base | `rockylinux:9.9-minimal@sha256:a406c7ac6e6e07e390e3168ba5ec5a76de7c35e9c8ba23331a78ed684f6c6097` | Test image |
| rsyslog | 8.2604.0-4.el9_9.1 (includes `omhttp`) | Forward under test |
| nftables | 1.0.9-9.el9_8 | Port 5514 rule |
| firewalld | 1.3.4-20.el9_8 | L1 allowlist check |
| iproute | 6.17.0-3.el9 | Router source addresses |
| procps-ng | 3.3.17-15.el9 | Process checks |
| checkpolicy | 3.6-1.el9 | SELinux module build |
| policycoreutils | 3.6-9.el9 | SELinux module build |
| systemd | 252-79.el9_9.1.rocky.0.1 | `systemd-analyze verify` and `security --offline` of the units (Step 1.12a) |
| selinux-policy-targeted | 38.1.86-1.el9 | SELinux module checked against the targeted policy (Step 1.12a) |
| policycoreutils-python-utils | 3.6-9.el9 | `semanage` for the port label and file contexts (Step 1.12a2); also needed on the server |
| rpm-build | 4.16.1.3-43.el9_9 | Builds the platform's RPMs (Step 1.12b), in the test image only |
| systemd-rpm-macros | 252-79.el9_9.1.rocky.0.1 | The RPMs' systemd scriptlets (Step 1.12b) |
| ansible-core | 2.14.18-5.el9 | Runs the deploy playbook on the server itself (Step 1.12c; owner's choice, 29 Nov 2026). Built-in modules only |
| chrony | 4.8-1.el9 | Time sync, checked by preflight (Step 1.12c) |
| rsyslog-kafka, rsyslog-relp | 8.2604.0-4.el9_9.1 | ADR 0020 comparison only |
| librdkafka, librelp | 1.6.1-102.el9, 1.10.0-7.el9 | ADR 0020 comparison only |
| Vector | `timberio/vector@sha256:f6c23b5a7e16fb2838d33619ef7acf4bad2289a7cf22bc90efc2371f520c4ea2` (0.61.0-debian) | ADR 0020 comparison only |

## RPMs (Step 1.12b, ADR 0026)

```bash
make build-static   # or the Docker build: python3 ~/isp-handoff/phase-1.8/tools/dkapi.py run ...
make rpm            # six RPMs into target/rpm (git-ignored), built in the Rocky 9 test image
make test-rpm       # also installs and removes them in a fresh Rocky 9 container, and checks both are clean
# With the Docker-built binaries: E2E_BIN_DIR=target/docker-musl/x86_64-unknown-linux-musl/release
```

## Deployment (Step 1.12c, ADR 0027)

```bash
make rpm && make test-deploy      # deploy.sh on fresh Rocky 9 containers: preflight, dry run, backup, report
deploy/deploy.sh --target pilot --version 0.1.0 --dry-run    # against the pilot (inventories/pilot/hosts.yml)
```

The playbook runs on the server with Rocky's own `ansible-core`; nothing is installed on the dev machine.

## Pipeline end-to-end test (ADR 0021)

`scripts/e2e_pipeline.py` reuses the forward test's containers and adds PostgreSQL, the ingest worker and two
writer shards. Every scenario ends with the same reconciliation: each record has exactly one output, each
parsed record is in exactly one searchable row, and archive lines = parsed + quarantined + counted discards.

```bash
make build-static
make test-pipeline           # quick profile: 50,000 fictional lines per scenario, 420 s limit each

# One scenario, or the full size (only once in Phase 1, at Step 1.12e: working rule 3):
python3 scripts/e2e_pipeline.py --bin-dir target/x86_64-unknown-linux-musl/release --only writer-kill
python3 scripts/e2e_pipeline.py --bin-dir target/x86_64-unknown-linux-musl/release --lines 200000 \
  --scenario-seconds 1200 --report /path/outside/the/repo/full.json

# Real sample: memory-only containers, counts only, report outside the repository.
python3 scripts/e2e_pipeline.py --bin-dir target/x86_64-unknown-linux-musl/release --only clean \
  --real-log ~/isp-samples/rsys.log --real-inventory ~/isp-samples/derived-inventory.yaml \
  --report ~/isp-handoff/phase-1.9/results/real.json
```

**The search oracle (part 2.3c2, ADR 0030).** `make build-static` also builds `isp-search-oracle`, a development
tool that is never packaged. The clean, identical-lines, writer-kill, golden-fixtures and real-sample runs use it
once the data is final. It scans every stored Parquet file, plans lookups, asks `isp-search` over its socket as the
allowed uid (985), and requires every answer to equal the scan. On the real sample it runs with `--counts-only`, so
nothing but counts leaves the containers.

**The real sample's age (12 Dec 2026):** its lines are now older than the late window's 30-day maximum. Monitor
mode flags every row, and enforce mode, even with that maximum, quarantines every line as `CLOCK_SKEW`. Both runs
still reconcile with 0 unexplained, and in monitor mode the oracle still compares every answer. The enforce run
reports failed, because with nothing stored the archive byte check (`verify-raw`) has no row to sample. No real row
can be found until a fresh export is used.

The PostgreSQL image is `postgres:18.7@sha256:eb63372c1e05c755f55fa30cbd07aecc443676fc6c0fa90b9002d01537841e1a`,
the same pin as the dev service. The test password is random per run and exists only inside the containers.

The allocator benchmark (D-29) uses the worker's offline mode, which runs the real processing path without
Kafka and prints counts and timing only:

```bash
isp-ingest-worker bench --input <log file> --inventory <devices.yaml> --threads 4 --rounds 2
```

## CI

`.github/workflows/ci.yml` installs the same pinned versions (Rust from `rust-toolchain.toml`,
`BUF_VERSION`, `CARGO_DENY_VERSION`, `PROTOC_VERSION` + sha256, Python 3.14 via
actions/setup-python v7.1.0, Go `GO_VERSION` via actions/setup-go v7.1.0), runs `make venv`, `make check` and
`make govulncheck` (`GOVULNCHECK_VERSION`). Separate jobs build the static binaries and run `make test-e2e` and
`make test-pipeline` (20,000 lines per scenario on CI). `buf breaking` compares
against the PR base branch, or the previous commit on push (`BREAKING_REF`); it is skipped with a
message while the baseline has no proto yet. **When you bump a tool version,
update this file, `rust-toolchain.toml` (or `services/api-go/go.mod` and the Makefile for Go) and `ci.yml` in
the same commit.**

## Upgrading tools

Bump versions deliberately, one tool per change. Note the reason in the commit message, re-run
`make check`, and update the tables above.
