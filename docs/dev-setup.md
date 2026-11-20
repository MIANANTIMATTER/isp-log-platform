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
| Go | **1.27.4** | official go.dev tarball | `/usr/local/go` |
| buf | **1.75.0** | GitHub release binary, sha256 verified | `/usr/local/bin/buf` |
| protoc | **36.2** (libprotoc 36.2) | GitHub release zip, sha256 verified | `/usr/local/bin/protoc`, `/usr/local/include/google` |
| Python | 3.14.4 (Ubuntu system) + python3-venv 3.14.3-0ubuntu2 | apt | helper scripts only, not in the critical path |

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
installs it if missing.

### 4. Go (official tarball; do not use the apt `golang` package)

```bash
curl -fsSLO https://go.dev/dl/go1.27.4.linux-amd64.tar.gz
echo "7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840  go1.27.4.linux-amd64.tar.gz" | sha256sum -c -
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go1.27.4.linux-amd64.tar.gz
echo 'export PATH=$PATH:/usr/local/go/bin:$HOME/go/bin' >> ~/.bashrc
```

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

Python is used only for small helper scripts such as fixture validation, and never in the data
path. Use a project-local venv, which git ignores:

```bash
python3 -m venv .venv && source .venv/bin/activate
```

## CI

`.github/workflows/ci.yml` installs the same pinned versions (Rust from `rust-toolchain.toml`,
`BUF_VERSION`, `CARGO_DENY_VERSION`) and runs `make check`. **When you bump a tool version,
update this file, `rust-toolchain.toml` and `ci.yml` in the same commit.**

## Upgrading tools

Bump versions deliberately, one tool per change. Note the reason in the commit message, re-run
`make check`, and update the tables above.
