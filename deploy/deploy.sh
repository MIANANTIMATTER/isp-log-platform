#!/bin/bash
# One command per environment (DEPLOYMENT_AUTOMATION_SPEC section 4). Idempotent, and also used for upgrades.
#
#   deploy/deploy.sh --target pilot --version 0.1.0 --dry-run     preflight and the plan only; nothing changes
#   deploy/deploy.sh --target pilot --version 0.1.0               install, configure, start, smoke test, report
#
# From the dev machine it builds a release bundle (the playbook, the RPMs, the validation binary and their
# SHA-256 sums), copies it to the target over SSH and runs the playbook there with the server's own ansible-core
# (owner's choice, 29 Nov 2026). Nothing is installed on the dev machine.
# On the server, or in a test container, --local runs an unpacked bundle in place.
#
# Stage 6, connecting the NAT logs (--connect-logs), is Step 1.12d and is refused here for now.
set -euo pipefail

HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
TARGET="" VERSION="" DRY_RUN=false LOCAL=false BUILD_ONLY=""
BUNDLE="/var/tmp/isp-deploy"
BIN_DIR="${ISP_BIN_DIR:-$ROOT/target/x86_64-unknown-linux-musl/release}"
INVENTORY=""
ARTIFACTS=""
OFFLINE_TEST=false

usage() {
    sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//' >&2
    echo "options: --target pilot|production --version X.Y.Z [--dry-run] [--local] [--bundle DIR] [--inventory FILE]" >&2
    echo "         [--build-bundle DIR]: only build the release bundle into DIR" >&2
    echo "         [--artifacts DIR]: install dependencies from DIR on the target instead of downloading them" >&2
    exit 2
}

while [ $# -gt 0 ]; do
    case "$1" in
        --target) TARGET="${2:-}"; shift 2 ;;
        --version) VERSION="${2:-}"; shift 2 ;;
        --dry-run) DRY_RUN=true; shift ;;
        --local) LOCAL=true; shift ;;
        --bundle) BUNDLE="${2:-}"; shift 2 ;;
        --inventory) INVENTORY="${2:-}"; shift 2 ;;
        --build-bundle) BUILD_ONLY="${2:-}"; shift 2 ;;
        --artifacts) ARTIFACTS="${2:-}"; shift 2 ;;
        --offline-test-host) OFFLINE_TEST=true; shift ;;
        --connect-logs) echo "--connect-logs (Stage 6) arrives in Step 1.12d" >&2; exit 2 ;;
        -h|--help) usage ;;
        *) echo "unknown option $1" >&2; usage ;;
    esac
done
case "$TARGET" in pilot|production) ;; *) echo "--target must be pilot or production" >&2; usage ;; esac
[[ "$VERSION" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "--version must look like 1.2.3" >&2; usage; }
VERSION="${VERSION#v}"

run_local() {
    command -v ansible-playbook >/dev/null || { echo "ansible-playbook is missing: dnf install ansible-core" >&2; exit 1; }
    [ -f "$BUNDLE/ansible/site.yml" ] || { echo "no bundle at $BUNDLE" >&2; exit 1; }
    local inventory=("-i" "localhost,")
    if [ -n "$INVENTORY" ]; then inventory=("-i" "$INVENTORY"); fi
    local log_dir="/var/log/isp-log"
    mkdir -p "$log_dir" && chmod 0750 "$log_dir"
    local log
    log="$log_dir/deploy-run-$(date -u +%Y%m%dT%H%M%SZ).log"
    echo "deploy: target $TARGET, version $VERSION, dry run $DRY_RUN; log $log"
    set +e
    ANSIBLE_CONFIG="$BUNDLE/ansible/ansible.cfg" ansible-playbook "${inventory[@]}" -c local \
        "$BUNDLE/ansible/site.yml" \
        -e "isp_artifacts_dir=$ARTIFACTS" \
        -e "isp_offline_test_host=$OFFLINE_TEST" \
        -e "isp_target=$TARGET" -e "isp_version=$VERSION" -e "isp_dry_run=$DRY_RUN" -e "isp_bundle=$BUNDLE" \
        2>&1 | tee "$log"
    local code="${PIPESTATUS[0]}"
    set -e
    chmod 0640 "$log"
    if [ "$code" -ne 0 ]; then echo "deploy: stopped (exit $code); see $log" >&2; fi
    return "$code"
}

build_bundle() {
    local out="$1"
    rm -rf "$out" && mkdir -p "$out/rpms" "$out/bin"
    cp -a "$HERE/ansible" "$out/ansible"
    install -m 0755 "$HERE/deploy.sh" "$out/deploy.sh"
    rm -f "$out/ansible/inventories/"*/hosts.yml
    compgen -G "$ROOT/target/rpm/*.rpm" >/dev/null || { echo "no RPMs in target/rpm: run make rpm" >&2; exit 1; }
    cp "$ROOT/target/rpm/"*.rpm "$out/rpms/"
    install -m 0755 "$BIN_DIR/isp-inventory" "$out/bin/isp-inventory"
    (cd "$out" && find rpms bin -type f -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
}

if [ -n "$BUILD_ONLY" ]; then
    build_bundle "$BUILD_ONLY"
    echo "bundle in $BUILD_ONLY"
    exit 0
fi
if [ "$LOCAL" = true ]; then
    run_local
    exit $?
fi

# Remote: the target's inventory (git-ignored) names the host and the account.
INVENTORY="${INVENTORY:-$HERE/ansible/inventories/$TARGET/hosts.yml}"
[ -f "$INVENTORY" ] || { echo "no inventory $INVENTORY (copy hosts.example.yml)" >&2; exit 1; }
host="$(awk '/ansible_host:/ {print $2; exit}' "$INVENTORY")"
account="$(awk '/ansible_user:/ {print $2; exit}' "$INVENTORY")"
[ -n "$host" ] && [ -n "$account" ] || { echo "$INVENTORY needs ansible_host and ansible_user" >&2; exit 1; }
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
build_bundle "$work/isp-deploy"
cp "$INVENTORY" "$work/isp-deploy/inventory.yml"
tar -C "$work" -czf "$work/isp-deploy.tar.gz" isp-deploy
scp -q "$work/isp-deploy.tar.gz" "$account@$host:/var/tmp/isp-deploy.tar.gz"
args=(--target "$TARGET" --version "$VERSION" --local --bundle /var/tmp/isp-deploy --inventory /var/tmp/isp-deploy/inventory.yml)
if [ "$DRY_RUN" = true ]; then args+=(--dry-run); fi
# A directory on the server holding artifacts already downloaded there (nothing is copied from this machine).
if [ -n "$ARTIFACTS" ]; then args+=(--artifacts "$ARTIFACTS"); fi
ssh -t "$account@$host" "sudo bash -c 'rm -rf /var/tmp/isp-deploy && tar -C /var/tmp -xzf /var/tmp/isp-deploy.tar.gz && bash /var/tmp/isp-deploy/deploy.sh ${args[*]}'"
