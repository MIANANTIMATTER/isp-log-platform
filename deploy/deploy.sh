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
#   deploy/deploy.sh --target pilot --version 0.1.0 --connect-logs  Stage 6 only, after a typed CONNECT
#
# Stage 6 connects the NAT logs: it installs rsyslog's forward and restarts rsyslog, with a watchdog and an
# automatic rollback (Step 1.12d). It runs only when asked, after the platform is deployed.
set -euo pipefail

HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
TARGET="" VERSION="" DRY_RUN=false LOCAL=false BUILD_ONLY="" CONNECT=false DISCONNECT=false ROLLBACK=false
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
        --connect-logs) CONNECT=true; shift ;;
        # Only through rollback.sh, which sets ISP_DISCONNECT.
        --disconnect-logs) [ "${ISP_DISCONNECT:-}" = true ] || { echo "use rollback.sh --disconnect-logs" >&2; exit 2; }
                           DISCONNECT=true; shift ;;
        # Only through rollback.sh --to, which sets ISP_ROLLBACK: the bundle is a previous release.
        --rollback) [ "${ISP_ROLLBACK:-}" = true ] || { echo "use rollback.sh --to" >&2; exit 2; }
                    ROLLBACK=true; shift ;;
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
    local stage=()
    if [ "$CONNECT" = true ]; then
        # The typed confirmation (DEPLOYMENT_AUTOMATION_SPEC section 3, Stage 6). Nothing changes without it.
        local answer=""
        read -r -p "Connect the NAT logs on $(hostname): rsyslog will be restarted. Type CONNECT to continue: " answer || true
        if [ "$answer" != CONNECT ]; then
            echo "deploy: not confirmed; nothing was changed" >&2
            return 3
        fi
        stage=(--tags stage6 -e isp_connect_logs=true)
    fi
    if [ "$DISCONNECT" = true ]; then
        local answer=""
        read -r -p "Disconnect the NAT logs on $(hostname): rsyslog will be restarted. Type DISCONNECT to continue: " answer || true
        if [ "$answer" != DISCONNECT ]; then
            echo "rollback: not confirmed; nothing was changed" >&2
            return 3
        fi
        stage=(--tags disconnect -e isp_disconnect_logs=true -e "isp_disconnect_force=${ISP_DISCONNECT_FORCE:-false}")
    fi
    if [ "$ROLLBACK" = true ]; then
        [ "$(cat "$BUNDLE/VERSION" 2>/dev/null)" = "$VERSION" ] \
            || { echo "rollback: the bundle in $BUNDLE is not version $VERSION; nothing was changed" >&2; return 2; }
        stage=(-e isp_allow_downgrade=true)
    fi
    echo "deploy: target $TARGET, version $VERSION, dry run $DRY_RUN; log $log"
    set +e
    ANSIBLE_CONFIG="$BUNDLE/ansible/ansible.cfg" ansible-playbook "${inventory[@]}" -c local \
        "$BUNDLE/ansible/site.yml" "${stage[@]}" \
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
    install -m 0755 "$HERE/rollback.sh" "$out/rollback.sh"
    rm -f "$out/ansible/inventories/"*/hosts.yml
    compgen -G "$ROOT/target/rpm/*.rpm" >/dev/null || { echo "no RPMs in target/rpm: run make rpm" >&2; exit 1; }
    cp "$ROOT/target/rpm/"*.rpm "$out/rpms/"
    install -m 0755 "$BIN_DIR/isp-inventory" "$out/bin/isp-inventory"
    # The release's version and its highest catalog migration: a rollback refuses to go back across a migration.
    echo "$VERSION" > "$out/VERSION"
    find "$ROOT/migrations" -name '[0-9]*.sql' -printf '%f\n' | sort | tail -1 | cut -c1-4 | sed 's/^0*//' \
        > "$out/SCHEMA_VERSION"
    (cd "$out" && find rpms bin VERSION SCHEMA_VERSION -type f -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS)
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
if [ -n "${ISP_PREBUILT_BUNDLE:-}" ]; then
    cp -a "$ISP_PREBUILT_BUNDLE" "$work/isp-deploy"
else
    build_bundle "$work/isp-deploy"
fi
cp "$INVENTORY" "$work/isp-deploy/inventory.yml"
tar -C "$work" -czf "$work/isp-deploy.tar.gz" isp-deploy
scp -q "$work/isp-deploy.tar.gz" "$account@$host:/var/tmp/isp-deploy.tar.gz"
args=(--target "$TARGET" --version "$VERSION" --local --bundle /var/tmp/isp-deploy --inventory /var/tmp/isp-deploy/inventory.yml)
if [ "$DRY_RUN" = true ]; then args+=(--dry-run); fi
if [ "$CONNECT" = true ]; then args+=(--connect-logs); fi
if [ "$DISCONNECT" = true ]; then args+=(--disconnect-logs); fi
if [ "$ROLLBACK" = true ]; then args+=(--rollback); fi
# A directory on the server holding artifacts already downloaded there (nothing is copied from this machine).
if [ -n "$ARTIFACTS" ]; then args+=(--artifacts "$ARTIFACTS"); fi
env_prefix=""
if [ "$DISCONNECT" = true ]; then env_prefix="ISP_DISCONNECT=true ISP_DISCONNECT_FORCE=${ISP_DISCONNECT_FORCE:-false} "; fi
if [ "$ROLLBACK" = true ]; then env_prefix="ISP_ROLLBACK=true "; fi
ssh -t "$account@$host" "sudo bash -c 'rm -rf /var/tmp/isp-deploy && tar -C /var/tmp -xzf /var/tmp/isp-deploy.tar.gz && ${env_prefix}bash /var/tmp/isp-deploy/deploy.sh ${args[*]}'"
