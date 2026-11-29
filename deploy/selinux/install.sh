#!/bin/bash
# Installs the platform's SELinux modules (isp_forward: rsyslog may connect to port 5514; isp_platform: file
# types), labels port 5514 and relabels the platform's paths (Step 1.12a2, ADR 0025).
#
# SELinux is never disabled. This script refuses to run when it is disabled, and warns when it is permissive.
# Run as root by Ansible (Step 1.12c) or by hand. Remove everything again with remove.sh.
#
#   --dry-run   print the commands, change nothing
#   --offline   tests only: install into the policy store without loading it (no SELinux kernel needed)
set -euo pipefail

HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
PATHS=(/opt/isp-log-platform /etc/isp-log-platform /data/parquet /data/quarantine /var/log/isp-forward)
PORT=5514
DRY=0 OFFLINE=0
for arg in "$@"; do
    case "$arg" in
        --dry-run) DRY=1 ;;
        --offline) OFFLINE=1 ;;
        *) echo "usage: $0 [--dry-run] [--offline]" >&2; exit 2 ;;
    esac
done
run() { echo "+ $*"; if [ "$DRY" -eq 0 ]; then "$@"; fi; }

no_reload=() semanage_offline=()
if [ "$OFFLINE" -eq 1 ]; then
    no_reload=(-n) semanage_offline=(-N)
else
    mode="$(getenforce 2>/dev/null || echo Unknown)"
    case "$mode" in
        Enforcing) ;;
        Permissive) echo "warning: SELinux is permissive; the platform expects enforcing" >&2 ;;
        *) echo "SELinux is $mode: refusing. The platform runs only with SELinux enabled, and this script never disables it" >&2
           exit 3 ;;
    esac
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
for module in isp_forward isp_platform; do
    run checkmodule -M -m -o "$work/$module.mod" "$HERE/$module.te"
    contexts=()
    if [ -f "$HERE/$module.fc" ]; then contexts=(-f "$HERE/$module.fc"); fi
    run semodule_package -o "$work/$module.pp" -m "$work/$module.mod" "${contexts[@]}"
    run semodule "${no_reload[@]}" -i "$work/$module.pp"
done

if [ "$DRY" -eq 0 ] && semanage port -l | grep -qE "^isp_forward_port_t[[:space:]]+tcp[[:space:]]+$PORT\$"; then
    echo "port $PORT already labelled isp_forward_port_t"
else
    run semanage port "${semanage_offline[@]}" -a -t isp_forward_port_t -p tcp "$PORT"
fi

if [ "$OFFLINE" -eq 0 ]; then
    for path in "${PATHS[@]}"; do
        if [ -e "$path" ]; then run restorecon -R "$path"; fi
    done
fi
echo "SELinux modules installed; port $PORT labelled"
