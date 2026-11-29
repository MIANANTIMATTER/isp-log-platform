#!/bin/bash
# Removes what install.sh added: the port label and both modules, then relabels the paths with the policy's
# defaults (Step 1.12a2, ADR 0025). It never disables SELinux and never deletes data.
#
#   --dry-run   print the commands, change nothing
#   --offline   tests only: change the policy store without loading it
set -euo pipefail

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
if [ "$OFFLINE" -eq 1 ]; then no_reload=(-n) semanage_offline=(-N); fi

if [ "$DRY" -eq 1 ] || semanage port -l | grep -qE "^isp_forward_port_t[[:space:]]+tcp[[:space:]]+$PORT\$"; then
    run semanage port "${semanage_offline[@]}" -d -t isp_forward_port_t -p tcp "$PORT"
fi
for module in isp_platform isp_forward; do
    if [ "$DRY" -eq 1 ] || semodule -l | grep -qx "$module"; then
        run semodule "${no_reload[@]}" -r "$module"
    fi
done
if [ "$OFFLINE" -eq 0 ]; then
    for path in "${PATHS[@]}"; do
        if [ -e "$path" ]; then run restorecon -R "$path"; fi
    done
fi
echo "SELinux modules and the port label removed"
