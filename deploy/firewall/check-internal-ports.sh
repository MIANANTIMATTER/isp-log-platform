#!/bin/bash
# Checks that the platform's internal ports are never exposed (Step 1.12a2, spec: Kafka, PostgreSQL and every
# internal port listen on 127.0.0.1 only). Read-only: it changes nothing.
#
# 1. No firewalld zone opens an internal port.
# 2. Every socket listening on an internal port is bound to loopback.
#
# Exit 0: nothing exposed. Exit 1: something is exposed, and each finding is printed. Run by deploy.sh's
# health stage (Step 1.12c) and by hand.
set -uo pipefail

# Kafka, PostgreSQL, isp-forward's receiver and metrics, the worker, the writer shards (9610 + shard),
# isp-monitor, the quarantine store, isp-search's metrics (9640) and isp-api's metrics and API (9650, 9660; part
# 2.4a1, which also added 9640). The list matches configs/platform.example.yaml.
INTERNAL=(9092 9093 5432 5514 9597 9598 9599 9610 9611 9612 9613 9614 9615 9616 9617 9620 9630 9640 9650 9660)
findings=0
finding() { echo "EXPOSED: $*"; findings=$((findings + 1)); }

is_internal() {
    local port="$1" p
    for p in "${INTERNAL[@]}"; do [ "$p" = "$port" ] && return 0; done
    return 1
}

if command -v firewall-cmd >/dev/null 2>&1; then
    for zone in $(firewall-cmd --get-zones); do
        for entry in $(firewall-cmd --zone="$zone" --list-ports); do
            if is_internal "${entry%%/*}"; then finding "firewalld zone $zone opens port $entry"; fi
        done
        for service in $(firewall-cmd --zone="$zone" --list-services); do
            for entry in $(firewall-cmd --info-service="$service" 2>/dev/null | sed -n 's/^ *ports: *//p'); do
                if is_internal "${entry%%/*}"; then finding "firewalld zone $zone opens service $service ($entry)"; fi
            done
        done
    done
else
    echo "firewall-cmd not found: zones not checked" >&2
fi

# ss -H prints: state recv-q send-q local-address:port peer-address:port
while read -r _ _ _ local _; do
    [ -n "${local:-}" ] || continue
    port="${local##*:}"
    address="${local%:*}"
    address="${address#[}"; address="${address%]}"; address="${address%%%*}"
    is_internal "$port" || continue
    case "$address" in
        # A Java listener on 127.0.0.1 shows as the IPv4-mapped ::ffff:127.0.0.1 (Kafka, found in Step 1.12c2b2).
        127.*|::1|::ffff:127.*) ;;
        *) finding "port $port listens on $address, not on loopback" ;;
    esac
done < <(ss -Hltn; ss -Hlun)

if [ "$findings" -gt 0 ]; then
    echo "$findings internal port finding(s)"
    exit 1
fi
echo "internal ports: none exposed"
