#!/usr/bin/env bash
# Health of the platform on this server (Step 1.10b4c). Read-only: it only asks, and changes nothing.
#
#   deploy/status.sh                      # every service, with systemd unit states
#   deploy/status.sh --writer-shards 4    # segments.writer_shards (default 4)
#   deploy/status.sh --no-systemd         # skip systemctl, for example in a test container
#
# For each service it asks /health and /ready on loopback. For isp-monitor it also checks, independently
# of systemd's watchdog, that the monitor is alive: its poll counter must move within two poll intervals.
# Exit code: 0 healthy, 1 something is not, 2 usage.
#
# The remote form (`--target production`, over SSH) is Step 1.12 (DEPLOYMENT_AUTOMATION_SPEC.md).
set -u

FORWARD_PORT=9598
WORKER_PORT=9599
WRITER_PORT=9610
MONITOR_PORT=9620
SHARDS=4
POLL_SECONDS=15
SYSTEMD=1

usage() { sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }
while [ $# -gt 0 ]; do
    case "$1" in
        --writer-shards) SHARDS=${2:?}; shift 2 ;;
        --monitor-port) MONITOR_PORT=${2:?}; shift 2 ;;
        --poll-seconds) POLL_SECONDS=${2:?}; shift 2 ;;
        --no-systemd) SYSTEMD=0; shift ;;
        -h|--help) usage ;;
        *) echo "unknown option $1" >&2; usage ;;
    esac
done
case "$SHARDS$MONITOR_PORT$POLL_SECONDS" in *[!0-9]*) echo "numbers only" >&2; exit 2 ;; esac

failed=0
say() { printf '%-28s %-6s %s\n' "$1" "$2" "$3"; }

# One GET on loopback, with a timeout, using bash's /dev/tcp so that nothing needs installing. Prints the
# body, then the status code on the last line.
get() {
    local reply
    reply=$(timeout 3 bash -c 'exec 3<>"/dev/tcp/127.0.0.1/$1" || exit 1
        printf "GET %s HTTP/1.0\r\nHost: localhost\r\n\r\n" "$2" >&3
        cat <&3' _ "$1" "$2" 2>/dev/null | tr -d '\r') || true
    printf '%s\n%s\n' "$(printf '%s\n' "$reply" | sed '1,/^$/d')" \
        "$(printf '%s\n' "$reply" | head -n 1 | awk '{print $2}')"
}

check_service() {
    local name=$1 port=$2 unit=$3 health ready code
    if [ "$SYSTEMD" = 1 ] && [ -n "$unit" ]; then
        if ! systemctl is-active --quiet "$unit"; then
            say "$name" "FAIL" "unit $unit is $(systemctl is-active "$unit" 2>/dev/null)"
            failed=1
            return
        fi
    fi
    health=$(get "$port" /health | tail -n 1)
    ready=$(get "$port" /ready)
    code=$(printf '%s' "$ready" | tail -n 1)
    if [ "$health" != 200 ]; then
        say "$name" "FAIL" "/health answered ${health:-nothing} on 127.0.0.1:$port"
        failed=1
    elif [ "$code" != 200 ]; then
        say "$name" "FAIL" "not ready: $(printf '%s' "$ready" | head -n 1 | cut -c1-120)"
        failed=1
    else
        say "$name" "ok" "127.0.0.1:$port"
    fi
}

polls() {
    get "$MONITOR_PORT" /metrics | awk '$1 == "isp_monitor_polls_total" {print $2}'
}

check_service isp-forward "$FORWARD_PORT" isp-forward.service
check_service isp-ingest-worker "$WORKER_PORT" isp-ingest-worker.service
for ((shard = 0; shard < SHARDS; shard++)); do
    check_service "isp-segment-writer@$shard" $((WRITER_PORT + shard)) "isp-segment-writer@$shard.service"
done
check_service isp-quarantine-store 9630 isp-quarantine-store.service
check_service isp-monitor "$MONITOR_PORT" isp-monitor.service

# The independent "monitor is alive" check: a monitor whose loop hangs can still answer /health from its
# HTTP thread for a while, so its poll counter must move.
before=$(polls)
if [ -z "$before" ]; then
    say "isp-monitor alive" "FAIL" "no isp_monitor_polls_total on 127.0.0.1:$MONITOR_PORT"
    failed=1
else
    deadline=$((SECONDS + 2 * POLL_SECONDS + 5))
    after=$before
    while [ "$after" = "$before" ] && [ "$SECONDS" -lt "$deadline" ]; do
        sleep 1
        after=$(polls)
    done
    if [ "$after" = "$before" ]; then
        say "isp-monitor alive" "FAIL" "no poll in $((2 * POLL_SECONDS + 5)) s (polls_total stayed $before)"
        failed=1
    else
        say "isp-monitor alive" "ok" "polls_total $before -> $after"
    fi
fi

if [ "$failed" = 0 ]; then
    echo "status: healthy"
else
    echo "status: NOT healthy"
fi
exit "$failed"
