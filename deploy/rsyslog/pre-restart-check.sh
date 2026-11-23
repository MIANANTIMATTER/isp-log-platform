#!/bin/bash
# Run this BEFORE every rsyslog restart on a host with the forward (ADR 0020). It changes nothing.
#
# Why: rsyslog keeps its queued forward lines across a restart, but it can lose the batches that are
# in flight if the receiver or Kafka cannot answer at that moment (up to 8 workers x 1024 lines).
# The archive is not affected, and the loss is detected by `isp-kafka audit`, but it is avoidable:
# restart only when this script exits 0.
#
# It waits until the receiver answers, Kafka is acknowledging, and the forward queue has drained.
#
# Usage:
#   pre-restart-check.sh [--timeout SECONDS] [--max-queued LINES] [--stats FILE] [--stats-max-age SECONDS]
#
# Exit codes: 0 safe to restart, 1 not safe, 2 usage error.
set -u

timeout_seconds=120
max_queued=8192
stats=/var/log/isp-forward/rsyslog-stats.log
stats_max_age=35
forward_port=5514
metrics_port=9598

while [ $# -gt 0 ]; do
    case "$1" in
        --timeout) timeout_seconds="${2:?}"; shift 2 ;;
        --max-queued) max_queued="${2:?}"; shift 2 ;;
        --stats) stats="${2:?}"; shift 2 ;;
        --stats-max-age) stats_max_age="${2:?}"; shift 2 ;;
        *) echo "usage: $0 [--timeout S] [--max-queued N] [--stats FILE] [--stats-max-age S]" >&2; exit 2 ;;
    esac
done
for value in "$timeout_seconds" "$max_queued" "$stats_max_age"; do
    case "$value" in
        ''|*[!0-9]*) echo "numeric options must be whole numbers" >&2; exit 2 ;;
    esac
done

http_get() { # port path
    timeout 3 bash -c "exec 3<>/dev/tcp/127.0.0.1/$1 && printf 'GET $2 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n' >&3 && cat <&3" 2>/dev/null
}

metric() { # name, in the text on stdin
    awk -v name="$1" '$1 == name { print $2; found = 1 } END { if (!found) print 0 }'
}

# The newest value of each forward queue. Prints: total_size disk_queue_size
queue_sizes() {
    tail -n 600 "$stats" 2>/dev/null \
        | grep '"origin": "core.queue"' \
        | grep '"name": "isp_forward' \
        | sed -E 's/.*"name": "([^"]+)".*"size": ([0-9]+).*/\1\t\2/' \
        | awk -F '\t' '{ size[$1] = $2 } END { for (q in size) { total += size[q]; if (q ~ /\[DA\]/) disk += size[q] } print total + 0, disk + 0 }'
}

check_once() {
    problems=()
    if ! http_get "$forward_port" /health | head -1 | grep -q ' 200 '; then
        problems+=("isp-forward does not answer on port $forward_port")
    fi
    if [ ! -r "$stats" ]; then
        problems+=("cannot read $stats")
    else
        age=$(( $(date +%s) - $(stat -c %Y "$stats") ))
        if [ "$age" -gt "$stats_max_age" ]; then
            problems+=("rsyslog statistics are $age seconds old")
        fi
        read -r total disk < <(queue_sizes)
        if [ "${disk:-0}" -gt 0 ]; then
            problems+=("disk queue still holds ${disk} lines")
        fi
        if [ "${total:-0}" -gt "$max_queued" ]; then
            problems+=("forward queue holds ${total} lines, limit ${max_queued}")
        fi
    fi
    first=$(http_get "$metrics_port" /metrics)
    if [ -z "$first" ]; then
        problems+=("isp-forward metrics do not answer on port $metrics_port")
    else
        in_flight=$(printf '%s\n' "$first" | metric isp_forward_lines_in_flight)
        if [ "$in_flight" -gt 0 ]; then
            acknowledged=$(printf '%s\n' "$first" | metric isp_forward_kafka_acknowledged_total)
            sleep 2
            later=$(http_get "$metrics_port" /metrics | metric isp_forward_kafka_acknowledged_total)
            if [ "${later:-0}" -le "$acknowledged" ]; then
                problems+=("${in_flight} lines are in flight and Kafka is not acknowledging")
            fi
        fi
    fi
    [ "${#problems[@]}" -eq 0 ]
}

deadline=$(( $(date +%s) + timeout_seconds ))
while :; do
    if check_once; then
        echo "SAFE: the receiver and Kafka are healthy and the forward queue has drained."
        exit 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "NOT SAFE to restart rsyslog after ${timeout_seconds}s:"
        printf '  - %s\n' "${problems[@]}"
        exit 1
    fi
    sleep 2
done
