#!/bin/bash
# Stage 6 watchdog (DEPLOYMENT_AUTOMATION_SPEC section 3, Step 1.12d). Read-only. For SECONDS after rsyslog restarted
# with the forward, every 10 seconds: the archive is still being written and rsyslog runs; at the end: the archive
# grew, rsyslog's main queue did not grow, and the platform's counters rose (the forward's lines, and with
# REQUIRE_ROUTERS=true also the lines of real routers, not unknown senders).
#
#   connect-watch.sh SECONDS ARCHIVE_ROOT STATS_FILE FORWARD_PORT WORKER_PORT REQUIRE_ROUTERS MAIN_QUEUE_GROWTH
#
# Exit 0 when every check held; 1 with each failed check printed as "FAIL: ...".
set -u
seconds=$1 archive=$2 stats=$3 forward_port=$4 worker_port=$5 require_routers=$6 growth=$7
failed=0
fail() { echo "FAIL: $*"; failed=1; }

metrics() { python3 -I -c "import urllib.request as u; print(u.urlopen('http://127.0.0.1:$1/metrics', timeout=5).read().decode())" 2>/dev/null; }
# Sizes of the archive files written in the last 5 minutes, as "size path" lines.
archive_sizes() { find -H "$archive" -type f -name '*.log' -mmin -5 -printf '%s %p\n' 2>/dev/null; }
# Bytes appended during the watchdog: each file's growth since the start, new files counted whole. A file that
# only ages out of the window, or an old one removed by retention, does not count as the archive stopping.
archive_growth() {
    python3 -I -c '
import sys
start = {}
for line in open(sys.argv[1]):
    size, path = line.rstrip("\n").split(" ", 1)
    start[path] = int(size)
grown = 0
for line in sys.stdin:
    size, path = line.rstrip("\n").split(" ", 1)
    grown += max(0, int(size) - start.get(path, 0))
print(grown)' "$1"
}
newest_age() {
    local newest; newest=$(find -H "$archive" -type f -name '*.log' -printf '%T@\n' 2>/dev/null | sort -n | tail -1)
    [ -n "$newest" ] && echo $(( $(date +%s) - ${newest%.*} )) || echo 999999
}
forward_lines() { metrics "$forward_port" | awk '$1 == "isp_forward_lines_received_total" {print $2; exit}'; }
router_lines() {
    metrics "$worker_port" | awk -F'[{} ]' '/^isp_device_lines_total\{/ && /stage="received"/ && !/device_id="unknown"/ {s+=$NF} END {print s+0}'
}
main_queue() {
    tail -n 400 "$stats" 2>/dev/null | python3 -I -c '
import json, sys
size = None
for line in sys.stdin:
    i = line.find("{")
    if i < 0:
        continue
    try:
        item = json.loads(line[i:])
    except ValueError:
        continue
    if item.get("name") == "main Q":
        size = item.get("size")
print(size if size is not None else "")'
}

start_sizes=$(mktemp); trap 'rm -f "$start_sizes"' EXIT; archive_sizes > "$start_sizes"
start_forward=$(forward_lines) start_routers=$(router_lines) start_queue=$(main_queue)
deadline=$(( $(date +%s) + seconds ))
while [ "$(date +%s)" -lt "$deadline" ]; do
    sleep 10
    pgrep -x rsyslogd >/dev/null || { fail "rsyslog is not running"; break; }
    age=$(newest_age)
    [ "$age" -le 30 ] || { fail "the archive has not been written for $age seconds"; break; }
done
grown=$(archive_sizes | archive_growth "$start_sizes")
end_forward=$(forward_lines) end_routers=$(router_lines) end_queue=$(main_queue)

[ "${grown:-0}" -gt 0 ] || fail "the archive did not grow (0 bytes written during the watchdog)"
[ "${end_forward:-0}" -gt "${start_forward:-0}" ] 2>/dev/null \
    || fail "the platform received no forwarded line (isp_forward_lines_received_total ${start_forward:-none} to ${end_forward:-none})"
if [ "$require_routers" = true ]; then
    [ "$end_routers" -gt "$start_routers" ] || fail "no line from a real router reached the platform ($start_routers to $end_routers)"
fi
if [ -n "$start_queue" ] && [ -n "$end_queue" ] && [ "$end_queue" -gt $(( start_queue + growth )) ]; then
    fail "rsyslog's main queue grew from $start_queue to $end_queue"
fi
if [ "$failed" -eq 0 ]; then
    echo "ok: archive grew by $grown bytes, rsyslog ran, forwarded lines ${start_forward:-0} to ${end_forward:-0}, main queue ${start_queue:-?} to ${end_queue:-?}"
fi
exit "$failed"
