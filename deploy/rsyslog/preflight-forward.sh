#!/bin/bash
# Read-only checks before applying the rsyslog forward (ADR 0020). It changes nothing.
#
# The important one: if the forward's disk queue can outgrow its filesystem, rsyslog loses lines
# without counting them and slows down. The queue limit must fit, with a safety margin.
#
# Usage:
#   preflight-forward.sh [--spool DIR] [--limit-bytes N] [--archive DIR] [--config FILE]
#
# Exit codes: 0 all checks passed, 1 a check failed, 2 usage error.
set -u

spool=/var/lib/rsyslog/isp-forward
limit=$((50 * 1024 * 1024 * 1024))
archive=""
config=""
margin_percent=10
failed=0

while [ $# -gt 0 ]; do
    case "$1" in
        --spool) spool="${2:?}"; shift 2 ;;
        --limit-bytes) limit="${2:?}"; shift 2 ;;
        --archive) archive="${2:?}"; shift 2 ;;
        --config) config="${2:?}"; shift 2 ;;
        *) echo "usage: $0 [--spool DIR] [--limit-bytes N] [--archive DIR] [--config FILE]" >&2; exit 2 ;;
    esac
done
case "$limit" in
    ''|*[!0-9]*) echo "--limit-bytes must be a whole number" >&2; exit 2 ;;
esac

ok() { echo "ok:   $1"; }
bad() { echo "FAIL: $1"; failed=1; }

if [ ! -d "$spool" ]; then
    bad "queue directory $spool does not exist"
else
    ok "queue directory exists"
    required=$((limit + limit * margin_percent / 100))
    total=$(df --output=size -B1 "$spool" | tail -1 | tr -d ' ')
    free=$(df --output=avail -B1 "$spool" | tail -1 | tr -d ' ')
    used_by_queue=$(du -sb "$spool" 2>/dev/null | cut -f1)
    available=$((free + ${used_by_queue:-0}))
    if [ "$total" -lt "$required" ]; then
        bad "filesystem is $total bytes, below the $required the queue limit needs"
    else
        ok "filesystem size fits the queue limit plus ${margin_percent}%"
    fi
    if [ "$available" -lt "$required" ]; then
        bad "only $available bytes are available, below the $required the queue limit needs"
    else
        ok "free space fits the queue limit plus ${margin_percent}%"
    fi
    if [ -n "$archive" ]; then
        if [ ! -d "$archive" ]; then
            bad "archive directory $archive does not exist"
        elif [ "$(stat -c %d "$spool")" = "$(stat -c %d "$archive")" ]; then
            bad "the queue is on the same filesystem as the archive, so it could fill the archive's disk"
        else
            ok "queue and archive are on different filesystems"
        fi
    fi
fi

if [ -n "$config" ]; then
    if [ ! -r "$config" ]; then
        bad "cannot read $config"
    elif ! command -v rsyslogd >/dev/null 2>&1; then
        bad "rsyslogd not found"
    elif rsyslogd -N1 -f "$config" >/dev/null 2>&1; then
        ok "rsyslogd -N1 accepts the configuration"
    else
        bad "rsyslogd -N1 rejects the configuration"
    fi
    other=$(grep -rlE 'load="?impstats' /etc/rsyslog.conf /etc/rsyslog.d 2>/dev/null | grep -v 90-forward-isp-platform.conf)
    if [ -n "$other" ]; then
        bad "impstats is already loaded elsewhere, and loading it twice is an error"
    else
        ok "impstats is not loaded elsewhere"
    fi
fi

exit "$failed"
