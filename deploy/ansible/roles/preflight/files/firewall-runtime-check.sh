#!/bin/bash
# Preflight, read-only (Step 1.12c2b2). Stage 3 ends firewalld's changes with `firewall-cmd --reload`, which
# replaces the running rules with the saved ones: a rule that exists only at runtime is lost, and a saved rule
# that is not running yet takes effect. Lists every such difference; zones' interfaces are not compared,
# because the network service assigns them again.
#
# Exit 0: running and saved rules agree. 1: they differ, each difference printed. 2: firewalld cannot be read.
set -uo pipefail

fw() { firewall-cmd "$@" || { echo "cannot read firewalld: firewall-cmd $*" >&2; exit 2; }; }

snapshot() {   # $@: --permanent, or nothing for the running configuration
    local zones zone kind text set
    zones=$(fw "$@" --get-zones) || exit 2
    for zone in $zones; do
        for kind in ports services sources protocols source-ports; do
            text=$(fw "$@" --zone="$zone" --list-$kind) || exit 2
            tr ' ' '\n' <<<"$text" | sed "/^$/d; s/^/zone $zone $kind: /"
        done
        for kind in forward-ports rich-rules; do
            text=$(fw "$@" --zone="$zone" --list-$kind) || exit 2
            sed "/^$/d; s/^/zone $zone $kind: /" <<<"$text"
        done
        # Exit status 1 only means "no".
        echo "zone $zone masquerade: $(firewall-cmd "$@" --zone="$zone" --query-masquerade 2>/dev/null || true)"
    done
    text=$(fw "$@" --direct --get-all-rules) || exit 2
    sed '/^$/d; s/^/direct rule: /' <<<"$text"
    text=$(fw "$@" --get-ipsets) || exit 2
    for set in $text; do
        echo "ipset: $set"
        fw "$@" --ipset="$set" --get-entries | tr ' ' '\n' | sed "/^$/d; s/^/ipset $set entry: /"
    done
}

running=$(snapshot) || exit 2
saved=$(snapshot --permanent) || exit 2
differences=$(
    comm -23 <(sort <<<"$running") <(sort <<<"$saved") | sed '/^$/d; s/^/runtime only (a reload drops it): /'
    comm -13 <(sort <<<"$running") <(sort <<<"$saved") | sed '/^$/d; s/^/saved only (a reload activates it): /'
)
if [ -n "$differences" ]; then
    echo "$differences"
    exit 1
fi
echo "firewalld: running and saved rules agree"
