#!/bin/bash
# Rollbacks (DEPLOYMENT_AUTOMATION_SPEC section 4, Step 1.12d).
#
#   deploy/rollback.sh --target pilot --disconnect-logs [--force]   remove rsyslog's forward only
#   deploy/rollback.sh --target pilot --to 0.1.0 --bundle DIR        a previous release, from its bundle
#
# --disconnect-logs runs on the server like deploy.sh (over SSH, or --local with --bundle on the server) after a
# typed DISCONNECT, because it restarts rsyslog. It runs pre-restart-check.sh first; --force restarts even when
# that says NOT SAFE (batches in flight may then be lost from the forwarded copy; the archive is not affected).
#
# --to reinstalls a previous release from its own bundle (deploy.sh --build-bundle of that release; on the server
# with --local --bundle). It runs the whole deployment with that bundle: preflight, a new backup (kept), the
# previous RPMs, and Stage 4 restarts every service in order, each /ready before the next. Preflight refuses when
# the catalog has a migration that release does not know: the catalog is forward-only, and a dump is never
# restored nor committed offsets rewound automatically (owner, 3 Dec 2026; the manual procedure is in
# docs/runbooks/deploy.md).
set -euo pipefail

HERE="$(cd "$(dirname "$(readlink -f "$0")")" && pwd)"
args=() mode="" force=false to="" bundle=""
while [ $# -gt 0 ]; do
    case "$1" in
        --disconnect-logs) mode=disconnect; shift ;;
        --to) mode=version; to="${2:-}"; shift 2 ;;
        --force) force=true; shift ;;
        --bundle) bundle="${2:-}"; args+=("$1" "${2:-}"); shift 2 ;;
        --target|--inventory|--artifacts) args+=("$1" "${2:-}"); shift 2 ;;
        --local|--offline-test-host) args+=("$1"); shift ;;
        -h|--help) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
done
case "$mode" in
    disconnect)
        ISP_DISCONNECT=true ISP_DISCONNECT_FORCE="$force" exec bash "$HERE/deploy.sh" "${args[@]}" --version 0.0.0 --disconnect-logs ;;
    version)
        [ -n "$to" ] && [ -n "$bundle" ] || { echo "--to needs the version and --bundle DIR of that release" >&2; exit 2; }
        if [[ " ${args[*]} " == *" --local "* ]]; then
            ISP_ROLLBACK=true exec bash "$HERE/deploy.sh" "${args[@]}" --version "$to" --rollback
        fi
        # Remote: copy that release's bundle to the server rather than building one from this checkout.
        filtered=() skip=false
        for a in "${args[@]}"; do
            if [ "$skip" = true ]; then skip=false; continue; fi
            if [ "$a" = --bundle ]; then skip=true; continue; fi
            filtered+=("$a")
        done
        ISP_ROLLBACK=true ISP_PREBUILT_BUNDLE="$bundle" exec bash "$HERE/deploy.sh" "${filtered[@]}" --version "$to" --rollback ;;
    *) echo "use --disconnect-logs or --to VERSION" >&2; exit 2 ;;
esac
