#!/usr/bin/env bash
# UI end-to-end tests (Phase 2 part 2.0b1, ADR 0029). nginx serves web/ with the product's security headers, and
# Playwright runs in its official image on a private Docker network. Nothing is installed on the host; Node exists
# only inside the test container. Fictional data only. Used by `make test-ui` locally and in CI.
#
# Usage: scripts/ui_test.sh [extra playwright arguments, for example --update-snapshots]
set -euo pipefail
cd "$(dirname "$0")/.."

NGINX_IMAGE=nginxinc/nginx-unprivileged:1.31.7-alpine@sha256:b5047b9b76845eac124358373c6852377c52e4b05834a47647e955dd91cb8f1e
PLAYWRIGHT_IMAGE=mcr.microsoft.com/playwright:v1.65.2-noble@sha256:d25b33f3d4d72b7cdc149823ebe8ced8df5d9cd2ceb543cfc92e1bfac071d2e5

net="isp-ui-$$"
web_server="$net-nginx"
stop() {
  docker container stop --time 2 "$web_server" >/dev/null 2>&1 || true
  docker network rm "$net" >/dev/null 2>&1 || true
}
trap stop EXIT

docker network create --internal "$net" >/dev/null
docker run --detach --rm --name "$web_server" --network "$net" --network-alias nginx \
  --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges \
  --volume "$PWD/web:/srv/web:ro" \
  --volume "$PWD/web/e2e/stack/nginx.conf:/etc/nginx/conf.d/default.conf:ro" \
  "$NGINX_IMAGE" >/dev/null

# npm ci needs the registry, so the test container also joins the default bridge; nginx stays internal-only.
runner="$net-playwright"
docker create --name "$runner" --network "$net" --user "$(id -u):$(id -g)" --ipc host \
  --cap-drop ALL --security-opt no-new-privileges \
  --env HOME=/tmp --env npm_config_cache=/tmp/npm-cache --env UI_BASE_URL=http://nginx:8080 \
  --volume "$PWD/web/e2e:/e2e" --workdir /e2e \
  "$PLAYWRIGHT_IMAGE" bash -c 'npm ci --no-audit --no-fund --loglevel=error && npx playwright test "$@"' playwright "$@" >/dev/null
docker network connect bridge "$runner"
status=0
docker start --attach "$runner" || status=$?
docker container rm "$runner" >/dev/null 2>&1 || true
exit "$status"
