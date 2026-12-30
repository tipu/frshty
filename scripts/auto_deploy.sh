#!/usr/bin/env bash
# Keep this host on origin/main. One pass compares origin/main with the commit
# that scripts/deploy_local.sh last deployed, and runs deploy_local.sh when
# they differ. A commit that fails is tried again after 10 minutes, then after
# 40 and 90 minutes, and from then on at least every 6 hours.
#
#   scripts/auto_deploy.sh          one pass
#   scripts/auto_deploy.sh --loop   one pass every INTERVAL seconds, forever
#
# Run the loop from the main checkout, under systemd, launchd or a container
# with a restart policy, and never inside an instance container, because a
# deploy can replace that container. The loop starts itself again after each
# pass, so it runs the version of this file that the pass pulled.
set -euo pipefail

INTERVAL="${INTERVAL:-60}"
RETRY_SECONDS="${RETRY_SECONDS:-600}"
here="$(cd "$(dirname "$0")" && pwd)"

if [ "${1:-}" = "--loop" ]; then
  bash "$here/auto_deploy.sh" || true
  sleep "$INTERVAL"
  exec bash "$here/auto_deploy.sh" --loop
fi

cd "$here/.."
common_dir="$(git rev-parse --path-format=absolute --git-common-dir)"
deployed_file="$common_dir/frshty-deployed"
failed_file="$common_dir/frshty-deploy-failed"

target="$(git ls-remote origin refs/heads/main | cut -f1)"
[ -n "$target" ] || { echo "auto-deploy: origin has no main" >&2; exit 1; }
if [ "$(cat "$deployed_file" 2>/dev/null || true)" = "$target" ]; then
  exit 0
fi

failed_commit="" attempts=0 last=0
if [ -f "$failed_file" ]; then
  read -r failed_commit attempts last < "$failed_file" || true
fi
[ "$failed_commit" = "$target" ] || { attempts=0; last=0; }
wait_seconds=$((RETRY_SECONDS * attempts * attempts))
[ "$wait_seconds" -le 21600 ] || wait_seconds=21600
if [ "$(($(date +%s) - last))" -lt "$wait_seconds" ]; then
  exit 0
fi

echo "auto-deploy: $(date -u +%FT%TZ) deploying $target"
if bash scripts/deploy_local.sh; then
  rm -f "$failed_file"
else
  echo "$target $((attempts + 1)) $(date +%s)" > "$failed_file"
  echo "auto-deploy: $target failed, attempt $((attempts + 1))" >&2
  exit 1
fi
