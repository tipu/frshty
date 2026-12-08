#!/usr/bin/env bash
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <server-ip>" >&2
  exit 2
fi
HOST="$1"
HERE="$(cd "$(dirname "$0")" && pwd)"
PUBKEY="$(cat "$HOME/.ssh/id_ed25519.pub")"

ssh -o StrictHostKeyChecking=accept-new "root@$HOST" "PUBKEY='$PUBKEY' bash -s" < "$HERE/bootstrap_remote.sh"
ssh -o BatchMode=yes "tipu@$HOST" 'id && docker version --format "{{.Server.Version}}"'
