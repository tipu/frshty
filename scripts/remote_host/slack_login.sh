#!/usr/bin/env bash
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <server-ip>" >&2
  exit 2
fi
HOST="$1"
DISPLAY_NUM="${SLACK_DISPLAY:-70}"
LOCAL_PORT="${VNC_PORT:-5970}"
XAUTH='~/.frshty-containers/personal/state/slack-xvfb/xauth'

ssh -o BatchMode=yes -o ExitOnForwardFailure=yes -L "$LOCAL_PORT:127.0.0.1:5900" "tipu@$HOST" \
  "x11vnc -display :$DISPLAY_NUM -auth $XAUTH -localhost -rfbport 5900 -nopw -once -timeout 60 -quiet" &
tunnel=$!
trap 'kill "$tunnel" 2>/dev/null || true' EXIT
sleep 3
vncviewer "127.0.0.1::$LOCAL_PORT"
