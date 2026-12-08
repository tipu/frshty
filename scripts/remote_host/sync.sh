#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 2 ]; then
  echo "usage: $0 <server-ip> <instance-key>..." >&2
  exit 2
fi
HOST="$1"
shift
INSTANCES=("$@")

paths=(
  Documents/dev
  .frshty/worktrees
  .frshty/artifacts
  .frshty/personal-workspace
  .claude
  .claude.json
  .codex
  .gemini
  .gitconfig
  .config/gh
  .config/opencode
  .local/share/opencode
  .local/bin/agy
  .opencode/bin
  .mitmproxy
  .frshty-containers/peers.toml
)
for key in "${INSTANCES[@]}"; do
  config="$HOME/.frshty-containers/$key/config/$key.toml"
  if [ ! -f "$config" ]; then
    echo "sync: $config does not exist" >&2
    exit 1
  fi
  paths+=(".frshty-containers/$key")
  extras="$(python3 - "$config" "$HOME" <<'PY'
import sys
import tomllib
from pathlib import Path

config = tomllib.load(open(sys.argv[1], "rb"))
home = Path(sys.argv[2])
box = config.get("container") or {}
claude_dir = ((config.get("llm") or {}).get("claude") or {}).get("config_dir")
raws = [config["workspace"]["root"], claude_dir, box.get("env_file"), *(box.get("mounts") or [])]
for raw in raws:
    if not raw:
        continue
    path = Path(str(raw).replace("~", str(home), 1)) if str(raw).startswith("~") else Path(raw)
    try:
        print(path.relative_to(home))
    except ValueError:
        sys.exit(f"sync: {path} lies outside {home}; this script copies only paths in the home directory")
PY
)"
  while IFS= read -r extra; do
    if [ -n "$extra" ]; then
      paths+=("$extra")
    fi
  done <<< "$extras"
done

marker_cmd="set -e; "
for key in "${INSTANCES[@]}"; do
  marker_cmd+="ids=\"\$(docker ps -aq -f name=^frshty-$key\$)\"; if [ -n \"\$ids\" ]; then echo \"sync: frshty-$key exists on the server, so its state there is live; take it down there first\" >&2; exit 1; fi; "
  marker_cmd+="mkdir -p ~/.frshty-containers/$key; touch ~/.frshty-containers/$key/down; ls ~/.frshty-containers/$key/down; "
done
ssh -o BatchMode=yes "tipu@$HOST" "$marker_cmd"

cd "$HOME"
existing=()
for p in "${paths[@]}"; do
  if [ -e "$p" ]; then
    existing+=("$p")
  else
    echo "sync: skip missing ~/$p" >&2
  fi
done

rsync -aR --info=stats1 --partial \
  --exclude=node_modules/ \
  --exclude=__pycache__/ \
  --exclude=/Documents/dev/slack_int/.venv/ \
  --exclude=/Documents/dev/slack_int/tokens.json \
  --exclude=/Documents/dev/slack_int/messages/ \
  --exclude=/.local/share/opencode/snapshot/ \
  --exclude=/.local/share/opencode/log/ \
  --exclude='/.local/share/opencode/opencode.db*' \
  "${existing[@]}" "tipu@$HOST:"

slack_seed=()
for p in Documents/dev/slack_int/tokens.json Documents/dev/slack_int/messages; do
  if [ -e "$p" ]; then
    slack_seed+=("$p")
  fi
done
if [ ${#slack_seed[@]} -gt 0 ]; then
  rsync -aR --ignore-existing "${slack_seed[@]}" "tipu@$HOST:"
fi

