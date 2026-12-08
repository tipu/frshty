#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 2 ]; then
  echo "usage: $0 <server-ip> <instance-key>..." >&2
  exit 2
fi
HOST="$1"
shift
INSTANCES=("$@")
HERE="$(cd "$(dirname "$0")" && pwd)"
CHECKOUT="$HOME/Documents/dev/frshty/frshty"

peers=""
for key in "${INSTANCES[@]}"; do
  config="$HOME/.frshty-containers/$key/config/$key.toml"
  port="$(python3 -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["container"]["port"])' "$config")"
  peers+="[[peers]]\nkey = \"$key\"\nbase_url = \"http://127.0.0.1:$port\"\n\n"
done

for key in "${INSTANCES[@]}"; do
  python3 "$CHECKOUT/scripts/instance.py" down "$HOME/.frshty-containers/$key/config/$key.toml"
done

"$HERE/sync.sh" "$HOST" "${INSTANCES[@]}"

ssh -o BatchMode=yes "tipu@$HOST" bash -s <<REMOTE
set -euo pipefail
cd ~/Documents/dev/frshty/frshty
printf '$peers' > ~/.frshty-containers/peers.toml
python3 scripts/instance.py build
for key in ${INSTANCES[*]}; do
  python3 scripts/instance.py up ~/.frshty-containers/\$key/config/\$key.toml
done
python3 scripts/instance.py gateway-up --port 7130
mkdir -p ~/.config/systemd/user
cp scripts/systemd/frshty-ensure.service scripts/systemd/frshty-ensure.timer ~/.config/systemd/user/
export XDG_RUNTIME_DIR=/run/user/\$(id -u)
systemctl --user daemon-reload
systemctl --user enable --now frshty-ensure.timer
docker ps --format '{{.Names}}\t{{.Status}}'
REMOTE
