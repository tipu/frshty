#!/usr/bin/env bash
# Run frshty instances on a rented server, with nothing mounted from the
# server's disk. Run this script on the operator machine, which holds the
# instance configs under ~/.frshty-containers.
#
#   SERVER=root@203.0.113.7 scripts/server_host.sh build
#   SERVER=root@203.0.113.7 scripts/server_host.sh seed tifaixware
#   SERVER=root@203.0.113.7 scripts/server_host.sh config personal path/to/personal.toml
#   SERVER=root@203.0.113.7 scripts/server_host.sh workspace tifaixware
#   SERVER=root@203.0.113.7 scripts/server_host.sh run tifaixware
#   SERVER=root@203.0.113.7 PEERS=peers.toml scripts/server_host.sh front
#   SERVER=root@203.0.113.7 scripts/server_host.sh tunnel sezixco 47100 10.0.0.20:7100
#   SERVER=root@203.0.113.7 scripts/server_host.sh browser personal 64 9222 \
#       .config/frshty-browser https://www.upwork.com/nx/find-work/ https://voice.google.com/u/0/messages
#   SERVER=root@203.0.113.7 SOURCE=~/.config/Slack scripts/server_host.sh slack personal 70
#   SERVER=root@203.0.113.7 scripts/server_host.sh view personal
#
# build  builds frshty-instance:latest on the server from the committed HEAD
#        of this checkout. The image holds the code at /app and has the
#        operator's home directory path, so every path in a config holds.
# seed   copies one instance into its Docker volumes: frshty-<key>-home at
#        the home directory and frshty-<key>-config at /app/config. It copies
#        the config, the state directory without worktrees, package caches
#        and Xvfb auth directories, a consistent copy of the database, the
#        instance's ssh, secrets, totp and aws directories, the model CLI logins, and the
#        agy and opencode binaries.
#        It stops the server container first. An instance without
#        [llm.claude] config_dir gets the CLAUDE_CODE_OAUTH_TOKEN of
#        /root/.claude-token.sh on the server, so its claude login does not
#        share a rotating refresh token with this machine.
# config writes one config file into frshty-<key>-config, for an instance
#        that has no state on the operator machine, and writes its GH_TOKEN
#        and [container] env_file to the server's env file for the instance.
# workspace creates the instance's workspace root in its home volume, copies
#        the small files at the top of the workspace and of its projects
#        directory, and clones each project, each [workspace] repos entry and
#        each [work.projects] repository there from its origin with the
#        instance's own ssh key. It copies each [container] mounts directory
#        that is no git repository and holds less than 64 MB, and names each
#        larger one it skips. Run it after
#        seed and before run, because the container checks git access to
#        every repository when it boots.
# run    creates the instance container from its volumes. The container
#        listens on 127.0.0.1 only. It runs in standby (FRSHTY_STANDBY=1): the
#        board shows the instance's tasks, and no worker, beat or cron acts on
#        a ticket, a PR or a message, so a copy that also runs elsewhere does
#        no work twice. ACTIVE=1 runs the instance in full. Every slack
#        messages_dir of the config gets a bind mount of
#        /srv/slack_int/messages/<last part of messages_dir>, so the instance
#        reads the capture of its own workspaces only. With a [slack]
#        workspace or a listed workspace, the slack_int checkout of the
#        instance gets send.py, resolve_user.py and a tokens.json that holds
#        only the tokens of those workspaces. The instance gets the Docker
#        socket of the server, and PATH finds agy and opencode in the home
#        volume. When the server runs a browser of the instance, run sets
#        gvoice_cdp_url in the config to that Chrome's CDP port, because
#        the config value wins over the GVOICE_CDP_URL env.
# cutover runs seed and workspace while the instance still runs on this
#        machine, so a failed step leaves it running here. Then it stops the
#        instance on this machine with instance.py down, runs seed again for
#        a database at rest, and runs the server copy with ACTIVE=1, so it
#        takes over the work. Run it on this machine, not in the instance
#        container, because down removes that container.
# front  writes peers.toml into every config volume, runs the gateway on
#        127.0.0.1:7130, runs Caddy on port 80 with basic auth in front of it,
#        and makes the firewall deny every incoming port but 22 and 80.
# tunnel installs a user systemd unit on this machine that forwards
#        127.0.0.1:<port> on the server to <target> on this network over ssh.
# browser runs one real Chrome on one hidden Xvfb display in container
#        frshty-<key>-browser, from the instance image and its home volume, as
#        user 1000 with host networking. It first removes every browser
#        container of the instance, so one Chrome holds the display and port. <profile> is the Chrome profile path under the
#        home directory, and it stays in the home volume, so a new container
#        opens the same signed-in profile. SOURCE=dir copies a profile on this
#        machine into that path of the home volume first, and SOURCE=host:dir
#        copies one from an ssh host. Chrome opens each <url> in a tab and
#        answers CDP on 127.0.0.1:<port>. x11vnc shows the display on
#        127.0.0.1:<5900 + display> of the server. The xauth file lies at
#        <state>/browser-xvfb/xauth, so the board's /vnc page lists the
#        display. `run` gives the instance the GVOICE_CDP_URL of this Chrome.
# slack  runs the Slack desktop app on one hidden Xvfb display in container
#        frshty-<key>-slack, from image frshty-slack:latest, which adds the
#        slack-desktop package of SLACK_VERSION (default 4.49.89) to the
#        instance image. The profile lies at ~/.config/Slack in the home
#        volume. SOURCE=dir replaces it with a copy of a signed-in Slack
#        profile on this machine, without caches. Slack on this machine
#        encrypts its cookies with a key from the desktop keyring, and the
#        server has no keyring, so the copy re-encrypts every cookie for the
#        basic password store. The key comes from SLACK_SAFE_STORAGE, or else
#        from KWallet entry "Chromium Safe Storage". The xauth file lies at
#        <state>/slack-xvfb/xauth, so the board's /vnc page lists the display.
#        Slack sends its traffic through mitmdump in container
#        frshty-slack-capture on 127.0.0.1:8899 of the server. mitmdump runs
#        slack_capture.py of the slack_int checkout (SLACK_INT_SOURCE, default
#        ~/Documents/dev/slack_int, at its committed HEAD) from /srv/slack_int
#        on the server disk, so it writes tokens.json and
#        messages/<workspace>/ there. Slack trusts the mitmdump CA through
#        the NSS database in its home directory.
# view   forwards the VNC port of frshty-<key>-browser over ssh and opens
#        vncviewer on this machine, so the operator can sign in by hand.
#
# BASIC_USER and BASIC_PASS set the basic auth login of `front`. HOST_LABEL
# (default "server") ends the title of the ssh key an instance adds to its
# GitHub or Bitbucket account, e.g. frshty-personal-server, so the key names
# the machine it lives on.
set -euo pipefail

: "${SERVER:?set SERVER, e.g. root@203.0.113.7}"
REPO=$(cd "$(dirname "$0")/.." && pwd)
IMAGE=frshty-instance:latest
SLACK_IMAGE=frshty-slack:latest
MITM_IMAGE=mitmproxy/mitmproxy:12.2.1
SLACK_INT_HOST=/srv/slack_int
CAPTURE_PORT=8899
ROOT="$HOME/.frshty-containers"
SECRETS_DIR=/root/frshty
CLAUDE_TOKEN_FILE=/root/.claude-token.sh
GATEWAY_PORT=7130
STATE_EXCLUDES=(--exclude='./.pnpm-store' --exclude='./worktrees' --exclude='./orphaned-worktrees'
                --exclude='./gvoice' --exclude='./frshty.db' --exclude='./frshty.db-*'
                --exclude='./BOOT-*' --exclude='./*-xvfb' --exclude='./*/frshty.db-wal' --exclude='./*/frshty.db-shm')
CLI_EXCLUDES=(--exclude='projects' --exclude='file-history' --exclude='cache' --exclude='session-env'
              --exclude='debug' --exclude='shell-snapshots' --exclude='paste-cache' --exclude='downloads'
              --exclude='backups' --exclude='sessions' --exclude='packages' --exclude='log'
              --exclude='logs_*.sqlite*' --exclude='generated_images' --exclude='tmp'
              --exclude='history.jsonl' --exclude='*.lock')

XVFB_SH='
set -eu
auth=$1/xauth display=$2
rm -f "$auth" && touch "$auth" && chmod 600 "$auth"
xauth -f "$auth" add ":$display" . "$(od -An -N16 -tx1 /dev/urandom | tr -d " \n")"
Xvfb ":$display" -auth "$auth" -nolisten tcp -screen 0 1600x1000x24 &
xvfb=$!
i=0
until [ -S "/tmp/.X11-unix/X$display" ]; do
    kill -0 "$xvfb" 2>/dev/null || { echo "Xvfb :$display exited; another process may hold the display" >&2; exit 1; }
    i=$((i+1)); [ $i -lt 40 ] || { echo "display :$display did not come up" >&2; exit 1; }; sleep 0.5
done
x11vnc -display ":$display" -auth "$auth" -localhost -rfbport $((5900 + display)) -forever -shared -nopw -quiet &
'

remote() {
    local cmd
    printf -v cmd '%q ' "$@"
    ssh -o BatchMode=yes "$SERVER" "$cmd"
}

in_volume() {
    local volume=$1 dest=$2 user=$3 script=$4
    shift 4
    remote docker run --rm -i --user "$user" --entrypoint sh -e "HOME=$HOME" \
        -v "$volume:$dest" "$IMAGE" -c "$script" sh "$@"
}

toml() {
    python3 -c 'import sys, tomllib
c = tomllib.load(open(sys.argv[1], "rb"))
for part in sys.argv[2].split("."):
    c = c.get(part) if isinstance(c, dict) else None
print("" if c is None else c)' "$1" "$2"
}

toml_list() {
    python3 -c 'import sys, tomllib
c = tomllib.load(open(sys.argv[1], "rb"))
for part in sys.argv[2].split("."):
    c = c.get(part) if isinstance(c, dict) else None
for item in c or []:
    print(item if isinstance(item, str) else item.get("name", ""))' "$1" "$2"
}

expand() {
    case "$1" in
        "~") printf '%s\n' "$HOME" ;;
        "~/"*) printf '%s\n' "$HOME/${1#\~/}" ;;
        *) printf '%s\n' "$1" ;;
    esac
}

live_tar() {
    local rc=0
    tar "$@" || rc=$?
    [ "$rc" -le 1 ]
}

volume_tar() {
    remote docker volume create "$1" >/dev/null < /dev/null
    in_volume "$1" "$2" 0 'tar -x -C "$1" && chown -R 1000:1000 "$1"' "$2"
}

build() {
    local hook
    hook=$(python3 -c 'import sys
sys.path.insert(0, sys.argv[1])
import scripts.instance as i
print(i.hook_dir())' "$REPO")
    git -C "$REPO" archive --format=tar HEAD | remote docker build -q -t "$IMAGE" \
        --build-arg HOST_UID=1000 --build-arg HOST_GID=1000 --build-arg "HOST_HOME=$HOME" \
        --build-arg "HOOK_DIR=$hook" -
}

config_volume() {
    local key=$1 file=$2
    tar -c -C "$(dirname "$file")" --transform "s|^$(basename "$file")\$|$key.toml|" "$(basename "$file")" \
        | volume_tar "frshty-$key-config" /app/config
}

append_env() {
    remote sh -c 'cat >> "$1"' sh "$SECRETS_DIR/$1.env"
}

seed() {
    local key=$1 base="$ROOT/$1" cfg tmp name envfile
    cfg="$base/config/$key.toml"
    [ -f "$cfg" ] || { echo "seed: $cfg does not exist" >&2; exit 1; }
    remote sh -c 'docker rm -f "$1" >/dev/null 2>&1 || true' sh "frshty-$key"
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' RETURN
    python3 -c 'import sqlite3, sys
s = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
d = sqlite3.connect(sys.argv[2])
s.backup(d)
d.close()' "$base/state/frshty.db" "$tmp/frshty.db"
    config_volume "$key" "$cfg"
    remote docker volume create "frshty-$key-home" >/dev/null
    in_volume "frshty-$key-home" "$HOME" 0 'rm -f "$1-wal" "$1-shm"' \
        "$HOME/.frshty-containers/$key/state/frshty.db"
    live_tar -c -C "$base/state" "${STATE_EXCLUDES[@]}" --transform "s|^\.|.frshty-containers/$key/state|" . \
        | volume_tar "frshty-$key-home" "$HOME"
    tar -c -C "$tmp" --transform "s|^frshty.db|.frshty-containers/$key/state/frshty.db|" frshty.db \
        | volume_tar "frshty-$key-home" "$HOME"
    local dirs=()
    for name in ssh secrets totp aws; do
        [ -d "$base/$name" ] && dirs+=("$name")
    done
    if [ ${#dirs[@]} -gt 0 ]; then
        live_tar -c -C "$base" --transform 's|^ssh|.ssh|;s|^secrets|.secrets|;s|^totp|.totp|;s|^aws|.aws|' "${dirs[@]}" \
            | volume_tar "frshty-$key-home" "$HOME"
    fi
    local homes=() wanted=(.claude .codex .gemini .claude.json .gitconfig .config/opencode
                           .local/share/opencode/auth.json .local/bin/agy .opencode/bin/opencode)
    for name in llm.claude.config_dir llm.claude.env.CLAUDE_CONFIG_DIR llm.codex.config_dir \
                llm.codex.env.CODEX_HOME llm.codex.home; do
        name=$(expand "$(toml "$cfg" "$name")")
        [ -n "$name" ] && wanted+=("${name#"$HOME"/}")
    done
    for name in "${wanted[@]}"; do
        [ -e "$HOME/$name" ] && homes+=("$name")
    done
    if [ ${#homes[@]} -gt 0 ]; then
        live_tar -c -C "$HOME" "${CLI_EXCLUDES[@]}" "${homes[@]}" | volume_tar "frshty-$key-home" "$HOME"
    fi
    while IFS= read -r name; do
        case "$name" in "~"*|/*) name=$(expand "$name") ;; *) name="$HOME/$name" ;; esac
        [ -f "$name" ] || continue
        live_tar -h -c -C "$(dirname "$name")" "$(basename "$name")" | volume_tar "frshty-$key-home" "$HOME"
    done < <(toml_list "$cfg" container.seed)
    write_env "$key" "$cfg" "$base/env"
    echo "seed: $key copied"
}

write_env() {
    local key=$1 cfg=$2 own=${3:-} name envfile
    remote sh -c 'install -d -m700 "$1" && : > "$1/$2.env" && chmod 600 "$1/$2.env"' sh "$SECRETS_DIR" "$key"
    envfile=$(expand "$(toml "$cfg" container.env_file)")
    for name in "$own" "$envfile"; do
        if [ -n "$name" ] && [ -f "$name" ]; then
            append_env "$key" < "$name"
        fi
    done
    if [ "$(toml "$cfg" job.platform)" = github ]; then
        printf 'GH_TOKEN=%s\n' "$(gh auth token --user "$(toml "$cfg" github.account)")" | append_env "$key"
    fi
    if [ -z "$(toml "$cfg" llm.claude.config_dir)" ]; then
        remote sh -c '[ ! -f "$1" ] || sed -nE "s/^export //;s/^(CLAUDE_CODE_OAUTH_TOKEN=)([\"\x27]?)([^\"\x27]*)\\2[[:space:]]*\$/\\1\\3/p" "$1" >> "$2"' \
            sh "$CLAUDE_TOKEN_FILE" "$SECRETS_DIR/$key.env" < /dev/null
    fi
}

repo_top() {
    local prefix top=${1%/}
    prefix=$(git -C "$1" rev-parse --show-prefix 2>/dev/null) || return 1
    prefix=${prefix%/}
    if [ -n "$prefix" ]; then
        [[ $top == */"$prefix" ]] || { echo "workspace: $1 is a link into $prefix of a repository; skipped" >&2; return 1; }
        top=${top%/"$prefix"}
    fi
    printf '%s\n' "$top"
}

workspace() {
    local key=$1 cfg root projects dir url
    cfg=$(mktemp)
    trap 'rm -f "$cfg"' RETURN
    remote docker run --rm --entrypoint cat -v "frshty-$key-config:/app/config" "$IMAGE" \
        "/app/config/$key.toml" > "$cfg"
    root=$(expand "$(toml "$cfg" workspace.root)")
    projects=$(toml "$cfg" workspace.projects_dir)
    case "$root" in
        "$HOME"/*) ;;
        *) echo "workspace: $root lies outside $HOME, the home volume" >&2; exit 1 ;;
    esac
    local dirs=() sources=("$root")
    if [ -n "$projects" ]; then
        sources+=("$root/$projects")
        for dir in "$root/$projects"/*/; do
            dirs+=("${dir%/}")
        done
    fi
    while IFS= read -r name; do
        [ -n "$name" ] && dirs+=("$root/$name")
    done < <(toml_list "$cfg" workspace.repos)
    local slack_int
    slack_int=$(expand "$(toml "$cfg" container.slack_int)")
    [ -n "$slack_int" ] || slack_int="$HOME/Documents/dev/slack_int"
    local real slack_real
    slack_real=$(realpath -m "$slack_int")
    while IFS= read -r name; do
        name=$(expand "$name")
        dir=$(repo_top "$name") || { echo "workspace: $name is no git repository; skipped" >&2; continue; }
        case "$dir" in
            "$HOME"/*) dirs+=("$dir") ;;
            *) echo "workspace: $dir lies outside $HOME, the home volume" >&2; exit 1 ;;
        esac
    done < <(python3 -c 'import sys, tomllib
c = tomllib.load(open(sys.argv[1], "rb"))
for path in ((c.get("work") or {}).get("projects") or {}).values():
    print(path)' "$cfg")
    while IFS= read -r name; do
        name=$(expand "$name")
        [ -e "$name" ] || continue
        case "$name" in "$HOME"/*) ;; *) echo "workspace: mount $name lies outside $HOME; skipped" >&2; continue ;; esac
        real=$(realpath "$name")
        if [ -f "$real" ]; then
            if [[ "$real" == "$slack_real/"* ]]; then
                echo "workspace: mount $name lies in the slack_int checkout; skipped" >&2
            elif [ "$(du -sk "$real" | cut -f1)" -lt 65536 ]; then
                live_tar -c -C "$(dirname "$real")" --transform "s|^$(basename "$real")\$|$(basename "$name")|" "$(basename "$real")" \
                    | in_volume "frshty-$key-home" "$HOME" 1000:1000 'mkdir -p "$1" && tar -x -C "$1"' "$(dirname "$name")"
                echo "workspace: $key has a copy of $name"
            else
                echo "workspace: mount $name holds 64 MB or more; skipped" >&2
            fi
        elif dir=$(repo_top "$name"); then
            case "$dir" in
                "$HOME"/*) dirs+=("$dir") ;;
                *) echo "workspace: mount $dir lies outside $HOME; skipped" >&2 ;;
            esac
        elif [[ "$slack_real/" == "$real/"* || "$real/" == "$slack_real/"* ]]; then
            echo "workspace: mount $name holds the slack_int checkout; skipped" >&2
        elif [ "$(du -sk "$real" | cut -f1)" -lt 65536 ]; then
            live_tar -c -C "$real" . | in_volume "frshty-$key-home" "$HOME" 1000:1000 'mkdir -p "$1" && tar -x -C "$1"' "$name"
            echo "workspace: $key has a copy of $name"
        else
            echo "workspace: mount $name holds 64 MB or more; skipped" >&2
        fi
    done < <(toml_list "$cfg" container.mounts)
    for dir in "${sources[@]}"; do
        [ -d "$dir" ] || continue
        find "$dir" -maxdepth 1 -type f -size -1M -printf '%f\n' | live_tar -c -C "$dir" -T - \
            | in_volume "frshty-$key-home" "$HOME" 1000:1000 'mkdir -p "$1" && tar -x -C "$1"' "$dir"
    done
    for dir in "${dirs[@]}"; do
        url=$(git -C "$dir" remote get-url origin 2>/dev/null) || continue
        in_volume "frshty-$key-home" "$HOME" 1000:1000 \
            'if [ -d "$1/.git" ]; then echo "workspace: $3 has $2 at $1"
elif [ -d "$1" ] && [ -n "$(ls -A "$1")" ]; then
    git -C "$1" init -q && git -C "$1" remote add origin "$2" && git -C "$1" fetch -q origin &&
    git -C "$1" remote set-head origin -a >/dev/null && git -C "$1" reset -q origin/HEAD &&
    { git -C "$1" ls-files -d -z | xargs -0 -r git -C "$1" checkout -- ; } &&
    echo "workspace: $3 has $2 at $1, over the files it held"
else git clone -q "$2" "$1" && echo "workspace: $3 has $2 at $1"; fi' "$dir" "$url" "$key" < /dev/null
    done
}

run() {
    local key=$1 cfg port workers llm claude_dir
    cfg=$(mktemp)
    trap 'rm -f "$cfg"' RETURN
    remote docker run --rm --entrypoint cat -v "frshty-$key-config:/app/config" "$IMAGE" \
        "/app/config/$key.toml" > "$cfg"
    port=$(toml "$cfg" container.port)
    [ -n "$port" ] || port=$(toml "$cfg" job.port)
    workers=$(toml "$cfg" container.workers)
    llm=$(toml "$cfg" container.llm)
    for name in "$port" "${workers:-3}" "${llm:-9}"; do
        case "$name" in ""|*[!0-9]*) echo "run: $cfg has a port, workers or llm that is not a number" >&2; exit 1 ;; esac
    done
    local memory
    memory=$(toml "$cfg" container.memory)
    memory=${memory:-32g}
    [[ $memory =~ ^[0-9]+[bkmgBKMG]?$ ]] || { echo "run: $cfg has a [container] memory that docker does not take: $memory" >&2; exit 1; }
    [ -z "$(toml_list "$cfg" container.devices)" ] \
        || { echo "run: $cfg names [container] devices, and the server passes no device" >&2; exit 1; }
    claude_dir=$(expand "$(toml "$cfg" llm.claude.config_dir)")
    local state="$HOME/.frshty-containers/$key/state" extra=()
    [ -n "$claude_dir" ] && extra=(-e "FRSHTY_CLAUDE_CONFIG_DIR=$claude_dir")
    local standby=1 gvoice=() cdp
    [ "${ACTIVE:-0}" = 1 ] && standby=0
    cdp=$(remote docker ps -a --filter "label=frshty.instance=$key" --filter label=frshty.cdp --format '{{.Label "frshty.cdp"}}' < /dev/null | head -n 1)
    if [ -n "$cdp" ]; then
        gvoice=(-e "GVOICE_CDP_URL=http://127.0.0.1:$cdp")
        remote docker run --rm --user 1000:1000 --entrypoint sed -v "frshty-$key-config:/app/config" "$IMAGE" -i -E \
            "s|^([[:space:]]*gvoice_cdp_url[[:space:]]*=[[:space:]]*).*|\\1\"http://127.0.0.1:$cdp\"|" "/app/config/$key.toml" < /dev/null
    fi
    remote sh -c 'install -d -m700 "$1" && touch "$1/$2.env" && chmod 600 "$1/$2.env"' sh "$SECRETS_DIR" "$key"
    remote docker volume create "frshty-$key-home" >/dev/null
    in_volume "frshty-$key-home" "$HOME" 0 'install -d -o 1000 -g 1000 "$1" "$2" "$3"' \
        "$HOME/.frshty-containers" "$HOME/.frshty-containers/$key" "$state" < /dev/null
    local slack_mounts=() dir
    while IFS= read -r dir; do
        [[ $dir == /* && $dir != *..* && $dir =~ ^[A-Za-z0-9._/-]+$ ]] \
            || { echo "run: $cfg names a slack messages_dir that is not a plain absolute path: $dir" >&2; exit 1; }
        remote install -d -o 1000 -g 1000 -m 700 "$SLACK_INT_HOST" "$SLACK_INT_HOST/messages" \
            "$SLACK_INT_HOST/messages/${dir##*/}" < /dev/null
        slack_mounts+=(-v "$SLACK_INT_HOST/messages/${dir##*/}:$dir")
    done < <(python3 -c 'import sys, tomllib
from pathlib import Path
s = tomllib.load(open(sys.argv[1], "rb")).get("slack") or {}
for entry in [s] + list(s.get("workspaces") or []):
    messages_dir = str(entry.get("messages_dir") or "").strip()
    raw_path = str(entry.get("raw_path") or "").strip()
    if raw_path and not messages_dir:
        messages_dir = str(Path(raw_path).expanduser().parent)
    if messages_dir:
        print(Path(messages_dir).expanduser())' "$cfg")
    local slack_int tokens="$SLACK_INT_HOST/instances/$key/tokens.json" rc=0
    slack_int=$(expand "$(toml "$cfg" container.slack_int)")
    [ -n "$slack_int" ] || slack_int="$HOME/Documents/dev/slack_int"
    case "$slack_int" in
        "$HOME"/*) ;;
        *) echo "run: slack_int $slack_int lies outside $HOME, the home volume" >&2; exit 1 ;;
    esac
    remote python3 -c 'import json, os, sys, tomllib
c = tomllib.loads(sys.stdin.read())
s = c.get("slack") or {}
mine = str(s.get("workspace") or "")
listed = [str(e.get("workspace") or "") for e in s.get("workspaces") or []]
listed += [str(n) for n in s.get("client_workspaces") or []]
listed = [n for n in dict.fromkeys(listed) if n and n != mine]
if not mine and not listed:
    sys.exit(3)
try:
    tokens = json.load(open(os.path.join(sys.argv[1], "tokens.json")))
except (OSError, ValueError) as e:
    sys.exit(f"run: cannot read {sys.argv[1]}/tokens.json: {e}")
if mine and mine not in tokens:
    sys.exit(f"run: {sys.argv[1]}/tokens.json has no token for workspace {mine!r}")
out = {n: tokens[n] for n in [mine] + listed if n and n in tokens}
for n in listed:
    if n not in tokens:
        print(f"run: {sys.argv[1]}/tokens.json has no token for workspace {n!r}", file=sys.stderr)
os.makedirs(os.path.dirname(sys.argv[2]), mode=0o700, exist_ok=True)
fd = os.open(sys.argv[2], os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
with os.fdopen(fd, "w") as f:
    json.dump(out, f)
for p in (os.path.dirname(os.path.dirname(sys.argv[2])), os.path.dirname(sys.argv[2]), sys.argv[2]):
    os.chown(p, 1000, 1000)' "$SLACK_INT_HOST" "$tokens" < "$cfg" || rc=$?
    if [ "$rc" = 0 ]; then
        in_volume "frshty-$key-home" "$HOME" 0 'mkdir -p "$1" && chown 1000:1000 "$1"' "$slack_int" < /dev/null
        slack_mounts+=(-v "$tokens:$slack_int/tokens.json:ro")
        for name in send.py resolve_user.py; do
            slack_mounts+=(-v "$SLACK_INT_HOST/$name:$slack_int/$name:ro")
        done
    elif [ "$rc" != 3 ]; then
        exit 1
    fi
    local sock_gid
    sock_gid=$(remote stat -c %g /var/run/docker.sock < /dev/null)
    remote sh -c 'docker rm -f "$1" >/dev/null 2>&1 || true' sh "frshty-$key"
    remote docker run -d --restart unless-stopped --name "frshty-$key" --network host --init "${slack_mounts[@]}" \
        -v /var/run/docker.sock:/var/run/docker.sock --group-add "$sock_gid" \
        -e "PATH=$HOME/.local/bin:$HOME/.opencode/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin" \
        --label "frshty.instance=$key" --env-file "$SECRETS_DIR/$key.env" \
        -v "frshty-$key-home:$HOME" -v "frshty-$key-config:/app/config" \
        -e "HOME=$HOME" -e "FRSHTY_ROOT=$state" -e "FRSHTY_DB=$state/frshty.db" \
        -e "FRSHTY_BOARD_FILE=$state/board.json" -e "FRSHTY_BOARD_INSTANCE=$key" -e "FRSHTY_PEER_SELF=$key" \
        -e "FRSHTY_TIMEZONE=${FRSHTY_TIMEZONE:-America/Los_Angeles}" \
        -e "FRSHTY_WORKER_COUNT=${workers:-3}" -e "FRSHTY_MAX_CONCURRENT_LLM=${llm:-9}" \
        -e FRSHTY_CODE_DIR=/app -e "GVOICE_PROFILE_DIR=$state/gvoice" "${extra[@]}" "${gvoice[@]}" \
        -e "FRSHTY_STANDBY=$standby" -e "FRSHTY_HOST_LABEL=${HOST_LABEL:-server}" \
        --memory "$memory" --memory-swap "$memory" --tmpfs /tmp:rw,exec,nosuid,nodev,size=8g,mode=1777 \
        "$IMAGE" "/app/config/$key.toml" --port "$port" --host 127.0.0.1 < /dev/null
}

front() {
    : "${PEERS:?set PEERS to the peers.toml for the server}"
    : "${BASIC_USER:?set BASIC_USER}" "${BASIC_PASS:?set BASIC_PASS}"
    case "$BASIC_USER" in *[!A-Za-z0-9._-]*) echo "front: BASIC_USER takes letters, digits, . _ -" >&2; exit 1 ;; esac
    local volume hash
    for volume in $(remote docker volume ls -q --filter 'name=^frshty-.*-config$') frshty-gateway-config; do
        tar -c -C "$(dirname "$PEERS")" --transform "s|^$(basename "$PEERS")\$|peers.toml|" "$(basename "$PEERS")" \
            | volume_tar "$volume" /app/config
    done
    remote sh -c 'docker rm -f frshty-gateway >/dev/null 2>&1 || true'
    remote docker run -d --restart unless-stopped --name frshty-gateway --network host --init \
        --entrypoint python -v frshty-gateway-config:/app/config "$IMAGE" /app/gateway.py --port "$GATEWAY_PORT"
    hash=$(printf '%s' "$BASIC_PASS" | remote docker run --rm -i caddy:2 caddy hash-password)
    case "$hash" in '$2'[aby]'$'*) ;; *) echo "front: caddy hash-password failed" >&2; exit 1 ;; esac
    local caddyfile=":80 {
	basic_auth {
		$BASIC_USER $hash
	}
	reverse_proxy 127.0.0.1:$GATEWAY_PORT
}"
    remote sh -c 'docker rm -f frshty-caddy >/dev/null 2>&1 || true'
    remote docker run -d --restart unless-stopped --name frshty-caddy --network host \
        -e "CADDYFILE=$caddyfile" --entrypoint sh caddy:2 -c \
        'printf "%s\n" "$CADDYFILE" > /etc/caddy/Caddyfile && exec caddy run --config /etc/caddy/Caddyfile --adapter caddyfile'
    remote setsid -w sh -c 'ufw --force reset >/dev/null && ufw default deny incoming >/dev/null && ufw default allow outgoing >/dev/null &&
        ufw allow 22/tcp >/dev/null && ufw allow 80/tcp >/dev/null && ufw --force enable >/dev/null && ufw status verbose' < /dev/null
}

tunnel() {
    local name=$1 port=$2 target=$3 unit
    [[ $port =~ ^[0-9]+$ && $target =~ ^[A-Za-z0-9.-]+:[0-9]+$ && $SERVER =~ ^[A-Za-z0-9._@-]+$ ]] \
        || { echo "tunnel: port, target host:port or SERVER has a character it does not take" >&2; exit 1; }
    unit="frshty-tunnel-$name.service"
    mkdir -p "$HOME/.config/systemd/user"
    cat > "$HOME/.config/systemd/user/$unit" <<EOF
[Unit]
Description=Forward 127.0.0.1:$port on $SERVER to $target
After=network-online.target

[Service]
ExecStart=/usr/bin/ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=3 -R 127.0.0.1:$port:$target $SERVER
Restart=always
RestartSec=10

[Install]
WantedBy=default.target
EOF
    loginctl enable-linger "$USER"
    systemctl --user daemon-reload
    systemctl --user enable --now "$unit"
    systemctl --user restart "$unit"
}

browser() {
    local key=$1 display=$2 port=$3 profile=${4#/}
    shift 4
    [[ $display =~ ^[0-9]+$ && $port =~ ^[0-9]+$ && $profile =~ ^[A-Za-z0-9._/-]+$ && $profile != *..* ]] \
        || { echo "browser: display, port or profile has a character it does not take" >&2; exit 1; }
    local url
    for url in "$@"; do
        case "$url" in https://*) ;; *) echo "browser: every url must start with https://" >&2; exit 1 ;; esac
    done
    local container="frshty-$key-browser" state="$HOME/.frshty-containers/$key/state" src
    local excludes=(--exclude='Singleton*' --exclude='Cache' --exclude='Code Cache' --exclude='GPUCache'
                    --exclude='DawnCache' --exclude='GrShaderCache' --exclude='ShaderCache' --exclude='Crashpad')
    remote docker volume create "frshty-$key-home" >/dev/null < /dev/null
    remote sh -c 'docker ps -aq --filter "label=frshty.instance=$1" --filter label=frshty.cdp | xargs -r docker rm -f >/dev/null
        docker rm -f "$2" >/dev/null 2>&1 || true' sh "$key" "$container" < /dev/null
    if [[ ${SOURCE:-} == *:* ]]; then
        src=${SOURCE#*:}
        ssh -o BatchMode=yes "${SOURCE%%:*}" "$(printf '%q ' tar -c -C "$src" "${excludes[@]}" .)" < /dev/null \
            | in_volume "frshty-$key-home" "$HOME" 0 'mkdir -p "$1" && tar -x -C "$1" && chown -R 1000:1000 "$1"' "$HOME/$profile"
    elif [ -n "${SOURCE:-}" ]; then
        live_tar -c -C "$SOURCE" "${excludes[@]}" . \
            | in_volume "frshty-$key-home" "$HOME" 0 'mkdir -p "$1" && tar -x -C "$1" && chown -R 1000:1000 "$1"' "$HOME/$profile"
    fi
    in_volume "frshty-$key-home" "$HOME" 0 'install -d -o 1000 -g 1000 "$1" "$2" "$3" "$4"' \
        "$HOME/.frshty-containers/$key" "$state" "$state/browser-xvfb" "$HOME/$profile" < /dev/null
    remote docker run -d --restart unless-stopped --name "$container" --network host --init \
        --label "frshty.instance=$key" --label "frshty.cdp=$port" --label "frshty.display=$display" --user 1000:1000 \
        -v "frshty-$key-home:$HOME" -e "HOME=$HOME" --shm-size 2g \
        --tmpfs /tmp:rw,exec,nosuid,nodev,size=1g,mode=1777 --entrypoint sh "$IMAGE" -c "$XVFB_SH"'
port=$3 profile=$4
shift 4
rm -f "$profile"/Singleton*
DISPLAY=":$display" XAUTHORITY="$auth" exec google-chrome --user-data-dir="$profile" --no-sandbox --password-store=basic \
    --remote-debugging-port="$port" --remote-debugging-address=127.0.0.1 --no-first-run --no-default-browser-check \
    --window-position=0,0 --window-size=1600,1000 "$@"' \
        sh "$state/browser-xvfb" "$display" "$port" "$HOME/$profile" "$@" < /dev/null
}

capture() {
    local src=${SLACK_INT_SOURCE:-$HOME/Documents/dev/slack_int} ca="$SLACK_INT_HOST/mitmproxy/mitmproxy-ca-cert.pem"
    remote install -d -o 1000 -g 1000 -m 700 "$SLACK_INT_HOST" "$SLACK_INT_HOST/messages" "$SLACK_INT_HOST/mitmproxy" < /dev/null
    git -C "$src" archive --format=tar HEAD \
        | remote setpriv --reuid 1000 --regid 1000 --clear-groups tar -x -m -C "$SLACK_INT_HOST"
    remote sh -c 'docker rm -f frshty-slack-capture >/dev/null 2>&1 || true' < /dev/null
    remote docker run -d --restart unless-stopped --name frshty-slack-capture --network host --init --user 1000:1000 \
        -e HOME=/tmp -v "$SLACK_INT_HOST:$SLACK_INT_HOST" -w "$SLACK_INT_HOST" --entrypoint mitmdump "$MITM_IMAGE" \
        --listen-host 127.0.0.1 -p "$CAPTURE_PORT" --set "confdir=$SLACK_INT_HOST/mitmproxy" \
        -s "$SLACK_INT_HOST/slack_capture.py" < /dev/null
    remote sh -c 'i=0
until [ -s "$1" ] && ss -Hltnp "sport = :$2" | grep -q "\"mitmdump\""; do
    [ "$(docker inspect -f "{{.State.Running}}" frshty-slack-capture)" = true ] || exit 1
    i=$((i+1)); [ $i -lt 60 ] || exit 1; sleep 0.5
done' sh "$ca" "$CAPTURE_PORT" < /dev/null \
        || { echo "capture: mitmdump does not listen on 127.0.0.1:$CAPTURE_PORT or wrote no CA at $ca" >&2; exit 1; }
}

slack() {
    local key=$1 display=$2 version=${SLACK_VERSION:-4.49.89}
    [[ $display =~ ^[0-9]+$ && $version =~ ^[0-9.]+$ ]] \
        || { echo "slack: display or SLACK_VERSION has a character it does not take" >&2; exit 1; }
    local container="frshty-$key-slack" state="$HOME/.frshty-containers/$key/state" profile="$HOME/.config/Slack" tmp
    local excludes=(--exclude='./Singleton*' --exclude='./Cookies' --exclude='./Cookies-*' --exclude='./Cache'
                    --exclude='./Code Cache' --exclude='./GPUCache' --exclude='./Dawn*' --exclude='./Crashpad'
                    --exclude='./logs' --exclude='./sentry' --exclude='./Service Worker/CacheStorage')
    printf 'FROM %s\nUSER root\nRUN curl -fsSL -o /tmp/slack.deb https://downloads.slack-edge.com/desktop-releases/linux/x64/%s/slack-desktop-%s-amd64.deb && apt-get update && apt-get install -y --no-install-recommends /tmp/slack.deb libnss3-tools && rm -rf /tmp/slack.deb /var/lib/apt/lists/*\n' \
        "$IMAGE" "$version" "$version" | remote docker build -q -t "$SLACK_IMAGE" -
    remote docker volume create "frshty-$key-home" >/dev/null < /dev/null
    remote sh -c 'docker rm -f "$1" >/dev/null 2>&1 || true' sh "$container" < /dev/null
    capture
    if [ -n "${SOURCE:-}" ]; then
        tmp=$(mktemp -d)
        trap 'rm -rf "$tmp"' RETURN
        [ -n "${SLACK_SAFE_STORAGE:-}" ] \
            || SLACK_SAFE_STORAGE=$(kwallet-query -r "Chromium Safe Storage" -f "Chromium Keys" kdewallet)
        SLACK_SAFE_STORAGE=$SLACK_SAFE_STORAGE python3 -c 'import hashlib, os, sqlite3, sys
from cryptography.hazmat.primitives import padding
from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
def key(password):
    return hashlib.pbkdf2_hmac("sha1", password, b"saltysalt", 1, 16)
old, new, iv = key(os.environ["SLACK_SAFE_STORAGE"].encode()), key(b"peanuts"), b" " * 16
s = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
d = sqlite3.connect(sys.argv[2])
s.backup(d)
s.close()
rows = d.execute("select rowid, encrypted_value from cookies where substr(encrypted_value, 1, 3) = ?", (b"v11",)).fetchall()
for rowid, value in rows:
    c = Cipher(algorithms.AES(old), modes.CBC(iv)).decryptor()
    u = padding.PKCS7(128).unpadder()
    plain = u.update(c.update(value[3:]) + c.finalize()) + u.finalize()
    p = padding.PKCS7(128).padder()
    e = Cipher(algorithms.AES(new), modes.CBC(iv)).encryptor()
    d.execute("update cookies set encrypted_value = ? where rowid = ?",
              (b"v10" + e.update(p.update(plain) + p.finalize()) + e.finalize(), rowid))
d.commit()
d.close()
print(f"slack: re-encrypted {len(rows)} cookies for the basic password store")' "$SOURCE/Cookies" "$tmp/Cookies"
        live_tar -c -C "$SOURCE" "${excludes[@]}" . \
            | in_volume "frshty-$key-home" "$HOME" 0 'rm -rf "$1" && mkdir -p "$1" && tar -x -C "$1" && chown -R 1000:1000 "$1"' "$profile"
        tar -c -C "$tmp" Cookies | in_volume "frshty-$key-home" "$HOME" 0 'tar -x -C "$1" && chown -R 1000:1000 "$1"' "$profile"
    fi
    in_volume "frshty-$key-home" "$HOME" 0 'install -d -o 1000 -g 1000 "$1" "$2" "$3" "$4"' \
        "$HOME/.frshty-containers/$key" "$state" "$state/slack-xvfb" "$profile" < /dev/null
    remote docker run -d --restart unless-stopped --name "$container" --network host --init \
        --label "frshty.instance=$key" --label "frshty.display=$display" --user 1000:1000 \
        -v "frshty-$key-home:$HOME" -e "HOME=$HOME" --shm-size 2g \
        -v "$SLACK_INT_HOST/mitmproxy/mitmproxy-ca-cert.pem:/etc/slack-capture-ca.pem:ro" \
        --tmpfs /tmp:rw,exec,nosuid,nodev,size=1g,mode=1777 --entrypoint sh "$SLACK_IMAGE" -c "$XVFB_SH"'
nss="$HOME/.pki/nssdb"
mkdir -p "$nss"
[ -f "$nss/cert9.db" ] || certutil -N -d "sql:$nss" --empty-password
certutil -D -d "sql:$nss" -n slack-capture 2>/dev/null || true
certutil -A -d "sql:$nss" -n slack-capture -t C,, -i /etc/slack-capture-ca.pem
rm -f "$HOME/.config/Slack"/Singleton*
DISPLAY=":$display" XAUTHORITY="$auth" exec /usr/lib/slack/slack --no-sandbox --password-store=basic \
    --proxy-server="http://127.0.0.1:$3"' \
        sh "$state/slack-xvfb" "$display" "$CAPTURE_PORT" < /dev/null
}

cutover() {
    local key=$1 local_cfg="$ROOT/$1/config/$1.toml"
    [ -f "$local_cfg" ] || { echo "cutover: $local_cfg does not exist" >&2; exit 1; }
    [ -z "$(toml_list "$local_cfg" container.devices)" ] \
        || { echo "cutover: $local_cfg names [container] devices, and the server passes no device" >&2; exit 1; }
    (seed "$key")
    (workspace "$key")
    python3 "$REPO/scripts/instance.py" down "$local_cfg"
    (seed "$key")
    (ACTIVE=1 run "$key")
    echo "cutover: $key runs on $SERVER and no longer on this machine"
}

view() {
    local key=$1 display vnc tunnel
    display=$(remote docker inspect --format '{{index .Config.Labels "frshty.display"}}' "frshty-$key-browser" < /dev/null)
    [[ $display =~ ^[0-9]+$ ]] || { echo "view: frshty-$key-browser has no display label; rerun browser" >&2; exit 1; }
    vnc=$((5900 + display))
    ssh -N -o BatchMode=yes -o ExitOnForwardFailure=yes -L "127.0.0.1:$vnc:127.0.0.1:$vnc" "$SERVER" < /dev/null &
    tunnel=$!
    trap "kill $tunnel 2>/dev/null || true" EXIT
    local i=0
    until (exec 3<>"/dev/tcp/127.0.0.1/$vnc") 2>/dev/null; do
        kill -0 "$tunnel" 2>/dev/null || { echo "view: the ssh tunnel to port $vnc exited" >&2; exit 1; }
        i=$((i+1)); [ $i -lt 40 ] || { echo "view: port $vnc did not open" >&2; exit 1; }; sleep 0.5
    done
    vncviewer "127.0.0.1::$vnc"
}

case "${2:-}" in
    *[!a-z0-9_-]*) echo "the instance key takes a-z, 0-9, _ and -" >&2; exit 2 ;;
esac
case "${1:-}" in
    build) build ;;
    seed) seed "${2:?key}" ;;
    config) config_volume "${2:?key}" "${3:?config file}" && write_env "$2" "$3" ;;
    workspace) workspace "${2:?key}" ;;
    run) run "${2:?key}" ;;
    front) front ;;
    tunnel) tunnel "${2:?name}" "${3:?port}" "${4:?target host:port}" ;;
    browser) [ $# -ge 6 ] || { echo "browser: give <key> <display> <cdp port> <profile> <url>..." >&2; exit 2; }
             browser "${@:2}" ;;
    slack) slack "${2:?key}" "${3:?display}" ;;
    view) view "${2:?key}" ;;
    cutover) cutover "${2:?key}" ;;
    *) echo "usage: SERVER=root@host $0 build|seed <key>|config <key> <file>|workspace <key>|run <key>|front|tunnel <name> <port> <host:port>|browser <key> <display> <port> <profile> <url>...|slack <key> <display>|view <key>|cutover <key>" >&2; exit 2 ;;
esac
