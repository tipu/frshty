#!/usr/bin/env python3
"""Run one frshty instance in its own container.

    scripts/instance.py build
    scripts/instance.py check config/frshty.toml
    scripts/instance.py up    config/frshty.toml
    scripts/instance.py down  config/frshty.toml
    scripts/instance.py ensure
    scripts/instance.py logs  config/frshty.toml
    scripts/instance.py gvoice-login config/personal.toml
    scripts/instance.py reload
    scripts/instance.py deploy
    scripts/instance.py gateway-up --port 7130
    scripts/instance.py gateway-down

Every instance runs the same image. The container sees its own workspace at
the host path the config names, the model CLI logins, and one directory of its
own on the host, ~/.frshty-containers/<key>/. Its state/ is mounted at the
same path and named by FRSHTY_ROOT, so every worktree the container registers
in a shared repository names a path the host sees too. Its ssh/ is mounted at
~/.ssh. Its totp/, when present, is mounted read-only at ~/.totp for the
totp command; it holds only the TOTP secrets of that instance's accounts.
Its secrets/ is created at `up` and mounted read-only at ~/.secrets for the
secret command, so a secret added later shows without a new container. It
holds one file per secret of that instance, named by the secret, so an agent
reads a password there instead of asking the operator.
Its aws/, when present, is mounted at ~/.aws; it holds only the AWS profiles
of that instance.
An instance whose [slack] block names a workspace sees the slack_int checkout
as a tmpfs that holds send.py, resolve_user.py and a tokens.json with the
token of that workspace and of every workspace its [slack] block lists,
copied to ~/.frshty-containers/<key>/slack/ at `up`. An instance without
[slack] workspace that lists workspaces gets their tokens in the same file. Its own capture directory, from slack.messages_dir, lies inside it. An
instance with no workspace whose mount covers the checkout, such as
~/Documents/dev, sees a tmpfs there too, with every entry of the checkout but
the token files, .env and messages/, and an empty tokens.json. messages/ goes
because each raw capture log repeats its workspace's token in every WebSocket
URL. Every entry of a view is
read-only. Re-run `up` when the Slack token of the workspace changes.
The container never sees the host's ~/.ssh, ~/.frshty, or another
instance's workspace or state.

Every instance container gets the host's Docker socket, because the proof
steps run `docker exec`, `docker logs` and `docker compose`. The socket gives
root on the host. ~/.frshty-containers/<key>/ssh/hosts.conf, when present,
adds ssh hosts such as a Mac or Windows box the proof reaches over ssh.

The container runs the code of the main checkout of this repository, mounted
read-only at /app, not the copy baked into the image. `reload` sends SIGHUP
to every instance container, and each restarts frshty.py on the new code while
the tmux sessions of its running agents live on.

A container that scripts/server_host.sh made has no /app mount and runs the
code of its image. `deploy` covers both kinds. It rebuilds the image when a
file in CONTAINER_FILES changed, and also after each commit when a container
runs the code of its image. It then replaces each container made from an older
version of those files. In every other container it first copies the committed
code into /app when nothing is mounted there, and then reloads it. frshty.py
resumes the open agent sessions of a container that was replaced.

`down` writes the marker file ~/.frshty-containers/<key>/down, and `up`
removes it. `ensure` runs `up` for each ~/.frshty-containers/*/config/*.toml
whose container does not exist, unless its instance holds that marker. A
container that exists in any state, running or exited, stays as it is.
`docker rm` deletes a container, so its restart policy cannot bring it back;
the frshty-ensure systemd timer runs `ensure` every minute for that case.
Each recreation prints one line and writes one container_recreated event to
the instance's feed.

The container reads its config from ~/.frshty-containers/<key>/config/<key>.toml
and the instance list from ~/.frshty-containers/peers.toml. Both paths outlive
every checkout and worktree. `up` and `check` copy the config they are given to
that path, and refuse when a different file is already there.

The gvoice CLI keeps its Google Voice session in a Chrome profile at
state/gvoice/, named by GVOICE_PROFILE_DIR, or at direct_inbox.gvoice_profile_dir
when the config sets it, which must lie inside state/. `gvoice-login` opens
Google Voice on that profile, in a throwaway container of the same image.
Google refuses a sign-in from a browser that reports automation, as the one
`gvoice login` opens does. Google also drops a session that a differently
launched Chrome made, as plain Chrome does. So `gvoice-login` launches Chrome
through gvoice's own Playwright, without the automation flag and marker. The
Chrome window opens on the host display named by DISPLAY and XAUTHORITY. Close
it when the sign-in is done.

On a macOS host the SQLite database lives on the Docker volume frshty-<key>-db,
not in state/. File locks do not hold across processes on a macOS bind mount,
so a hook process could truncate the WAL index under frshty.py and kill it with
SIGBUS. `up` copies an existing state/frshty.db into the volume once and
renames the original to frshty.db.pre-volume.

An optional [container] block in the instance config tunes the container:

    [container]
    port = 7131          # listen port on the host network; default job.port
    workers = 3          # FRSHTY_WORKER_COUNT
    llm = 9              # FRSHTY_MAX_CONCURRENT_LLM
    memory = "32g"       # RAM cap for the whole container, swap included
    mounts = ["~/Documents/dev/slack_int"]   # extra host paths, same path inside
    seed = ["~/.gitconfig-quartz"]            # extra host files copied into ~
    devices = ["/dev/kvm"]                   # host devices passed through
    env_file = "~/.frshty-containers/apexco.env"  # extra variables, e.g. BILLCOM_*
    slack_int = "~/slack_int"                # slack_int checkout; default ~/Documents/dev/slack_int
"""
import argparse
import fcntl
import json
import os
import platform
import sqlite3
import subprocess
import sys
import tempfile
import time
import tomllib
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

import core.git_util as git_util  # noqa: E402  (needs the path above)
import core.drain as drain  # noqa: E402
IMAGE = "frshty-instance:latest"
CONTAINER_FILES = ["Dockerfile", "scripts/container_boot.py", "core/drain.py"]
CONTAINER_LABEL = "frshty.container"
COMMIT_LABEL = "frshty.commit"
REPLACED = "-replaced"
BOOT_SECONDS = 180
SETTLE_SECONDS = 20
APP = "/app/frshty.py"
GATEWAY_APP = "/app/gateway.py"
GATEWAY = "gateway"
LEGACY_GATEWAY = "frshty-gateway"
HOME = Path.home()
CONTAINERS_ROOT = Path(os.environ.get("FRSHTY_CONTAINERS") or HOME / ".frshty-containers")
SEED_DIR = "/run/frshty/seed"
MODEL_DIRS = [".claude", ".codex", ".gemini"]
OPENCODE_DIRS = [".config/opencode", ".local/share/opencode"]
SEED_FILES = [".claude.json", ".gitconfig"]
DOCKER_SOCKET = Path("/var/run/docker.sock")
PEERS = CONTAINERS_ROOT / "peers.toml"
DOWN_MARKER = "down"
GVOICE_PROFILE = "gvoice"
GVOICE_URL = "https://voice.google.com/u/0/messages"
GVOICE_DIR = "/usr/lib/node_modules/google-voice-cli"
GVOICE_LOGIN_JS = f"""
import {{ chromium }} from "playwright-core";
const context = await chromium.launchPersistentContext(process.env.GVOICE_PROFILE_DIR, {{
  channel: process.env.GVOICE_CHROME_CHANNEL || "chrome",
  headless: false,
  viewport: {{ width: 1280, height: 900 }},
  ignoreDefaultArgs: ["--enable-automation"],
  args: ["--disable-blink-features=AutomationControlled"],
}});
const page = context.pages()[0] || await context.newPage();
await page.goto("{GVOICE_URL}", {{ waitUntil: "domcontentloaded" }});
console.log("Sign in to Google Voice, wait for the inbox, then close the window.");
await context.waitForEvent("close", {{ timeout: 0 }});
"""
X11_SOCKETS = Path("/tmp/.X11-unix")
DB_DIR = "/var/lib/frshty"
MEMORY = "32g"
DB_COPY = """
import os, sqlite3, sys
src, dst = sys.argv[1], sys.argv[2]
if os.path.exists(dst):
    sys.exit(f"{dst} already exists in the volume")
part = dst + ".part"
for name in (part, part + "-journal", part + "-wal", part + "-shm"):
    if os.path.exists(name):
        os.remove(name)
s = sqlite3.connect(src)
d = sqlite3.connect(part)
s.backup(d)
check = d.execute("PRAGMA quick_check").fetchone()[0]
d.close()
s.close()
if check != "ok":
    sys.exit(f"quick_check failed: {check}")
os.replace(part, dst)
"""
PRUNE_CODE = """
import os, sys
keep = set(sys.stdin.read().split("\\0"))
for base, dirs, files in os.walk("/app"):
    if base == "/app":
        dirs[:] = [d for d in dirs if d != "config"]
    links = [d for d in dirs if os.path.islink(os.path.join(base, d))]
    for name in files + links:
        path = os.path.join(base, name)
        if os.path.relpath(path, "/app") not in keep:
            os.remove(path)
"""
SLACK_INT = "~/Documents/dev/slack_int"
SLACK_INT_CODE = ["send.py", "resolve_user.py"]
SLACK_INT_HIDDEN = [".env", "messages"]
TMP_MOUNT = "/tmp:rw,exec,nosuid,nodev,size=8g,mode=1777"


def _expand(path: str) -> Path:
    return Path(os.path.abspath(os.path.expanduser(str(path))))


def code_dir() -> Path:
    """The main checkout of this repository. A worktree is purged when its
    task ages out, so a container never runs code from one."""
    r = git_util.run_git_status(REPO, ["rev-parse", "--path-format=absolute", "--git-common-dir"])
    if r.returncode != 0:
        return REPO
    return Path(r.stdout.strip()).parent


def code_args() -> list[str]:
    """Mount the code read-only at /app. The checkout's own config/ and .env
    hold every instance's secrets, so a tmpfs hides the first and /dev/null
    the second."""
    code = code_dir()
    args = ["-v", f"{code}:/app:ro", "--mount", "type=tmpfs,destination=/app/config",
            "-e", f"FRSHTY_CODE_DIR={code}"]
    if (code / ".env").exists():
        args += ["-v", "/dev/null:/app/.env:ro"]
    return args


def hook_dir() -> str:
    """The checkout the operator's Claude hooks call work_hook.py from.
    ~/.claude is shared with every container, so that path has to exist in
    each of them, and the image links it to its own copy of frshty."""
    try:
        settings = json.loads((HOME / ".claude" / "settings.json").read_text())
    except (OSError, ValueError):
        return str(REPO)
    for entries in (settings.get("hooks") or {}).values():
        for entry in entries:
            for hook in entry.get("hooks") or []:
                for word in str(hook.get("command", "")).split():
                    if word.endswith("/scripts/work_hook.py"):
                        return str(Path(word).parent.parent)
    return str(REPO)


def load(config_path: str) -> dict:
    with open(config_path, "rb") as f:
        return tomllib.load(f)


def container_name(config: dict) -> str:
    return f"frshty-{config['job']['key']}"


def gh_token(config: dict) -> str:
    if config["job"].get("platform") != "github":
        return ""
    account = (config.get("github") or {}).get("account", "")
    cmd = ["gh", "auth", "token"] + (["--user", account] if account else [])
    r = subprocess.run(cmd, capture_output=True, text=True)
    if r.returncode != 0 or not r.stdout.strip():
        raise SystemExit(f"gh has no token for account {account!r}: {r.stderr.strip()}")
    return r.stdout.strip()


def write_env_file(root: Path, config: dict) -> Path:
    path = root / "env"
    token = gh_token(config)
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        if token:
            f.write(f"GH_TOKEN={token}\n")
    os.chmod(path, 0o600)
    return path


def install_config(config_path: Path, root: Path, key: str) -> Path:
    """Copy the config to its stable path and return that path. The
    instance edits its own config from the web UI, so a copy that already
    differs from `config_path` is never overwritten."""
    target = root / "config" / f"{key}.toml"
    if config_path.resolve() == target.resolve():
        return target
    data = config_path.read_bytes()
    if target.exists():
        if target.read_bytes() != data:
            raise SystemExit(f"{key}: {target} differs from {config_path}; "
                             f"pass {target} or remove it first")
        return target
    target.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "wb") as f:
        f.write(data)
    return target


def slack_int_dir(config: dict) -> Path:
    return _expand((config.get("container") or {}).get("slack_int") or SLACK_INT)


def slack_workspace(config: dict) -> str:
    return str((config.get("slack") or {}).get("workspace") or "")


def slack_listed_workspaces(config: dict) -> list[str]:
    """The workspaces of [[slack.workspaces]] and [slack] client_workspaces."""
    slack = config.get("slack") or {}
    names = [str(entry.get("workspace") or "") for entry in slack.get("workspaces") or []]
    names += [str(name) for name in slack.get("client_workspaces") or []]
    return [name for name in dict.fromkeys(names) if name and name != slack_workspace(config)]


def write_slack_tokens(config: dict, root: Path) -> None:
    """Copy the tokens of the instance's own Slack workspaces out of the
    slack_int tokens.json into slack/tokens.json: [slack] workspace, every
    [[slack.workspaces]] entry and every [slack] client_workspaces name. A
    missing token for [slack] workspace is fatal; a missing token for a listed
    workspace is reported and skipped. An instance that names no workspace
    gets an empty one."""
    key = config["job"]["key"]
    slack = slack_int_dir(config)
    if not slack.is_dir():
        return
    workspace = slack_workspace(config)
    listed = slack_listed_workspaces(config)
    mine = {}
    if workspace or listed:
        try:
            tokens = json.loads((slack / "tokens.json").read_text())
        except (OSError, ValueError) as e:
            raise SystemExit(f"{key}: cannot read {slack / 'tokens.json'}: {e}")
        if workspace and workspace not in tokens:
            raise SystemExit(f"{key}: {slack / 'tokens.json'} has no token for workspace {workspace!r}")
        if workspace:
            mine[workspace] = tokens[workspace]
        for name in listed:
            if name in tokens:
                mine[name] = tokens[name]
            else:
                print(f"{key}: {slack / 'tokens.json'} has no token for workspace {name!r}",
                      file=sys.stderr)
    (root / "slack").mkdir(exist_ok=True)
    (root / "slack").chmod(0o700)
    path = root / "slack" / "tokens.json"
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(mine, f)
    os.chmod(path, 0o600)


def slack_int_views(config: dict, binds: list[tuple[str, str, bool]]) -> list[str]:
    """The container paths where a tmpfs stands in for the slack_int
    checkout: the checkout path for an instance with a workspace or a listed
    workspace, and the place of the checkout inside every bind that covers it, such as
    ~/Documents/dev. Symlinks are resolved, so an alias of a parent counts."""
    key = config["job"]["key"]
    slack = slack_int_dir(config)
    if not slack.is_dir():
        return []
    real = slack.resolve()
    views = [str(slack)] if slack_workspace(config) or slack_listed_workspaces(config) else []
    for host, inside, _ in binds:
        source = Path(host).resolve()
        if source == real:
            raise SystemExit(f"{key}: [container] mounts names {slack}; the instance sees it "
                             f"through its own view, so set [slack] workspace or mount a parent")
        if real.is_relative_to(source):
            views.append(str(Path(inside) / real.relative_to(source)))
    return list(dict.fromkeys(views))


def slack_int_mounts(config: dict, root: Path,
                     binds: list[tuple[str, str, bool]]) -> list[tuple[str, str, bool]]:
    """The read-only bind mounts inside each slack_int view. With a workspace,
    a view holds the code and the instance's tokens.json. Without one, it
    holds every entry of the checkout but the token files and SLACK_INT_HIDDEN,
    and the instance's empty tokens.json. A tmpfs carries the view, because the host
    rewrites tokens.json by rename, and a rename detaches a bind over that one
    file. Read-only, because every other instance runs the same code with its
    own token."""
    slack = slack_int_dir(config)
    if not slack.is_dir():
        return []
    if slack_workspace(config):
        names = [name for name in SLACK_INT_CODE if (slack / name).is_file()]
    else:
        names = sorted(p.name for p in slack.iterdir()
                       if p.name not in SLACK_INT_HIDDEN and not p.name.startswith("tokens.json"))
    out = []
    for view in slack_int_views(config, binds):
        out += [(str(slack / name), str(Path(view) / name), True) for name in names]
        out.append((str(root / "slack" / "tokens.json"), str(Path(view) / "tokens.json"), True))
    return out


def claude_config_dir(config: dict) -> Path | None:
    """The claude configuration directory the instance runs with, None when it
    runs the operator's default account."""
    claude_dir = ((config.get("llm") or {}).get("claude") or {}).get("config_dir")
    return _expand(claude_dir) if claude_dir else None


def mounts(config: dict, config_path: Path, root: Path) -> list[tuple[str, str, bool]]:
    """(host path, container path, read only) for every bind mount."""
    key = config["job"]["key"]
    box = config.get("container") or {}
    out = [(str(root / "state"), str(root / "state"), False),
           (str(root / "ssh"), str(HOME / ".ssh"), False),
           (str(config_path), f"/app/config/{key}.toml", False)]
    if (root / "totp").is_dir():
        out.append((str(root / "totp"), str(HOME / ".totp"), True))
    (root / "secrets").mkdir(mode=0o700, exist_ok=True)
    out.append((str(root / "secrets"), str(HOME / ".secrets"), True))
    if (root / "aws").is_dir():
        out.append((str(root / "aws"), str(HOME / ".aws"), False))
    workspace = _expand(config["workspace"]["root"])
    out.append((str(workspace), str(workspace), False))
    for name in MODEL_DIRS:
        if (HOME / name).is_dir():
            out.append((str(HOME / name), str(HOME / name), False))
    agy = HOME / ".local" / "bin" / "agy"
    if platform.system() == "Linux" and agy.is_file():
        out.append((str(agy), "/usr/local/bin/agy", True))
    opencode = HOME / ".opencode" / "bin" / "opencode"
    if opencode.is_file():
        out.append((str(opencode), "/usr/local/bin/opencode", True))
        for name in OPENCODE_DIRS:
            if (HOME / name).is_dir():
                out.append((str(HOME / name), str(HOME / name), False))
    if PEERS.is_file():
        out.append((str(PEERS), "/app/config/peers.toml", True))
    claude_dir = claude_config_dir(config)
    if claude_dir:
        out.append((str(claude_dir), str(claude_dir), False))
    slack_cfg = config.get("slack") or {}
    if (config.get("features") or {}).get("slack"):
        for entry in [slack_cfg] + list(slack_cfg.get("workspaces") or []):
            slack_dir = entry.get("messages_dir")
            if slack_dir:
                out.append((str(_expand(slack_dir)), str(_expand(slack_dir)), False))
    for extra in box.get("mounts") or []:
        out.append((str(_expand(extra)), str(_expand(extra)), False))
    for name in SEED_FILES + list(box.get("seed") or []):
        src = _expand(HOME / name if not str(name).startswith(("~", "/")) else name)
        if src.is_file():
            out.append((str(src), f"{SEED_DIR}/{src.name}", True))
    out += slack_int_mounts(config, root, out)
    for host, _, _ in out:
        if not Path(host).exists():
            raise SystemExit(f"{key}: mount source {host} does not exist")
    return out


def db_volume(config: dict) -> str | None:
    """The Docker volume that holds the database, or None when the database
    stays in state/. Only a macOS host needs one."""
    if platform.system() != "Darwin":
        return None
    return f"{container_name(config)}-db"


def prepare_db_volume(config: dict, root: Path, move: bool) -> None:
    """Create the volume and give it to the container user. With `move`, also
    move an existing state/frshty.db into it. Move only while no container of
    this instance runs, because the copy needs the database at rest."""
    volume = db_volume(config)
    if not volume:
        return
    subprocess.run(["docker", "volume", "create", volume], check=True, capture_output=True)
    subprocess.run(["docker", "run", "--rm", "--user", "0", "--entrypoint", "chown",
                    "-v", f"{volume}:{DB_DIR}", IMAGE,
                    f"{os.getuid()}:{os.getgid()}", DB_DIR], check=True, capture_output=True)
    legacy = root / "state" / "frshty.db"
    if not move or not legacy.exists():
        return
    r = subprocess.run(["docker", "run", "--rm", "--entrypoint", "python",
                        "-v", f"{volume}:{DB_DIR}", "-v", f"{root / 'state'}:/src",
                        IMAGE, "-c", DB_COPY, "/src/frshty.db", f"{DB_DIR}/frshty.db"],
                       capture_output=True, text=True, check=False)
    if r.returncode != 0:
        raise SystemExit(f"{config['job']['key']}: copy of {legacy} into volume {volume} "
                         f"failed: {r.stderr.strip()}")
    for suffix in ("", "-wal", "-shm"):
        old = root / "state" / f"frshty.db{suffix}"
        if old.exists():
            old.rename(root / "state" / f"frshty.db.pre-volume{suffix}")


def docker_socket_gid() -> str:
    """The group of the Docker socket as a container sees it. On Linux it is
    the host group. Docker Desktop on macOS shows the host user's group on the
    host but root's group inside the container."""
    r = subprocess.run(["docker", "run", "--rm", "--entrypoint", "stat",
                        "-v", f"{DOCKER_SOCKET}:{DOCKER_SOCKET}", IMAGE,
                        "-c", "%g", str(DOCKER_SOCKET)],
                       capture_output=True, text=True, check=False)
    if r.returncode != 0 or not r.stdout.strip().isdigit():
        raise SystemExit(f"stat of {DOCKER_SOCKET} inside {IMAGE} failed: "
                         f"{(r.stderr or r.stdout).strip()}")
    return r.stdout.strip()


def gvoice_channel(config: dict) -> str:
    """The browser gvoice launches. The image installs Google Chrome only on
    amd64, so another architecture falls back to Playwright's Chromium."""
    configured = (config.get("direct_inbox") or {}).get("gvoice_chrome_channel")
    if configured:
        return str(configured)
    return "chrome" if platform.machine().lower() in ("x86_64", "amd64") else "chromium"


def run_args(config: dict, config_path: Path, check: bool) -> list[str]:
    key = config["job"]["key"]
    box = config.get("container") or {}
    root = CONTAINERS_ROOT / key
    for sub in ("state", "ssh"):
        (root / sub).mkdir(parents=True, exist_ok=True)
    (root / "ssh").chmod(0o700)
    config_path = install_config(config_path, root, key)
    env_file = write_env_file(root, config)
    write_slack_tokens(config, root)
    port = int(box.get("port") or config["job"]["port"])
    memory = str(box.get("memory") or MEMORY)
    volume = db_volume(config)
    if check and (root / "state" / "frshty.db").exists():
        volume = None
    db_file = f"{DB_DIR}/frshty.db" if volume else str(root / "state" / "frshty.db")
    args = ["docker", "run", "--network", "host", "--init",
            "--label", f"frshty.instance={key}",
            "--env-file", str(env_file),
            "-e", f"HOME={HOME}",
            "-e", f"FRSHTY_ROOT={root / 'state'}",
            "-e", f"FRSHTY_DB={db_file}",
            "-e", f"FRSHTY_BOARD_FILE={root / 'state' / 'board.json'}",
            "-e", f"FRSHTY_BOARD_INSTANCE={key}",
            "-e", f"FRSHTY_PEER_SELF={key}",
            "-e", f"FRSHTY_TIMEZONE={os.environ.get('FRSHTY_TIMEZONE', 'America/Los_Angeles')}",
            "-e", f"FRSHTY_WORKER_COUNT={int(box.get('workers') or 3)}",
            "-e", f"FRSHTY_MAX_CONCURRENT_LLM={int(box.get('llm') or 9)}",
            "-e", f"GVOICE_PROFILE_DIR={root / 'state' / GVOICE_PROFILE}",
            "-e", f"GVOICE_CHROME_CHANNEL={gvoice_channel(config)}",
            "--memory", memory, "--memory-swap", memory,
            "--tmpfs", TMP_MOUNT]
    cdp_url = (config.get("direct_inbox") or {}).get("gvoice_cdp_url")
    if cdp_url:
        args += ["-e", f"GVOICE_CDP_URL={cdp_url}"]
    if claude_config_dir(config):
        args += ["-e", f"FRSHTY_CLAUDE_CONFIG_DIR={claude_config_dir(config)}"]
    if box.get("env_file"):
        args += ["--env-file", str(_expand(box["env_file"]))]
    if DOCKER_SOCKET.exists():
        args += ["-v", f"{DOCKER_SOCKET}:{DOCKER_SOCKET}",
                 "--group-add", docker_socket_gid()]
    for device in box.get("devices") or []:
        if not Path(device).exists():
            raise SystemExit(f"{key}: device {device} does not exist")
        args += ["--device", device, "--group-add", str(Path(device).stat().st_gid)]
    if volume:
        args += ["-v", f"{volume}:{DB_DIR}"]
    args += code_args()
    binds = mounts(config, config_path, root)
    for view in slack_int_views(config, binds):
        args += ["--mount", f"type=tmpfs,destination={view}"]
    for host, inside, ro in binds:
        args += ["-v", f"{host}:{inside}" + (":ro" if ro else "")]
    if check:
        args += ["--rm", "--name", f"{container_name(config)}-check", IMAGE,
                 f"/app/config/{key}.toml", "--check"]
    else:
        args += ["-d", "--restart", "unless-stopped", "--name", container_name(config), IMAGE,
                 f"/app/config/{key}.toml", "--port", str(port)]
    return args


def gvoice_login_args(config: dict) -> list[str]:
    """A throwaway container that opens Google Voice on the instance's gvoice
    profile, launched the way gvoice launches it, on the host display."""
    state = CONTAINERS_ROOT / config["job"]["key"] / "state"
    settings = config.get("direct_inbox") or {}
    configured = settings.get("gvoice_profile_dir")
    profile = _expand(configured) if configured else state / GVOICE_PROFILE
    if not profile.is_relative_to(state):
        raise SystemExit(f"gvoice-login: {profile} is outside {state}, which the instance does not mount")
    display = os.environ.get("DISPLAY")
    if not display:
        raise SystemExit("gvoice-login: DISPLAY is not set; run it from the desktop session")
    xauth = Path(os.environ.get("XAUTHORITY") or HOME / ".Xauthority")
    for path in (state, xauth, X11_SOCKETS):
        if not path.exists():
            raise SystemExit(f"gvoice-login: {path} does not exist")
    profile.mkdir(parents=True, exist_ok=True)
    return ["docker", "run", "--rm", "-it", "--network", "host", "--init",
            "--shm-size", "1g",
            "-e", f"HOME={HOME}",
            "-e", f"DISPLAY={display}",
            "-e", "XAUTHORITY=/run/frshty/xauthority",
            "-v", f"{X11_SOCKETS}:{X11_SOCKETS}:ro",
            "-v", f"{xauth}:/run/frshty/xauthority:ro",
            "-e", f"GVOICE_PROFILE_DIR={profile}",
            "-e", f"GVOICE_CHROME_CHANNEL={gvoice_channel(config)}",
            "-v", f"{profile}:{profile}",
            "-w", GVOICE_DIR,
            "--entrypoint", "node", IMAGE, "--input-type=module", "-e", GVOICE_LOGIN_JS]


def head_commit() -> str:
    return git_util.run_git(REPO, ["rev-parse", "HEAD"]).stdout.strip()


def container_version() -> str:
    """The committed version of the files a running container cannot reload."""
    blobs = git_util.run_git(REPO, ["rev-parse", *[f"HEAD:{path}" for path in CONTAINER_FILES]]).stdout
    return "-".join(blob[:12] for blob in blobs.split())


def build() -> int:
    """Build the image from the committed HEAD of this checkout. The shared
    checkout holds other agents' uncommitted edits, and none of them may
    reach the image."""
    cmd = ["docker", "build", "-t", IMAGE,
           "--build-arg", f"HOST_UID={os.getuid()}",
           "--build-arg", f"HOST_GID={os.getgid()}",
           "--build-arg", f"HOST_HOME={HOME}",
           "--build-arg", f"HOOK_DIR={hook_dir()}",
           "--label", f"{CONTAINER_LABEL}={container_version()}",
           "--label", f"{COMMIT_LABEL}={head_commit()}",
           "-"]
    with tempfile.TemporaryDirectory() as tmp:
        tar = Path(tmp) / "context.tar"
        git_util.run_git(REPO, ["archive", "--format=tar", "-o", str(tar), "HEAD"], timeout=600)
        with open(tar, "rb") as context:
            return subprocess.run(cmd, stdin=context).returncode


def gateway_args(port: int) -> list[str]:
    """The gateway container: no workspace, no credentials, no key. It sees
    only the peers file that names the instances it forwards to."""
    if not PEERS.is_file():
        raise SystemExit(f"{PEERS} does not exist; list the instance containers in it first")
    return ["docker", "run", "-d", "--restart", "unless-stopped", "--name", GATEWAY,
            "--network", "host", "--init", "--entrypoint", "python", *code_args(),
            "-v", f"{PEERS}:/app/config/peers.toml:ro",
            IMAGE, "/app/gateway.py", "--port", str(port)]


def container_id(name: str) -> str:
    return subprocess.run(["docker", "ps", "-aq", "--filter", f"name=^{name}$"],
                          capture_output=True, text=True, check=True).stdout.strip()


def instance_containers() -> list[str]:
    """The running containers that run frshty.py. A sidecar such as
    <key>-browser carries the same label under another name."""
    r = subprocess.run(["docker", "ps", "--filter", "label=frshty.instance",
                        "--format", '{{.Names}}\t{{.Label "frshty.instance"}}'],
                       capture_output=True, text=True, check=True)
    rows = [line.split("\t") for line in r.stdout.splitlines()]
    return sorted(name for name, key in rows if name == f"frshty-{key}")


def app_pid(name: str, program: str = APP) -> str:
    r = subprocess.run(["docker", "exec", name, "pgrep", "-o", "-f", program],
                       capture_output=True, text=True)
    return r.stdout.strip()


def inspect(ref: str) -> dict:
    r = subprocess.run(["docker", "inspect", ref], capture_output=True, text=True)
    return json.loads(r.stdout)[0] if r.returncode == 0 else {}


def label(ref: str, name: str) -> str:
    return ((inspect(ref).get("Config") or {}).get("Labels") or {}).get(name, "")


def runs_image_code(name: str) -> bool:
    """True when nothing is mounted at /app, so the container runs the code
    of its image."""
    return all(m["Destination"] != "/app" for m in inspect(name)["Mounts"])


def copy_code(name: str) -> None:
    """Put the committed HEAD into /app of a running container and remove the
    files HEAD no longer has. tar replaces each file by a new one, so a script
    that runs keeps its old text. /app/config belongs to the instance."""
    with tempfile.TemporaryDirectory() as tmp:
        tar = Path(tmp) / "code.tar"
        git_util.run_git(REPO, ["archive", "--format=tar", "-o", str(tar), "HEAD", "--",
                                ".", ":(exclude)config"], timeout=600)
        with open(tar, "rb") as code:
            subprocess.run(["docker", "exec", "-i", "-u", "0", name, "tar", "-x", "-C", "/app",
                            "--no-same-owner"], stdin=code, check=True)
    files = git_util.run_git(REPO, ["ls-tree", "-r", "-z", "--name-only", "HEAD"]).stdout
    subprocess.run(["docker", "exec", "-i", "-u", "0", name, "python", "-c", PRUNE_CODE],
                   input=files, text=True, check=True)


def clone_args(name: str) -> list[str]:
    """The docker run command that makes the same container from IMAGE."""
    box = inspect(name)
    config, host = box["Config"], box["HostConfig"]
    old = inspect(box["Image"]).get("Config") or {}
    old_labels = old.get("Labels") or {}
    args = ["docker", "run", "-d", "--name", name, "--network", host["NetworkMode"],
            "--restart", host["RestartPolicy"]["Name"]]
    if host.get("Init"):
        args.append("--init")
    if host.get("Memory"):
        args += ["--memory", str(host["Memory"]), "--memory-swap", str(host["MemorySwap"])]
    for gid in host.get("GroupAdd") or []:
        args += ["--group-add", gid]
    for path, opts in (host.get("Tmpfs") or {}).items():
        args += ["--tmpfs", f"{path}:{opts}" if opts else path]
    for device in host.get("Devices") or []:
        args += ["--device", f"{device['PathOnHost']}:{device['PathInContainer']}"]
    for key, value in (config.get("Labels") or {}).items():
        if key not in old_labels:
            args += ["--label", f"{key}={value}"]
    for env in config.get("Env") or []:
        if env not in (old.get("Env") or []):
            args += ["-e", env]
    for bind in host.get("Binds") or []:
        args += ["-v", bind]
    entry = config.get("Entrypoint") or []
    if entry == (old.get("Entrypoint") or []):
        entry = []
    if entry:
        args += ["--entrypoint", entry[0]]
    return args + [IMAGE, *entry[1:], *(config.get("Cmd") or [])]


def wait_for_app(name: str, old: str, timeout: float, program: str = APP) -> str:
    """The pid of a `program` process other than `old`, "" when none starts."""
    deadline = time.monotonic() + timeout
    while True:
        pid = app_pid(name, program)
        if pid and pid != old:
            return pid
        if time.monotonic() > deadline:
            return ""
        time.sleep(1)


def restore_replaced() -> None:
    """Finish a replacement that was cut off: remove the old container when
    the new one runs its program, and start the old one again when not."""
    r = subprocess.run(["docker", "ps", "-a", "--format", '{{.Names}}\t{{.Label "frshty.instance"}}'],
                       capture_output=True, text=True, check=True)
    names = dict(line.split("\t") for line in r.stdout.splitlines())
    for old, key in sorted(names.items()):
        name = f"frshty-{key}" if key else GATEWAY
        if old != name + REPLACED:
            continue
        if settled(name, APP if key else GATEWAY_APP):
            subprocess.run(["docker", "rm", "-f", old], check=True, capture_output=True)
        else:
            put_back(name)


def put_back(name: str) -> None:
    subprocess.run(["docker", "rm", "-f", name], capture_output=True)
    subprocess.run(["docker", "start", name + REPLACED], check=True, capture_output=True)
    subprocess.run(["docker", "rename", name + REPLACED, name], check=True, capture_output=True)


def settled(name: str, program: str) -> bool:
    """True when `program` runs and the same process still runs
    SETTLE_SECONDS later. A restarted container can reuse the pid, so the
    start time of the container counts too."""
    def running() -> tuple[str, str]:
        return app_pid(name, program), (inspect(name).get("State") or {}).get("StartedAt", "")

    before = running()
    if not before[0]:
        return False
    time.sleep(SETTLE_SECONDS)
    return running() == before


def swap(name: str, args: list[str], program: str) -> bool:
    """Stop the container, run `args` in its place, and start the old one
    again unless `program` starts there and lives for SETTLE_SECONDS. A mounted
    checkout stays on the new commit, so this undoes a bad image or bad
    container settings, not bad code."""
    old = name + REPLACED
    subprocess.run(["docker", "rename", name, old], check=True, capture_output=True)
    subprocess.run(["docker", "stop", "-t", "60", old], check=True, capture_output=True)
    r = subprocess.run(args, capture_output=True, text=True)
    if r.returncode == 0 and wait_for_app(name, "", BOOT_SECONDS, program) and settled(name, program):
        subprocess.run(["docker", "rm", "-f", old], check=True, capture_output=True)
        return True
    print(f"deploy: the new {name} did not start, so the old one runs again: {r.stderr.strip()}",
          file=sys.stderr)
    put_back(name)
    return False


def replace(name: str) -> bool:
    """Make the instance container again from IMAGE. A container that runs the
    code of its image has no config on this host, so its own settings are
    copied."""
    key = name[len("frshty-"):]
    if os.environ.get("FRSHTY_PEER_SELF") == key:
        print(f"deploy: {name} runs this command and cannot replace itself; run it on the host",
              file=sys.stderr)
        return False
    if runs_image_code(name):
        return swap(name, clone_args(name), APP)
    root = CONTAINERS_ROOT / key
    config_path = root / "config" / f"{key}.toml"
    with instance_lock(root):
        return swap(name, run_args(load(str(config_path)), config_path, check=False), APP)


def replace_gateway() -> bool:
    if runs_image_code(GATEWAY):
        return swap(GATEWAY, clone_args(GATEWAY), GATEWAY_APP)
    return swap(GATEWAY, gateway_args(int(inspect(GATEWAY)["Config"]["Cmd"][-1])), GATEWAY_APP)


def deploy() -> int:
    """Bring every running instance container to the committed HEAD."""
    restore_replaced()
    names = instance_containers()
    image_code = [name for name in names if runs_image_code(name)]
    if label(IMAGE, CONTAINER_LABEL) != container_version() or (
            image_code and label(IMAGE, COMMIT_LABEL) != head_commit()):
        if build() != 0:
            print("deploy: the image build failed", file=sys.stderr)
            return 1
    failed = []
    current = []
    for name in names:
        if label(name, CONTAINER_LABEL) == container_version():
            current.append(name)
        elif replace(name):
            print(f"deploy: {name} runs a new container")
        else:
            failed.append(name)
    for name in current:
        if name in image_code:
            copy_code(name)
    if container_id(GATEWAY):
        if label(GATEWAY, CONTAINER_LABEL) != container_version():
            if not replace_gateway():
                failed.append(GATEWAY)
        elif runs_image_code(GATEWAY):
            copy_code(GATEWAY)
    if current or not names:
        code = reload(names=current)
    else:
        code = 0 if restart_gateway() else 1
    subprocess.run(["docker", "image", "prune", "-f", "--filter", f"label={COMMIT_LABEL}"], capture_output=True)
    if failed:
        print(f"deploy: {', '.join(failed)} still runs an old container", file=sys.stderr)
        return 1
    return code


def restart_gateway() -> bool:
    if container_id(LEGACY_GATEWAY) and not container_id(GATEWAY):
        subprocess.run(["docker", "rename", LEGACY_GATEWAY, GATEWAY], capture_output=True)
    return not container_id(GATEWAY) or subprocess.run(
        ["docker", "restart", GATEWAY], capture_output=True).returncode == 0


def reload(timeout: float = drain.DRAIN_SECONDS + 120, names: list[str] | None = None) -> int:
    """SIGHUP every instance container, or those in `names`, and restart the
    gateway when the host runs one. Fails unless each instance runs a new
    frshty.py process afterwards, or a gateway that exists does not restart.
    The old process drains its live jobs first, so the wait covers the drain
    deadline and a boot. The signal goes through `docker exec kill`, because
    `docker kill` marks the container as manually stopped and Docker then
    skips it at the next daemon start."""
    if names is None:
        names = instance_containers()
    if not names:
        print("reload: no instance container is running", file=sys.stderr)
        return 1
    before = {name: app_pid(name) for name in names}
    for name in names:
        subprocess.run(["docker", "exec", name, "kill", "-HUP", "1"], check=True, capture_output=True)
    failed = []
    for name in names:
        pid = wait_for_app(name, before[name], timeout)
        if pid:
            print(f"reload: {name} frshty.py {before[name] or '-'} -> {pid}")
        else:
            failed.append(name)
    if not restart_gateway():
        failed.append(GATEWAY)
    if failed:
        print(f"reload: {', '.join(failed)} did not restart", file=sys.stderr)
        return 1
    return 0


def existing_containers() -> set[str]:
    r = subprocess.run(["docker", "ps", "-a", "--format", "{{.Names}}"],
                       capture_output=True, text=True, check=True)
    return set(r.stdout.split())


def feed_event(config: dict, event: str, summary: str) -> None:
    """Write one event to the instance's own feed, which the global feed
    reads. A database on a Docker volume is out of reach from the host."""
    key = config["job"]["key"]
    db = CONTAINERS_ROOT / key / "state" / "frshty.db"
    if db_volume(config) or not db.exists():
        print(f"ensure: {key}: no feed database at {db}", file=sys.stderr)
        return
    try:
        conn = sqlite3.connect(str(db), timeout=30.0, isolation_level=None)
        try:
            conn.execute("INSERT INTO log_events(id, instance_key, job, event, summary, links, meta, ts) "
                         "VALUES(?,?,?,?,?,?,?,?)",
                         (uuid4().hex[:12], key, key, event, summary, "{}", "{}",
                          datetime.now(timezone.utc).isoformat()))
        finally:
            conn.close()
    except sqlite3.Error as e:
        print(f"ensure: {key}: feed event to {db} failed: {e}", file=sys.stderr)


def ensure() -> int:
    """Run `up` for every instance config whose container does not exist and
    whose instance holds no down marker. Returns 1 when any `up` fails."""
    names = existing_containers()
    failed = []
    for config_path in sorted(CONTAINERS_ROOT.glob("*/config/*.toml")):
        try:
            config = load(str(config_path))
            name = container_name(config)
        except (OSError, tomllib.TOMLDecodeError, KeyError) as e:
            print(f"ensure: {config_path}: {type(e).__name__}: {e}", file=sys.stderr)
            failed.append(str(config_path))
            continue
        root = CONTAINERS_ROOT / config["job"]["key"]
        if name in names or (root / DOWN_MARKER).exists():
            continue
        try:
            with instance_lock(root):
                if (root / DOWN_MARKER).exists() or name in existing_containers():
                    continue
                r = start(config, config_path, capture=True)
            code, error = r.returncode, (r.stderr or "").strip()
        except (SystemExit, subprocess.CalledProcessError, OSError) as e:
            code, error = 1, str(e)
        if code == 0:
            summary = f"Container {name} did not exist; ensure recreated it from {config_path}"
            print(f"ensure: {summary}", flush=True)
            feed_event(config, "container_recreated", summary)
        else:
            print(f"ensure: {name} did not exist; up from {config_path} failed: {error}",
                  file=sys.stderr, flush=True)
            failed.append(name)
    return 1 if failed else 0


@contextmanager
def instance_lock(root: Path):
    """Hold ~/.frshty-containers/<key>/.lock, so `up`, `down` and `ensure` on
    one instance never interleave."""
    root.mkdir(parents=True, exist_ok=True)
    with open(root / ".lock", "a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def up(config: dict, config_path: Path, capture: bool = False) -> subprocess.CompletedProcess:
    root = CONTAINERS_ROOT / config["job"]["key"]
    with instance_lock(root):
        (root / DOWN_MARKER).unlink(missing_ok=True)
        return start(config, config_path, capture)


def start(config: dict, config_path: Path, capture: bool = False) -> subprocess.CompletedProcess:
    root = CONTAINERS_ROOT / config["job"]["key"]
    cmd = run_args(config, config_path, check=False)
    subprocess.run(["docker", "rm", "-f", container_name(config)], capture_output=True)
    prepare_db_volume(config, root, move=True)
    return subprocess.run(cmd, capture_output=capture, text=True)


def down(config: dict) -> int:
    root = CONTAINERS_ROOT / config["job"]["key"]
    with instance_lock(root):
        (root / DOWN_MARKER).write_text(datetime.now(timezone.utc).isoformat() + "\n")
        return subprocess.run(["docker", "rm", "-f", container_name(config)]).returncode


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="instance.py")
    parser.add_argument("action", choices=["build", "check", "up", "down", "logs", "reload", "deploy",
                                           "ensure", "gateway-up", "gateway-down", "gvoice-login"])
    parser.add_argument("config", nargs="?")
    parser.add_argument("--port", type=int, default=7130, help="gateway listen port")
    args = parser.parse_args(argv)
    if args.action == "build":
        return build()
    if args.action == "reload":
        return reload()
    if args.action == "deploy":
        return deploy()
    if args.action == "ensure":
        return ensure()
    if args.action == "gateway-up":
        subprocess.run(["docker", "rm", "-f", GATEWAY, LEGACY_GATEWAY], capture_output=True)
        return subprocess.run(gateway_args(args.port)).returncode
    if args.action == "gateway-down":
        subprocess.run(["docker", "rm", "-f", LEGACY_GATEWAY], capture_output=True)
        return subprocess.run(["docker", "rm", "-f", GATEWAY]).returncode
    if not args.config:
        parser.error(f"{args.action} needs a config path")
    config_path = Path(args.config).resolve()
    config = load(str(config_path))
    name = container_name(config)
    if args.action == "check":
        cmd = run_args(config, config_path, check=True)
        if f"{db_volume(config)}:{DB_DIR}" in cmd:
            prepare_db_volume(config, CONTAINERS_ROOT / config["job"]["key"], move=False)
        return subprocess.run(cmd).returncode
    if args.action == "up":
        return up(config, config_path).returncode
    if args.action == "gvoice-login":
        return subprocess.run(gvoice_login_args(config)).returncode
    if args.action == "down":
        return down(config)
    return subprocess.run(["docker", "logs", "--tail", "200", name]).returncode


if __name__ == "__main__":
    sys.exit(main())
