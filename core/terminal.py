import os
import pwd
import re
import shlex
import shutil
import pty
import json
import struct
import asyncio
import fcntl
import termios
import signal
import subprocess
import sys
import threading
from starlette.websockets import WebSocket, WebSocketDisconnect
from starlette.concurrency import run_in_threadpool

import core.state as state
import core.tmux as tmux_target
from core.llm import DEEPSEEK_ENV, codex_review_checkout_args, oauth_token_env, review_checkout_args, with_lsp_shim
from core.paths import frshty_root

MAX_SCROLLBACK = 1024 * 1024
TMUX_SOCKET = os.path.expanduser("~/.frshty-tmux")
LAUNCH_CONTEXT_DIR = str(frshty_root() / "launch")
def _tmux_bin():
    return shutil.which("tmux") or "tmux"

_terminals: dict[str, dict] = {}
_spawn_lock = threading.Lock()


AGENTS = ("claude", "codex")


CONFIG_DIR_VARS = {"claude": "CLAUDE_CONFIG_DIR", "codex": "CODEX_HOME"}


def _env_prefix(env: dict, redact: bool = False, keep: str = "") -> str:
    """The `NAME=value ` assignments an agent command starts with.

    A redacted prefix keeps the value of `keep`, the running agent's own
    configuration directory variable, and replaces every other value with
    ***. Every other override may hold a secret such as an API key, and the
    redacted command is what the board shows. The variable name stays,
    because which variables a launch sets is part of the command. The masking
    happens here, where the values are still separate strings: masking a
    built command line instead would have to search for a value inside it,
    and a value that holds the text of another assignment defeats that
    search."""
    return "".join(
        f"{k}={'***' if redact and k != keep else shlex.quote(os.path.expanduser(v))} "
        for k, v in sorted(env.items())
    )


def agent_config_dir(config: dict | None, agent: str = "claude") -> str:
    """The configuration directory one agent runs with, "" when it runs with
    the operator's default account.

    An env override of the variable wins over config_dir, the precedence
    claude_cmd and codex_cmd already use."""
    agent_cfg = ((config or {}).get("llm") or {}).get(agent) or {}
    env = {str(k): str(v) for k, v in (agent_cfg.get("env") or {}).items()}
    var = CONFIG_DIR_VARS.get(agent, "CLAUDE_CONFIG_DIR")
    return str(env.get(var) or agent_cfg.get("config_dir") or "")


def with_config_dir(config: dict | None, agent: str, config_dir: str) -> dict:
    """`config` with the agent's configuration directory replaced by
    `config_dir`, and "" meaning the agent runs with no directory of its own.

    A resume has to reproduce the directory the launch used, because the
    conversation of a session lives under it. The recorded directory is the
    authority, so an env override of the variable is dropped and a later
    directory the config gained is removed."""
    base = dict(config or {})
    llm = dict(base.get("llm") or {})
    agent_cfg = dict(llm.get(agent) or {})
    env = {str(k): str(v) for k, v in (agent_cfg.get("env") or {}).items()}
    if env.pop(CONFIG_DIR_VARS.get(agent, "CLAUDE_CONFIG_DIR"), None) is not None:
        agent_cfg["env"] = env
    if config_dir:
        agent_cfg["config_dir"] = config_dir
    else:
        agent_cfg.pop("config_dir", None)
    llm[agent] = agent_cfg
    base["llm"] = llm
    return base


def claude_cmd(config: dict | None = None, redact: bool = False, cwd: str = "") -> str:
    """Interactive claude command line for one instance's tmux pane.

    Mirrors core.llm.ClaudeProvider: same bin, same env overrides, same
    CLAUDE_CONFIG_DIR. Without this a pane authenticates as the operator's
    default account instead of the account the instance is configured with,
    because _child_env() drops every variable it does not whitelist. `cwd` is
    the directory the pane starts in, and a pull request checkout there adds
    the flags of core.llm.review_checkout_args."""
    claude_cfg = ((config or {}).get("llm") or {}).get("claude") or {}
    env = {str(k): str(v) for k, v in (claude_cfg.get("env") or {}).items()}
    config_dir = claude_cfg.get("config_dir")
    if config_dir and "CLAUDE_CONFIG_DIR" not in env:
        env["CLAUDE_CONFIG_DIR"] = str(config_dir)
    env = {**oauth_token_env(claude_cfg), **env}
    if "PATH" in env:
        env["PATH"] = with_lsp_shim(os.path.expanduser(env["PATH"]))
    bin_name = claude_cfg.get("bin", "claude")
    review = review_checkout_args(cwd)
    return (f"{_env_prefix(env, redact, CONFIG_DIR_VARS['claude'])}"
            f"{bin_name} --dangerously-skip-permissions"
            + (f" {shlex.join(review)}" if review else ""))


def codex_cmd(config: dict | None = None, subcommand: str = "",
              redact: bool = False, cwd: str = "") -> str:
    """Interactive codex command line for one instance's tmux pane.

    Same shape as claude_cmd: the instance's env overrides and CODEX_HOME are
    prepended because _child_env() drops every variable it does not
    whitelist, so without them the pane authenticates as the operator's
    default codex account. The subcommand goes before the flags because codex
    parses them per subcommand. `cwd` is the directory the pane starts in, and
    a pull request checkout there adds the flags of
    core.llm.codex_review_checkout_args."""
    codex_cfg = ((config or {}).get("llm") or {}).get("codex") or {}
    env = {str(k): str(v) for k, v in (codex_cfg.get("env") or {}).items()}
    config_dir = codex_cfg.get("config_dir")
    if config_dir and "CODEX_HOME" not in env:
        env["CODEX_HOME"] = str(config_dir)
    bin_name = codex_cfg.get("bin", "codex")
    head = f"{_env_prefix(env, redact, CONFIG_DIR_VARS['codex'])}{bin_name}"
    if subcommand:
        head = f"{head} {subcommand}"
    review = codex_review_checkout_args(cwd)
    return (f"{head} --dangerously-bypass-approvals-and-sandbox"
            + (f" {shlex.join(review)}" if review else ""))


CODEX_NOTIFY_SCRIPT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts", "codex_notify.py")


PANE_BASHRC = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts", "pane_bashrc")


TASK_DISPLAY_SCRIPT = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "scripts", "task_display.py")


def with_task_display(command: str) -> str:
    """`command` run under scripts/task_display.py, which gives it an X
    display of its own that starts an Xvfb only when a window opens."""
    return f"{shlex.quote(sys.executable)} {shlex.quote(TASK_DISPLAY_SCRIPT)} {shlex.quote(command)}"


def _passwd_shell() -> str:
    try:
        return pwd.getpwuid(os.getuid()).pw_shell
    except KeyError:
        return ""


def _pane_shell() -> str:
    """The interactive shell a pane runs after its agent exits, or starts
    with when it runs no agent.

    A bash pane reads scripts/pane_bashrc. That file runs the startup files
    a login shell reads and then sources scripts/shell_aliases, which defines
    the cl, clc and co aliases, so the operator can start claude or codex by
    hand in any pane. The cl alias runs claude under FRSHTY_CLAUDE_CONFIG_DIR
    when the container sets it, so it uses the instance's claude account. Bash ignores --rcfile in
    a login shell, so the pane shell is interactive and not a login shell,
    and the rcfile reads the login files itself. Another shell keeps its
    own login startup files. A process started without SHELL, such as the
    server in an instance container, takes the login shell from its passwd
    entry."""
    login_shell = os.environ.get("SHELL") or _passwd_shell() or "/bin/sh"
    if os.path.basename(login_shell) == "bash":
        return f"{shlex.quote(login_shell)} --rcfile {shlex.quote(PANE_BASHRC)} -i"
    return f"{shlex.quote(login_shell)} -l"


def _codex_notify_flag(session_uuid: str) -> str:
    argv = json.dumps(["python3", CODEX_NOTIFY_SCRIPT, session_uuid])
    return f"-c {shlex.quote('notify=' + argv)}"


def _tmux_session_name(ticket_key: str) -> str:
    return f"term-{ticket_key}"


def _enable_mouse():
    """Turn tmux mouse mode on for every session on the socket, so a mouse
    wheel scrolls the pane history instead of sending arrow keys."""
    subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "set-option", "-g", "mouse", "on"],
        env=_child_env(), capture_output=True,
    )


def _tmux_session_exists(session_name: str) -> bool:
    result = subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "has-session", "-t", tmux_target.session(session_name)],
        capture_output=True,
    )
    return result.returncode == 0


def _process_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def session_healthy(ticket_key: str, agent: str = "claude") -> dict:
    """Liveness of one pane: the tmux session exists, and the agent CLI
    (claude or codex) runs as a child of the pane."""
    session_name = _tmux_session_name(ticket_key)
    if not _tmux_session_exists(session_name):
        return {"alive": False, "agent_running": False}

    result = subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "list-panes", "-t", tmux_target.pane(session_name),
         "-F", "#{pane_pid}"],
        capture_output=True, text=True,
    )
    if result.returncode != 0 or not result.stdout.strip():
        return {"alive": True, "agent_running": False}

    pane_pid = result.stdout.strip().splitlines()[0]
    agent_check = subprocess.run(
        ["pgrep", "-P", pane_pid, "-f", agent if agent in AGENTS else "claude"],
        capture_output=True, text=True,
    )
    return {"alive": True, "agent_running": bool(agent_check.stdout.strip())}


def list_sessions() -> list[dict]:
    """Every session on the frshty tmux socket with its last-activity epoch."""
    result = subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "list-sessions", "-F",
         "#{session_name} #{session_activity}"],
        capture_output=True, text=True,
    )
    if result.returncode != 0:
        return []
    sessions = []
    for line in result.stdout.splitlines():
        name, _, activity = line.rpartition(" ")
        if not name or not activity.isdigit():
            continue
        sessions.append({"name": name, "activity": int(activity)})
    return sessions


def _resolve_cwd(config: dict, ticket_key: str) -> str | None:
    tickets = state.load("tickets")
    ts = tickets.get(ticket_key)
    if not ts:
        return None
    slug = ts.get("slug", "")
    if not slug:
        return None
    ticket_dir = config["workspace"]["root"] / config["workspace"]["tickets_dir"] / slug
    if ticket_dir.is_dir():
        return str(ticket_dir)
    return None


STATE_ENV = ("FRSHTY_ROOT", "FRSHTY_DB", "FRSHTY_BOARD_FILE", "FRSHTY_BOARD_INSTANCE")
IMAGE_ENV = ("PLAYWRIGHT_BROWSERS_PATH", "NODE_PATH", "PLAYWRIGHT_MCP_SANDBOX")
ALIAS_ENV = ("FRSHTY_CLAUDE_CONFIG_DIR",)


def _child_env():
    env = {
        "HOME": os.path.expanduser("~"),
        "USER": os.environ.get("USER", "claude"),
        "TERM": "xterm-256color",
        "PATH": with_lsp_shim(os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "TMUX": "",
    }
    env.update({k: os.environ[k] for k in STATE_ENV + IMAGE_ENV + ALIAS_ENV if os.environ.get(k)})
    env.update(DEEPSEEK_ENV)
    return env


def _pane_env_args() -> list[str]:
    args = ["-e", f"PATH={_child_env()['PATH']}"]
    for key in IMAGE_ENV + ALIAS_ENV:
        if os.environ.get(key):
            args += ["-e", f"{key}={os.environ[key]}"]
    for key, value in DEEPSEEK_ENV.items():
        args += ["-e", f"{key}={value}"]
    return args


def launch_pane_command(ticket_key: str, cwd: str, command: str):
    """Run an agent as the pane command, without starting an interactive shell.

    A newly-created tmux pane normally starts the operator's interactive shell.
    Sending the agent command immediately after ``new-session`` races that
    shell's startup files. Supplying the command to tmux instead makes its
    shell non-interactive, so files such as .zshrc are not read. An existing
    pane with no agent is respawned the same way, which also recovers panes
    whose shell startup is stuck.

    The agent runs under scripts/task_display.py, so each agent has a
    private X display. Its Xvfb starts when the agent first opens a window
    and stops when the agent exits.
    """
    session_name = _tmux_session_name(ticket_key)
    pane_command = f"{with_task_display(command)}; exec {_pane_shell()}"
    if _tmux_session_exists(session_name):
        args = [
            _tmux_bin(), "-S", TMUX_SOCKET, "respawn-pane", "-k", "-t", tmux_target.pane(session_name),
            "-c", cwd, *_pane_env_args(), pane_command,
        ]
    else:
        args = [
            _tmux_bin(), "-S", TMUX_SOCKET, "new-session", "-d", "-s", session_name,
            "-c", cwd, *_pane_env_args(), "-x", "80", "-y", "24", pane_command,
        ]
    result = subprocess.run(args, env=_child_env(), capture_output=True, text=True)
    if result.returncode != 0:
        detail = result.stderr.strip() or f"tmux exited {result.returncode}"
        raise RuntimeError(f"could not launch agent pane: {detail}")
    _enable_mouse()


def pane_text(ticket_key: str) -> str:
    """What the pane currently shows, or "" when the tmux session is gone."""
    session_name = _tmux_session_name(ticket_key)
    if not _tmux_session_exists(session_name):
        return ""
    out = subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "capture-pane", "-t", tmux_target.pane(session_name), "-p"],
        capture_output=True, text=True,
    )
    return out.stdout if out.returncode == 0 else ""


CODEX_TRUST_PROMPT = "Do you trust the contents of this directory?"
CLAUDE_TRUST_PROMPT = "Yes, I trust this folder"
CLAUDE_TRUST_DECLINE = "No, exit"
CLAUDE_TRUST_FOOTER = "Enter to confirm"
SELECTED_MARKER = "❯"


def answer_codex_trust(ticket_key: str) -> bool:
    """Accept the codex directory-trust question when the pane shows it.

    Codex asks it the first time it opens a directory, before it reads the
    prompt it was given, so a work run in a directory codex has not seen sits
    on the question forever: the process is up, no turn ever starts, and no
    notification reaches the board. The answer is yes because the launcher
    already runs codex with approvals bypassed and the operator chose the
    directory. `Yes, continue` is preselected, so Enter takes it. Codex writes
    the answer to its own config, so the question comes once per directory.
    A `-c projects...trust_level` override does not work: codex reads trust
    only from the config file on disk."""
    if CODEX_TRUST_PROMPT not in pane_text(ticket_key):
        return False
    subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "send-keys", "-t",
         tmux_target.pane(_tmux_session_name(ticket_key)), "Enter"],
        capture_output=True,
    )
    return True


def answer_claude_trust(ticket_key: str) -> bool:
    """Accept the Claude folder-trust question when the pane shows it.

    Claude asks it the first time it opens a directory, before it starts the
    session it was given, so a work run in a directory Claude has not seen
    sits on the question: the process is up, no session id is ever claimed and
    no hook reaches the board. `No, exit` is preselected, so the kickoff
    prompt's Enter answers the question by quitting Claude, and the board then
    reports an agent that went away rather than one that never started. The
    answer is yes because the launcher already runs Claude with permissions
    bypassed and frshty chose the directory.

    The question has to be the live bottom of the pane, not text anywhere on
    it. Its lines stay on screen after Claude exits, and an agent can print
    them itself, so matching the words alone would send keys into a shell or
    into a working session. Only a question waiting for an answer ends the
    pane with its confirm footer."""
    text = pane_text(ticket_key)
    if CLAUDE_TRUST_PROMPT not in text:
        return False
    tail = [ln for ln in text.splitlines() if ln.strip()]
    if not tail or CLAUDE_TRUST_FOOTER not in tail[-1]:
        return False
    keys = ["Enter"]
    for line in text.splitlines():
        if CLAUDE_TRUST_DECLINE in line and SELECTED_MARKER in line:
            keys = ["Down", "Enter"]
            break
    subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "send-keys", "-t",
         tmux_target.pane(_tmux_session_name(ticket_key)), *keys],
        capture_output=True,
    )
    return True


def answer_trust(ticket_key: str, agent: str = "claude") -> bool:
    """Accept the directory-trust question of whichever agent runs in the pane."""
    if agent == "codex":
        return answer_codex_trust(ticket_key)
    return answer_claude_trust(ticket_key)


def launch_context_path(session_uuid: str, context: str) -> str:
    """The file holding a first run's seed text.

    Written once, at the first launch. A relaunch of a run that never started
    passes no context because the text it was launched with is already on
    disk, so an empty context keeps the file rather than truncating it."""
    os.makedirs(LAUNCH_CONTEXT_DIR, exist_ok=True)
    path = os.path.join(LAUNCH_CONTEXT_DIR, f"{session_uuid}.md")
    if context or not os.path.isfile(path):
        with open(path, "w") as f:
            f.write(context or "")
    return path


def launch_command_path(session_uuid: str) -> str:
    """The file holding the command line one run's pane was launched with."""
    return os.path.join(LAUNCH_CONTEXT_DIR, f"{session_uuid}.cmd")


def record_launch_command(session_uuid: str, cmd: str) -> None:
    """Keep the command line a launch used, so the board can show it.

    `cmd` is the redacted form built by claude_cmd or codex_cmd, not the one
    handed to tmux. Written after tmux accepted the command, so a launch that
    failed records no command. A resume overwrites the file, because the
    recorded command has to be the one the pane is running now."""
    os.makedirs(LAUNCH_CONTEXT_DIR, exist_ok=True)
    with open(launch_command_path(session_uuid), "w") as f:
        f.write(cmd)


def launch_claude(key: str, cwd: str, session_uuid: str, context: str, first_run: bool,
                  config: dict | None = None):
    """Start (or resume) a Claude conversation in the `key` tmux session.

    First launch pins a deterministic --session-id and seeds context via
    --append-system-prompt; later launches resume the same id so closing the
    browser (or the process dying) returns to the same conversation. A resume
    re-reads the launch context file and appends it again, because
    --append-system-prompt applies to one invocation only: without this the
    resumed session loses every launch rule, such as the format a report has
    to be written in. No-op if Claude is already running in the pane — the
    websocket just reattaches."""
    if session_healthy(key).get("agent_running"):
        return
    if first_run:
        ctx_path = launch_context_path(session_uuid, context)
        args = (
            f" --session-id {shlex.quote(session_uuid)} "
            f"--append-system-prompt \"$(cat {shlex.quote(ctx_path)})\""
        )
    else:
        ctx_path = os.path.join(LAUNCH_CONTEXT_DIR, f"{session_uuid}.md")
        args = f" --resume {shlex.quote(session_uuid)}"
        if os.path.isfile(ctx_path) and os.path.getsize(ctx_path) > 0:
            args += f" --append-system-prompt \"$(cat {shlex.quote(ctx_path)})\""
    launch_pane_command(key, cwd, claude_cmd(config, cwd=cwd) + args)
    record_launch_command(session_uuid, claude_cmd(config, redact=True, cwd=cwd) + args)


def launch_codex(key: str, cwd: str, session_uuid: str, context: str, first_run: bool,
                 config: dict | None = None, agent_session_id: str = ""):
    """Start (or resume) a Codex conversation in the `key` tmux session.

    Codex has no system-prompt flag, so the seeded context is the first
    prompt. Codex also mints its own thread id, so the work session id
    travels as an argument to the notify program: every turn-complete
    notification carries it back and the board attributes the turn to this
    run. A resume needs the codex thread id recorded from the first
    notification; without one the pane continues the newest codex session in
    this directory."""
    if session_healthy(key, agent="codex").get("agent_running"):
        return
    notify = _codex_notify_flag(session_uuid)
    if first_run:
        ctx_path = launch_context_path(session_uuid, context)
        sub, args = "", f" {notify} \"$(cat {shlex.quote(ctx_path)})\""
    else:
        target = shlex.quote(agent_session_id) if agent_session_id else "--last"
        sub, args = "resume", f" {notify} {target}"
    launch_pane_command(key, cwd, codex_cmd(config, sub, cwd=cwd) + args)
    record_launch_command(session_uuid, codex_cmd(config, sub, redact=True, cwd=cwd) + args)


def launch_agent(key: str, cwd: str, session_uuid: str, context: str, first_run: bool,
                 config: dict | None = None, agent: str = "claude",
                 agent_session_id: str = ""):
    """Start (or resume) the pane's agent CLI, claude or codex."""
    if agent == "codex":
        launch_codex(key, cwd, session_uuid, context, first_run, config=config,
                     agent_session_id=agent_session_id)
        return
    launch_claude(key, cwd, session_uuid, context, first_run, config=config)


def _get_or_spawn(ticket_key: str, cwd: str, loop: asyncio.AbstractEventLoop):
    entry = _terminals.get(ticket_key)
    if entry and _process_alive(entry["pid"]):
        return entry

    session_name = _tmux_session_name(ticket_key)
    env = _child_env()

    if not _tmux_session_exists(session_name):
        subprocess.run(
            [
                _tmux_bin(), "-S", TMUX_SOCKET, "new-session", "-d", "-s", session_name,
                "-c", cwd, *_pane_env_args(), "-x", "80", "-y", "24", f"exec {_pane_shell()}",
            ],
            env=env, capture_output=True,
        )
    _enable_mouse()

    pid, fd = pty.fork()
    if pid == 0:
        try:
            os.chdir(cwd)
            os.execve(
                _tmux_bin(),
                [_tmux_bin(), "-S", TMUX_SOCKET, "attach-session", "-t", tmux_target.session(session_name)],
                env,
            )
        except Exception as e:
            import sys
            print(f"child exec failed: {e}", file=sys.stderr)
            os._exit(1)

    entry = {"pid": pid, "fd": fd, "scrollback": bytearray(), "readers": set(), "session": session_name}
    _terminals[ticket_key] = entry

    threading.Thread(target=_background_reader, args=(entry, loop),
                     name=f"pty-{ticket_key}", daemon=True).start()
    return entry


def _background_reader(entry: dict, loop: asyncio.AbstractEventLoop):
    """Read the pty on a thread of its own and hand each chunk to the loop.

    A read blocks until the pane prints, so it never runs on the event loop
    or in a shared pool: a pooled worker would stay parked for as long as the
    terminal lives."""
    fd = entry["fd"]
    while True:
        try:
            data = os.read(fd, 4096)
        except OSError:
            break
        if not data:
            break
        try:
            asyncio.run_coroutine_threadsafe(_deliver(entry, data), loop).result()
        except RuntimeError:
            break


async def _deliver(entry: dict, data: bytes):
    buf = entry["scrollback"]
    buf.extend(data)
    if len(buf) > MAX_SCROLLBACK:
        del buf[: len(buf) - MAX_SCROLLBACK]

    dead = set()
    for ws in entry["readers"]:
        try:
            await ws.send_bytes(data)
        except Exception:
            dead.add(ws)
    entry["readers"] -= dead


def kill_terminal(ticket_key: str):
    entry = _terminals.pop(ticket_key, None)
    session_name = _tmux_session_name(ticket_key)

    if entry:
        pid = entry["pid"]
        fd = entry["fd"]
        try:
            os.kill(pid, signal.SIGKILL)
            os.waitpid(pid, 0)
        except OSError:
            pass
        try:
            os.close(fd)
        except OSError:
            pass

    if _tmux_session_exists(session_name):
        subprocess.run([_tmux_bin(), "-S", TMUX_SOCKET, "kill-session", "-t",
                        tmux_target.session(session_name)], capture_output=True)


def _attach(ticket_key: str, config: dict, loop: asyncio.AbstractEventLoop) -> dict | None:
    with _spawn_lock:
        entry = _terminals.get(ticket_key)
        if entry and _process_alive(entry["pid"]):
            return entry
        cwd = _resolve_cwd(config, ticket_key)
        if not cwd:
            session_name = _tmux_session_name(ticket_key)
            if not _tmux_session_exists(session_name):
                return None
            result = subprocess.run(
                [_tmux_bin(), "-S", TMUX_SOCKET, "display-message", "-t",
                 tmux_target.pane(session_name), "-p", "#{pane_current_path}"],
                capture_output=True, text=True, timeout=5,
            )
            cwd = result.stdout.strip() if result.returncode == 0 and result.stdout.strip() else str(config["workspace"]["root"])
        return _get_or_spawn(ticket_key, cwd, loop)


async def terminal_handler(websocket: WebSocket, ticket_key: str, config: dict):
    entry = await run_in_threadpool(_attach, ticket_key, config, asyncio.get_running_loop())
    if entry is None:
        await websocket.accept()
        await websocket.close(code=1008)
        return

    await websocket.accept()
    fd = entry["fd"]

    if entry["scrollback"]:
        clean = re.sub(rb'\x1b\[\?[0-9;]*c', b'', bytes(entry["scrollback"]))
        await websocket.send_bytes(clean)

    entry["readers"].add(websocket)

    try:
        while True:
            try:
                message = await websocket.receive()
            except WebSocketDisconnect:
                break

            if message.get("type") == "websocket.disconnect":
                break

            if "text" in message:
                text = message["text"]
                try:
                    msg = json.loads(text)
                    if isinstance(msg, dict) and msg.get("type") == "resize":
                        cols = msg.get("cols", 80)
                        rows = msg.get("rows", 24)
                        winsize = struct.pack("HHHH", rows, cols, 0, 0)
                        fcntl.ioctl(fd, termios.TIOCSWINSZ, winsize)
                        continue
                except (json.JSONDecodeError, ValueError):
                    pass
                try:
                    await run_in_threadpool(os.write, fd, text.encode())
                except OSError:
                    break
            elif "bytes" in message:
                try:
                    await run_in_threadpool(os.write, fd, message["bytes"])
                except OSError:
                    break
    finally:
        entry["readers"].discard(websocket)
