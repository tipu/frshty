"""Stop what a headless step session left running.

A session runs dev servers as background shells, and Claude Code starts each
one in a new process session, so killing the session's process group misses
them. Every process the session starts inherits its environment, so the step
marks the session with STEP_RUN_ENV and this module kills every process that
carries the mark.

A container does not inherit the environment. The docker shim in SHIM_DIR
labels every container a marked session runs or creates with CONTAINER_LABEL.
A container docker compose started from the ticket directory is the ticket's
too: compose records that directory on the container."""
import os
import signal
import subprocess
from pathlib import Path

import core.log as log

STEP_RUN_ENV = "FRSHTY_STEP_RUN"
CONTAINER_LABEL = "frshty.step-run"
SHIM_DIR = Path(__file__).resolve().parent.parent / "scripts" / "step"
_COMPOSE_DIR_LABEL = "com.docker.compose.project.working_dir"
_DOCKER_TIMEOUT = 60


def marked_pids(run_id: str, proc_root: Path = Path("/proc")) -> list[int]:
    mark = f"{STEP_RUN_ENV}={run_id}".encode()
    pids = []
    try:
        entries = list(proc_root.iterdir())
    except OSError:
        return pids
    for entry in entries:
        if not entry.name.isdigit() or int(entry.name) == os.getpid():
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:
            continue
        if mark in environ.split(b"\0"):
            pids.append(int(entry.name))
    return pids


def _docker(*args: str) -> str:
    try:
        proc = subprocess.run(["docker", *args], capture_output=True, text=True,
                              timeout=_DOCKER_TIMEOUT)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return proc.stdout if proc.returncode == 0 else ""


def _within(path: str, root: Path) -> bool:
    try:
        return Path(path).resolve().is_relative_to(root.resolve())
    except (OSError, ValueError):
        return False


def marked_containers(run_id: str, ticket_dir: Path) -> list[str]:
    ids = _docker("ps", "-q", "--filter", f"label={CONTAINER_LABEL}={run_id}").split()
    listing = _docker("ps", "--format",
                      "{{.ID}}\t{{.Label \"" + _COMPOSE_DIR_LABEL + "\"}}")
    for line in listing.splitlines():
        cid, _, workdir = line.partition("\t")
        if workdir and cid not in ids and _within(workdir, ticket_dir):
            ids.append(cid)
    return ids


def stop_leftovers(run_id: str, ticket_dir: Path, ticket_key: str | None = None) -> dict:
    """Kill the marked processes and stop the step's containers."""
    killed = []
    for pid in marked_pids(run_id):
        try:
            os.kill(pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            continue
        killed.append(pid)
    containers = marked_containers(run_id, ticket_dir)
    if containers:
        _docker("stop", "-t", "10", *containers)
    if killed or containers:
        log.emit("step_leftovers_stopped",
                 f"{ticket_key}: stopped {len(killed)} processes and "
                 f"{len(containers)} containers the step left running",
                 meta={"ticket": ticket_key, "pids": killed, "containers": containers})
    return {"pids": killed, "containers": containers}
