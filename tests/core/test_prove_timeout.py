"""A prove session that times out after it wrote a passed proof still proves
the ticket, and the step stops what the session left running.

LSC-34 wrote `PROOF: DEMOED`, then waited on its own dev servers until the
one-hour limit killed it. The board blocked the ticket, and the two dev
servers and five containers the session started kept running for days."""
import os
import subprocess
from unittest.mock import patch

import core.state as state
import core.step_cleanup as step_cleanup
from core.tasks.registry import run_task
from tests.core.test_pipeline_task_bodies import _ctx, _seed, _ticket_dir


def _prove(fake_config, runner):
    _seed(status="proving")
    (fake_config["workspace"]["root"] / "PROOF.md").write_text("# proof guide\n\ncontent\n")
    with patch("core.tasks.tickets.run_claude_code", side_effect=runner), \
         patch("core.tasks.tickets.repos_with_branch_diff", return_value=[]), \
         patch("core.tasks.tickets._commit_workspace_changes", return_value=[]), \
         patch("core.tasks.tickets._claim_session", return_value=(None, False)), \
         patch("core.tasks.tickets._kill_stray_recorders"), \
         patch("core.tasks.tickets.scope_fingerprint", return_value="r:x"), \
         patch("core.step_cleanup._docker", return_value=""):
        return run_task(_ctx(fake_config, "prove"))


def _alive(pid: int) -> bool:
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().split(") ")[1][0] != "Z"
    except OSError:
        return False


def test_a_timed_out_prove_with_a_passed_proof_moves_to_pr_ready(fake_config, tmp_state):
    docs = _ticket_dir(fake_config) / "docs"

    def runner(*args, **kwargs):
        (docs / "proof.md").write_text("PROOF: DEMOED\n\nThe change works.\n")
        return None

    result = _prove(fake_config, runner)
    assert result.status == "ok", result.reason
    assert state.load_ticket("PROJ-1")["status"] == "proving"
    assert state.load_ticket("PROJ-1")["proof_fingerprint"] == "r:x"

    with patch("core.tasks.tickets._commit_workspace_changes", return_value=[]), \
         patch("core.tasks.tickets.scope_fingerprint", return_value="r:x"), \
         patch("core.events.dispatch"):
        ready = run_task(_ctx(fake_config, "mark_ready"))
    assert ready.status == "ok", ready.reason
    assert state.load_ticket("PROJ-1")["status"] == "pr_ready"


def test_a_timed_out_prove_without_a_proof_blocks(fake_config, tmp_state):
    _ticket_dir(fake_config)
    result = _prove(fake_config, lambda *a, **k: None)
    assert result.status == "failed"
    assert state.load_ticket("PROJ-1")["status"] == "blocked"


def test_a_timed_out_prove_with_a_failed_proof_blocks(fake_config, tmp_state):
    docs = _ticket_dir(fake_config) / "docs"

    def runner(*args, **kwargs):
        (docs / "proof.md").write_text("Working on it.\n")
        return None

    result = _prove(fake_config, runner)
    assert result.status == "failed"
    assert state.load_ticket("PROJ-1")["status"] == "blocked"


def test_the_step_kills_the_background_processes_the_session_started(fake_config, tmp_state):
    docs = _ticket_dir(fake_config) / "docs"
    started = []

    def runner(*args, **kwargs):
        env = {**os.environ, **kwargs["env_extra"]}
        server = subprocess.Popen(["sleep", "300"], env=env, start_new_session=True)
        started.append(server)
        (docs / "proof.md").write_text("PROOF: DEMOED\n")
        return None

    result = _prove(fake_config, runner)
    assert result.status == "ok", result.reason
    server = started[0]
    server.wait(timeout=5)
    assert not _alive(server.pid)


def test_the_step_stops_its_labelled_and_ticket_compose_containers(tmp_path):
    ticket_dir = tmp_path / "tickets" / "proj-1"
    (ticket_dir / "app").mkdir(parents=True)
    calls = []

    def docker(*args):
        calls.append(args)
        if args[:2] == ("ps", "-q"):
            return "aaa\n" if args[3] == f"label={step_cleanup.CONTAINER_LABEL}=run1" else ""
        if args[:2] == ("ps", "--format"):
            return f"aaa\t\nbbb\t{ticket_dir / 'app'}\nccc\t{tmp_path / 'other'}\nddd\t\n"
        return ""

    with patch("core.step_cleanup._docker", side_effect=docker), \
         patch("core.step_cleanup.marked_pids", return_value=[]):
        stopped = step_cleanup.stop_leftovers("run1", ticket_dir, "PROJ-1")
    assert stopped["containers"] == ["aaa", "bbb"]
    assert ("stop", "-t", "10", "aaa", "bbb") in calls


def test_marked_pids_is_empty_without_a_proc_filesystem(tmp_path):
    assert step_cleanup.marked_pids("run1", tmp_path / "missing") == []


def test_the_docker_shim_labels_only_a_marked_session(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "docker"
    fake.write_text('#!/bin/sh\necho "$@"\n')
    fake.chmod(0o755)
    path = os.pathsep.join([str(step_cleanup.SHIM_DIR), str(bin_dir), "/usr/bin", "/bin"])

    def shim(*args, mark=None):
        env = {"PATH": path, **({step_cleanup.STEP_RUN_ENV: mark} if mark else {})}
        return subprocess.run(["docker", *args], env=env, capture_output=True,
                              text=True, check=True).stdout.strip()

    assert shim("run", "-d", "postgres", mark="r1") == \
        "run --label frshty.step-run=r1 -d postgres"
    assert shim("container", "create", "redis", mark="r1") == \
        "container create --label frshty.step-run=r1 redis"
    assert shim("--context", "default", "run", "redis", mark="r1") == \
        "--context default run --label frshty.step-run=r1 redis"
    assert shim("ps", "-q", mark="r1") == "ps -q"
    assert shim("run", "-d", "postgres") == "run -d postgres"
