"""The board waits on pull request checks for an agent and resumes it."""
import json
import subprocess
from datetime import datetime, timedelta, timezone

import pytest

import core.db as db
import features.platforms as platforms
from features.platforms import BitbucketPlatform, GitHubPlatform
from services import auth_health, work_ci_wait, work_launch, work_store


def _parked(tail="Pushed the fix.\nwaiting on PR #42 checks"):
    item_id = work_store.create_item("ci wait item")
    sid = f"sid-ci-wait-{item_id}"
    work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
    with db.tx() as c:
        c.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
    outcome = work_store.maybe_autocontinue(sid, "", tail=tail)
    return item_id, outcome


def _item(item_id):
    return db.query_one("SELECT state, stop_reason, continues_used FROM work_items "
                        "WHERE id = ?", (item_id,))


def _events(item_id, kind):
    return [json.loads(r["payload"]) for r in db.query_all(
        "SELECT payload FROM work_events WHERE work_item_id = ? AND kind = ? ORDER BY id",
        (item_id, kind))]


class _Checks(GitHubPlatform):
    def __init__(self, checks, missing=False):
        self.checks = checks
        self.missing = missing
        self.read = []

    def get_pr_checks(self, repo, pr_id):
        self.read.append((repo, pr_id))
        return self.checks

    def pr_missing(self, repo, pr_id):
        return self.missing


@pytest.fixture
def board(monkeypatch):
    state = {"checks": _Checks([]), "sent": [], "send_ok": True}
    monkeypatch.setattr(work_ci_wait, "_repo_slug", lambda cwd: "owner/repo")
    monkeypatch.setattr(work_ci_wait, "_platform", lambda env_key: state["checks"])
    monkeypatch.setattr(work_store, "tmux_send",
                        lambda key, text: state["sent"].append((key, text)) or state["send_ok"])
    return state


def _sent(board, item_id):
    return [text for key, text in board["sent"] if key == f"work-{item_id}"]


def _sweep(item_id, now=None):
    return [a for a in work_ci_wait.sweep_ci_waits(now) if a["id"] == item_id]


class TestTurnEnd:
    def test_a_wait_line_parks_the_item_without_a_continuation(self):
        item_id, outcome = _parked()
        assert outcome == "ci_wait"
        item = _item(item_id)
        assert item["state"] == "waiting_external"
        assert item["stop_reason"] == "Waiting on PR #42 checks"
        assert item["continues_used"] == 0
        assert _events(item_id, "ci_wait") == [{"pr": 42}]

    def test_the_idle_notification_after_the_turn_keeps_the_wait(self, tmp_path):
        item_id, _ = _parked()
        sid = f"sid-ci-wait-{item_id}"
        transcript = tmp_path / "t.jsonl"
        transcript.write_text(json.dumps({"type": "assistant", "message": {"content": [
            {"type": "text", "text": "Pushed.\nwaiting on PR #42 checks"}]}}) + "\n")
        work_store.record_event(sid, "Notification", {
            "message": "Claude is waiting for your input",
            "transcript_path": str(transcript)})
        assert _item(item_id)["state"] == "waiting_external"
        assert work_store.maybe_autocontinue(sid, str(transcript)) == "not_applicable"
        assert len(_events(item_id, "ci_wait")) == 1

    def test_a_wait_line_with_a_repository_keeps_the_repository(self):
        item_id, outcome = _parked(tail="Pushed.\nwaiting on other-org/other.repo#7 checks")
        assert outcome == "ci_wait"
        assert _item(item_id)["stop_reason"] == "Waiting on other-org/other.repo#7 checks"
        assert _events(item_id, "ci_wait") == [{"pr": 7, "repo": "other-org/other.repo"}]

    def test_a_turn_without_the_line_still_continues(self, monkeypatch):
        monkeypatch.setattr(work_store, "tmux_send", lambda key, text: True)
        item_id, outcome = _parked(tail="Pushed the fix to PR #42.")
        assert outcome == "continued"
        assert _events(item_id, "ci_wait") == []


class TestSweep:
    def test_pending_checks_keep_the_wait(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks([{"name": "test", "state": "IN_PROGRESS"}])
        assert _sweep(item_id) == []
        assert _sent(board, item_id) == []
        assert _item(item_id)["state"] == "waiting_external"

    def test_passing_checks_resume_the_agent_once(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks([{"name": "test", "state": "SUCCESS"}])
        assert [a["result"] for a in _sweep(item_id)] == ["every check passed"]
        assert ("owner/repo", 42) in board["checks"].read
        [text] = _sent(board, item_id)
        assert "PR #42" in text and "every check passed" in text
        assert _item(item_id)["state"] == "agent_working"
        assert _events(item_id, "ci_wait_done") == [{"pr": 42, "result": "every check passed"}]
        assert _sweep(item_id) == []
        assert len(_sent(board, item_id)) == 1

    def test_a_failed_check_resumes_the_agent_with_its_name(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks([{"name": "lint", "state": "FAILURE"},
                                   {"name": "test", "state": "SUCCESS"}])
        [action] = _sweep(item_id)
        assert action["result"] == "these checks failed: lint"
        assert "these checks failed: lint" in _sent(board, item_id)[0]

    def test_a_failed_send_is_tried_again(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks([{"name": "test", "state": "SUCCESS"}])
        board["send_ok"] = False
        assert _sweep(item_id) == []
        assert _item(item_id)["state"] == "waiting_external"
        board["send_ok"] = True
        assert len(_sweep(item_id)) == 1

    def test_no_checks_resume_the_agent_after_the_grace(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks([])
        assert _sweep(item_id) == []
        later = datetime.now(timezone.utc) + timedelta(
            minutes=work_ci_wait.CI_WAIT_NO_CHECKS_MINUTES + 1)
        [action] = _sweep(item_id, later)
        assert "no checks were reported" in action["result"]

    def test_an_unreadable_check_list_gives_up_after_the_cap(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks(None)
        assert _sweep(item_id) == []
        later = datetime.now(timezone.utc) + timedelta(
            minutes=work_ci_wait.CI_WAIT_MAX_MINUTES + 1)
        [action] = _sweep(item_id, later)
        assert "still unknown" in action["result"]

    def test_a_named_repository_is_read_instead_of_the_cwd_origin(self, board):
        item_id, _ = _parked(tail="waiting on other-org/other#7 checks")
        board["checks"] = _Checks([{"name": "test", "state": "SUCCESS"}])
        [action] = _sweep(item_id)
        assert action["ref"] == "other-org/other#7"
        assert ("other-org/other", 7) in board["checks"].read
        [text] = _sent(board, item_id)
        assert "checks of other-org/other#7" in text
        assert "`waiting on other-org/other#7 checks`" in text
        assert _events(item_id, "ci_wait_done") == [
            {"pr": 7, "repo": "other-org/other", "result": "every check passed"}]

    def test_a_missing_pull_request_resumes_the_agent_at_once(self, board):
        item_id, _ = _parked(tail="waiting on other-org/other#7 checks")
        board["checks"] = _Checks(None, missing=True)
        [action] = _sweep(item_id)
        assert action["result"].startswith("GitHub answered that other-org/other#7 does not exist")
        assert _item(item_id)["state"] == "agent_working"

    def test_an_unreadable_check_list_of_an_existing_pr_waits(self, board):
        item_id, _ = _parked()
        board["checks"] = _Checks(None, missing=False)
        assert _sweep(item_id) == []
        assert _item(item_id)["state"] == "waiting_external"

    def test_an_item_the_operator_took_back_is_left_alone(self, board):
        item_id, _ = _parked()
        with db.tx() as c:
            c.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        board["checks"] = _Checks([{"name": "test", "state": "SUCCESS"}])
        assert _sweep(item_id) == []
        assert _sent(board, item_id) == []


class TestRepoSlug:
    @pytest.mark.parametrize("url", [
        "git@github.com:owner/repo.git",
        "https://github.com/owner/repo",
        "https://github.com/owner/repo.git",
        "ssh://git@github-alias/owner/repo.git",
    ])
    def test_reads_owner_and_name_from_the_origin(self, tmp_path, url):
        subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
        subprocess.run(["git", "-C", str(tmp_path), "remote", "add", "origin", url], check=True)
        assert work_ci_wait._repo_slug(str(tmp_path)) == "owner/repo"

    def test_a_directory_without_an_origin_has_no_slug(self, tmp_path):
        assert work_ci_wait._repo_slug(str(tmp_path)) == ""


class _BitbucketResponse:
    def __init__(self, status_code, values):
        self.status_code = status_code
        self.text = ""
        self._values = values

    def json(self):
        return {"values": self._values}


class _BitbucketClient:
    def __init__(self, state):
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def get(self, url):
        self.state["urls"].append(url)
        return _BitbucketResponse(self.state["status"], self.state["values"])


BITBUCKET_CONFIG = {
    "job": {"key": "bb", "platform": "bitbucket"},
    "bitbucket": {"org": "moheaworks", "user": "bb-user", "token": "bb-token"},
    "repos": [{"name": "app"}],
    "workspace": {},
}


@pytest.fixture
def bitbucket(monkeypatch):
    state = {"urls": [], "status": 200, "values": [], "sent": [], "gh": [], "broken": []}
    monkeypatch.setattr(work_launch, "personal_config", lambda: BITBUCKET_CONFIG)
    monkeypatch.setattr(work_ci_wait, "_repo_slug", lambda cwd: "moheaworks/app")
    monkeypatch.setattr(platforms, "resolve_env", lambda config, section, key: "x")
    monkeypatch.setattr(platforms, "get_repos", lambda config: config["repos"])
    monkeypatch.setattr(platforms.external_log, "client",
                        lambda provider, **kw: _BitbucketClient(state))
    real_run = subprocess.run

    def run(args, *a, **kw):
        if args and args[0] == "gh":
            state["gh"].append(args)
            return subprocess.CompletedProcess(args, 4, stdout="", stderr="gh auth login")
        return real_run(args, *a, **kw)

    monkeypatch.setattr(platforms.subprocess, "run", run)
    monkeypatch.setattr(auth_health, "record_broken",
                        lambda *a, **kw: state["broken"].append(a))
    monkeypatch.setattr(work_store, "tmux_send",
                        lambda key, text: state["sent"].append((key, text)) or True)
    return state


class TestBitbucketInstance:
    def test_the_platform_comes_from_the_instance_config(self, bitbucket):
        assert isinstance(work_ci_wait._platform(""), BitbucketPlatform)

    def test_passing_statuses_resume_the_agent_without_gh(self, bitbucket):
        item_id, _ = _parked()
        bitbucket["values"] = [{"name": "build", "state": "SUCCESSFUL", "url": ""}]
        [action] = _sweep(item_id)
        assert action["result"] == "every check passed"
        assert bitbucket["urls"] == [
            "https://api.bitbucket.org/2.0/repositories/moheaworks/app/pullrequests/42"
            "/statuses?pagelen=50"]
        assert bitbucket["gh"] == []
        assert bitbucket["broken"] == []

    def test_an_unreadable_status_list_waits_without_gh(self, bitbucket):
        item_id, _ = _parked()
        bitbucket["status"] = 404
        assert _sweep(item_id) == []
        assert _item(item_id)["state"] == "waiting_external"
        later = datetime.now(timezone.utc) + timedelta(
            minutes=work_ci_wait.CI_WAIT_MAX_MINUTES + 1)
        [action] = _sweep(item_id, later)
        assert "still unknown" in action["result"]
        assert bitbucket["gh"] == []
        assert bitbucket["broken"] == []

    def test_a_repository_of_another_workspace_is_not_watched(self, bitbucket):
        item_id, _ = _parked(tail="waiting on other-ws/app#7 checks")
        [action] = _sweep(item_id)
        assert "only in the workspace moheaworks" in action["result"]
        assert bitbucket["urls"] == []
        assert bitbucket["gh"] == []
        assert bitbucket["broken"] == []


class TestCiWaitRule:
    def test_a_bitbucket_instance_names_bitbucket_and_its_workspace(self):
        rule = work_launch._ci_wait_rule(BITBUCKET_CONFIG)
        assert "Bitbucket pull request" in rule
        assert "`waiting on moheaworks/repo#N checks`" in rule
        assert "owner/repo" not in rule

    def test_a_github_instance_keeps_the_owner_repo_form(self):
        rule = work_launch._ci_wait_rule({"job": {"platform": "github"}})
        assert "`waiting on owner/repo#N checks`" in rule
        assert "Bitbucket" not in rule


class TestPrMissing:
    @pytest.mark.parametrize("returncode,stderr,missing", [
        (1, "GraphQL: Could not resolve to a PullRequest with the number of 9. "
            "(repository.pullRequest)", True),
        (1, "GraphQL: Could not resolve to a Repository with the name 'o/r'. (repository)", True),
        (1, "HTTP 502: Bad Gateway", False),
        (0, "", False),
    ])
    def test_reads_the_gh_answer(self, monkeypatch, returncode, stderr, missing):
        platform = GitHubPlatform({"github": {"repo": "o/r"}, "workspace": {}})
        monkeypatch.setattr(platform, "_run_gh", lambda args: subprocess.CompletedProcess(
            args, returncode, stdout="", stderr=stderr))
        assert platform.pr_missing("o/r", 9) is missing
