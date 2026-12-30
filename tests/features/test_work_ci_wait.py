"""The board waits on pull request checks for an agent and resumes it."""
import json
import subprocess
from datetime import datetime, timedelta, timezone

import httpx
import pytest

import core.db as db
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


class _Checks:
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
    monkeypatch.setattr(work_ci_wait, "_platform",
                        lambda env_key, slug: state.setdefault("slugs", []).append(slug)
                        or state["checks"])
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
        assert board["slugs"][-1] == "other-org/other"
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


class _Response:
    def __init__(self, status_code, payload=None):
        self.status_code = status_code
        self.payload = payload or {}
        self.text = json.dumps(self.payload)

    def json(self):
        return self.payload


@pytest.fixture
def bitbucket(monkeypatch):
    """A board whose only project is on Bitbucket, with gh signed out."""
    config = {"job": {"platform": "bitbucket"},
              "bitbucket": {"org": "home-org", "user": "u", "token": "t"},
              "workspace": {"root": "/tmp", "repos": []}}
    state = {"answers": {}, "read": [], "gh": [], "sent": []}

    class _Client:
        def __init__(self, *args, **kwargs):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def get(self, url, **kwargs):
            path = url.split("/repositories/", 1)[1].split("?")[0]
            state["read"].append(path)
            return state["answers"].get(path) or _Response(404)

    def _gh(self, args):
        state["gh"].append(args)
        auth_health.record_broken("gh", "gh pr checks exited 4")
        return subprocess.CompletedProcess(args, 4, "", "please run: gh auth login")

    monkeypatch.setattr(work_launch, "personal_config", lambda: config)
    monkeypatch.setattr(work_launch, "_instance_config", lambda key: config)
    monkeypatch.setattr("features.platforms.external_log.client", _Client)
    monkeypatch.setattr(GitHubPlatform, "_run_gh", _gh)
    monkeypatch.setattr(work_store, "tmux_send",
                        lambda key, text: state["sent"].append((key, text)) or True)
    return state


class TestBitbucketProject:
    STATUSES = "other-org/app/pullrequests/7/statuses"

    def test_the_checks_are_read_from_bitbucket_and_gh_is_not_called(self, bitbucket):
        item_id, _ = _parked(tail="waiting on other-org/app#7 checks")
        bitbucket["answers"][self.STATUSES] = _Response(
            200, {"values": [{"name": "build", "state": "SUCCESSFUL"}]})
        [action] = _sweep(item_id)
        assert action["result"] == "every check passed"
        assert self.STATUSES in bitbucket["read"]
        assert bitbucket["gh"] == []

    def test_a_failed_read_opens_no_gh_sign_in_task(self, bitbucket):
        item_id, _ = _parked(tail="waiting on other-org/app#7 checks")
        bitbucket["answers"][self.STATUSES] = _Response(500)
        bitbucket["answers"]["other-org/app/pullrequests/7"] = _Response(200)
        before = db.query_one("SELECT COUNT(*) AS n FROM work_items WHERE state = 'proposed'")["n"]
        assert _sweep(item_id) == []
        assert _item(item_id)["state"] == "waiting_external"
        assert db.query_one("SELECT COUNT(*) AS n FROM work_items"
                            " WHERE state = 'proposed'")["n"] == before
        assert bitbucket["gh"] == []

    def test_a_missing_pull_request_names_bitbucket(self, bitbucket):
        item_id, _ = _parked(tail="waiting on other-org/app#7 checks")
        [action] = _sweep(item_id)
        assert action["result"].startswith("Bitbucket answered that other-org/app#7 does not exist")

    def test_the_selected_project_decides_when_it_pins_no_agent_environment(
            self, bitbucket, monkeypatch):
        config = work_launch.personal_config()
        monkeypatch.setattr(work_launch, "personal_config",
                            lambda: {"job": {"platform": "github"}})
        monkeypatch.setattr(work_launch, "_instance_config",
                            lambda key: config if key == "proj" else None)
        item_id, _ = _parked(tail="waiting on other-org/app#7 checks")
        db.execute("UPDATE work_items SET contexts = 'slack,proj' WHERE id = ?", (item_id,))
        bitbucket["answers"][self.STATUSES] = _Response(
            200, {"values": [{"name": "build", "state": "SUCCESSFUL"}]})
        [action] = _sweep(item_id)
        assert action["result"] == "every check passed"
        assert bitbucket["gh"] == []

    @pytest.mark.parametrize("error", [
        httpx.ConnectError("no route"), FileNotFoundError("projects_dir"),
        ValueError("not JSON"), KeyError("org"), subprocess.TimeoutExpired(["gh"], 60)])
    def test_a_read_error_keeps_the_wait_and_the_cap(self, bitbucket, monkeypatch, error):
        def _down(self, repo, pr_id):
            raise error

        monkeypatch.setattr(BitbucketPlatform, "get_pr_checks", _down)
        item_id, _ = _parked(tail="waiting on other-org/app#7 checks")
        assert _sweep(item_id) == []
        assert _item(item_id)["state"] == "waiting_external"
        later = datetime.now(timezone.utc) + timedelta(
            minutes=work_ci_wait.CI_WAIT_MAX_MINUTES + 1)
        [action] = _sweep(item_id, later)
        assert "still unknown" in action["result"]

    def test_a_short_repository_name_is_read_in_the_project_org(self, bitbucket):
        platform = BitbucketPlatform(work_launch.personal_config())
        path = "home-org/app/pullrequests/7/statuses"
        bitbucket["answers"][path] = _Response(200, {"values": []})
        assert platform.get_pr_checks("app", 7) == []
        assert bitbucket["read"] == [path]

    @pytest.mark.parametrize("config", [
        None, {}, {"job": {"platform": "github"}, "github": {"account": "acct"}}])
    def test_every_other_project_reads_github(self, monkeypatch, config):
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(work_launch, "_instance_config", lambda key: None)
        platform = work_ci_wait._platform(_row(), "o/r")
        assert isinstance(platform, GitHubPlatform)
        assert platform.repo == "o/r"

    def test_a_pinned_project_that_is_not_loaded_is_not_read_with_gh(self, bitbucket, monkeypatch):
        monkeypatch.setattr(work_launch, "_instance_config", lambda key: None)
        assert work_ci_wait._platform(_row(env_key="proj"), "o/r") is None
        monkeypatch.setattr(work_launch, "_instance_config",
                            {"gh": {"job": {"platform": "github"}}}.get)
        assert work_ci_wait._platform(_row(env_key="proj", contexts="proj,gh"), "o/r") is None
        item_id, _ = _parked(tail="waiting on other-org/app#7 checks")
        db.execute("UPDATE work_runs SET env_key = 'proj' WHERE work_item_id = ?", (item_id,))
        [action] = _sweep(item_id)
        assert "no loaded project" in action["result"]
        assert bitbucket["gh"] == []

    @pytest.mark.parametrize("origin,expected", [
        ("git@bitbucket.org:o/r.git", BitbucketPlatform),
        ("ssh://git@bitbucket.org/o/r.git", BitbucketPlatform),
        ("git+ssh://git@bitbucket.org/o/r.git", BitbucketPlatform),
        ("https://user:pw@bitbucket.org/o/r.git", BitbucketPlatform),
        ("git@bitbucket-client:o/r.git", BitbucketPlatform),
        ("https://github.com/o/bitbucket.org-mirror.git", GitHubPlatform),
        ("https://github.com/o/r.git", GitHubPlatform)])
    def test_the_repository_host_picks_the_project(self, bitbucket, monkeypatch, origin, expected):
        configs = {"gh": {"job": {"platform": "github"}}, "bb": work_launch.personal_config()}
        monkeypatch.setattr(work_launch, "_instance_config", configs.get)
        monkeypatch.setattr(work_ci_wait, "_origin", lambda cwd: origin)
        for contexts in ("gh,bb", "bb,gh"):
            assert isinstance(work_ci_wait._platform(_row(contexts=contexts), "o/r"), expected)

    def test_a_bitbucket_repository_is_never_read_with_gh(self, monkeypatch):
        monkeypatch.setattr(work_launch, "personal_config", lambda: {"job": {"platform": "github"}})
        monkeypatch.setattr(work_ci_wait, "_origin", lambda cwd: "git@bitbucket.org:o/r.git")
        assert work_ci_wait._platform(_row(), "o/r") is None


def _row(env_key="", contexts="", cwd=""):
    return {"env_key": env_key, "contexts": contexts, "cwd": cwd}
