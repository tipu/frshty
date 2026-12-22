import json
import inspect
import multiprocessing
import sys
import time
from pathlib import Path
from unittest.mock import patch, MagicMock

import pytest

import core.db as db
import core.state as state
import core.log as log
import features.tickets as tickets_mod
from web.state import _config


@pytest.fixture()
def client(tmp_path):
    state.init(tmp_path)
    log.init(tmp_path, "test")

    saved_argv = sys.argv[:]
    sys.argv = ["frshty"]
    try:
        if "frshty" in sys.modules:
            frshty = sys.modules["frshty"]
        else:
            import frshty
    finally:
        sys.argv = saved_argv

    from fastapi.testclient import TestClient
    from web.state import set_primary_config
    set_primary_config({
        "job": {"key": "test", "port": 8000, "platform": "github", "ticket_system": "jira"},
        "workspace": {
            "root": tmp_path,
            "tickets_dir": "tickets",
            "ticket_layout": "flat",
            "base_branch": "main",
        },
        "features": {"reviews": True, "slack": False},
        "pr": {"auto_pr": True},
        "slack": {},
        "_config_path": tmp_path / "config.toml",
        "_state_dir": tmp_path,
        "_base_url": "http://localhost:8000",
    })
    (tmp_path / "config.toml").write_text("[job]\nkey = 'test'\n")
    return TestClient(frshty.app, raise_server_exceptions=False)


class TestEvents:
    def test_get_events_empty(self, client):
        resp = client.get("/api/events")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_get_events_with_data(self, client):
        log.emit("test_event", "hello")
        resp = client.get("/api/events")
        data = resp.json()
        assert len(data) == 1
        assert data[0]["event"] == "test_event"

    def test_dismiss_event(self, client):
        record = log.emit("evt", "msg")
        resp = client.post(f"/api/events/{record['id']}/dismiss")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ok"

    def test_dismiss_all(self, client):
        log.emit("a", "1")
        log.emit("b", "2")
        resp = client.post("/api/events/dismiss-all")
        assert resp.status_code == 200


class TestStatus:
    def test_returns_shape(self, client):
        resp = client.get("/api/status")
        assert resp.status_code == 200
        data = resp.json()
        assert "job" in data
        assert "features" in data
        assert "unread_total" in data
        assert "counts" in data
        assert "slack_alive" in data


class TestConfig:
    def test_get_config(self, client):
        resp = client.get("/api/config")
        assert resp.status_code == 200
        data = resp.json()
        assert "job" in data
        assert "features" in data

    def test_get_config_raw(self, client):
        resp = client.get("/api/config/raw")
        assert resp.status_code == 200
        data = resp.json()
        assert "content" in data

    def test_save_config_raw(self, client):
        resp = client.post("/api/config/raw", json={"content": "[job]\nkey = 'updated'\n"})
        assert resp.status_code == 200
        assert resp.json()["ok"] is True


class TestSettings:
    def test_update_features(self, client, tmp_path):
        config_file = tmp_path / "config.toml"
        config_file.write_text("[features]\nreviews = true\nslack = false\n")
        resp = client.put("/api/settings", json={"features": {"reviews": False}})
        assert resp.status_code == 200
        assert resp.json()["features"]["reviews"] is False


class TestTickets:
    def test_list_empty(self, client):
        resp = client.get("/api/tickets/list")
        assert resp.status_code == 200
        assert resp.json() == {}

    def test_list_with_tickets(self, client):
        state.save("tickets", {
            "T-1": {"status": "planning", "slug": "T-1-thing"},
            "T-2": {"status": "done", "done_at": "2020-01-01T00:00:00Z"},
        })
        resp = client.get("/api/tickets/list")
        data = resp.json()
        assert "T-1" in data
        assert "T-2" not in data

    def test_old_done_ticket_keeps_its_row(self, client):
        state.save("tickets", {
            "T-1": {"status": "planning", "slug": "T-1-thing"},
            "T-2": {"status": "done", "done_at": "2020-01-01T00:00:00Z"},
        })
        assert "T-2" not in client.get("/api/tickets/list").json()
        assert state.load_ticket("T-2")["status"] == "done"
        data = client.get("/api/tickets/list?include_old=1").json()
        assert data["T-2"]["status"] == "done"
        assert "T-1" in data

    def test_detail_not_found(self, client):
        resp = client.get("/api/tickets/NOPE/detail")
        assert resp.status_code == 404

    def test_detail_found(self, client, tmp_path):
        slug = "T-1-slug"
        state.save("tickets", {"T-1": {"status": "pr_ready", "slug": slug}})
        docs_dir = tmp_path / "tickets" / slug / "docs"
        docs_dir.mkdir(parents=True)
        (docs_dir / "ticket.md").write_text("# T-1\n\nDescription")
        with patch("web.tickets.terminal.session_healthy", return_value={"alive": False, "agent_running": False}):
            resp = client.get("/api/tickets/T-1/detail")
        assert resp.status_code == 200
        data = resp.json()
        assert data["key"] == "T-1"
        assert "ticket.md" in data["docs"]

    def test_docs_file_serves_a_markdown_document_as_text(self, client, tmp_path):
        slug = "T-1-slug"
        state.save("tickets", {"T-1": {"status": "done", "slug": slug}})
        docs_dir = tmp_path / "tickets" / slug / "docs"
        docs_dir.mkdir(parents=True)
        (docs_dir / "research.md").write_text("# findings\n")
        resp = client.get("/api/tickets/T-1/docs/research.md")
        assert resp.status_code == 200
        assert resp.headers["content-type"].startswith("text/plain")
        assert resp.text == "# findings\n"

    def test_docs_file_lets_an_html_document_run_its_own_scripts(self, client, tmp_path):
        slug = "T-1-slug"
        state.save("tickets", {"T-1": {"status": "done", "slug": slug}})
        docs_dir = tmp_path / "tickets" / slug / "docs"
        docs_dir.mkdir(parents=True)
        (docs_dir / "change-explainer.html").write_text("<p>explainer</p>")
        resp = client.get("/api/tickets/T-1/docs/change-explainer.html")
        assert resp.status_code == 200
        policy = resp.headers["content-security-policy"]
        assert policy.split()[0] == "sandbox"
        assert "allow-scripts" in policy
        assert "connect-src blob: data:" in policy
        assert "allow-same-origin" not in policy

    def test_docs_file_runs_nothing_for_a_non_page_document(self, client, tmp_path):
        slug = "T-1-slug"
        state.save("tickets", {"T-1": {"status": "done", "slug": slug}})
        docs_dir = tmp_path / "tickets" / slug / "docs"
        docs_dir.mkdir(parents=True)
        (docs_dir / "diagram.svg").write_text("<svg xmlns='http://www.w3.org/2000/svg'/>")
        resp = client.get("/api/tickets/T-1/docs/diagram.svg")
        assert resp.status_code == 200
        assert resp.headers["content-security-policy"] == "sandbox"

    def test_docs_file_rejects_a_file_type_outside_the_whitelist(self, client, tmp_path):
        slug = "T-1-slug"
        state.save("tickets", {"T-1": {"status": "done", "slug": slug}})
        docs_dir = tmp_path / "tickets" / slug / "docs"
        docs_dir.mkdir(parents=True)
        (docs_dir / "proof.js" ).write_text("run()")
        resp = client.get("/api/tickets/T-1/docs/proof.js")
        assert resp.status_code == 400
        assert resp.json()["error"] == "unsupported file type"

    def test_demo_not_found(self, client):
        state.save("tickets", {"T-1": {"status": "merged", "slug": "T-1-s"}})
        resp = client.get("/api/tickets/T-1/demo")
        assert resp.status_code == 404

    def test_kill_terminal(self, client):
        with patch("web.tickets.terminal.kill_terminal") as mock_kill:
            resp = client.delete("/api/tickets/T-1/terminal")
        assert resp.status_code == 200
        mock_kill.assert_called_once_with("T-1")

    def test_reset_terminal_kills_and_spawns_with_claude(self, client, tmp_path):
        state.save("tickets", {"T-1": {"status": "in_review", "slug": "T-1-s"}})
        with patch("web.tickets.terminal.kill_terminal") as mock_kill, \
             patch("web.tickets.terminal.launch_pane_command") as mock_launch:
            resp = client.post("/api/tickets/T-1/terminal/reset")
        assert resp.status_code == 200
        mock_kill.assert_called_once_with("T-1")
        mock_launch.assert_called_once_with(
            "T-1", str(tmp_path / "tickets" / "T-1-s"),
            "claude --dangerously-skip-permissions")

    def test_reset_terminal_not_found(self, client):
        resp = client.post("/api/tickets/NOPE/terminal/reset")
        assert resp.status_code == 404

    def test_pr_comments_empty(self, client):
        state.save("tickets", {"T-1": {"status": "in_review", "slug": "T-1-s"}})
        resp = client.get("/api/tickets/T-1/pr-comments")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_detail_includes_transitions_and_scheduled_rows(self, client, tmp_path):
        slug = "T-1-slug"
        state.save("tickets", {"T-1": {"status": "new", "slug": slug}})
        state.transition_ticket("T-1", "planning")
        with patch("web.tickets.terminal.session_healthy", return_value={"alive": False, "agent_running": False}):
            resp = client.get("/api/tickets/T-1/detail")
        assert resp.status_code == 200
        data = resp.json()
        assert "transitions" in data
        assert "scheduled_rows" in data
        assert isinstance(data["transitions"], list)
        assert isinstance(data["scheduled_rows"], list)
        assert len(data["transitions"]) >= 1
        last = data["transitions"][-1]
        assert last["prior_status"] == "new"
        assert last["new_status"] == "planning"
        assert last["rejected"] is False

    def test_detail_empty_transitions_and_scheduled_rows(self, client):
        state.save("tickets", {"T-1": {"status": "new", "slug": "s"}})
        with patch("web.tickets.terminal.session_healthy", return_value={"alive": False, "agent_running": False}):
            resp = client.get("/api/tickets/T-1/detail")
        assert resp.status_code == 200
        data = resp.json()
        assert data["transitions"] == []
        assert data["scheduled_rows"] == []

    def test_transitions_endpoint_orders_ascending(self, client):
        state.save("tickets", {"T-1": {"status": "new", "slug": "s"}})
        state.transition_ticket("T-1", "planning")
        state.transition_ticket("T-1", "reviewing")
        resp = client.get("/api/tickets/T-1/transitions")
        assert resp.status_code == 200
        data = resp.json()
        assert data["key"] == "T-1"
        assert [t["new_status"] for t in data["transitions"]] == ["planning", "reviewing"]

    def test_transitions_endpoint_includes_rejected(self, client):
        state.save("tickets", {"T-1": {"status": "new", "slug": "s"}})
        with pytest.raises(state.TicketStateError):
            state.transition_ticket("T-1", "in_review")
        resp = client.get("/api/tickets/T-1/transitions")
        assert resp.status_code == 200
        data = resp.json()
        rejected_rows = [t for t in data["transitions"] if t["rejected"]]
        assert len(rejected_rows) == 1
        assert "Illegal transition" in rejected_rows[0]["rejection_reason"]

    def test_transitions_endpoint_empty(self, client):
        state.save("tickets", {"T-1": {"status": "new", "slug": "s"}})
        resp = client.get("/api/tickets/T-1/transitions")
        assert resp.status_code == 200
        assert resp.json() == {"key": "T-1", "transitions": []}

    def test_status_override_resets_counters(self, client):
        state.save("tickets", {"T-1": {
            "status": "in_review",
            "slug": "T-1-s",
            "ci_fix_attempts": 2,
            "conflict_resolution_attempts": 1,
            "ci_passed": True,
            "checks_started_at": "2026-04-15T00:00:00+00:00",
        }})
        resp = client.post("/api/tickets/T-1/status", json={"status": "pr_failed"})
        assert resp.status_code == 200, resp.text
        ts = state.load("tickets")["T-1"]
        assert ts["status"] == "pr_failed"
        assert ts["ci_fix_attempts"] == 0
        assert ts["conflict_resolution_attempts"] == 0
        assert "ci_passed" not in ts
        assert "checks_started_at" not in ts

    def test_status_override_out_of_tests_failed_resets_the_test_budget(self, client):
        state.save("tickets", {"T-1": {
            "status": "tests_failed",
            "slug": "T-1-s",
            "test_fix_attempts": 3,
            "tests_failed_at": "2026-10-01T03:11:14+00:00",
        }})
        resp = client.post("/api/tickets/T-1/status", json={"status": "testing"})
        assert resp.status_code == 200, resp.text
        ts = state.load("tickets")["T-1"]
        assert ts["status"] == "testing"
        assert ts["test_fix_attempts"] == 0
        assert "tests_failed_at" not in ts

    def test_status_override_illegal_transition(self, client):
        state.save("tickets", {"T-1": {"status": "new", "slug": "T-1-s"}})
        resp = client.post("/api/tickets/T-1/status", json={"status": "in_review"})
        assert resp.status_code == 400, resp.text
        ts = state.load("tickets")["T-1"]
        assert ts["status"] == "new"

    def test_status_override_invalid(self, client):
        state.save("tickets", {"T-1": {"status": "pr_failed", "slug": "T-1-s"}})
        resp = client.post("/api/tickets/T-1/status", json={"status": "garbage"})
        assert resp.status_code == 400

    def test_status_override_not_found(self, client):
        resp = client.post("/api/tickets/NOPE/status", json={"status": "in_review"})
        assert resp.status_code == 404


class TestBlockedResumeEndpoint:
    """Resuming a blocked ticket through the status endpoint.

    The endpoint transitions the row directly and never takes the per-repo
    gate. A resume into a gated stage while a sibling holds the gate leaves two
    rows occupying it, and `_repo_gate_blocked` then names each ticket to the
    other, so neither can enqueue its next stage again.
    """

    def test_resume_to_the_parking_stage_is_accepted(self, client):
        state.save("tickets", {"T-1": {"status": "testing", "slug": "T-1-s"}})
        state.transition_ticket("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "testing"})
        assert resp.status_code == 200, resp.text
        assert state.load("tickets")["T-1"]["status"] == "testing"

    def test_blocked_from_proving_moves_to_pr_ready(self, client):
        state.save("tickets", {"T-1": {"status": "proving", "slug": "T-1-s"}})
        state.transition_ticket("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "pr_ready"})
        assert resp.status_code == 200, resp.text
        ts = state.load("tickets")["T-1"]
        assert ts["status"] == "pr_ready"
        assert "blocked_from" not in ts

    def test_resume_to_another_stage_is_refused(self, client):
        state.save("tickets", {"T-1": {"status": "planning", "slug": "T-1-s"}})
        state.transition_ticket("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "proving"})
        assert resp.status_code == 400, resp.text
        assert state.load("tickets")["T-1"]["status"] == "blocked"

    def test_resume_waits_for_the_repo_gate(self, client, monkeypatch):
        monkeypatch.setitem(_config["job"], "key", state._active_key())
        state.save("tickets", {
            "T-1": {"status": "testing", "slug": "T-1-s"},
            "T-2": {"status": "reviewing", "slug": "T-2-s"},
        })
        state.transition_ticket("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "testing"})
        assert resp.status_code == 409, resp.text
        assert "T-2" in resp.json()["error"]
        assert state.load("tickets")["T-1"]["status"] == "blocked"

    def test_restarting_at_new_is_never_gate_checked(self, client, monkeypatch):
        monkeypatch.setitem(_config["job"], "key", state._active_key())
        state.save("tickets", {
            "T-1": {"status": "testing", "slug": "T-1-s"},
            "T-2": {"status": "reviewing", "slug": "T-2-s"},
        })
        state.transition_ticket("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "new"})
        assert resp.status_code == 200, resp.text
        assert state.load("tickets")["T-1"]["status"] == "new"

    def test_the_gate_check_and_the_transition_share_one_lock(self, client, monkeypatch):
        """Checking the gate and then transitioning outside the lock lets two
        resumes both read a clear gate and both take it."""
        monkeypatch.setitem(_config["job"], "key", state._active_key())
        instance_key = state._active_key()
        held: dict = {}
        real_gate = tickets_mod._repo_gate_blocked
        real_transition = state.transition_ticket

        def spy_gate(key, ticket_key, config=None):
            held["at_check"] = tickets_mod._gate_lock_for(instance_key).locked()
            return real_gate(key, ticket_key, config)

        def spy_transition(key, new_status, **kwargs):
            held["at_transition"] = tickets_mod._gate_lock_for(instance_key).locked()
            return real_transition(key, new_status, **kwargs)

        monkeypatch.setattr(tickets_mod, "_repo_gate_blocked", spy_gate)
        monkeypatch.setattr(state, "transition_ticket", spy_transition)

        state.save("tickets", {"T-1": {"status": "testing", "slug": "T-1-s"}})
        real_transition("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "testing"})
        assert resp.status_code == 200, resp.text
        assert held == {"at_check": True, "at_transition": True}

    def test_an_ordinary_status_change_takes_no_gate_lock(self, client, monkeypatch):
        monkeypatch.setitem(_config["job"], "key", state._active_key())
        instance_key = state._active_key()
        held: dict = {}
        real_transition = state.transition_ticket

        def spy_transition(key, new_status, **kwargs):
            held["locked"] = tickets_mod._gate_lock_for(instance_key).locked()
            return real_transition(key, new_status, **kwargs)

        monkeypatch.setattr(state, "transition_ticket", spy_transition)
        state.save("tickets", {"T-1": {"status": "in_review", "slug": "T-1-s"}})
        resp = client.post("/api/tickets/T-1/status", json={"status": "pr_failed"})
        assert resp.status_code == 200, resp.text
        assert held == {"locked": False}

    def test_a_clear_gate_lets_the_resume_through(self, client, monkeypatch):
        monkeypatch.setitem(_config["job"], "key", state._active_key())
        state.save("tickets", {
            "T-1": {"status": "testing", "slug": "T-1-s"},
            "T-2": {"status": "pr_ready", "slug": "T-2-s"},
        })
        state.transition_ticket("T-1", "blocked")
        resp = client.post("/api/tickets/T-1/status", json={"status": "testing"})
        assert resp.status_code == 200, resp.text
        assert state.load("tickets")["T-1"]["status"] == "testing"


class TestManualTransitionEnqueuesAdvance:
    """A manual transition must emit ticket_advance.

    Work chains forward in two ways only: a finished job emits ticket_advance
    (core/worker.py), or the poll dispatches the ticket (features.tickets.check).
    The poll iterates the tickets the upstream query returned, so a ticket whose
    upstream status has left that query is never dispatched. A manual transition
    that enqueues nothing therefore parks such a ticket for good. DEV-678 sat at
    proving for five days after a redo-proof for exactly this reason.

    Each test uses its own ticket key because the events table is shared for the
    whole test session.
    """

    def _advance_events(self, key):
        import core.db as db
        rows = db.query_all(
            "SELECT id, source, payload, dispatched_at FROM events"
            " WHERE kind='ticket_advance' AND instance_key='test'", ())
        return [r for r in rows if json.loads(r["payload"]).get("ticket_key") == key]

    def test_redo_proof_enqueues_advance(self, client, tmp_path):
        key, slug = "ADV-1", "ADV-1-s"
        docs = tmp_path / "tickets" / slug / "docs"
        docs.mkdir(parents=True)
        (docs / "proof.md").write_text("PROOF: DEMOED\n")
        state.save("tickets", {key: {"status": "pr_ready", "slug": slug}})

        resp = client.post(f"/api/tickets/{key}/redo-proof", json={"feedback": "again"})

        assert resp.status_code == 200, resp.text
        assert state.load("tickets")[key]["status"] == "proving"
        assert not (docs / "proof.md").exists()
        assert (docs / "proof.prev.md").exists()
        events = self._advance_events(key)
        assert len(events) == 1, "redo-proof must emit ticket_advance"
        assert events[0]["dispatched_at"] is None

    def test_status_override_enqueues_advance(self, client):
        key = "ADV-2"
        state.save("tickets", {key: {"status": "in_review", "slug": f"{key}-s"}})

        resp = client.post(f"/api/tickets/{key}/status", json={"status": "pr_failed"})

        assert resp.status_code == 200, resp.text
        events = self._advance_events(key)
        assert len(events) == 1, "status override must emit ticket_advance"
        assert events[0]["dispatched_at"] is None

    def test_rejected_redo_proof_enqueues_nothing(self, client, tmp_path):
        key, slug = "ADV-3", "ADV-3-s"
        (tmp_path / "tickets" / slug / "docs").mkdir(parents=True)
        state.save("tickets", {key: {"status": "new", "slug": slug}})

        resp = client.post(f"/api/tickets/{key}/redo-proof", json={"feedback": ""})

        assert resp.status_code == 400, resp.text
        assert state.load("tickets")[key]["status"] == "new"
        assert self._advance_events(key) == []

    def test_rejected_status_override_enqueues_nothing(self, client):
        key = "ADV-4"
        state.save("tickets", {key: {"status": "new", "slug": f"{key}-s"}})

        resp = client.post(f"/api/tickets/{key}/status", json={"status": "in_review"})

        assert resp.status_code == 400, resp.text
        assert self._advance_events(key) == []

    def test_submit_pr_enqueues_advance(self, client, tmp_path):
        from web import tickets as web_tickets
        key, slug = "ADV-5", "ADV-5-s"
        (tmp_path / "tickets" / slug / "repo1").mkdir(parents=True)
        state.save("tickets", {key: {"status": "pr_ready", "slug": slug,
                                     "branch": "b", "summary": "s"}})
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.create_pr.return_value = {"url": "http://pr/1", "id": 1}

        with patch("web.tickets.make_platform", return_value=platform), \
             patch("web.tickets.subprocess.run",
                   return_value=MagicMock(returncode=0, stdout="b\n", stderr="")), \
             patch("web.tickets._changed_files", return_value=["a.py"]), \
             patch("web.tickets._is_meaningful_change", return_value=True):
            resp = web_tickets._submit_pr_sync(
                key, {"repos": [{"name": "repo1", "title": "t", "description": "d"}]})

        assert getattr(resp, "status_code", 200) == 200, getattr(resp, "body", resp)
        assert state.load("tickets")[key]["status"] == "in_review"
        events = self._advance_events(key)
        assert len(events) == 1, "submit-pr must emit ticket_advance"
        assert events[0]["dispatched_at"] is None

    def test_restart_from_pr_failed_enqueues_advance(self, client):
        key = "ADV-6"
        state.save("tickets", {key: {"status": "pr_failed", "slug": f"{key}-s",
                                     "prs": [{"repo": "r", "id": 1}]}})

        resp = client.post(f"/api/tickets/{key}/restart")

        assert resp.status_code == 200, resp.text
        assert state.load("tickets")[key]["status"] == "in_review"
        events = self._advance_events(key)
        assert len(events) == 1, "restart out of pr_failed must emit ticket_advance"

    def test_restart_from_pr_failed_without_prs_enqueues_advance(self, client):
        key = "ADV-7"
        state.save("tickets", {key: {"status": "pr_failed", "slug": f"{key}-s"}})

        resp = client.post(f"/api/tickets/{key}/restart")

        assert resp.status_code == 200, resp.text
        assert state.load("tickets")[key]["status"] == "pr_ready"
        assert len(self._advance_events(key)) == 1

    def test_restart_from_tests_failed_resumes_testing_with_a_fresh_budget(self, client):
        key = "ADV-7T"
        state.save("tickets", {key: {"status": "tests_failed", "slug": f"{key}-s",
                                     "test_fix_attempts": 3,
                                     "tests_failed_at": "2026-10-01T03:11:14+00:00"}})

        resp = client.post(f"/api/tickets/{key}/restart")

        assert resp.status_code == 200, resp.text
        ts = state.load("tickets")[key]
        assert ts["status"] == "testing"
        assert "test_fix_attempts" not in ts
        assert "tests_failed_at" not in ts
        assert len(self._advance_events(key)) == 1

    def test_restart_into_planning_enqueues_its_own_stage_only(self, client):
        import core.queue as q
        key = "ADV-8"
        state.save("tickets", {key: {"status": "planning", "slug": f"{key}-s"}})

        resp = client.post(f"/api/tickets/{key}/restart")

        assert resp.status_code == 200, resp.text
        tasks = [j["task"] for j in q.jobs_for_ticket("test", key)]
        assert tasks == ["start_planning"], tasks

    def test_unignore_enqueues_advance(self, client):
        key = "ADV-9"
        state.save("tickets", {key: {"status": "ignored", "slug": f"{key}-s",
                                     "discovered_at": "2026-01-01T00:00:00+00:00"}})

        resp = client.post(f"/api/tickets/{key}/unignore")

        assert resp.status_code == 200, resp.text
        assert state.load("tickets")[key]["status"] == "new"
        events = self._advance_events(key)
        assert len(events) == 1, "unignore must emit ticket_advance"

    def test_approve_enqueues_advance(self, client):
        key = "ADV-10"
        state.save("tickets", {key: {"status": "pending_approval", "slug": f"{key}-s",
                                     "discovered_at": "2026-01-01T00:00:00+00:00"}})

        resp = client.post(f"/api/tickets/{key}/approve")

        assert resp.status_code == 200, resp.text
        assert state.load("tickets")[key]["status"] == "new"
        events = self._advance_events(key)
        assert len(events) == 1, "approve must emit ticket_advance"

    def test_approve_prd_enqueues_setup_not_advance(self, client):
        import core.queue as q
        key = "ADV-11"
        state.save("tickets", {key: {"status": "pending_approval", "slug": f"{key}-s",
                                     "source": "prd"}})

        resp = client.post(f"/api/tickets/{key}/approve")

        assert resp.status_code == 200, resp.text
        assert resp.json()["setup_enqueued"] is True
        tasks = [j["task"] for j in q.jobs_for_ticket("test", key)]
        assert tasks == ["setup_prd_ticket"], tasks

    def test_start_dev_enqueues_advance(self, client):
        key = "ADV-12"
        state.save("tickets", {key: {"status": "new", "slug": f"{key}-s"}})
        setup = {"status": "new", "slug": f"{key}-s", "branch": "b",
                 "discovered_at": "2026-01-01T00:00:00+00:00"}

        with patch("web.tickets._tickets_mod._fetch_tickets",
                   return_value=[{"key": key, "summary": "s"}]), \
             patch("web.tickets._tickets_mod._setup_ticket", return_value=setup):
            resp = client.post(f"/api/tickets/{key}/start-dev")

        assert resp.status_code == 200, resp.text
        events = self._advance_events(key)
        assert len(events) == 1, "start-dev must emit ticket_advance"


    def test_start_dev_keeps_stored_ticket_fields(self, client):
        key = "ADV-13"
        state.save("tickets", {key: {"status": "new", "slug": f"{key}-s",
                                     "summary": "Add SDK", "description": "d",
                                     "source": "jira",
                                     "setup_failed_at": "2026-01-01T00:00:00+00:00"}})
        setup = {"status": "new", "slug": f"{key}-s", "branch": "b",
                 "discovered_at": "2026-01-02T00:00:00+00:00"}

        with patch("web.tickets._tickets_mod._fetch_tickets",
                   return_value=[{"key": key, "summary": "Add SDK"}]), \
             patch("web.tickets._tickets_mod._setup_ticket", return_value=setup):
            resp = client.post(f"/api/tickets/{key}/start-dev")

        assert resp.status_code == 200, resp.text
        stored = state.load_ticket(key)
        assert stored["summary"] == "Add SDK"
        assert stored["description"] == "d"
        assert stored["source"] == "jira"
        assert stored["discovered_at"] == "2026-01-02T00:00:00+00:00"
        assert "setup_failed_at" not in stored


class TestSubmitPrScopeGate:
    """The manual Submit PR path must honour the consensus scope verdict.

    Both auto_pr and auto_merge are false on the instance this models, so the
    three dispatcher-side gates never run there and this endpoint was the only
    way a branch reached a PR."""

    def _submit(self, client, tmp_path, key, scope, *, extra_state=None, **data):
        from web import tickets as web_tickets
        slug = f"{key}-s"
        (tmp_path / "tickets" / slug / "repo1").mkdir(parents=True, exist_ok=True)
        ticket = {"status": "pr_ready", "slug": slug,
                  "branch": "b", "summary": "s",
                  "scope_review": {"verdict": "fail",
                                   "reason": "votes codex=FAIL"}}
        ticket.update(extra_state or {})
        state.save("tickets", {key: ticket})
        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.create_pr.return_value = {"url": "http://pr/1", "id": 1}
        with patch("features.tickets._scope_review_state", return_value=scope), \
             patch("web.tickets.make_platform", return_value=platform), \
             patch("web.tickets.subprocess.run",
                   return_value=MagicMock(returncode=0, stdout="b\n", stderr="")), \
             patch("web.tickets._changed_files", return_value=["a.py"]), \
             patch("web.tickets._is_meaningful_change", return_value=True):
            resp = web_tickets._submit_pr_sync(
                key,
                {"repos": [{"name": "repo1", "title": "t", "description": "d"}],
                 **data})
        return resp, platform

    def test_fail_verdict_blocks_the_pr(self, client, tmp_path):
        resp, platform = self._submit(client, tmp_path, "SCOPE-1", "fail")
        assert resp.status_code == 409, getattr(resp, "body", resp)
        body = json.loads(resp.body)
        assert body["scope_review"] == "fail"
        assert body["reason"] == "votes codex=FAIL"
        assert body["report"].endswith("docs/scope-review.md")
        platform.create_pr.assert_not_called()
        assert state.load("tickets")["SCOPE-1"]["status"] == "pr_ready"

    def test_pending_verdict_blocks_the_pr(self, client, tmp_path):
        resp, platform = self._submit(client, tmp_path, "SCOPE-2", "pending")
        assert resp.status_code == 409, getattr(resp, "body", resp)
        platform.create_pr.assert_not_called()
        assert state.load("tickets")["SCOPE-2"]["status"] == "pr_ready"

    def test_force_opens_the_pr_and_records_the_override(self, client, tmp_path):
        resp, platform = self._submit(client, tmp_path, "SCOPE-3", "fail", force=True)
        assert getattr(resp, "status_code", 200) == 200, getattr(resp, "body", resp)
        platform.create_pr.assert_called_once()
        assert state.load("tickets")["SCOPE-3"]["status"] == "in_review"
        rows = db.query_all(
            "SELECT reason FROM ticket_transitions WHERE ticket_key=?"
            " ORDER BY id DESC LIMIT 1", ("SCOPE-3",))
        assert "scope review fail overridden" in rows[0]["reason"]

    def test_the_pr_record_names_the_branch_it_was_opened_from(self, client, tmp_path):
        """A later fix pushes to the branch this record names. A record with no
        branch falls back to the ticket's own branch name, and a worktree on a
        different branch then takes a push that reports success and never
        reaches the PR."""
        resp, platform = self._submit(client, tmp_path, "SCOPE-15", "pass")
        assert getattr(resp, "status_code", 200) == 200, getattr(resp, "body", resp)
        prs = state.load("tickets")["SCOPE-15"]["prs"]
        assert prs[0]["branch"] == "b"

    def test_pass_verdict_opens_the_pr(self, client, tmp_path):
        resp, platform = self._submit(client, tmp_path, "SCOPE-4", "pass")
        assert getattr(resp, "status_code", 200) == 200, getattr(resp, "body", resp)
        platform.create_pr.assert_called_once()
        assert state.load("tickets")["SCOPE-4"]["status"] == "in_review"

    def test_the_verdict_is_read_after_the_commit(self, client, tmp_path):
        """This endpoint runs git add -A and git commit on every worktree before
        it pushes. The commit moves HEAD, and the scope fingerprint is keyed on
        the branch diff, so a verdict read before the commit belongs to a state
        no reviewer saw. The verdict must be read after the commit and before
        the first push."""
        from web import tickets as web_tickets
        key, slug = "SCOPE-6", "SCOPE-6-s"
        (tmp_path / "tickets" / slug / "repo1").mkdir(parents=True)
        state.save("tickets", {key: {"status": "pr_ready", "slug": slug,
                                     "branch": "b", "summary": "s"}})
        committed = {"done": False}

        def fake_run(cmd, *args, **kwargs):
            if "commit" in cmd:
                committed["done"] = True
            return MagicMock(returncode=0, stdout="b\n", stderr="")

        platform = MagicMock()
        platform.push_branch.return_value = {"ok": True}
        platform.create_pr.return_value = {"url": "http://pr/1", "id": 1}
        with patch("features.tickets._scope_review_state",
                   lambda c, t: "pending" if committed["done"] else "pass"), \
             patch("web.tickets.make_platform", return_value=platform), \
             patch("web.tickets.subprocess.run", fake_run), \
             patch("web.tickets._changed_files", return_value=["a.py"]), \
             patch("web.tickets._is_meaningful_change", return_value=True):
            resp = web_tickets._submit_pr_sync(
                key, {"repos": [{"name": "repo1", "title": "t", "description": "d"}]})

        assert resp.status_code == 409, getattr(resp, "body", resp)
        platform.push_branch.assert_not_called()
        platform.create_pr.assert_not_called()
        assert state.load("tickets")[key]["status"] == "pr_ready"

    def test_disabled_verdict_opens_the_pr(self, client, tmp_path):
        resp, platform = self._submit(client, tmp_path, "SCOPE-5", "disabled")
        assert getattr(resp, "status_code", 200) == 200, getattr(resp, "body", resp)
        platform.create_pr.assert_called_once()

    def test_the_fail_body_explains_the_gate_and_names_the_findings(self, client, tmp_path):
        """The Submit PR modal renders this body. The operator decides from it,
        so it has to say what the gate is, what the reviewers found, where the
        full report is, and that the block can be overridden from the modal.
        The old body only said "resubmit with force: true", which no page
        offered."""
        docs = tmp_path / "tickets" / "SCOPE-8-s" / "docs"
        docs.mkdir(parents=True)
        (docs / "scope-review.md").write_text("\n".join([
            "Votes: agy=FAIL, codex=FAIL",
            "Dropped voices: claude (no SCOPE VERDICT line)", "",
            "## agy", "", "Offending changes:", "",
            "- `repo1`: unrelated pacing fix at [src/a.ts:28](file:///x/src/a.ts#L28)",
            "- `repo1`: duplicate route at src/urls.py:36", "",
            "SCOPE VERDICT: FAIL", ""]))
        resp, platform = self._submit(client, tmp_path, "SCOPE-8", "fail")
        assert resp.status_code == 409, getattr(resp, "body", resp)
        body = json.loads(resp.body)
        assert body["can_force"] is True
        assert "claude, codex and agy" in body["what"]
        assert "open the PR anyway" in body["error"]
        assert "force" not in body["error"]
        assert body["votes"] == "agy=FAIL, codex=FAIL"
        assert body["dropped"].startswith("claude")
        assert body["findings"] == [
            "`repo1`: unrelated pacing fix at src/a.ts:28",
            "`repo1`: duplicate route at src/urls.py:36",
        ]
        assert body["report_url"] == "/api/tickets/SCOPE-8/docs/scope-review.md"
        platform.create_pr.assert_not_called()

    def test_pending_queues_the_review_that_unblocks_the_pr(self, client, tmp_path):
        """A pending verdict needs no decision from the operator, only a review.
        The dispatcher enqueues one on its next pass over the ticket; blocking
        the operator without queuing it leaves them waiting on a poll cycle."""
        resp, platform = self._submit(client, tmp_path, "SCOPE-9", "pending")
        assert resp.status_code == 409, getattr(resp, "body", resp)
        body = json.loads(resp.body)
        assert body["queue_state"] == "queued"
        assert body["findings"] == [], "a stale verdict must not show its old findings"
        assert body["report"] == "" and body["report_url"] == "", \
            "the report on disk belongs to the verdict this fingerprint replaced"
        assert "up to 30 minutes" in body["error"]
        assert "open the PR anyway" not in body["error"], \
            "a queued review needs no decision from the operator"
        tasks = [j["task"] for j in db.query_all(
            "SELECT task FROM jobs WHERE ticket_key=?", ("SCOPE-9",))]
        assert "scope_review" in tasks

    def test_a_queued_review_is_not_queued_twice(self, client, tmp_path):
        self._submit(client, tmp_path, "SCOPE-10", "pending")
        resp, _ = self._submit(client, tmp_path, "SCOPE-10", "pending")
        body = json.loads(resp.body)
        assert body["queue_state"] == "running"
        tasks = [j["task"] for j in db.query_all(
            "SELECT task FROM jobs WHERE ticket_key=?", ("SCOPE-10",))]
        assert tasks.count("scope_review") == 1

    def _fail_report(self, tmp_path, key):
        docs = tmp_path / "tickets" / f"{key}-s" / "docs"
        docs.mkdir(parents=True, exist_ok=True)
        (docs / "scope-review.md").write_text("\n".join([
            "Votes: agy=FAIL, codex=FAIL", "",
            "## agy", "", "Offending changes:", "",
            "- `repo1`: unrelated pacing fix at src/a.ts:28", "",
            "SCOPE VERDICT: FAIL", ""]))

    def test_a_fail_verdict_queues_the_correction_that_unblocks_the_pr(self, client, tmp_path):
        """A FAIL names the changes to take off the branch. frshty takes them
        off itself, so the body says that rather than handing the operator a
        list to strip by hand."""
        self._fail_report(tmp_path, "SCOPE-11")
        with patch("features.tickets._repo_gate_blocked", return_value=None):
            resp, platform = self._submit(client, tmp_path, "SCOPE-11", "fail")
        assert resp.status_code == 409, getattr(resp, "body", resp)
        body = json.loads(resp.body)
        assert body["fix_state"] == "queued"
        assert "taking the changes it names off the branch" in body["error"]
        assert "prove the ticket again" in body["error"]
        assert "open the PR anyway" in body["error"]
        tasks = [j["task"] for j in db.query_all(
            "SELECT task FROM jobs WHERE ticket_key=?", ("SCOPE-11",))]
        assert "fix_scope_findings" in tasks
        platform.create_pr.assert_not_called()
        assert state.load("tickets")["SCOPE-11"]["status"] == "pr_ready"

    def test_a_queued_correction_is_not_queued_twice(self, client, tmp_path):
        self._fail_report(tmp_path, "SCOPE-12")
        with patch("features.tickets._repo_gate_blocked", return_value=None):
            self._submit(client, tmp_path, "SCOPE-12", "fail")
            resp, _ = self._submit(client, tmp_path, "SCOPE-12", "fail")
        assert json.loads(resp.body)["fix_state"] == "running"
        tasks = [j["task"] for j in db.query_all(
            "SELECT task FROM jobs WHERE ticket_key=?", ("SCOPE-12",))]
        assert tasks.count("fix_scope_findings") == 1

    def test_a_spent_correction_budget_hands_the_branch_back(self, client, tmp_path):
        """Two corrections that did not move the verdict mean the reviewers and
        the fixer disagree about the ticket. The operator settles that."""
        from core.consensus_scope import MAX_SCOPE_FIX_ATTEMPTS
        self._fail_report(tmp_path, "SCOPE-13")
        with patch("features.tickets._repo_gate_blocked", return_value=None):
            resp, platform = self._submit(
                client, tmp_path, "SCOPE-13", "fail",
                extra_state={"scope_fix": {"attempts": MAX_SCOPE_FIX_ATTEMPTS}})
        body = json.loads(resp.body)
        assert body["fix_state"] == "exhausted"
        assert "by hand" in body["error"]
        assert "open the PR anyway" in body["error"]
        tasks = [j["task"] for j in db.query_all(
            "SELECT task FROM jobs WHERE ticket_key=?", ("SCOPE-13",))]
        assert "fix_scope_findings" not in tasks
        platform.create_pr.assert_not_called()

    def test_an_unfinished_correction_says_so_in_the_block(self, client, tmp_path):
        """The operator decides from this body. A correction that stopped half
        way is a different situation from a verdict the reviewers reached, and
        the override is the only way past it."""
        self._fail_report(tmp_path, "SCOPE-14")
        with patch("features.tickets._repo_gate_blocked", return_value=None):
            resp, platform = self._submit(
                client, tmp_path, "SCOPE-14", "fail",
                extra_state={"scope_fix": {
                    "attempts": 1,
                    "incomplete": "a commit was blocked part way: ruff E501"}})
        assert resp.status_code == 409, getattr(resp, "body", resp)
        body = json.loads(resp.body)
        assert "did not finish" in body["error"]
        assert "ruff E501" in body["error"]
        assert "open the PR anyway" in body["error"]
        assert body["can_force"] is True
        platform.create_pr.assert_not_called()

    def test_only_a_json_true_overrides_the_gate(self, client, tmp_path):
        for i, value in enumerate(["false", "0", 1, {}, [], "true"]):
            key = f"SCOPE-7-{i}"
            resp, platform = self._submit(client, tmp_path, key, "fail",
                                          force=value)
            assert resp.status_code == 409, (value, getattr(resp, "body", resp))
            platform.create_pr.assert_not_called()
            assert state.load("tickets")[key]["status"] == "pr_ready"


class TestDiscardTicket:
    def test_discard_removes_dir_and_state(self, client, tmp_path):
        slug = "T-1-thing"
        state.save("tickets", {"T-1": {"status": "in_review", "slug": slug}})
        ticket_dir = tmp_path / "tickets" / slug
        ticket_dir.mkdir(parents=True)
        (ticket_dir / "file.txt").write_text("hello")
        with patch("web.tickets.terminal.kill_terminal"), \
             patch("web.tickets.get_repos", return_value=[]), \
             patch("core.scheduler.delete"):
            resp = client.delete("/api/tickets/T-1")
        assert resp.status_code == 200
        assert resp.json() == {"status": "discarded"}
        assert not ticket_dir.exists()
        assert "T-1" not in state.load("tickets")

    def test_discard_not_found(self, client):
        resp = client.delete("/api/tickets/NOPE")
        assert resp.status_code == 404

    def test_discard_falls_back_to_sudo_on_permission_error(self, client, tmp_path):
        slug = "T-2-perm"
        state.save("tickets", {"T-2": {"status": "in_review", "slug": slug}})
        ticket_dir = tmp_path / "tickets" / slug
        ticket_dir.mkdir(parents=True)

        def fake_rmtree(path):
            raise PermissionError(13, "Permission denied", str(path))

        sudo_result = MagicMock(returncode=0, stderr=b"")

        def fake_run(cmd, **kwargs):
            if cmd[:3] == ["sudo", "-n", "rm"]:
                Path(cmd[-1]).rmdir()
                return sudo_result
            return MagicMock(returncode=0, stderr=b"")

        with patch("web.tickets.terminal.kill_terminal"), \
             patch("web.tickets.get_repos", return_value=[]), \
             patch("core.scheduler.delete"), \
             patch("shutil.rmtree", side_effect=fake_rmtree), \
             patch("web.tickets.subprocess.run", side_effect=fake_run) as mock_run:
            resp = client.delete("/api/tickets/T-2")
        assert resp.status_code == 200
        sudo_calls = [c for c in mock_run.call_args_list if c.args[0][:3] == ["sudo", "-n", "rm"]]
        assert len(sudo_calls) == 1
        assert not ticket_dir.exists()
        assert "T-2" not in state.load("tickets")

    def test_discard_emits_event_when_cleanup_fully_fails(self, client, tmp_path):
        slug = "T-3-stuck"
        state.save("tickets", {"T-3": {"status": "in_review", "slug": slug}})
        ticket_dir = tmp_path / "tickets" / slug
        ticket_dir.mkdir(parents=True)
        (ticket_dir / "stuck.txt").write_text("x")

        def fake_rmtree(path):
            raise PermissionError(13, "Permission denied", str(path))

        def fake_run(cmd, **kwargs):
            if cmd[:3] == ["sudo", "-n", "rm"]:
                return MagicMock(returncode=1, stderr=b"sudo: a password is required\n")
            return MagicMock(returncode=0, stderr=b"")

        with patch("web.tickets.terminal.kill_terminal"), \
             patch("web.tickets.get_repos", return_value=[]), \
             patch("core.scheduler.delete"), \
             patch("shutil.rmtree", side_effect=fake_rmtree), \
             patch("web.tickets.subprocess.run", side_effect=fake_run):
            resp = client.delete("/api/tickets/T-3")
        assert resp.status_code == 200
        assert "T-3" not in state.load("tickets")
        events = client.get("/api/events").json()
        cleanup_events = [e for e in events if e["event"] == "ticket_discard_cleanup_failed"]
        assert len(cleanup_events) == 1
        assert cleanup_events[0]["meta"]["ticket"] == "T-3"
        assert cleanup_events[0]["meta"]["sudo_rc"] == 1


class TestScheduled:
    def test_empty(self, client):
        resp = client.get("/api/scheduled")
        assert resp.status_code == 200
        assert resp.json() == []

    def test_with_scheduled_items(self, client):
        import core.scheduler as scheduler
        from datetime import datetime, timezone
        token = state.use("test")
        try:
            with patch("core.scheduler.log"):
                scheduler.schedule(
                    "T-1", "create_pr",
                    datetime(2026, 4, 20, 10, 0, tzinfo=timezone.utc),
                    meta={"slug": "s"},
                )
        finally:
            state.reset(token)
        resp = client.get("/api/scheduled")
        assert resp.status_code == 200
        data = resp.json()
        keys = [item.get("key") for item in data]
        assert "T-1" in keys, f"expected T-1 in scheduled list, got {keys}"
        t1 = next(item for item in data if item["key"] == "T-1")
        assert t1["type"] == "scheduled_pr"
        assert t1.get("action") == "create_pr"


class TestReviews:
    def test_list_empty(self, client):
        resp = client.get("/api/reviews")
        assert resp.status_code == 200

    def test_submit_no_url(self, client):
        resp = client.post("/api/reviews/submit", json={"url": ""})
        assert resp.status_code == 400

    def test_submit_invalid_url(self, client):
        resp = client.post("/api/reviews/submit", json={"url": "https://not-github.com/foo"})
        assert resp.status_code == 400

    def test_submit_valid_url(self, client):
        with patch("web.reviews.multiprocessing.Process") as mock_proc:
            mock_proc.return_value = MagicMock()
            resp = client.post("/api/reviews/submit", json={"url": "https://github.com/org/repo/pull/123"})
        assert resp.status_code == 200
        data = resp.json()
        assert data["pr_id"] == 123
        assert data["repo"] == "org/repo"
        process = mock_proc.call_args.kwargs
        inspect.signature(process["target"]).bind(*process["args"])

    def test_submit_reaps_the_review_process(self, client):
        started = []
        real_process = multiprocessing.Process

        def record(*args, **kwargs):
            process = real_process(target=time.sleep, args=(0,), daemon=True)
            started.append(process)
            return process

        with patch("web.reviews.multiprocessing.Process", side_effect=record):
            resp = client.post("/api/reviews/submit", json={"url": "https://github.com/org/repo/pull/124"})
        assert resp.status_code == 200
        stat = Path(f"/proc/{started[0].pid}/stat")
        deadline = time.monotonic() + 10
        while stat.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        assert not stat.exists()


class TestRerunReview:
    def test_rerun_missing_review_404(self, client):
        resp = client.post("/api/reviews/norepo/999/rerun")
        assert resp.status_code == 404

    def test_rerun_starts_background_review(self, client, tmp_path):
        branch_dir = tmp_path / "reviews" / "myrepo" / "JIRA-7-branch"
        branch_dir.mkdir(parents=True)
        (branch_dir / "queued_comments.json").write_text(json.dumps(
            [{"pr_id": 5, "repo": "myrepo", "pr_url": "http://pr/5", "status": "pending"}]))
        (branch_dir / "review.json").write_text(json.dumps(
            {"source_branch": "JIRA-7-branch", "pr_url": "http://pr/5", "pr_id": 5}))
        with patch("web.reviews.threading.Thread") as mock_thread:
            mock_thread.return_value = MagicMock()
            resp = client.post("/api/reviews/myrepo/5/rerun")
        assert resp.status_code == 200
        assert resp.json()["status"] == "started"
        mock_thread.assert_called_once()

    def test_rerun_inflight_reported_in_info(self, client, tmp_path):
        import web.reviews as wr
        branch_dir = tmp_path / "reviews" / "myrepo" / "JIRA-8-branch"
        branch_dir.mkdir(parents=True)
        (branch_dir / "queued_comments.json").write_text(json.dumps(
            [{"pr_id": 6, "repo": "myrepo", "pr_url": "http://pr/6", "status": "pending"}]))
        (branch_dir / "review.json").write_text(json.dumps({"source_branch": "JIRA-8-branch"}))
        with wr._rerun_inflight_lock:
            wr._rerun_inflight.add(("myrepo", 6))
        try:
            with patch("web.reviews.make_platform", return_value=MagicMock()), \
                 patch("web.reviews.make_ticket_system", return_value=None):
                resp = client.get("/api/reviews/myrepo/6/info")
            assert resp.json()["rerunning"] is True
            resp = client.post("/api/reviews/myrepo/6/rerun")
            assert resp.json()["status"] == "in_progress"
        finally:
            with wr._rerun_inflight_lock:
                wr._rerun_inflight.discard(("myrepo", 6))


class TestReviewInfoReadsTheProvidersOwnVerdict:
    """The info route took a provider argument but always read the unsuffixed
    review.json, so the codex tab showed claude's verdict. On
    django-api#175 that printed 'approved' above eleven codex blockers."""

    def _seed(self, tmp_path):
        branch_dir = tmp_path / "reviews" / "myrepo" / "JIRA-9-branch"
        branch_dir.mkdir(parents=True)
        for suffix in ("", ".codex"):
            (branch_dir / f"queued_comments{suffix}.json").write_text(json.dumps(
                [{"pr_id": 7, "repo": "myrepo", "pr_url": "http://pr/7", "status": "pending"}]))
        (branch_dir / "review.json").write_text(json.dumps(
            {"source_branch": "JIRA-9-branch", "verdict": "approved", "summary": "claude"}))
        (branch_dir / "review.codex.json").write_text(json.dumps(
            {"source_branch": "JIRA-9-branch", "verdict": "changes_requested", "summary": "codex"}))

    def _info(self, client, provider):
        with patch("web.reviews.make_platform", return_value=MagicMock()), \
             patch("web.reviews.make_ticket_system", return_value=None):
            return client.get(f"/api/reviews/myrepo/7/info?provider={provider}").json()

    def test_the_codex_tab_shows_the_codex_verdict(self, client, tmp_path):
        self._seed(tmp_path)
        data = self._info(client, "codex")
        assert data["verdict"] == "changes_requested"
        assert data["summary"] == "codex"

    def test_the_claude_tab_still_shows_the_claude_verdict(self, client, tmp_path):
        self._seed(tmp_path)
        data = self._info(client, "claude")
        assert data["verdict"] == "approved"
        assert data["summary"] == "claude"
