import base64
import importlib.util
import io
import json
import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import core.db as db
from services import work_artifacts, work_ci_wait, work_launch, work_store
from web.work import router as work_router


def _mkitem(objective="do the thing", **kw):
    return work_store.create_item(objective, **kw)


def _mkrun(item_id, session_id, tmux_key, cwd, agent_started=True, **kw):
    """A run, with the SessionStart its agent would have delivered.

    A run holding no agent event is one whose agent never started, and the
    resume and sweep paths both read that as work nobody can resume."""
    run_id = work_store.add_run(item_id, session_id, tmux_key, cwd, **kw)
    if agent_started:
        db.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at)"
            " VALUES (?, ?, 'SessionStart', '{}', ?)",
            (item_id, run_id, datetime.now(timezone.utc).isoformat()))
    return run_id


class TestMigration:
    def test_tables_exist(self):
        names = {r["name"] for r in db.query_all(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        assert {"work_items", "work_runs", "work_events"} <= names

    def test_migration_idempotent(self, tmp_path):
        import pathlib
        sql = pathlib.Path("migrations/014_work_layer.sql").read_text()
        import sqlite3
        conn = sqlite3.connect(tmp_path / "t.db")
        conn.executescript(sql)
        conn.executescript(sql)
        rows = conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
        assert len([r for r in rows if r[0].startswith("work_")]) == 3


class TestTransitions:
    def test_stop_flips_to_needs_you(self):
        item_id = _mkitem()
        work_store.add_run(item_id, "sid-stop-1", "work-1", "/tmp")
        ok = work_store.record_event("sid-stop-1", "Stop", {"last_assistant_message": "did the thing"})
        assert ok is True
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "did the thing" in item["stop_reason"]
        run = db.query_one("SELECT status FROM work_runs WHERE session_id = 'sid-stop-1'")
        assert run["status"] == "stopped"

    def test_unknown_session_writes_nothing(self):
        before = db.query_one("SELECT COUNT(*) AS n FROM work_events")["n"]
        ok = work_store.record_event("sid-nonexistent", "Stop", {})
        assert ok is False
        after = db.query_one("SELECT COUNT(*) AS n FROM work_events")["n"]
        assert after == before

    def test_prompt_resumes_working(self):
        item_id = _mkitem()
        work_store.add_run(item_id, "sid-resume-1", "work-2", "/tmp")
        work_store.record_event("sid-resume-1", "Stop", {})
        work_store.record_event("sid-resume-1", "UserPromptSubmit", {})
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"

    def test_a_prompt_event_is_stored_with_its_secret_redacted(self):
        item_id = _mkitem()
        work_store.add_run(item_id, "sid-prompt-secret", "work-2", "/tmp")
        work_store.record_event("sid-prompt-secret", "UserPromptSubmit",
                                {"prompt": "use password: Hunter2!x for the login"})
        rows = db.query_all("SELECT payload FROM work_events WHERE work_item_id = ? "
                            "AND kind = 'UserPromptSubmit'", (item_id,))
        assert rows and all("Hunter2!x" not in r["payload"] for r in rows)
        assert any("password: [redacted]" in r["payload"] for r in rows)

    def test_session_end_keeps_done(self):
        item_id = _mkitem()
        work_store.add_run(item_id, "sid-done-1", "work-3", "/tmp")
        work_store.apply_action(item_id, "done")
        work_store.record_event("sid-done-1", "SessionEnd", {"reason": "exit"})
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "done"

    def test_launch_failed_marks_item(self):
        item_id = _mkitem()
        run_id = work_store.add_run(item_id, "sid-fail-1", "work-4", "/tmp")
        work_store.mark_launch_failed(run_id, "tmux exploded")
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"
        assert "tmux exploded" in item["stop_reason"]


class TestAcknowledgement:
    """A task the agent reports done waits for the operator to acknowledge it.

    The operator marking a task done is a confirmation already, so it goes
    straight to done. Only the agent's own report parks a task in needs_ack."""

    def _reported_done(self, monkeypatch, objective="agent reported done"):
        from unittest.mock import MagicMock
        item_id = _mkitem(objective)
        work_store.add_run(item_id, f"sid-ack-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-ack-{item_id}", "Stop", {})
        monkeypatch.setattr(work_store, "last_assistant_text", lambda p: "All done.\nWORK_DONE")
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        work_store.maybe_autocontinue(f"sid-ack-{item_id}", "/tmp/t.jsonl")
        return item_id

    def _state(self, item_id):
        return db.query_one(
            "SELECT state, archived_at FROM work_items WHERE id = ?", (item_id,))

    def test_the_agent_report_parks_the_task_in_needs_ack(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        assert self._state(item_id)["state"] == "needs_ack"

    def test_a_finished_pull_request_review_is_acknowledged_automatically(self, monkeypatch):
        item_id = self._reported_done(
            monkeypatch, "Review pull request #7 in repository 'app' (branch: b).")
        assert self._state(item_id)["state"] == "done"
        assert self._state(item_id)["archived_at"]
        kinds = {e["kind"] for e in work_store.item_detail(item_id)["events"]}
        assert {"self_reported_done", "auto_ack"} <= kinds
        assert "operator_ack" not in kinds

    def test_a_task_that_only_mentions_a_review_still_waits(self, monkeypatch):
        item_id = self._reported_done(
            monkeypatch, 'auto ack every "Review pull request #..." task')
        assert self._state(item_id)["state"] == "needs_ack"

    def test_a_review_that_asks_a_question_still_waits_for_the_operator(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id = _mkitem("Review pull request #8 in repository 'app' (branch: b).")
        sid = f"sid-ack-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_event(sid, "Stop", {})
        monkeypatch.setattr(work_store, "last_assistant_text",
                            lambda p: "The POST was refused. Should I retry?")
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        assert work_store.maybe_autocontinue(sid, "/tmp/t.jsonl") == "question"
        assert self._state(item_id)["state"] == "needs_you"

    def test_the_operator_marking_it_done_skips_the_acknowledgement(self):
        item_id = _mkitem("operator marked done")
        work_store.apply_action(item_id, "done")
        assert self._state(item_id)["state"] == "done"

    def test_acknowledging_completes_the_task(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        assert "error" not in work_store.apply_action(item_id, "ack")
        assert self._state(item_id)["state"] == "done"
        kinds = {e["kind"] for e in work_store.item_detail(item_id)["events"]}
        assert "operator_ack" in kinds

    def test_acknowledging_files_the_task_in_the_archive_in_the_same_step(self, monkeypatch):
        item_id = self._reported_done(monkeypatch, "ack files it")
        assert "error" not in work_store.apply_action(item_id, "ack")
        assert self._state(item_id)["archived_at"]
        kinds = [e["kind"] for e in work_store.item_detail(item_id)["events"]]
        assert {"operator_ack", "operator_archive"} <= set(kinds)
        assert item_id not in {r["id"] for r in work_store.grouped_items()["done"]}
        archived = work_store.grouped_items(q="ack files it", archived=True)
        assert item_id in {r["id"] for rows in archived.values() for r in rows}

    def test_acknowledging_a_task_waiting_on_a_question_changes_nothing(self):
        item_id = _mkitem("asked the operator")
        db.execute("UPDATE work_items SET state = 'needs_you', pending_question = 'q' "
                   "WHERE id = ?", (item_id,))
        assert "error" in work_store.apply_action(item_id, "ack")
        row = self._state(item_id)
        assert row["state"] == "needs_you"
        assert not row["archived_at"]

    def test_acknowledging_marks_the_task_as_confirmed_by_the_operator(self, monkeypatch):
        item_id = self._reported_done(monkeypatch, "confirmed by the operator")
        work_store.apply_action(item_id, "ack")
        row = next(r for r in work_store.grouped_items(q="confirmed by the operator")["done"]
                   if r["id"] == item_id)
        assert row["operator_confirmed"]
        assert work_store.item_detail(item_id)["item"]["done_source"] == "operator"

    def test_archiving_acknowledges_and_files_the_task_in_one_step(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        assert "error" not in work_store.apply_action(item_id, "archive")
        row = self._state(item_id)
        assert row["state"] == "done"
        assert row["archived_at"]

    def test_an_unfinished_task_cannot_be_acknowledged(self):
        item_id = _mkitem("still working")
        assert "error" in work_store.apply_action(item_id, "ack")
        assert self._state(item_id)["state"] == "agent_working"

    def test_a_completed_task_cannot_be_acknowledged_twice(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        work_store.apply_action(item_id, "ack")
        assert "error" in work_store.apply_action(item_id, "ack")

    def test_reopening_sends_the_task_back(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        work_store.apply_action(item_id, "reopen")
        assert self._state(item_id)["state"] == "needs_you"

    def test_the_board_shows_it_before_the_working_group(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        groups = work_store.grouped_items()
        assert item_id in {r["id"] for r in groups["needs_ack"]}
        assert item_id not in {r["id"] for r in groups["done"]}
        order = list(groups)
        assert order.index("needs_ack") < order.index("agent_working")

    def test_the_archive_view_leaves_out_an_unacknowledged_task(self, monkeypatch):
        item_id = self._reported_done(monkeypatch, "archive view billing task")
        archived = work_store.grouped_items(q="archive view billing task", archived=True)
        assert item_id not in {r["id"] for rows in archived.values() for r in rows}

    def test_archive_all_leaves_an_unacknowledged_task_on_the_board(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        work_store.archive_completed()
        assert self._state(item_id)["archived_at"] is None

    def test_a_late_hook_event_cannot_resurrect_it(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        work_store.record_event(f"sid-ack-{item_id}", "UserPromptSubmit", {})
        assert self._state(item_id)["state"] == "needs_ack"

    def test_a_reply_is_refused_until_it_is_reopened(self, monkeypatch):
        item_id = self._reported_done(monkeypatch)
        assert "reopen" in work_store.reply(item_id, "hello")["error"]

    def test_a_follow_up_can_launch_before_it_is_acknowledged(self, monkeypatch):
        from services import work_launch
        item_id = self._reported_done(monkeypatch)
        monkeypatch.setattr(work_launch, "personal_config", lambda: None)
        out = work_launch.launch_followup(item_id, "next step")
        assert "not done" not in out.get("error", "")


class TestCheckpointCloses:
    """A turn that ends on a closed checkpoint is done, as if it ended on WORK_DONE.

    The operator typed "echo WORK_DONE" into sessions whose work was finished
    and whose agent had only forgotten the marker. A checkpoint that names
    anything open, or a message that asks the operator something, keeps the
    task with the operator."""

    def _turn(self, monkeypatch, tail, pending_question="", bg=False):
        item_id = _mkitem("checkpoint task")
        sid = f"sid-cp-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_event(sid, "Stop", {})
        if pending_question:
            db.execute("UPDATE work_items SET pending_question = ? WHERE id = ?",
                       (pending_question, item_id))
        monkeypatch.setattr(work_store, "last_assistant_text", lambda p: tail)
        monkeypatch.setattr(work_store, "pending_background_tasks",
                            lambda p, since="": {"t1"} if bg else set())
        sent = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sent)
        return item_id, work_store.maybe_autocontinue(sid, "/tmp/t.jsonl"), sent

    def _state(self, item_id):
        return db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))["state"]

    def test_a_closed_checkpoint_reports_the_task_done(self, monkeypatch):
        item_id, out, sent = self._turn(
            monkeypatch, "I merged PR #3.\n**Checkpoint:** the fix is merged and deployed.")
        assert out == "needs_ack"
        assert self._state(item_id) == "needs_ack"
        sent.assert_not_called()
        done = [e for e in work_store.item_detail(item_id)["events"]
                if e["kind"] == "self_reported_done"]
        assert json.loads(done[0]["payload"])["marker"] == "checkpoint"

    @pytest.mark.parametrize("tail", [
        "Checkpoint: deployed successfully; no outstanding work.",
        "Checkpoint: nothing left to do, PR #3 merged.",
    ])
    def test_a_negated_open_word_still_closes_the_task(self, monkeypatch, tail):
        item_id, out, _ = self._turn(monkeypatch, tail)
        assert out == "needs_ack"
        assert self._state(item_id) == "needs_ack"

    @pytest.mark.parametrize("tail", [
        "Checkpoint: explanation delivered; waiting for your build decision on the board.",
        "Checkpoint: I am blocked on your login; PR #14 is ready.",
        "Checkpoint: PR #9 opened, CI is running.",
        "Checkpoint: part one shipped, part two remains.",
        "Checkpoint: Patch committed; deployment outstanding.",
        "Checkpoint: fix pushed, still unmerged.",
        "Checkpoint: No deployment; waiting for CI.",
        "Checkpoint: merged.\nShould I also clean up the branch?",
        "The fix is merged and deployed.",
        "Checkpoint: merged and deployed.\nPROGRESS: next I check the logs.",
    ])
    def test_an_open_checkpoint_or_a_question_keeps_the_task(self, monkeypatch, tail):
        item_id, out, _ = self._turn(monkeypatch, tail)
        assert out != "needs_ack"
        assert self._state(item_id) not in ("needs_ack", "done")

    def test_a_pending_question_keeps_the_task(self, monkeypatch):
        item_id, out, _ = self._turn(
            monkeypatch, "Checkpoint: merged and deployed.", pending_question='{"questions": []}')
        assert out == "question"
        assert self._state(item_id) == "needs_you"

    def test_a_running_background_task_keeps_the_task(self, monkeypatch):
        item_id, out, _ = self._turn(monkeypatch, "Checkpoint: merged and deployed.", bg=True)
        assert out == "waiting_external"
        assert self._state(item_id) == "waiting_external"

    def test_work_done_still_records_its_own_marker(self, monkeypatch):
        item_id, out, _ = self._turn(monkeypatch, "Checkpoint: open items remain.\nWORK_DONE")
        assert out == "needs_ack"
        done = [e for e in work_store.item_detail(item_id)["events"]
                if e["kind"] == "self_reported_done"]
        assert json.loads(done[0]["payload"])["marker"] == "WORK_DONE"


class TestGrouping:
    def test_five_groups(self):
        now = datetime.now(timezone.utc)
        fresh = _mkitem("working fresh")
        stale = _mkitem("working stale")
        needs = _mkitem("needs op")
        snoozed = _mkitem("snoozed future")
        expired = _mkitem("snooze expired")
        done = _mkitem("finished")
        db.execute("UPDATE work_items SET state='needs_you' WHERE id = ?", (needs,))
        db.execute("UPDATE work_items SET state='done' WHERE id = ?", (done,))
        db.execute(
            "UPDATE work_items SET state='waiting_external', snoozed_until=? WHERE id = ?",
            ((now + timedelta(hours=2)).isoformat(), snoozed),
        )
        db.execute(
            "UPDATE work_items SET state='waiting_external', snoozed_until=? WHERE id = ?",
            ((now - timedelta(hours=2)).isoformat(), expired),
        )
        db.execute(
            "UPDATE work_items SET updated_at=? WHERE id = ?",
            ((now - timedelta(minutes=31)).isoformat(), stale),
        )
        groups = work_store.grouped_items(now)
        ids = {g: {r["id"] for r in rows} for g, rows in groups.items()}
        assert fresh in ids["agent_working"]
        assert stale in ids["failed_stale"]
        assert needs in ids["needs_you"]
        assert snoozed in ids["waiting_external"]
        assert expired in ids["needs_you"]
        assert done in ids["done"]

    def test_stale_boundary(self):
        now = datetime.now(timezone.utc)
        fresh = _mkitem("29 min old")
        db.execute("UPDATE work_items SET updated_at=? WHERE id = ?",
                   ((now - timedelta(minutes=29)).isoformat(), fresh))
        groups = work_store.grouped_items(now)
        assert fresh in {r["id"] for r in groups["agent_working"]}

    def test_empty_groups_are_lists(self):
        groups = work_store.grouped_items()
        assert set(groups.keys()) == set(work_store.GROUPS)
        for rows in groups.values():
            assert isinstance(rows, list)

    def test_search_filters_by_objective(self):
        hit = _mkitem("merge the billing PR")
        miss = _mkitem("update the readme")
        groups = work_store.grouped_items(q="BILLING")
        ids = {r["id"] for rows in groups.values() for r in rows}
        assert hit in ids
        assert miss not in ids

    def test_an_old_completed_task_stays_on_the_board_until_it_is_archived(self):
        now = datetime.now(timezone.utc)
        old = _mkitem("ancient billing task")
        db.execute("UPDATE work_items SET state='done', updated_at=? WHERE id = ?",
                   ((now - timedelta(days=30)).isoformat(), old))
        assert old in {r["id"] for r in work_store.grouped_items(now)["done"]}
        work_store.apply_action(old, "archive")
        assert old not in {r["id"] for r in work_store.grouped_items(now)["done"]}
        assert old in {r["id"] for r in work_store.grouped_items(now, archived=True)["done"]}

    def test_a_board_search_finds_an_archived_task(self):
        now = datetime.now(timezone.utc)
        archived = _mkitem("archived billing task")
        db.execute("UPDATE work_items SET state='done' WHERE id = ?", (archived,))
        work_store.apply_action(archived, "archive")
        assert archived not in {r["id"] for r in work_store.grouped_items(now)["done"]}
        assert archived in {r["id"] for r in work_store.grouped_items(now, q="billing")["done"]}

    def test_a_board_search_still_finds_a_task_on_the_board(self):
        now = datetime.now(timezone.utc)
        on_board = _mkitem("board billing task")
        db.execute("UPDATE work_items SET state='done' WHERE id = ?", (on_board,))
        assert on_board in {r["id"] for r in work_store.grouped_items(now, q="billing")["done"]}

    def test_an_archive_search_leaves_out_the_tasks_on_the_board(self):
        now = datetime.now(timezone.utc)
        on_board = _mkitem("board billing task")
        archived = _mkitem("archived billing task")
        db.execute("UPDATE work_items SET state='done' WHERE id IN (?, ?)", (on_board, archived))
        work_store.apply_action(archived, "archive")
        ids = {r["id"] for r in work_store.grouped_items(now, q="billing", archived=True)["done"]}
        assert archived in ids
        assert on_board not in ids

    def test_the_archive_view_leaves_out_a_running_task(self):
        now = datetime.now(timezone.utc)
        running = _mkitem("running billing task")
        db.execute("UPDATE work_items SET state='agent_working' WHERE id = ?", (running,))
        groups = work_store.grouped_items(now, archived=True)
        assert running not in {r["id"] for rows in groups.values() for r in rows}

    def test_done_items_are_sorted_by_completion_time_descending(self):
        now = datetime.now(timezone.utc)
        completed_first = _mkitem("completed first")
        completed_last = _mkitem("completed last")
        db.execute(
            "UPDATE work_items SET state='done', priority=10, updated_at=? WHERE id = ?",
            (now.isoformat(), completed_first),
        )
        db.execute(
            "UPDATE work_items SET state='done', priority=0, updated_at=? WHERE id = ?",
            ((now - timedelta(hours=1)).isoformat(), completed_last),
        )
        db.execute(
            "INSERT INTO work_events(work_item_id, kind, created_at) VALUES (?, 'operator_done', ?)",
            (completed_first, (now - timedelta(hours=2)).isoformat()),
        )
        db.execute(
            "INSERT INTO work_events(work_item_id, kind, created_at) VALUES (?, 'self_reported_done', ?)",
            (completed_last, (now - timedelta(hours=1)).isoformat()),
        )

        done_ids = [
            row["id"] for row in work_store.grouped_items(now, q="completed")["done"]
        ]

        assert done_ids == [completed_last, completed_first]


class TestIntake:
    def _client(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from web.work import router
        a = FastAPI()
        a.include_router(router)
        return TestClient(a)

    def test_intake_creates_item_and_run(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "ship the widget"})
        assert r.status_code == 200, r.text
        d = r.json()
        mock_launch.assert_called_once()
        args = mock_launch.call_args
        assert args.args[0] == f"work-{d['item_id']}"
        assert args.args[2] == d["session_id"]
        assert d["session_id"] != ""
        assert "ship the widget" in args.args[3]
        assert args.args[4] is True
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (d["item_id"],))
        assert item["state"] == "agent_working"
        run = db.query_one("SELECT status FROM work_runs WHERE id = ?", (d["run_id"],))
        assert run["status"] == "launched"

    def test_intake_points_the_session_at_the_artifact_store(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        store = tmp_path / "artifact-store"
        monkeypatch.setattr(work_artifacts, "root", lambda: store)
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "make a page"})
        assert r.status_code == 200, r.text
        item_id = r.json()["item_id"]
        context = mock_launch.call_args.args[3]
        folder = store / f"work-{item_id}"
        assert folder.is_dir()
        assert f"write it under {folder}/" in context
        assert "Never write such a file to /tmp" in context
        assert "Never publish an HTML page to the hosted Claude artifact service" in context
        assert ("other prose document for the operator as a self-contained .html file, "
                "never as Markdown or plain text") in context

    def test_intake_asks_every_report_for_a_tldr(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        monkeypatch.setattr(work_artifacts, "root", lambda: tmp_path / "artifact-store")
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "write me a report"})
        assert r.status_code == 200, r.text
        context = mock_launch.call_args.args[3]
        assert work_store.TLDR_RULE in context
        assert work_store.PLAIN_REPORT_RULE in context
        assert "Open every such document with a TL;DR section" in context
        assert f"runs past {work_store.TLDR_LONG_WORDS} words" in context
        assert "<stem>-tldr.html" in context

    def test_intake_adds_deepseek_to_every_consensus(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        monkeypatch.setattr(work_artifacts, "root", lambda: tmp_path / "artifact-store")
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "confer with the boys on this plan"})
        assert r.status_code == 200, r.text
        context = mock_launch.call_args.args[3]
        assert work_store.confer_rule(reg.config) in context
        assert "confer with the boys" in work_store.confer_rule(reg.config)
        assert "OPENCODE_DISABLE_CLAUDE_CODE=1 opencode run -m openrouter/deepseek/deepseek-v4.1-flash" in context

    def test_launch_and_continue_point_agents_at_the_secret_script(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        monkeypatch.setattr(work_artifacts, "root", lambda: tmp_path / "artifact-store")
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            r = self._client().post("/api/work/intake", json={"text": "deploy the staging app"})
        assert r.status_code == 200, r.text
        assert work_store.SECRET_RULE in mock_launch.call_args.args[3]
        assert work_store.SECRET_RULE in work_store.CONTINUE_PROMPT_TEMPLATE
        assert "python3 /app/scripts/secret.py <name>" in work_store.SECRET_RULE

    def test_launch_and_continue_send_agents_past_a_blocked_site(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        monkeypatch.setattr(work_artifacts, "root", lambda: tmp_path / "artifact-store")
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            r = self._client().post("/api/work/intake", json={"text": "estimate the cost of a rental car"})
        assert r.status_code == 200, r.text
        assert work_store.BLOCKED_SITE_RULE in mock_launch.call_args.args[3]
        assert work_store.BLOCKED_SITE_RULE in work_store.continue_prompt()
        assert "AskUserQuestion" in work_store.BLOCKED_SITE_RULE
        assert f"Do not print {work_store.DONE_MARKER} before the operator" in work_store.BLOCKED_SITE_RULE
        asked = "Three sites refused.\nDo you accept the estimate of $870 as the answer?"
        assert work_store._blocked_on_operator(asked)
        assert not work_store._closes_on_checkpoint(asked)

    @pytest.mark.parametrize("job_key, asked", [("frshty", True), ("personal", False)])
    def test_intake_asks_for_a_live_check_only_where_it_runs(self, tmp_path, monkeypatch,
                                                             job_key, asked):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        monkeypatch.setattr(work_artifacts, "root", lambda: tmp_path / "artifact-store")
        reg = MagicMock()
        reg.config = {"job": {"key": job_key}, "workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "fix the gate"})
        assert r.status_code == 200, r.text
        context = mock_launch.call_args.args[3]
        assert (work_store.LIVE_CHECK_RULE in context) is asked
        assert "one-line checkpoint that starts with `Checkpoint:`" in context

    def test_intake_tells_claude_to_navigate_with_lsp(self, tmp_path, monkeypatch):
        from unittest.mock import patch, MagicMock
        from services import work_artifacts
        import core.llm as llm
        monkeypatch.setattr(work_artifacts, "root", lambda: tmp_path / "artifact-store")
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude") as mock_launch, \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "find the callers of split_pin"})
        assert r.status_code == 200, r.text
        context = mock_launch.call_args.args[3]
        assert llm.LSP_RULE in context

    def test_intake_launch_failure_marks_item(self, tmp_path):
        from unittest.mock import patch, MagicMock
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude", side_effect=RuntimeError("boom")), \
             patch("services.work_launch.log.emit"):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "doomed"})
        assert r.status_code == 500
        item_id = r.json()["item_id"]
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"
        assert "boom" in item["stop_reason"]

    def test_intake_without_personal_is_503(self):
        from unittest.mock import patch
        with patch("services.work_launch.runtime.instances", return_value=None):
            client = self._client()
            r = client.post("/api/work/intake", json={"text": "anything"})
        assert r.status_code == 503

    def test_intake_rejects_empty(self):
        client = self._client()
        r = client.post("/api/work/intake", json={"text": "   "})
        assert r.status_code == 400

    def test_items_endpoint_renders_without_personal(self):
        from unittest.mock import patch
        with patch("services.work_launch.runtime.instances", return_value=None):
            client = self._client()
            r = client.get("/api/work/items")
        assert r.status_code == 200
        d = r.json()
        assert set(d["groups"].keys()) == set(work_store.GROUPS)
        assert d["personal_loaded"] is False

    def test_work_page_renders(self):
        client = self._client()
        r = client.get("/work")
        assert r.status_code == 200
        assert "Needs you" in r.text

    def test_work_detail_collapses_consecutive_tool_calls_by_default(self):
        r = self._client().get("/work/1")

        assert r.status_code == 200
        assert '<details v-else-if="e.kind === \'tools\'" class="tl-tools">' in r.text
        assert "e.entries.length }} tool call" in r.text
        assert "previous.kind === \"tools\"" in r.text
        assert '<details v-else-if="e.kind === \'tools\'" class="tl-tools" open>' not in r.text

    def test_work_detail_reports_load_and_render_failures(self):
        r = self._client().get("/work/1")

        assert r.status_code == 200
        assert "Loading work item…" in r.text
        assert "Unable to load this work item:" in r.text
        assert 'id="work-fatal"' in r.text
        assert "setInterval(() => { if (!document.hidden) this.refresh(); }, 15000)" in r.text
        assert 'document.addEventListener("visibilitychange", () => { if (!document.hidden) this.refresh(); })' in r.text

    def test_transcript_image_endpoint_serves_lazy_image(self, tmp_path):
        import json as _json
        image_bytes = b"\x89PNG\r\n\x1a\nwork timeline"
        transcript = tmp_path / "image.jsonl"
        transcript.write_text(_json.dumps({
            "type": "user", "timestamp": "2026-08-25T03:51:39.000Z",
            "message": {"content": [
                {"type": "image", "source": {"type": "base64", "media_type": "image/png",
                                                   "data": base64.b64encode(image_bytes).decode()}},
                {"type": "text", "text": "[Image: original 20x10]"},
            ]},
        }))
        item_id = _mkitem("view transcript image")
        work_store.add_run(item_id, f"sid-img-{item_id}", f"work-{item_id}", "/tmp")
        db.execute("UPDATE work_runs SET transcript_path = ? WHERE work_item_id = ?",
                   (str(transcript), item_id))
        image_ref = work_store.item_detail(item_id)["timeline"][0]["images"][0]

        r = self._client().get(
            f"/api/work/items/{item_id}/transcript-image/{image_ref['id']}")
        assert r.status_code == 200
        assert r.headers["content-type"] == "image/png"
        assert r.headers["content-security-policy"] == "sandbox"
        assert r.content == image_bytes

    def test_items_endpoint_paginates_done(self):
        from unittest.mock import patch
        from web.work import DONE_PAGE_SIZE
        ids = []
        for n in range(DONE_PAGE_SIZE + 3):
            item = _mkitem(f"paged task {n}")
            work_store.apply_action(item, "done")
            ids.append(item)
        with patch("services.work_launch.runtime.instances", return_value=None):
            client = self._client()
            p1 = client.get("/api/work/items", params={"q": "paged task"}).json()
            p2 = client.get("/api/work/items",
                            params={"q": "paged task", "done_page": 2}).json()
            clamped = client.get("/api/work/items",
                                 params={"q": "paged task", "done_page": 99}).json()
        assert p1["counts"]["done"] == DONE_PAGE_SIZE + 3
        assert p1["done_pages"] == 2
        assert len(p1["groups"]["done"]) == DONE_PAGE_SIZE
        assert len(p2["groups"]["done"]) == 3
        page_ids = {r["id"] for r in p1["groups"]["done"]} | {r["id"] for r in p2["groups"]["done"]}
        assert page_ids == set(ids)
        assert clamped["done_page"] == 2

    def test_items_endpoint_search_filters(self):
        from unittest.mock import patch
        hit = _mkitem("unique needle objective")
        _mkitem("unrelated haystack")
        with patch("services.work_launch.runtime.instances", return_value=None):
            client = self._client()
            d = client.get("/api/work/items", params={"q": "needle"}).json()
        all_ids = {r["id"] for rows in d["groups"].values() for r in rows}
        assert all_ids == {hit}

    def test_concurrent_intakes_serialize_launch(self, tmp_path):
        import threading
        import time
        from unittest.mock import patch, MagicMock
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        active = []
        overlaps = []

        def slow_launch(*a, **kw):
            active.append(1)
            if len(active) > 1:
                overlaps.append(1)
            time.sleep(0.05)
            active.pop()

        with patch("services.work_launch.runtime.instances", return_value=instances), \
             patch("services.work_launch.terminal.launch_claude", side_effect=slow_launch), \
             patch("services.work_launch.terminal.session_healthy", return_value={"alive": True, "agent_running": True}):
            client = self._client()
            threads = [
                threading.Thread(target=lambda i=i: client.post(
                    "/api/work/intake", json={"text": f"parallel {i}"}))
                for i in range(4)
            ]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        assert overlaps == [], "launch_claude entered concurrently"
        n = db.query_one("SELECT COUNT(*) AS n FROM work_items WHERE objective LIKE 'parallel %'")["n"]
        assert n == 4


class TestQueueReservation:
    def test_work_run_single_flight_under_personal(self):
        import core.queue as q
        db.execute("DELETE FROM jobs")
        first = q.enqueue_job("personal", "work_run", {"run_id": 1})
        q.enqueue_job("personal", "work_run", {"run_id": 2})
        client_job = q.enqueue_job("someclient", "scan_tickets", {})
        claimed = q.claim_next()
        assert claimed is not None and claimed["id"] == first
        second = q.claim_next()
        assert second is not None
        assert second["id"] == client_job, "second work_run must not run while first is running"
        third = q.claim_next()
        assert third is None


class TestPersonalConfig:
    def test_loads_and_stays_quiet(self):
        import os
        import pytest
        if not os.path.isfile("config/personal.toml"):
            pytest.skip("config/personal.toml is machine-local and absent here; the work layer runs read-only")
        import core.config as cfg
        from core.registry import Instances
        from core.tasks.routes import _cron_routes
        config = cfg.load_config("config/personal.toml")
        assert config["job"]["key"] == "personal"
        assert "git" not in config
        assert cfg.get_repos(config) == []
        instances = Instances()
        reg = instances.add(config)
        jobs = _cron_routes({"instance_key": "personal"}, {"personal": reg})
        tasks = {j["task"] for j in jobs}
        assert tasks == {"scheduler_check", "dep_store_gc", "tmp_gc"}, tasks

    def test_no_port_or_host_collision(self):
        import pathlib
        import tomllib
        seen_hosts = {}
        for p in sorted(pathlib.Path("config").glob("*.toml")):
            if p.name in ("example.toml", "test.toml", "discovery.toml") or p.name.endswith("-test.toml"):
                continue
            raw = tomllib.loads(p.read_text())
            host = (raw.get("job") or {}).get("host", "")
            if host:
                assert host not in seen_hosts, f"{p.name} and {seen_hosts[host]} share {host}"
                seen_hosts[host] = p.name


class TestHookInstaller:
    def test_installer_idempotent_and_preserving(self, tmp_path):
        import json
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "install_work_hooks", "scripts/install_work_hooks.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        settings = tmp_path / "settings.json"
        settings.write_text(json.dumps({
            "hooks": {"UserPromptSubmit": [{"matcher": "", "hooks": [
                {"type": "command", "command": "echo existing"}]}]},
            "permissions": {"allow": ["Read"]},
        }))
        added = mod.install_into(str(settings))
        expected = {e for e in mod.EVENTS if e not in ("PreToolUse", "PostToolUse")}
        expected |= {"PreToolUse[AskUserQuestion]", "PreToolUse[Bash]", "PreToolUse[Grep]",
                     "PreToolUse[Monitor]",
                     f"PreToolUse[{mod.WRITE_GATE_MATCHER}]",
                     f"PostToolUse[{mod.WRITE_GATE_MATCHER}]",
                     f"PreToolUse[{mod.CORRESPONDENCE_MATCHER}]"}
        assert set(added) == expected
        again = mod.install_into(str(settings))
        assert again == []
        data = json.loads(settings.read_text())
        prompt_hooks = data["hooks"]["UserPromptSubmit"]
        commands = [h["command"] for e in prompt_hooks for h in e["hooks"]]
        assert "echo existing" in commands
        assert data["permissions"] == {"allow": ["Read"]}
        for event in mod.EVENTS:
            cmds = [h["command"] for e in data["hooks"][event] for h in e["hooks"]]
            assert any("work_hook.py" in c for c in cmds)


class TestHookScript:
    def test_hook_records_stop_event(self, tmp_path):
        import json
        import subprocess
        import core.db as _db
        dbfile = str(_db._DB_PATH)
        item_id = _mkitem("hooked item")
        work_store.add_run(item_id, "sid-hook-1", "work-h1", "/tmp")
        payload = json.dumps({"session_id": "sid-hook-1", "hook_event_name": "Stop"})
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**__import__("os").environ, "FRSHTY_DB": dbfile},
        )
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"
        assert item["stop_reason"] == "tmux session gone"
        kinds = [e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ? ORDER BY id", (item_id,))]
        assert "Stop" in kinds

    def test_hook_foreign_session_fast_noop(self, tmp_path):
        import json
        import subprocess
        import core.db as _db
        dbfile = str(_db._DB_PATH)
        before = db.query_one("SELECT COUNT(*) AS n FROM work_events")["n"]
        payload = json.dumps({"session_id": "sid-foreign-xyz", "hook_event_name": "Stop"})
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**__import__("os").environ, "FRSHTY_DB": dbfile},
        )
        assert r.returncode == 0
        after = db.query_one("SELECT COUNT(*) AS n FROM work_events")["n"]
        assert after == before

    def test_hook_garbage_input_exits_zero(self):
        """Garbage on stdin exits zero and reports the crash to the test
        database.

        The hook reads its database path from FRSHTY_DB and falls back to
        ~/.frshty/frshty.db. This test passed no environment, so every run of
        the suite filed a work_hook_error event on the operator's live event
        feed. Counting the rows in the test database proves the report went
        there instead."""
        import subprocess
        counter = ("SELECT COUNT(*) AS n FROM log_events "
                   "WHERE event = 'work_hook_error'")
        before = db.query_one(counter)["n"]
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input="not json at all", capture_output=True, text=True, timeout=15,
        )
        assert r.returncode == 0
        assert db.query_one(counter)["n"] == before + 1


class TestAutocontinue:
    def _setup(self, monkeypatch, tail="Progress made. Continuing next step.", send_ok=True):
        from unittest.mock import MagicMock
        item_id = _mkitem("auto item")
        run_id = work_store.add_run(item_id, f"sid-auto-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-auto-{item_id}", "Stop", {})
        monkeypatch.setattr(work_store, "last_assistant_text", lambda p: tail)
        sender = MagicMock(return_value=send_ok)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        return item_id, run_id, sender

    def _state(self, item_id):
        return db.query_one(
            "SELECT state, continues_used, stop_reason FROM work_items WHERE id = ?", (item_id,))

    def test_continues_when_no_question(self, monkeypatch):
        item_id, _, sender = self._setup(monkeypatch)
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "continued"
        sender.assert_called_once()
        s = self._state(item_id)
        assert s["state"] == "agent_working"
        assert s["continues_used"] == 1

    def test_continue_prompt_repeats_the_html_report_rule(self, monkeypatch):
        item_id, _, sender = self._setup(monkeypatch)
        assert work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl") == "continued"
        prompt = sender.call_args.args[1]
        assert ("Write any report, summary or other prose document for the operator as "
                "a self-contained .html file, never as Markdown or plain text.") in prompt

    def test_continue_prompt_repeats_the_tldr_rule(self, monkeypatch):
        item_id, _, sender = self._setup(monkeypatch)
        assert work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl") == "continued"
        prompt = sender.call_args.args[1]
        assert work_store.TLDR_RULE in prompt
        assert work_store.PLAIN_REPORT_RULE in prompt
        assert "Open every such document with a TL;DR section" in prompt
        assert f"runs past {work_store.TLDR_LONG_WORDS} words" in prompt

    def test_question_blocks_continue(self, monkeypatch):
        item_id, _, sender = self._setup(monkeypatch, tail="Should I use the staging bucket or prod?")
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "question"
        sender.assert_not_called()
        s = self._state(item_id)
        assert s["state"] == "needs_you"
        assert "staging bucket" in s["stop_reason"]

    def test_done_marker_echo_does_not_complete(self, monkeypatch):
        item_id, _, sender = self._setup(
            monkeypatch, tail="I will end with WORK_DONE when finished. Proceeding with step 2.")
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "continued"
        assert self._state(item_id)["state"] == "agent_working"

    def test_delayed_event_cannot_resurrect_done(self):
        item_id = _mkitem("resurrect guard")
        work_store.add_run(item_id, f"sid-res-{item_id}", f"work-{item_id}", "/tmp")
        work_store.apply_action(item_id, "done")
        work_store.record_event(f"sid-res-{item_id}", "UserPromptSubmit", {})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "done"

    def test_done_marker_parks_item_for_acknowledgement(self, monkeypatch):
        item_id, run_id, sender = self._setup(monkeypatch, tail="All files written.\nWORK_DONE")
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "needs_ack"
        sender.assert_not_called()
        assert self._state(item_id)["state"] == "needs_ack"
        run = db.query_one("SELECT status FROM work_runs WHERE id = ?", (run_id,))
        assert run["status"] == "finished"

    def test_cap_blocks_continue(self, monkeypatch):
        item_id, _, sender = self._setup(monkeypatch)
        db.execute("UPDATE work_items SET continues_used = continue_cap WHERE id = ?", (item_id,))
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "capped"
        sender.assert_not_called()
        assert self._state(item_id)["state"] == "needs_you"

    def test_disabled_blocks_continue(self, monkeypatch):
        item_id, _, sender = self._setup(monkeypatch)
        db.execute("UPDATE work_items SET autocontinue = 0 WHERE id = ?", (item_id,))
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "disabled"
        sender.assert_not_called()

    def test_dead_session_marks_failed(self, monkeypatch):
        item_id, _, _ = self._setup(monkeypatch, send_ok=False)
        out = work_store.maybe_autocontinue(f"sid-auto-{item_id}", "/tmp/t.jsonl")
        assert out == "session_gone"
        assert self._state(item_id)["state"] == "failed_stale"


class TestStaleSweep:
    def _mkstale(self, tmp_path, tail_text="Working on step 3.", minutes=40,
                 agent_started=True):
        import json as _json
        item_id = _mkitem("stale sweep item")
        run_id = work_store.add_run(item_id, f"sid-sweep-{item_id}", f"work-{item_id}", "/tmp")
        if agent_started:
            db.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at)"
                " VALUES (?, ?, 'SessionStart', '{}', ?)",
                (item_id, run_id, datetime.now(timezone.utc).isoformat()))
        transcript = tmp_path / f"t-{item_id}.jsonl"
        transcript.write_text(_json.dumps(
            {"type": "assistant", "message": {"content": [{"type": "text", "text": tail_text}]}}
        ) + "\n")
        db.execute("UPDATE work_runs SET transcript_path = ? WHERE id = ?",
                   (str(transcript), run_id))
        old = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        db.execute("UPDATE work_items SET updated_at = ? WHERE id = ?", (old, item_id))
        return item_id, run_id, transcript

    def _age_transcript(self, transcript, minutes=40):
        import os
        past = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).timestamp()
        os.utime(transcript, (past, past))

    def test_live_transcript_refreshes_updated_at(self, tmp_path, monkeypatch):
        item_id, _, _ = self._mkstale(tmp_path)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": (_ for _ in ()).throw(AssertionError))
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "refreshed"} in actions
        item = db.query_one("SELECT state, updated_at FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        cutoff = (datetime.now(timezone.utc)
                  - timedelta(minutes=work_store.STALE_AFTER_MINUTES)).isoformat()
        assert item["updated_at"] > cutoff

    def test_dead_session_marked_failed(self, tmp_path, monkeypatch):
        item_id, run_id, transcript = self._mkstale(tmp_path)
        self._age_transcript(transcript)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "failed"} in actions
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"
        assert "without a Stop event" in item["stop_reason"]
        run = db.query_one("SELECT status FROM work_runs WHERE id = ?", (run_id,))
        assert run["status"] == "stopped"
        kinds = {e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ?", (item_id,))}
        assert "stale_failed" in kinds

    def test_run_that_never_reached_an_agent_is_marked_launch_failed(self, tmp_path, monkeypatch):
        """No hook of this run ever landed, so no agent read the objective.
        Recording it as stopped told manager/watchdog.py that resumable work
        existed, and the entity it was opened for stayed silenced forever."""
        item_id, run_id, transcript = self._mkstale(tmp_path, agent_started=False)
        self._age_transcript(transcript)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "failed"} in actions
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"
        assert "never started" in item["stop_reason"]
        run = db.query_one("SELECT status FROM work_runs WHERE id = ?", (run_id,))
        assert run["status"] == "launch_failed"

    def test_live_idle_session_gets_synthesized_stop_and_continues(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, transcript = self._mkstale(tmp_path)
        self._age_transcript(transcript)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "stop_synthesized:continued"} in actions
        sender.assert_called_once()
        item = db.query_one("SELECT state, continues_used FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["continues_used"] == 1
        kinds = {e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ?", (item_id,))}
        assert {"Stop", "auto_continued"} <= kinds

    def test_live_idle_session_with_question_prompts_operator(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, transcript = self._mkstale(
            tmp_path, tail_text="Should I use the staging bucket or prod?")
        self._age_transcript(transcript)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "stop_synthesized:question"} in actions
        sender.assert_not_called()
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "staging bucket" in item["stop_reason"]

    def test_a_synthesized_stop_records_the_progress_line(self, tmp_path, monkeypatch):
        item_id, _, transcript = self._mkstale(
            tmp_path, tail_text="PROGRESS: cut the release branch\nWORK_DONE")
        self._age_transcript(transcript)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.sweep_stale_items()
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_ack"
        events = db.query_all("SELECT payload FROM work_events WHERE work_item_id = ? "
                              "AND kind = 'progress'", (item_id,))
        assert [json.loads(e["payload"])["text"] for e in events] == ["cut the release branch"]

    def test_fresh_item_untouched(self):
        item_id = _mkitem("fresh item")
        work_store.add_run(item_id, f"sid-fresh-{item_id}", f"work-{item_id}", "/tmp")
        assert work_store.sweep_stale_items() == []
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "agent_working"

    def _mkpending(self, tmp_path, minutes):
        import json as _json
        item_id, run_id, transcript = self._mkstale(tmp_path, minutes=minutes)
        transcript.write_text("\n".join(_json.dumps(x) for x in [
            {"type": "assistant", "message": {"content": [
                {"type": "text", "text": "Running the long build."},
                {"type": "tool_use", "id": "toolu_1", "name": "Bash"}]}},
        ]) + "\n")
        self._age_transcript(transcript, minutes=minutes)
        return item_id, run_id, transcript

    def test_pending_tool_blocks_synthesized_stop(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, _ = self._mkpending(tmp_path, minutes=40)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "busy_tool"} in actions
        sender.assert_not_called()
        item = db.query_one("SELECT state, updated_at FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        cutoff = (datetime.now(timezone.utc)
                  - timedelta(minutes=work_store.STALE_AFTER_MINUTES)).isoformat()
        assert item["updated_at"] > cutoff

    def test_pending_tool_past_stuck_window_prompts_operator(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, _ = self._mkpending(
            tmp_path, minutes=work_store.STUCK_AFTER_MINUTES + 10)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "stuck_tool"} in actions
        sender.assert_not_called()
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "has not returned" in item["stop_reason"]
        kinds = {e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ?", (item_id,))}
        assert "stuck_tool" in kinds

    def _resume(self, item_id, run_id, transcript):
        db.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at)"
            " VALUES (?, ?, 'SessionStart', ?, ?)",
            (item_id, run_id,
             json.dumps({"source": "resume", "transcript_path": str(transcript),
                         "transcript_cursor": transcript.stat().st_size}),
             datetime.now(timezone.utc).isoformat()))

    def test_tool_call_killed_by_a_restart_is_not_busy(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, run_id, transcript = self._mkpending(tmp_path, minutes=40)
        self._resume(item_id, run_id, transcript)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        actions = work_store.sweep_stale_items()
        mine = [a["action"] for a in actions if a["id"] == item_id]
        assert mine and mine[0].startswith("stop_synthesized:")

    def test_tool_call_after_a_resume_is_busy(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, run_id, transcript = self._mkpending(tmp_path, minutes=40)
        self._resume(item_id, run_id, transcript)
        with transcript.open("a") as f:
            f.write(json.dumps({"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "toolu_2", "name": "Bash"}]}}) + "\n")
        self._age_transcript(transcript, minutes=40)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "busy_tool"} in actions
        sender.assert_not_called()

    def test_answered_tool_call_is_not_pending(self, tmp_path):
        import json as _json
        p = tmp_path / "answered.jsonl"
        p.write_text("\n".join(_json.dumps(x) for x in [
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "toolu_1", "name": "Bash"}]}},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "toolu_1", "content": "ok"}]}},
            {"type": "assistant", "message": {"content": [
                {"type": "text", "text": "Build finished."}]}},
        ]) + "\n")
        assert work_store.pending_tool_calls(str(p)) is False

    def test_unanswered_tool_call_is_pending(self, tmp_path):
        import json as _json
        p = tmp_path / "pending.jsonl"
        p.write_text("\n".join(_json.dumps(x) for x in [
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "toolu_1", "name": "Bash"}]}},
            {"type": "user", "message": {"content": [
                {"type": "tool_result", "tool_use_id": "toolu_1", "content": "ok"}]}},
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "id": "toolu_2", "name": "Bash"}]}},
        ]) + "\n")
        assert work_store.pending_tool_calls(str(p)) is True

    def test_pending_tool_missing_transcript_is_false(self):
        assert work_store.pending_tool_calls("/nonexistent/x.jsonl") is False


class TestReply:
    def test_reply_resumes(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id = _mkitem("reply item")
        work_store.add_run(item_id, f"sid-reply-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-reply-{item_id}", "Stop", {})
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        out = work_store.reply(item_id, "use the staging bucket")
        assert out == {"id": item_id, "action": "reply"}
        sender.assert_called_once_with(f"work-{item_id}", "use the staging bucket")
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"

    def test_reply_dead_session_errors(self, monkeypatch):
        item_id = _mkitem("reply dead")
        work_store.add_run(item_id, f"sid-rd-{item_id}", f"work-{item_id}", "/tmp")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        out = work_store.reply(item_id, "hello")
        assert "no live Claude" in out["error"]

    def test_reply_on_done_item_refused(self, monkeypatch):
        item_id = _mkitem("reply done")
        work_store.add_run(item_id, f"sid-rdn-{item_id}", f"work-{item_id}", "/tmp")
        work_store.apply_action(item_id, "done")
        out = work_store.reply(item_id, "hello")
        assert "reopen" in out["error"]


class TestReplyRestartsAgent:
    def _dead_item(self, monkeypatch, objective):
        item_id = _mkitem(objective)
        work_store.add_run(item_id, f"sid-rr-{item_id}", f"work-{item_id}", "/tmp")
        db.execute("UPDATE work_items SET pending_question = ? WHERE id = ?",
                   (json.dumps({"questions": [{"question": "which?"}]}), item_id))
        monkeypatch.setattr(work_launch, "REPLY_SETTLE_SECONDS", 0)
        monkeypatch.setattr(work_launch, "REPLY_READY_POLL_SECONDS", 0)
        return item_id

    def test_dead_session_is_resumed_then_answered(self, monkeypatch):
        item_id = self._dead_item(monkeypatch, "reply restart")
        live = {"up": False}

        def resume(i):
            live["up"] = True
            return True

        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": live["up"])
        monkeypatch.setattr(work_launch, "resume_session", resume)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="claude": {"agent_running": live["up"]})
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        out = work_launch.reply(item_id, "Key scopes: Leave them blocked")
        assert out == {"id": item_id, "action": "reply"}
        sender.assert_called_once_with(f"work-{item_id}", "Key scopes: Leave them blocked")
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "agent_working"
        assert item["pending_question"] == ""

    def test_failed_resume_reports_and_sends_nothing(self, monkeypatch):
        item_id = self._dead_item(monkeypatch, "reply restart fails")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        monkeypatch.setattr(work_launch, "resume_session", lambda i: False)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        out = work_launch.reply(item_id, "hello")
        assert "could not be restarted" in out["error"]
        sender.assert_not_called()

    def test_agent_that_never_comes_up_reports(self, monkeypatch):
        item_id = self._dead_item(monkeypatch, "reply restart no agent")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        monkeypatch.setattr(work_launch, "resume_session", lambda i: True)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="claude": {"agent_running": False})
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        out = work_launch.reply(item_id, "hello")
        assert "did not come up" in out["error"]
        sender.assert_not_called()

    def test_run_in_a_foreign_pane_is_not_resumed(self, monkeypatch):
        item_id = _mkitem("reply restart foreign pane")
        work_store.add_run(item_id, f"sid-rf-{item_id}", f"today-fix-{item_id}", "/tmp")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        resume = MagicMock(return_value=True)
        monkeypatch.setattr(work_launch, "resume_session", resume)
        out = work_launch.reply(item_id, "hello")
        assert "no live Claude" in out["error"]
        resume.assert_not_called()

    def test_finished_item_is_not_resumed(self, monkeypatch):
        item_id = self._dead_item(monkeypatch, "reply restart done")
        work_store.apply_action(item_id, "done")
        resume = MagicMock(return_value=True)
        monkeypatch.setattr(work_launch, "resume_session", resume)
        out = work_launch.reply(item_id, "hello")
        assert "reopen" in out["error"]
        resume.assert_not_called()


class TestSnoozedQuestion:
    def _snoozed_with_question(self, until):
        item_id = _mkitem("snoozed with question")
        work_store.add_run(item_id, f"sid-sq-{item_id}", f"work-{item_id}", "/tmp")
        db.execute("UPDATE work_items SET pending_question = ? WHERE id = ?",
                   ('{"questions": [{"question": "Push it?"}]}', item_id))
        db.execute("UPDATE work_items SET state = 'waiting_external', snoozed_until = ? "
                   "WHERE id = ?", (until, item_id))
        return item_id

    def test_detail_remaps_expired_snooze_to_needs_you(self):
        now = datetime.now(timezone.utc)
        item_id = self._snoozed_with_question((now - timedelta(hours=1)).isoformat())
        detail = work_store.item_detail(item_id)
        assert detail["item"]["state"] == "needs_you"
        assert detail["item"]["pending_question"]

    def test_detail_keeps_future_snooze_waiting(self):
        now = datetime.now(timezone.utc)
        item_id = self._snoozed_with_question((now + timedelta(hours=1)).isoformat())
        detail = work_store.item_detail(item_id)
        assert detail["item"]["state"] == "waiting_external"
        assert detail["item"]["pending_question"]

    def test_reply_clears_snooze_and_question(self, monkeypatch):
        now = datetime.now(timezone.utc)
        item_id = self._snoozed_with_question((now + timedelta(hours=1)).isoformat())
        monkeypatch.setattr(work_store, "tmux_send", lambda k, t, enter=True: True)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        out = work_store.reply(item_id, "push it")
        assert out == {"id": item_id, "action": "reply"}
        item = db.query_one(
            "SELECT state, pending_question, snoozed_until FROM work_items WHERE id = ?",
            (item_id,))
        assert item["state"] == "agent_working"
        assert item["pending_question"] == ""
        assert item["snoozed_until"] is None

    def test_prompt_submit_clears_snooze(self):
        now = datetime.now(timezone.utc)
        item_id = self._snoozed_with_question((now + timedelta(hours=1)).isoformat())
        work_store.record_event(f"sid-sq-{item_id}", "UserPromptSubmit", {})
        item = db.query_one(
            "SELECT state, pending_question, snoozed_until FROM work_items WHERE id = ?",
            (item_id,))
        assert item["state"] == "agent_working"
        assert item["pending_question"] == ""
        assert item["snoozed_until"] is None


class TestBoardSnooze:
    def _board_ids(self, now=None):
        groups = work_store.grouped_items(now)
        return {g: {r["id"] for r in rows if not r["board_snoozed"]} for g, rows in groups.items()}

    def test_snooze_keeps_the_state_and_marks_the_row(self):
        item_id = _mkitem("board snooze keeps state")
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        assert "error" not in work_store.apply_action(item_id, "snooze", until=until)
        row = db.query_one("SELECT state, snoozed_until FROM work_items WHERE id = ?", (item_id,))
        assert row["state"] == "needs_you"
        assert row["snoozed_until"] is None
        snoozed = {r["id"]: r for r in work_store.grouped_items()["needs_you"]}
        assert snoozed[item_id]["board_snoozed"] is True
        assert item_id not in self._board_ids()["needs_you"]

    def test_the_snooze_ends_and_the_task_returns(self):
        item_id = _mkitem("board snooze ends")
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        work_store.apply_action(item_id, "snooze", until=until)
        later = datetime.now(timezone.utc) + timedelta(hours=1, minutes=1)
        assert item_id in self._board_ids(later)["needs_you"]

    def test_a_snoozed_task_leaves_the_attention_count(self):
        item_id = _mkitem("board snooze attention")
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        later = datetime.now(timezone.utc) + timedelta(hours=2)
        before, before_later = work_store.attention_count(), work_store.attention_count(later)
        until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        work_store.apply_action(item_id, "snooze", until=until)
        assert work_store.attention_count() == before - 1
        assert work_store.attention_count(later) == before_later

    def test_unsnooze_and_reopen_clear_the_snooze(self):
        item_id = _mkitem("board snooze cleared")
        until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        for action in ("unsnooze", "reopen"):
            work_store.apply_action(item_id, "snooze", until=until)
            work_store.apply_action(item_id, action)
            row = db.query_one("SELECT board_snoozed_until FROM work_items WHERE id = ?", (item_id,))
            assert row["board_snoozed_until"] is None, action

    def test_a_finished_task_ignores_its_snooze(self):
        item_id = _mkitem("board snooze then done")
        until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        work_store.apply_action(item_id, "snooze", until=until)
        work_store.apply_action(item_id, "done")
        assert item_id in self._board_ids()["done"]

    def test_snooze_refuses_a_bad_timestamp(self):
        item_id = _mkitem("board snooze bad stamp")
        assert work_store.apply_action(item_id, "snooze", until="soon") == {
            "error": "snooze needs an ISO timestamp"}

    def test_the_route_hides_snoozed_tasks_unless_asked(self):
        item_id = _mkitem("board snooze route")
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        work_store.apply_action(item_id, "snooze", until=until)
        app = FastAPI()
        app.include_router(work_router)
        client = TestClient(app)
        hidden = client.get("/api/work/items").json()
        assert item_id not in {r["id"] for r in hidden["groups"]["needs_you"]}
        assert hidden["counts"]["snoozed"] >= 1
        shown = client.get("/api/work/items?snoozed=1").json()
        assert item_id in {r["id"] for r in shown["groups"]["needs_you"]}
        assert shown["counts"]["snoozed"] == hidden["counts"]["snoozed"]


class TestTranscriptTail:
    def test_last_assistant_text(self, tmp_path):
        import json as _json
        p = tmp_path / "t.jsonl"
        lines = [
            {"type": "user", "message": {"content": "hi"}},
            {"type": "assistant", "message": {"content": [{"type": "text", "text": "first"}]}},
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "name": "Bash"},
                {"type": "text", "text": "final answer"}]}},
        ]
        p.write_text("\n".join(_json.dumps(x) for x in lines))
        assert work_store.last_assistant_text(str(p)) == "final answer"

    def test_missing_file_empty(self):
        assert work_store.last_assistant_text("/nonexistent/x.jsonl") == ""

    def test_timeline_keeps_image_only_prompt(self, tmp_path):
        import json as _json
        image_bytes = b"jpeg bytes"
        p = tmp_path / "image-only.jsonl"
        p.write_text(_json.dumps({
            "type": "user", "timestamp": "T1", "message": {"content": [{
                "type": "image", "source": {"type": "base64", "media_type": "image/jpeg",
                                               "data": base64.b64encode(image_bytes).decode()},
            }]},
        }))

        timeline = work_store.transcript_timeline(str(p))
        assert timeline[0]["kind"] == "prompt"
        assert timeline[0]["text"] == ""
        assert timeline[0]["images"][0]["media_type"] == "image/jpeg"
        assert work_store.transcript_image(str(p), timeline[0]["images"][0]["id"]) == \
            (image_bytes, "image/jpeg")


class TestArtifacts:
    def test_record_and_find(self, tmp_path):
        import json as _json
        item_id = _mkitem("make a report")
        work_store.add_run(item_id, f"sid-art-{item_id}", f"work-{item_id}", "/tmp")
        t = tmp_path / "t.jsonl"
        t.write_text(_json.dumps({"type": "assistant", "message": {"content": [
            {"type": "text", "text": "Done.\nARTIFACT: /tmp/report.html - quarterly report page"}]}}))
        added = work_store.record_artifacts(f"sid-art-{item_id}", str(t))
        assert added == 1
        again = work_store.record_artifacts(f"sid-art-{item_id}", str(t))
        assert again == 0
        hits = work_store.find_artifacts("quarterly")
        assert hits and hits[0]["path"] == "/tmp/report.html"
        assert hits[0]["note"] == "quarterly report page"
        assert hits[0]["objective"] == "make a report"
        assert work_store.find_artifacts("no-such-thing-xyz") == []

    def test_ignores_relative_paths(self, tmp_path):
        import json as _json
        item_id = _mkitem("bad artifact")
        work_store.add_run(item_id, f"sid-artb-{item_id}", f"work-{item_id}", "/tmp")
        t = tmp_path / "t.jsonl"
        t.write_text(_json.dumps({"type": "assistant", "message": {"content": [
            {"type": "text", "text": "ARTIFACT: relative/path.txt - nope"}]}}))
        assert work_store.record_artifacts(f"sid-artb-{item_id}", str(t)) == 0

    def test_detail_exposes_artifact_id(self, tmp_path):
        import json as _json
        item_id = _mkitem("image artifact item")
        work_store.add_run(item_id, f"sid-arti-{item_id}", f"work-{item_id}", "/tmp")
        t = tmp_path / "t.jsonl"
        t.write_text(_json.dumps({"type": "assistant", "message": {"content": [
            {"type": "text", "text": "ARTIFACT: /tmp/shot.png - screenshot"}]}}))
        assert work_store.record_artifacts(f"sid-arti-{item_id}", str(t)) == 1
        d = work_store.item_detail(item_id)
        assert d["artifacts"][0]["path"] == "/tmp/shot.png"
        assert isinstance(d["artifacts"][0]["id"], int)

    def test_records_unlisted_folder_files(self, tmp_path):
        item_id = _mkitem("proof video")
        work_store.add_run(item_id, f"sid-artf-{item_id}", f"work-{item_id}", "/tmp")
        folder = work_artifacts.item_dir(item_id)
        (folder / "proof.html").write_text("<p>proof</p>")
        (folder / "demo.mp4").write_bytes(b"mp4")
        (folder / ".hidden").write_text("x")
        (folder / "frames").mkdir()
        (folder / "frames" / "f1.png").write_bytes(b"png")
        t = tmp_path / "t.jsonl"
        t.write_text(json.dumps({"type": "assistant", "message": {"content": [
            {"type": "text", "text": f"ARTIFACT: {folder / 'proof.html'} - proof page"}]}}))
        assert work_store.record_artifacts(f"sid-artf-{item_id}", str(t)) == 2
        rows = db.query_all("SELECT path, note FROM work_artifacts WHERE work_item_id = ? "
                            "ORDER BY path", (item_id,))
        assert [(r["path"], r["note"]) for r in rows] == [
            (str(folder / "demo.mp4"), ""), (str(folder / "proof.html"), "proof page")]
        assert work_store.record_artifacts(f"sid-artf-{item_id}", str(t)) == 0

    def test_folder_file_listed_by_an_earlier_run_is_not_duplicated(self, tmp_path):
        item_id = _mkitem("two runs")
        work_store.add_run(item_id, f"sid-artr1-{item_id}", f"work-{item_id}", "/tmp")
        work_store.add_run(item_id, f"sid-artr2-{item_id}", f"work-{item_id}-2", "/tmp")
        folder = work_artifacts.item_dir(item_id)
        (folder / "report.html").write_text("r")
        assert work_store.record_artifacts(f"sid-artr1-{item_id}", str(tmp_path / "none")) == 1
        assert work_store.record_artifacts(f"sid-artr2-{item_id}", str(tmp_path / "none")) == 0

    def test_later_artifact_line_fills_the_note_of_a_folder_row(self, tmp_path):
        item_id = _mkitem("note later")
        sid = f"sid-artn-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        folder = work_artifacts.item_dir(item_id)
        (folder / "report.html").write_text("r")
        assert work_store.record_artifacts(sid, str(tmp_path / "none")) == 1
        t = tmp_path / "t.jsonl"
        t.write_text(json.dumps({"type": "assistant", "message": {"content": [
            {"type": "text", "text": f"ARTIFACT: {folder / 'report.html'} - final report"}]}}))
        work_store.record_artifacts(sid, str(t))
        rows = db.query_all("SELECT note FROM work_artifacts WHERE work_item_id = ?", (item_id,))
        assert [r["note"] for r in rows] == ["final report"]

    def test_cancel_records_folder_files(self):
        item_id = _mkitem("canceled mid run")
        work_store.add_run(item_id, f"sid-artc-{item_id}", f"work-{item_id}", "/tmp")
        (work_artifacts.item_dir(item_id) / "partial.html").write_text("p")
        work_store.apply_action(item_id, "cancel")
        rows = db.query_all("SELECT path FROM work_artifacts WHERE work_item_id = ?", (item_id,))
        assert [r["path"] for r in rows] == [str(work_artifacts.item_dir(item_id) / "partial.html")]

    def test_backfill_records_closed_items_only(self):
        closed = _mkitem("closed task")
        open_item = _mkitem("open task")
        work_store.add_run(closed, f"sid-bfc-{closed}", f"work-{closed}", "/tmp")
        work_store.add_run(open_item, f"sid-bfo-{open_item}", f"work-{open_item}", "/tmp")
        with db.tx() as c:
            c.execute("UPDATE work_items SET state = 'needs_ack' WHERE id = ?", (closed,))
        (work_artifacts.item_dir(closed) / "proof.html").write_text("p")
        (work_artifacts.item_dir(open_item) / "draft.html").write_text("d")
        report = work_store.backfill_folder_artifacts()
        assert {"id": closed, "added": 1} in report
        assert all(r["id"] != open_item for r in report)
        assert all(r["id"] != closed for r in work_store.backfill_folder_artifacts())


class TestTodayProducer:
    def test_launch_links_work_item(self):
        from web.today import _ensure_work_item
        m = {"sid": "sid-today-1", "ticket_key": "DEV-999", "title": "Fix DEV-999 CI"}
        _ensure_work_item("acme", m, "loop-key-1", "/tmp")
        run = db.query_one("SELECT work_item_id FROM work_runs WHERE session_id = 'sid-today-1'")
        assert run is not None
        item = db.query_one("SELECT objective, scope, scope_ref, instance_key FROM work_items WHERE id = ?",
                            (run["work_item_id"],))
        assert item["objective"] == "Fix DEV-999 CI"
        assert item["scope"] == "ticket"
        assert item["scope_ref"] == "DEV-999"
        assert item["instance_key"] == "acme"
        _ensure_work_item("acme", m, "loop-key-1", "/tmp")
        n = db.query_one("SELECT COUNT(*) AS n FROM work_runs WHERE session_id = 'sid-today-1'")["n"]
        assert n == 1


class TestDetail:
    def test_timeline_and_done_source(self, tmp_path):
        import json as _json
        item_id = _mkitem("transparent item")
        t = tmp_path / "t.jsonl"
        lines = [
            {"type": "user", "message": {"content": "Begin the objective."}, "timestamp": "T1"},
            {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "name": "Bash", "input": {"command": "git push origin branch"}}]},
             "timestamp": "T2"},
            {"type": "user", "message": {"content": [{"type": "tool_result", "content": "ok"}]},
             "toolUseResult": {"ok": True}},
            {"type": "assistant", "message": {"content": [
                {"type": "text", "text": "Pushed the branch. WORK_DONE"}]}, "timestamp": "T3"},
        ]
        t.write_text("\n".join(_json.dumps(x) for x in lines))
        work_store.add_run(item_id, f"sid-det-{item_id}", f"work-{item_id}", "/tmp")
        db.execute("UPDATE work_runs SET transcript_path = ? WHERE session_id = ?",
                   (str(t), f"sid-det-{item_id}"))
        db.execute(
            "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
            "VALUES (?, 'self_reported_done', '{}', 'now')", (item_id,))
        db.execute("UPDATE work_items SET state = 'done' WHERE id = ?", (item_id,))
        d = work_store.item_detail(item_id)
        kinds = [e["kind"] for e in d["timeline"]]
        assert kinds == ["prompt", "tool", "text"]
        assert d["timeline"][1]["name"] == "Bash"
        assert "git push" in d["timeline"][1]["arg"]
        assert d["item"]["done_source"] == "agent"

    def test_unknown_item_errors(self):
        assert work_store.item_detail(999999) == {"error": "unknown work item"}

    def test_read_system_prompt_from_launch_file(self, tmp_path, monkeypatch):
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        item_id = _mkitem("prompted item")
        sid = f"sid-sp-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        (tmp_path / f"{sid}.md").write_text("# Work item\n\n## Objective\n\nship the widget")
        runs = work_store.item_detail(item_id)["runs"]
        assert "ship the widget" in work_launch.read_system_prompt(runs)

    def test_read_system_prompt_missing_file_empty(self, tmp_path, monkeypatch):
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        item_id = _mkitem("unprompted item")
        work_store.add_run(item_id, f"sid-nosp-{item_id}", f"work-{item_id}", "/tmp")
        runs = work_store.item_detail(item_id)["runs"]
        assert work_launch.read_system_prompt(runs) == ""

    def test_read_launch_command_from_launch_file(self, tmp_path, monkeypatch):
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        item_id = _mkitem("launched item")
        sid = f"sid-lc-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        (tmp_path / f"{sid}.cmd").write_text(
            f"claude --dangerously-skip-permissions --session-id {sid}")
        runs = work_store.item_detail(item_id)["runs"]
        assert work_launch.read_launch_command(runs) == (
            f"claude --dangerously-skip-permissions --session-id {sid}")

    def test_read_launch_command_missing_file_empty(self, tmp_path, monkeypatch):
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        item_id = _mkitem("unlaunched item")
        work_store.add_run(item_id, f"sid-nolc-{item_id}", f"work-{item_id}", "/tmp")
        runs = work_store.item_detail(item_id)["runs"]
        assert work_launch.read_launch_command(runs) == ""


class TestQuestions:
    QUESTIONS = {"questions": [{
        "question": "Which bucket should the release use?",
        "header": "Bucket",
        "options": [{"label": "staging", "description": "safe"},
                    {"label": "prod", "description": "live"}],
        "multiSelect": False,
    }]}

    def _mkrun(self, name):
        item_id = _mkitem(name)
        sid = f"sid-q-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        return item_id, sid

    def test_record_question_sets_pending(self):
        import json as _json
        item_id, sid = self._mkrun("question item")
        assert work_store.record_question(sid, self.QUESTIONS) == "recorded"
        item = db.query_one(
            "SELECT state, stop_reason, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which bucket" in item["stop_reason"]
        parsed = _json.loads(item["pending_question"])
        assert parsed["questions"][0]["options"][1]["label"] == "prod"
        kinds = [e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ?", (item_id,))]
        assert "question_asked" in kinds

    def test_record_question_unknown_session(self):
        assert work_store.record_question("sid-q-nope", self.QUESTIONS) == ""

    def test_record_question_empty_input(self):
        item_id, sid = self._mkrun("question empty")
        assert work_store.record_question(sid, {}) == ""
        assert work_store.record_question(sid, {"questions": [{"question": " "}]}) == ""
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["pending_question"] == ""

    def test_record_question_done_item_refused(self):
        item_id, sid = self._mkrun("question done")
        work_store.apply_action(item_id, "done")
        assert work_store.record_question(sid, self.QUESTIONS) == ""

    def test_pending_question_blocks_autocontinue(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id, sid = self._mkrun("question blocks auto")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "Stop", {})
        monkeypatch.setattr(work_store, "last_assistant_text",
                            lambda p: "I am blocked on the bucket decision. Waiting.")
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        out = work_store.maybe_autocontinue(sid, "/tmp/t.jsonl")
        assert out == "question"
        sender.assert_not_called()

    def test_reply_clears_pending_question(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id, sid = self._mkrun("question reply")
        work_store.record_question(sid, self.QUESTIONS)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.reply(item_id, "Bucket: staging")
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["pending_question"] == ""

    def test_question_is_stored_redacted(self):
        item_id, sid = self._mkrun("question secret")
        asked = {"questions": [{"question": "Is password: Hunter2!x still right?",
                                "header": "Login", "options": []}]}
        assert work_store.record_question(sid, asked) == "recorded"
        assert work_store.record_question(sid, asked) == "duplicate"
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        payloads = [e["payload"] for e in db.query_all(
            "SELECT payload FROM work_events WHERE work_item_id = ?", (item_id,))]
        assert "Hunter2!x" not in item["pending_question"] + "".join(payloads)
        assert "[redacted]" in item["pending_question"]

    def test_reply_sends_the_secret_and_stores_it_redacted(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id, sid = self._mkrun("reply secret")
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.reply(item_id, "password: Hunter2!x and code 482913")
        assert sender.call_args.args[1] == "password: Hunter2!x and code 482913"
        row = db.query_one("SELECT payload FROM work_events WHERE work_item_id = ? "
                           "AND kind = 'operator_reply'", (item_id,))
        assert json.loads(row["payload"])["text"] == "password: [redacted] and code 482913"

    def test_a_secret_question_is_marked_and_its_answer_stored_redacted(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id, sid = self._mkrun("secret question")
        asked = {"questions": [{"question": "Which login should I use for the portal?",
                                "header": "Secret", "options": [
                                    {"label": "skip", "description": "no login"}]}]}
        assert work_store.record_question(sid, asked) == "recorded"
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        assert json.loads(item["pending_question"])["questions"][0]["secret"] is True
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.reply(item_id, "Secret: someone@example.com correcthorse")
        assert sender.call_args.args[1] == "Secret: someone@example.com correcthorse"
        row = db.query_one("SELECT payload FROM work_events WHERE work_item_id = ? "
                           "AND kind = 'operator_reply'", (item_id,))
        assert json.loads(row["payload"])["text"] == "[redacted]"

    def test_a_question_is_marked_secret_before_it_is_redacted(self):
        item_id, sid = self._mkrun("secret question redacted text")
        asked = {"questions": [{"question": "What is the someone@example.com password?",
                                "header": "Login", "options": []}]}
        work_store.record_question(sid, asked)
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        assert json.loads(item["pending_question"])["questions"][0]["secret"] is True

    def test_an_ordinary_question_is_not_marked_secret(self):
        item_id, sid = self._mkrun("plain question")
        work_store.record_question(sid, self.QUESTIONS)
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        assert "secret" not in json.loads(item["pending_question"])["questions"][0]

    def test_objective_is_stored_redacted(self):
        item_id = _mkitem("log in as mtrainoul with password=Hunter2!x")
        row = db.query_one("SELECT objective FROM work_items WHERE id = ?", (item_id,))
        assert row["objective"] == "log in as mtrainoul with password=[redacted]"

    def test_done_clears_pending_question(self):
        item_id, sid = self._mkrun("question done clears")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.apply_action(item_id, "done")
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["pending_question"] == ""

    def test_hook_denies_ask_user_question(self):
        import json as _json
        import subprocess
        import core.db as _db
        dbfile = str(_db._DB_PATH)
        item_id, sid = self._mkrun("question hook")
        payload = _json.dumps({"session_id": sid, "hook_event_name": "PreToolUse",
                               "tool_name": "AskUserQuestion",
                               "tool_input": self.QUESTIONS})
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**__import__("os").environ, "FRSHTY_DB": dbfile},
        )
        assert r.returncode == 0, r.stderr
        out = _json.loads(r.stdout)
        assert out["hookSpecificOutput"]["permissionDecision"] == "deny"
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which bucket" in item["pending_question"]

    def test_hook_ignores_other_tools(self):
        import json as _json
        import subprocess
        import core.db as _db
        dbfile = str(_db._DB_PATH)
        item_id, sid = self._mkrun("question other tool")
        payload = _json.dumps({"session_id": sid, "hook_event_name": "PreToolUse",
                               "tool_name": "Bash", "tool_input": {"command": "ls"}})
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**__import__("os").environ, "FRSHTY_DB": dbfile},
        )
        assert r.returncode == 0
        assert r.stdout.strip() == ""
        item = db.query_one("SELECT pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["pending_question"] == ""

    def test_hook_foreign_session_no_deny(self):
        import json as _json
        import subprocess
        import core.db as _db
        dbfile = str(_db._DB_PATH)
        payload = _json.dumps({"session_id": "sid-not-work", "hook_event_name": "PreToolUse",
                               "tool_name": "AskUserQuestion",
                               "tool_input": self.QUESTIONS})
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**__import__("os").environ, "FRSHTY_DB": dbfile},
        )
        assert r.returncode == 0
        assert r.stdout.strip() == ""

    def test_stale_done_marker_does_not_override_question(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id, sid = self._mkrun("question beats stale done")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "Stop", {})
        monkeypatch.setattr(work_store, "last_assistant_text",
                            lambda p: "All PRs summarized.\nWORK_DONE")
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        out = work_store.maybe_autocontinue(sid, "/tmp/t.jsonl")
        assert out == "question"
        sender.assert_not_called()
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which bucket" in item["pending_question"]
        kinds = [e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ?", (item_id,))]
        assert "self_reported_done" not in kinds

    def test_prompt_submit_clears_pending_question(self):
        item_id, sid = self._mkrun("prompt clears question")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "UserPromptSubmit", {})
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["pending_question"] == ""

    WAKEUP = ("<task-notification>\n<task-id>b2ms6zphy</task-id>\n"
              "<summary>Monitor event: \"E2E on main\"</summary>\n</task-notification>")

    def test_wakeup_prompt_keeps_pending_question(self):
        item_id, sid = self._mkrun("wakeup keeps question")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "UserPromptSubmit", {"prompt": self.WAKEUP})
        item = db.query_one(
            "SELECT state, stop_reason, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which bucket" in item["pending_question"]
        assert "Which bucket" in item["stop_reason"]

    @pytest.mark.parametrize("prompt", [
        work_store.CHECK_IN_PROMPT,
        work_store.BUDGET_SPENT_PROMPT,
        work_store.BG_WAIT_NUDGE_PROMPT.format(minutes=30, tasks="b2ms6zphy"),
        work_ci_wait.RESULT_PROMPT.format(ref="PR #7", result="all checks passed"),
        work_launch.RESTART_CONTINUE_PROMPT,
        work_store.continue_prompt(),
    ])
    def test_board_prompt_keeps_pending_question(self, prompt):
        item_id, sid = self._mkrun("board prompt keeps question")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "UserPromptSubmit", {"prompt": prompt})
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which bucket" in item["pending_question"]

    def test_operator_prompt_still_clears_pending_question(self):
        item_id, sid = self._mkrun("operator prompt clears question")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "UserPromptSubmit", {"prompt": "Bucket: staging"})
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["pending_question"] == ""

    def test_wakeup_prompt_leaves_no_question_alone(self):
        item_id, sid = self._mkrun("wakeup without question")
        work_store.record_event(sid, "Stop", {})
        work_store.record_event(sid, "UserPromptSubmit", {"prompt": self.WAKEUP})
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"

    def test_wakeup_prompt_does_not_autocontinue_past_question(self, monkeypatch):
        from unittest.mock import MagicMock
        item_id, sid = self._mkrun("wakeup blocks autocontinue")
        work_store.record_question(sid, self.QUESTIONS)
        work_store.record_event(sid, "Stop", {})
        work_store.record_event(sid, "UserPromptSubmit", {"prompt": self.WAKEUP})
        work_store.record_event(sid, "Stop", {})
        monkeypatch.setattr(work_store, "last_assistant_text", lambda p: "Read the task output.")
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        assert work_store.maybe_autocontinue(sid, "/tmp/t.jsonl") == "question"
        sender.assert_not_called()

    def test_hook_forwards_prompt_and_keeps_question(self):
        import json as _json
        import subprocess
        import core.db as _db
        dbfile = str(_db._DB_PATH)
        item_id, sid = self._mkrun("hook forwards prompt")
        work_store.record_question(sid, self.QUESTIONS)
        payload = _json.dumps({"session_id": sid, "hook_event_name": "UserPromptSubmit",
                               "prompt": self.WAKEUP})
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**__import__("os").environ, "FRSHTY_DB": dbfile},
        )
        assert r.returncode == 0, r.stderr
        item = db.query_one(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which bucket" in item["pending_question"]


class TestFollowup:
    def _client(self):
        from fastapi import FastAPI
        from fastapi.testclient import TestClient
        from web.work import router
        a = FastAPI()
        a.include_router(router)
        return TestClient(a)

    def _done_parent(self, objective="parent job"):
        item_id = work_store.create_item(objective)
        work_store.add_run(item_id, f"sid-fup-{item_id}", f"work-{item_id}", "/tmp")
        now = work_store._now()
        db.execute(
            "UPDATE work_items SET state = 'done', summary = 'shipped the widget, PR #9' WHERE id = ?",
            (item_id,))
        db.execute(
            "INSERT INTO work_artifacts(work_item_id, work_run_id, path, note, created_at) "
            "VALUES (?, NULL, '/tmp/report.html', 'the report', ?)", (item_id, now))
        return item_id

    def _patched(self, tmp_path):
        from unittest.mock import MagicMock, patch
        reg = MagicMock()
        reg.config = {"workspace": {"root": tmp_path}}
        instances = MagicMock()
        instances.get.return_value = reg
        return (
            patch("services.work_launch.runtime.instances", return_value=instances),
            patch("services.work_launch.terminal.launch_claude"),
            patch("services.work_launch.terminal.session_healthy",
                  return_value={"alive": True, "agent_running": True}),
        )

    def test_followup_carries_parent_context(self, tmp_path):
        from services import work_launch
        parent = self._done_parent("upgrade normalize_core")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch as mock_launch, p_health:
            out = work_launch.launch_followup(parent, "open the follow-up PR")
        assert "error" not in out, out
        ctx = mock_launch.call_args.args[3]
        assert "Previous work item" in ctx
        assert f"work item {parent}: upgrade normalize_core" in ctx
        assert "shipped the widget, PR #9" in ctx
        assert "/tmp/report.html - the report" in ctx
        child = db.query_one("SELECT source_item_id FROM work_items WHERE id = ?",
                             (out["item_id"],))
        assert child["source_item_id"] == parent

    def _done_parent_with(self, contexts: str, provider: str = "claude",
                          run_cwd: str = "/tmp"):
        item_id = work_store.create_item("parent job", contexts=contexts)
        work_store.add_run(item_id, f"sid-fup-{item_id}", f"work-{item_id}", run_cwd,
                           provider=provider)
        db.execute("UPDATE work_items SET state = 'needs_ack' WHERE id = ?", (item_id,))
        return item_id

    def test_followup_inherits_the_source_run_directory(self, tmp_path):
        from unittest.mock import patch
        from services import work_launch
        repo = tmp_path / "repo-a"
        repo.mkdir()
        parent = self._done_parent_with("", run_cwd=str(repo))
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health, \
             patch("services.work_launch.terminal.launch_agent") as mock_agent:
            out = work_launch.launch_followup(parent, "finish the change")
        assert "error" not in out, out
        assert mock_agent.call_args.args[1] == str(repo)
        child_run = db.query_one("SELECT cwd FROM work_runs WHERE id = ?", (out["run_id"],))
        assert child_run["cwd"] == str(repo)

    def test_followup_drops_a_source_directory_that_is_gone(self, tmp_path):
        from unittest.mock import patch
        from services import work_launch
        parent = self._done_parent_with("", run_cwd=str(tmp_path / "purged-worktree"))
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health, \
             patch("services.work_launch.terminal.launch_agent") as mock_agent:
            out = work_launch.launch_followup(parent, "finish the change")
        assert "error" not in out, out
        assert mock_agent.call_args.args[1] == str(tmp_path)

    def test_followup_inherits_projects_and_agent(self, tmp_path):
        from unittest.mock import patch
        from services import work_launch
        parent = self._done_parent_with("acme,slack_int", provider="codex")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health, \
             patch("services.work_launch.terminal.launch_agent") as mock_agent:
            out = work_launch.launch_followup(parent, "next step")
        assert "error" not in out, out
        assert mock_agent.call_args.kwargs["agent"] == "codex"
        child = db.query_one("SELECT contexts FROM work_items WHERE id = ?", (out["item_id"],))
        assert child["contexts"] == "acme,slack_int"

    def test_codex_followup_gets_no_lsp_rule(self, tmp_path):
        from unittest.mock import patch
        from services import work_launch
        import core.llm as llm
        parent = self._done_parent_with("", provider="codex")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health, \
             patch("services.work_launch.terminal.launch_agent") as mock_agent:
            out = work_launch.launch_followup(parent, "next step")
        assert "error" not in out, out
        assert mock_agent.call_args.kwargs["agent"] == "codex"
        assert llm.LSP_RULE not in mock_agent.call_args.args[3]

    def test_followup_keeps_an_explicit_empty_context(self, tmp_path):
        from unittest.mock import patch
        from services import work_launch
        parent = self._done_parent_with("acme,slack_int", provider="codex")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health, \
             patch("services.work_launch.terminal.launch_agent") as mock_agent:
            out = work_launch.launch_followup(parent, "next step", contexts=[],
                                              agent="claude")
        assert "error" not in out, out
        assert mock_agent.call_args.kwargs["agent"] == "claude"
        child = db.query_one("SELECT contexts FROM work_items WHERE id = ?", (out["item_id"],))
        assert child["contexts"] == ""

    def test_followup_endpoint_inherits_projects(self, tmp_path):
        parent = self._done_parent_with("acme")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health:
            client = self._client()
            r = client.post(f"/api/work/items/{parent}/followup",
                            json={"text": "next step"})
        assert r.status_code == 200, r.text
        child = db.query_one("SELECT contexts FROM work_items WHERE id = ?",
                             (r.json()["item_id"],))
        assert child["contexts"] == "acme"

    def test_followup_requires_done_parent(self, tmp_path):
        from services import work_launch
        parent = work_store.create_item("still running")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health:
            out = work_launch.launch_followup(parent, "too early")
        assert "not done" in out["error"]
        out = work_launch.launch_followup(999999, "no parent")
        assert "unknown source" in out["error"]

    def test_launch_rejects_unknown_source(self, tmp_path):
        from services import work_launch
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health:
            out = work_launch.launch("orphan", source_item_id=999999)
        assert "unknown source" in out["error"]

    def test_followup_endpoint(self, tmp_path):
        parent = self._done_parent("endpoint parent")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health:
            client = self._client()
            r = client.post(f"/api/work/items/{parent}/followup",
                            json={"text": "next step"})
            assert r.status_code == 200, r.text
            child_id = r.json()["item_id"]
            bad = client.post(f"/api/work/items/{child_id}/followup",
                              json={"text": "child is not done"})
        assert bad.status_code == 400
        child = db.query_one("SELECT source_item_id, objective FROM work_items WHERE id = ?",
                             (child_id,))
        assert child["source_item_id"] == parent
        assert child["objective"] == "next step"

    def test_detail_exposes_lineage(self, tmp_path):
        from services import work_launch
        parent = self._done_parent("lineage parent")
        p_inst, p_launch, p_health = self._patched(tmp_path)
        with p_inst, p_launch, p_health:
            out = work_launch.launch_followup(parent, "lineage child")
        child_id = out["item_id"]
        parent_detail = work_store.item_detail(parent)
        assert parent_detail["source_item"] is None
        assert [c["id"] for c in parent_detail["followup_children"]] == [child_id]
        child_detail = work_store.item_detail(child_id)
        assert child_detail["source_item"]["id"] == parent
        assert child_detail["source_item"]["objective"] == "lineage parent"
        assert child_detail["followup_children"] == []


class TestBackgroundWait:
    def _transcript(self, tmp_path, entries):
        import json as _json
        p = tmp_path / "bg.jsonl"
        p.write_text("\n".join(_json.dumps(e) for e in entries) + "\n")
        return str(p)

    def _bash_start(self, task_id):
        return {"type": "user", "message": {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "t1",
             "content": f"Command running in background with ID: {task_id}. Output is being "
                        "written to: /tmp/x.output. You will be notified when it completes."}]}}

    def _monitor_start(self, task_id, persistent=True):
        mode = "persistent — runs until TaskStop or session end" if persistent else "timeout 600000ms"
        return {"type": "user", "message": {"role": "user", "content": [
            {"type": "tool_result", "tool_use_id": "t2",
             "content": f"Monitor started (task {task_id}, {mode}). You will be notified on each event."}]}}

    def _notification(self, task_id, status, shape="queue"):
        text = (f"<task-notification>\n<task-id>{task_id}</task-id>\n"
                f"<status>{status}</status>\n<summary>done</summary>\n</task-notification>")
        if shape == "queue":
            return {"type": "queue-operation", "operation": "enqueue", "content": text}
        if shape == "attachment":
            return {"type": "attachment", "attachment": {"type": "queued_command", "prompt": text}}
        return {"type": "user", "message": {"role": "user", "content": text}}

    def _task_stop(self, task_id):
        return {"type": "assistant", "message": {"content": [
            {"type": "tool_use", "name": "TaskStop", "input": {"task_id": task_id}}]}}

    def _checkpoint(self, text):
        return {"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}

    def test_completed_notification_ends_task(self, tmp_path):
        for shape in ("queue", "attachment", "user"):
            path = self._transcript(tmp_path, [
                self._bash_start("b111"), self._notification("b111", "completed", shape)])
            assert work_store.pending_background_tasks(path) == set()

    def test_unfinished_tasks_are_pending(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._bash_start("b111"), self._monitor_start("b222"),
            self._notification("b111", "completed")])
        assert work_store.pending_background_tasks(path) == {"b222"}

    def test_running_status_is_not_terminal(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("b333"), self._notification("b333", "running")])
        assert work_store.pending_background_tasks(path) == {"b333"}

    def test_task_stop_ends_task(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("b444"), self._task_stop("b444")])
        assert work_store.pending_background_tasks(path) == set()

    def test_sidechain_entries_ignored(self, tmp_path):
        start = self._bash_start("b555")
        start["isSidechain"] = True
        path = self._transcript(tmp_path, [start])
        assert work_store.pending_background_tasks(path) == set()

    def test_stop_with_pending_bg_waits_external(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("b666"),
            self._checkpoint("Checkpoint: waiting on CI. The monitor fires when it finishes.")])
        item_id = _mkitem("bg wait item")
        work_store.add_run(item_id, f"sid-bg-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bg-{item_id}", "Stop", {
            "transcript_path": path,
            "last_assistant_message": "Checkpoint: waiting on CI."})
        item = db.query_one(
            "SELECT state, stop_reason, snoozed_until FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "waiting_external"
        assert item["stop_reason"].startswith("Waiting on a background task")
        assert item["snoozed_until"]
        out = work_store.maybe_autocontinue(f"sid-bg-{item_id}", path)
        assert out == "not_applicable"

    def test_stop_without_pending_bg_needs_you(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._bash_start("b777"), self._notification("b777", "completed"),
            self._checkpoint("All background work finished.")])
        item_id = _mkitem("bg done item")
        work_store.add_run(item_id, f"sid-bgd-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bgd-{item_id}", "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    def _at(self, entry, when):
        entry["timestamp"] = when.isoformat().replace("+00:00", "Z")
        return entry

    def test_tasks_started_before_since_are_not_pending(self, tmp_path):
        now = datetime.now(timezone.utc)
        path = self._transcript(tmp_path, [
            self._at(self._bash_start("b881"), now - timedelta(hours=2)),
            self._at(self._monitor_start("b882"), now)])
        since = (now - timedelta(hours=1)).isoformat()
        assert work_store.pending_background_tasks(path) == {"b881", "b882"}
        assert work_store.pending_background_tasks(path, since) == {"b882"}

    @pytest.mark.parametrize("age", [timedelta(seconds=10), timedelta(hours=2)])
    def test_resume_drops_tasks_of_the_old_process(self, tmp_path, age):
        old = datetime.now(timezone.utc) - age
        path = self._transcript(tmp_path, [
            self._at(self._bash_start("b883"), old),
            self._checkpoint("Both PRs wait for a human review.")])
        item_id = _mkitem("bg resumed item")
        sid = f"sid-bgr-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_event(sid, "SessionStart", {"source": "resume"})
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert not item["stop_reason"].startswith("Waiting on a background task")

    def test_task_launched_before_a_late_session_start_hook_stays_pending(self, tmp_path):
        early = datetime.now(timezone.utc) - timedelta(seconds=3)
        path = self._transcript(tmp_path, [
            self._at(self._bash_start("b885"), early),
            self._checkpoint("Checkpoint: waiting on CI.")])
        item_id = _mkitem("bg late hook item")
        sid = f"sid-bgl-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_event(sid, "SessionStart", {"source": "resume"})
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "waiting_external"

    def test_compaction_keeps_tasks_of_the_same_process(self, tmp_path):
        old = datetime.now(timezone.utc) - timedelta(hours=2)
        path = self._transcript(tmp_path, [
            self._at(self._bash_start("b884"), old),
            self._checkpoint("Checkpoint: waiting on CI.")])
        item_id = _mkitem("bg compacted item")
        sid = f"sid-bgc-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_event(sid, "SessionStart", {"source": "compact"})
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "waiting_external"

    def test_pending_question_outranks_bg_wait(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("b888"), self._checkpoint("Blocked on the question above.")])
        item_id = _mkitem("bg question item")
        work_store.add_run(item_id, f"sid-bgq-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_question(f"sid-bgq-{item_id}",
                                   {"questions": [{"question": "Staging or prod?"}]})
        work_store.record_event(f"sid-bgq-{item_id}", "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    def test_question_tail_outranks_bg_wait(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("b999"),
            self._checkpoint("The monitor is running. Should I also restart the worker?")])
        item_id = _mkitem("bg tail question item")
        work_store.add_run(item_id, f"sid-bgt-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bgt-{item_id}", "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    def test_work_done_tail_outranks_bg_wait(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("baaa"),
            self._checkpoint("All finished.\nWORK_DONE")])
        item_id = _mkitem("bg done marker item")
        work_store.add_run(item_id, f"sid-bgw-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bgw-{item_id}", "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"
        out = work_store.maybe_autocontinue(f"sid-bgw-{item_id}", path)
        assert out == "needs_ack"
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_ack"

    def test_operator_ask_tail_outranks_bg_wait(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("bddd"),
            self._checkpoint("Restarted. Send another code when ready — the prompt "
                             "appears in about 100 seconds and waits 15 minutes.")])
        item_id = _mkitem("bg 2fa item")
        work_store.add_run(item_id, f"sid-bg2fa-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bg2fa-{item_id}", "Stop", {"transcript_path": path})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    def test_operator_ask_notification_outranks_bg_wait(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("beee"),
            self._checkpoint("Send me a fresh 6-digit code and I will write it in.")])
        item_id = _mkitem("bg 2fa notif item")
        work_store.add_run(item_id, f"sid-bg2fn-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bg2fn-{item_id}", "Notification", {
            "transcript_path": path, "message": "Claude is waiting for your input"})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    def test_idle_notification_with_pending_bg_waits_external(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("bbbb"), self._checkpoint("Waiting on the monitor.")])
        item_id = _mkitem("bg idle notif item")
        work_store.add_run(item_id, f"sid-bgn-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bgn-{item_id}", "Notification", {
            "transcript_path": path, "message": "Claude is waiting for your input"})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "waiting_external"

    def test_permission_notification_stays_needs_you(self, tmp_path):
        path = self._transcript(tmp_path, [
            self._monitor_start("bccc"), self._checkpoint("Working through the steps.")])
        item_id = _mkitem("bg perm notif item")
        work_store.add_run(item_id, f"sid-bgp-{item_id}", f"work-{item_id}", "/tmp")
        work_store.record_event(f"sid-bgp-{item_id}", "Notification", {
            "transcript_path": path, "message": "Claude needs your permission to use Bash"})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    _DIALOG = [
        "● Reviewer 2 is done. I am waiting for reviewer 3.",
        "",
        "✻ Waiting for 1 background agent to finish",
        "",
        "─" * 80,
        " Bash command · from the code-reviewer agent",
        " Find files differing between worktree and scratch copy",
        "╌" * 80,
        " │ git ls-files -z | xargs -0 -I{} sh -c 'cmp -s \"$1/{}\" \"$2/{}\"' _ $W $S",
        "╌" * 80,
        " This shell -c script runs rm and could not be checked",
        "",
        " Do you want to proceed?",
        " ❯ 1. Yes",
        "   2. No, and tell Claude what to do",
        "      differently",
        "",
        " Esc to cancel · Tab to amend",
    ]

    def test_permission_dialog_parses_pane(self):
        dialog = work_store.permission_dialog(self._DIALOG)
        assert [o["key"] for o in dialog["options"]] == ["1", "2"]
        assert dialog["options"][0]["label"] == "1. Yes"
        assert dialog["options"][1]["label"] == "2. No, and tell Claude what to do differently"
        assert dialog["question"].startswith("Bash command · from the code-reviewer agent")
        assert "Do you want to proceed?" in dialog["question"]
        assert "╌" not in dialog["question"]

    def test_pane_without_dialog_is_none(self):
        assert work_store.permission_dialog(self._DIALOG[:4]) is None
        assert work_store.permission_dialog([]) is None

    def _permission_item(self, tmp_path, monkeypatch, sid, pane):
        path = self._transcript(tmp_path, [
            self._monitor_start("bfff"), self._checkpoint("Reviewer 2 is done.")])
        item_id = _mkitem("bg perm question item")
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: list(pane))
        work_store.record_event(sid, "Notification", {
            "transcript_path": path, "message": "Claude needs your permission"})
        return item_id, path

    def test_permission_notification_records_the_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-1"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        item = db.query_one("SELECT state, stop_reason, pending_question, snoozed_until "
                            "FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert item["snoozed_until"] is None
        assert item["stop_reason"] == ("Claude needs your permission · "
                                       "Bash command · from the code-reviewer agent")
        q = json.loads(item["pending_question"])["questions"][0]
        assert q["keystroke"] is True
        assert [o["key"] for o in q["options"]] == ["1", "2"]
        assert "Do you want to proceed?" in q["question"]
        assert work_store.maybe_autocontinue(sid, path) == "question"
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "needs_you"
        assert item["pending_question"]

    def test_permission_question_survives_the_missed_decision_sweep(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-2"
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        db.execute("UPDATE work_items SET updated_at = '2000-01-01T00:00:00+00:00' WHERE id = ?",
                   (item_id,))
        monkeypatch.setattr(work_store, "agent_running", lambda *a: True)
        actions = work_store.retry_missed_autocontinues(work_store._now())
        assert item_id not in {a["id"] for a in actions}
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_you"

    def test_unreadable_pane_still_records_a_question(self, tmp_path, monkeypatch):
        item_id, _ = self._permission_item(tmp_path, monkeypatch, "sid-bgpq-3", [])
        q = json.loads(db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                                    (item_id,))["pending_question"])["questions"][0]
        assert q["question"] == "Claude needs your permission"
        assert q["options"] == []

    def test_stop_keeps_an_open_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-4"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "needs_you"
        assert item["pending_question"]

    def test_stop_clears_an_answered_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-5"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: self._DIALOG[:4])
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["pending_question"] == ""
        assert item["state"] == "waiting_external"

    def test_unreadable_pane_keeps_the_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-7"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: [])
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "needs_you"
        assert item["pending_question"]

    def test_dialog_taller_than_the_pane_stays_open(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-8"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: self._DIALOG[8:])
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]

    def test_next_tool_call_clears_a_closed_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-22"
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: self._DIALOG[:4])
        assert work_store.clear_closed_permission(sid) is True
        item = db.query_one("SELECT state, stop_reason, pending_question FROM work_items "
                            "WHERE id = ?", (item_id,))
        assert item["pending_question"] == ""
        assert item["state"] == "agent_working"
        assert item["stop_reason"] == ""
        assert work_store.clear_closed_permission(sid) is False

    def test_next_tool_call_keeps_an_open_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-23"
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        for pane in (self._DIALOG, self._DIALOG[8:], []):
            monkeypatch.setattr(work_store, "_capture_pane", lambda session, p=pane: list(p))
            assert work_store.clear_closed_permission(sid) is False
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "needs_you"
        assert item["pending_question"]

    def test_next_tool_call_keeps_an_asked_question(self, tmp_path, monkeypatch):
        item_id = _mkitem("asked question tool call item")
        sid = f"sid-bgpq-24-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_question(sid, {"questions": [{"question": "Staging or prod?"}]})
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: [])
        assert work_store.clear_closed_permission(sid) is False
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]

    def test_hook_gates_do_not_wait_on_the_clear(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-25"
        self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        lock = sqlite3.connect(str(db._DB_PATH))
        lock.execute("BEGIN IMMEDIATE")
        try:
            start = time.monotonic()
            r = subprocess.run(
                [sys.executable, "scripts/work_hook.py"],
                input=json.dumps({"session_id": sid, "hook_event_name": "PreToolUse",
                                  "tool_name": "Bash", "tool_input": {"command": "ls"}}),
                capture_output=True, text=True, timeout=60,
                env={**os.environ, "FRSHTY_DB": str(db._DB_PATH)})
            elapsed = time.monotonic() - start
        finally:
            lock.rollback()
            lock.close()
        assert r.returncode == 0, r.stderr
        assert elapsed < 10

    def _hook_module(self, monkeypatch):
        spec = importlib.util.spec_from_file_location("work_hook_clear", "scripts/work_hook.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        monkeypatch.setattr(mod, "DB_PATH", str(db._DB_PATH))
        return mod

    def test_hook_parent_leaves_the_clear_to_the_child(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-26"
        self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        mod = self._hook_module(monkeypatch)
        forks = []
        monkeypatch.setattr(mod.os, "fork", lambda: forks.append(1) or 4242)
        monkeypatch.setattr(work_store, "clear_closed_permission",
                            lambda s: pytest.fail("the parent ran the clear"))
        monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps({
            "session_id": sid, "hook_event_name": "PreToolUse",
            "tool_name": "Bash", "tool_input": {"command": "ls"}})))
        assert mod.main() == 0
        assert forks == [1]

    def test_hook_child_clears_a_closed_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-29"
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: self._DIALOG[:4])
        mod = self._hook_module(monkeypatch)
        monkeypatch.setattr(mod.os, "fork", lambda: 0)
        monkeypatch.setattr(mod.os, "setsid", lambda: None)
        monkeypatch.setattr(mod.os, "dup2", lambda a, b: None)

        def exit_(code):
            raise SystemExit(code)
        monkeypatch.setattr(mod.os, "_exit", exit_)
        with pytest.raises(SystemExit):
            mod._clear_closed_permission_detached(sid)
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["pending_question"] == ""
        assert item["state"] == "agent_working"

    def test_hook_forks_only_for_a_held_permission(self, tmp_path, monkeypatch):
        item_id = _mkitem("asked question fork item")
        sid = f"sid-bgpq-27-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_question(sid, {"questions": [{"question": "Staging or prod?"}]})
        mod = self._hook_module(monkeypatch)
        assert mod._holds_permission(sid) is False
        monkeypatch.setattr(mod.os, "fork", lambda: pytest.fail("forked without a permission"))
        mod._clear_closed_permission_detached(sid)
        other = "sid-bgpq-28"
        self._permission_item(tmp_path, monkeypatch, other, self._DIALOG)
        assert mod._holds_permission(other) is True

    def test_session_end_clears_the_dialog(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-9"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: [])
        work_store.record_event(sid, "SessionEnd", {"transcript_path": path})
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"] == ""

    def test_reply_with_an_option_key_sends_no_enter(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-10"
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        sent = []
        monkeypatch.setattr(work_store, "tmux_send",
                            lambda k, t, enter=True: sent.append((t, enter)) or True)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        assert work_store.reply(item_id, "1", held) == {"id": item_id, "action": "reply"}
        assert sent == [("1", False)]
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"] == ""

    def _refused(self, tmp_path, monkeypatch, sid, pane, question=None, pane_now=None):
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, pane)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        if pane_now is not None:
            monkeypatch.setattr(work_store, "_capture_pane", lambda session: list(pane_now))
        sent = []
        monkeypatch.setattr(work_store, "tmux_send",
                            lambda k, t, enter=True: sent.append((t, enter)) or True)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        out = work_store.reply(item_id, "1", held if question is None else question)
        assert "error" in out
        assert sent == []
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"] == held

    def test_reply_to_a_stale_question_is_refused(self, tmp_path, monkeypatch):
        self._refused(tmp_path, monkeypatch, "sid-bgpq-12", self._DIALOG, question="{}")

    def test_reply_when_the_pane_shows_another_dialog_is_refused(self, tmp_path, monkeypatch):
        other = [ln.replace("code-reviewer", "planner") for ln in self._DIALOG]
        self._refused(tmp_path, monkeypatch, "sid-bgpq-13", self._DIALOG, pane_now=other)

    def test_reply_when_the_dialog_is_gone_is_refused(self, tmp_path, monkeypatch):
        self._refused(tmp_path, monkeypatch, "sid-bgpq-14", self._DIALOG,
                      pane_now=self._DIALOG[:4])

    def test_stale_permission_answer_after_a_clear_is_refused(self, tmp_path, monkeypatch):
        item_id, _ = self._permission_item(tmp_path, monkeypatch, "sid-bgpq-16", self._DIALOG)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        db.execute("UPDATE work_items SET pending_question = '' WHERE id = ?", (item_id,))
        sent = []
        monkeypatch.setattr(work_store, "tmux_send",
                            lambda k, t, enter=True: sent.append((t, enter)) or True)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        assert "error" in work_store.reply(item_id, "1", held)
        assert sent == []

    def test_second_answer_to_one_dialog_is_refused(self, tmp_path, monkeypatch):
        item_id, _ = self._permission_item(tmp_path, monkeypatch, "sid-bgpq-17", self._DIALOG)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        sent = []

        def send(k, t, enter=True):
            sent.append((t, enter))
            sent.append(work_store.reply(item_id, "1", held))
            return True
        monkeypatch.setattr(work_store, "tmux_send", send)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        assert work_store.reply(item_id, "1", held) == {"id": item_id, "action": "reply"}
        assert sent[0] == ("1", False)
        assert "error" in sent[1]
        assert len(sent) == 2

    def test_failed_send_keeps_the_dialog(self, tmp_path, monkeypatch):
        item_id, _ = self._permission_item(tmp_path, monkeypatch, "sid-bgpq-18", self._DIALOG)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        monkeypatch.setattr(work_store, "tmux_send", lambda k, t, enter=True: False)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        assert "error" in work_store.reply(item_id, "1", held)
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"] == held

    def test_reply_when_the_options_changed_is_refused(self, tmp_path, monkeypatch):
        other = [ln.replace("2. No", "2. Yes, allow for this session") for ln in self._DIALOG]
        self._refused(tmp_path, monkeypatch, "sid-bgpq-19", self._DIALOG, pane_now=other)

    def test_claim_moves_the_item_off_needs_you(self, tmp_path, monkeypatch):
        item_id, _ = self._permission_item(tmp_path, monkeypatch, "sid-bgpq-20", self._DIALOG)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        states = []
        monkeypatch.setattr(work_store, "tmux_send", lambda k, t, enter=True: states.append(
            db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))["state"]) or True)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.reply(item_id, "1", held)
        assert states == ["agent_working"]

    def test_new_dialog_during_the_send_survives(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-21"
        item_id, path = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        held = db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]
        other = [ln.replace("code-reviewer", "planner") for ln in self._DIALOG]

        def send(k, t, enter=True):
            monkeypatch.setattr(work_store, "_capture_pane", lambda session: list(other))
            work_store.record_event(sid, "Notification", {
                "transcript_path": path, "message": "Claude needs your permission"})
            return True
        monkeypatch.setattr(work_store, "tmux_send", send)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        assert work_store.reply(item_id, "1", held) == {"id": item_id, "action": "reply"}
        item = db.query_one("SELECT state, pending_question FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "needs_you"
        assert "planner" in item["pending_question"]

    def test_digit_to_an_unread_dialog_is_refused(self, tmp_path, monkeypatch):
        self._refused(tmp_path, monkeypatch, "sid-bgpq-15", [], pane_now=self._DIALOG)

    def test_reply_with_text_to_a_dialog_sends_enter(self, tmp_path, monkeypatch):
        sid = "sid-bgpq-11"
        item_id, _ = self._permission_item(tmp_path, monkeypatch, sid, self._DIALOG)
        sent = []
        monkeypatch.setattr(work_store, "tmux_send",
                            lambda k, t, enter=True: sent.append((t, enter)) or True)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.reply(item_id, "use a plain loop instead")
        assert sent == [("use a plain loop instead", True)]

    def test_stop_keeps_an_asked_question(self, tmp_path, monkeypatch):
        path = self._transcript(tmp_path, [self._checkpoint("Blocked.")])
        item_id = _mkitem("asked question item")
        sid = f"sid-bgpq-6-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_question(sid, {"questions": [{"question": "Staging or prod?"}]})
        monkeypatch.setattr(work_store, "_capture_pane", lambda session: [])
        work_store.record_event(sid, "Stop", {"transcript_path": path})
        assert db.query_one("SELECT pending_question FROM work_items WHERE id = ?",
                            (item_id,))["pending_question"]


class TestSuspendResume:
    def _patch_sessions(self, monkeypatch, sessions, killed):
        import core.terminal as terminal
        monkeypatch.setattr(terminal, "list_sessions", lambda: sessions)
        monkeypatch.setattr(terminal, "kill_terminal", lambda key: killed.append(key))

    def test_suspend_kills_idle_done_session(self, monkeypatch):
        from services import work_launch
        item_id = _mkitem("suspend done item")
        work_store.apply_action(item_id, "done")
        killed = []
        self._patch_sessions(monkeypatch,
                             [{"name": f"term-work-{item_id}", "activity": 1000}], killed)
        out = work_launch.suspend_idle_done_sessions(now=1000 + work_launch.SUSPEND_IDLE_SECONDS)
        assert out == [item_id]
        assert killed == [f"work-{item_id}"]

    def test_suspend_skips_recent_activity(self, monkeypatch):
        from services import work_launch
        item_id = _mkitem("suspend recent item")
        work_store.apply_action(item_id, "done")
        killed = []
        self._patch_sessions(monkeypatch,
                             [{"name": f"term-work-{item_id}", "activity": 1000}], killed)
        out = work_launch.suspend_idle_done_sessions(now=1000 + work_launch.SUSPEND_IDLE_SECONDS - 1)
        assert out == []
        assert killed == []

    def test_suspend_skips_non_done_item(self, monkeypatch):
        from services import work_launch
        item_id = _mkitem("suspend live item")
        killed = []
        self._patch_sessions(monkeypatch,
                             [{"name": f"term-work-{item_id}", "activity": 0}], killed)
        assert work_launch.suspend_idle_done_sessions(now=10 ** 9) == []
        assert killed == []

    def test_suspend_kills_session_without_item_row(self, monkeypatch):
        from services import work_launch
        killed = []
        self._patch_sessions(monkeypatch,
                             [{"name": "term-work-99999999", "activity": 0}], killed)
        assert work_launch.suspend_idle_done_sessions(now=10 ** 9) == [99999999]
        assert killed == ["work-99999999"]

    def test_suspend_ignores_ticket_sessions(self, monkeypatch):
        from services import work_launch
        killed = []
        self._patch_sessions(monkeypatch,
                             [{"name": "term-DEV-604", "activity": 0},
                              {"name": "term-work-7-discuss", "activity": 0}], killed)
        assert work_launch.suspend_idle_done_sessions(now=10 ** 9) == []
        assert killed == []

    def test_resume_relaunches_claude_with_resume(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("resume item")
        sid = f"sid-resume-{item_id}"
        _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path))
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": False, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        assert work_launch.resume_session(item_id) is True
        launcher.assert_called_once_with(f"work-{item_id}", str(tmp_path), sid, "", False,
                                         config=config, agent="claude", agent_session_id="")

    def test_resume_unknown_item_is_false(self, monkeypatch):
        from services import work_launch
        monkeypatch.setattr(work_launch, "personal_config", lambda: {"workspace": {"root": "/tmp"}})
        assert work_launch.resume_session(99999999) is False

    def test_resume_falls_back_to_workspace_root_cwd(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("resume gone cwd item")
        sid = f"sid-resume2-{item_id}"
        _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path / "deleted"))
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": False, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][1] == str(tmp_path)

    def test_resume_relaunches_when_pane_exists_without_agent(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("resume empty pane item")
        sid = f"sid-resume-empty-{item_id}"
        _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path))
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        assert work_launch.resume_session(item_id) is True
        launcher.assert_called_once_with(f"work-{item_id}", str(tmp_path), sid, "", False,
                                         config=config, agent="claude", agent_session_id="")

    def test_resume_relaunches_a_run_whose_agent_never_started(self, tmp_path, monkeypatch):
        """`claude --resume` on a session id no conversation carries answers
        "No conversation found" and drops the pane to a shell, so the operator
        cannot restart a task whose agent never came up. It is launched as a
        first run instead, on the same session id, and kicked off."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("never started item")
        sid = f"sid-resume-dead-{item_id}"
        _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path), agent_started=False)
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        kicked = MagicMock()
        monkeypatch.setattr(work_launch.threading, "Thread", kicked)
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][:3] == (f"work-{item_id}", str(tmp_path), sid)
        assert launcher.call_args[0][4] is True
        assert kicked.call_args.kwargs["target"] is work_launch._kickoff

    def test_a_session_end_alone_does_not_count_as_an_agent(self, tmp_path, monkeypatch):
        """WB-209's pane was respawned four days after its launch, and the
        Claude that had sat on the folder-trust question emitted SessionEnd on
        its way out. That hook is the only one the run ever recorded, and it
        proves a process exited, not that a session ran."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("session end only item")
        sid = f"sid-resume-end-{item_id}"
        run_id = _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path), agent_started=False)
        db.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at)"
            " VALUES (?, ?, 'SessionEnd', '{}', ?)",
            (item_id, run_id, datetime.now(timezone.utc).isoformat()))
        assert work_store.run_reached_an_agent(run_id) is False
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        monkeypatch.setattr(work_launch.threading, "Thread", MagicMock())
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][4] is True

    def test_a_codex_run_inside_its_first_turn_counts_as_reached(self, tmp_path, monkeypatch):
        """Codex reports nothing until its first turn ends, so silence on a
        codex run is work in progress. Reading it as a launch that never
        landed would resume a working thread from the start and would let the
        watchdog open a second task beside it."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("codex first turn item")
        sid = f"sid-resume-codex-{item_id}"
        run_id = _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path),
                        agent_started=False, provider="codex")
        assert work_store.run_reached_an_agent(run_id) is True
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][4] is False

    def test_a_relaunch_stops_reporting_the_failure_it_replaces(self, tmp_path, monkeypatch):
        """A codex run says nothing until its first turn ends, so a relaunch
        that left launch_failed on the run would report a working task as
        dead and let the watchdog open a second task beside it."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("relaunched codex item")
        sid = f"sid-relaunch-{item_id}"
        run_id = _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path),
                        agent_started=False, provider="codex")
        work_store.mark_launch_failed(run_id, "tmux did not start")
        assert work_store.run_reached_an_agent(run_id) is False
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        monkeypatch.setattr(terminal, "launch_agent", MagicMock())
        monkeypatch.setattr(work_launch.threading, "Thread", MagicMock())
        assert work_launch.resume_session(item_id) is True
        assert work_store.run_reached_an_agent(run_id) is True
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["stop_reason"] == ""

    def test_a_relaunch_keeps_an_agent_that_reported_in_first(self, tmp_path, monkeypatch):
        """The relaunch is decided before the launch lock is taken, and a hook
        can land in that window. A codex turn that finished there has already
        put the item in needs_ack, and resetting it would lose a finished run."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("raced relaunch item")
        sid = f"sid-raced-{item_id}"
        run_id = _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path), agent_started=False)
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        kicked = MagicMock()
        monkeypatch.setattr(work_launch, "start_kickoff", kicked)
        db.execute("UPDATE work_items SET state = 'needs_ack' WHERE id = ?", (item_id,))
        db.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at)"
            " VALUES (?, ?, 'Stop', '{}', ?)",
            (item_id, run_id, datetime.now(timezone.utc).isoformat()))
        assert work_store.mark_run_relaunched(run_id) is False
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "needs_ack"

    def test_a_newer_kickoff_supersedes_the_one_it_replaces(self, monkeypatch):
        """A kickoff polls its pane for up to a minute and a half. Two on the
        same pane answer the same trust question and send the objective prompt
        twice, and the older one would fail the launch that replaced it."""
        from unittest.mock import MagicMock
        from services import work_launch
        started = MagicMock()
        monkeypatch.setattr(work_launch.threading, "Thread", started)
        old = work_launch.start_kickoff("work-dup", 1, "claude")
        new = work_launch.start_kickoff("work-dup", 1, "claude")
        assert new != old
        assert work_launch._superseded("work-dup", old) is True
        assert work_launch._superseded("work-dup", new) is False
        assert started.call_count == 2
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        monkeypatch.setattr(work_launch.terminal, "answer_trust", lambda k, a: False)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        failed = MagicMock()
        monkeypatch.setattr(work_store, "mark_launch_failed", failed)
        work_launch._kickoff("work-dup", 1, "claude", old)
        failed.assert_not_called()
        work_launch._kickoff_generations.pop("work-dup", None)

    def test_a_relaunch_that_cannot_open_its_pane_is_a_failed_launch(self, tmp_path, monkeypatch):
        """The reset lands before the pane opens. A pane that does not open
        would otherwise leave the run reported as working."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("relaunch tmux dead item")
        run_id = _mkrun(item_id, f"sid-notmux-{item_id}", f"work-{item_id}",
                        str(tmp_path), agent_started=False, provider="codex")
        work_store.mark_launch_failed(run_id, "tmux did not start")
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        monkeypatch.setattr(terminal, "launch_agent",
                            MagicMock(side_effect=RuntimeError("could not launch agent pane")))
        monkeypatch.setattr(work_launch, "start_kickoff", MagicMock())
        with pytest.raises(RuntimeError):
            work_launch.resume_session(item_id)
        assert work_store.run_reached_an_agent(run_id) is False
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "failed_stale"

    def test_a_relaunch_without_a_seed_file_carries_the_objective(self, tmp_path, monkeypatch):
        """A launch that failed before writing its seed leaves none. Starting
        the agent with an empty system prompt would give it nothing to do."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path / "launch"))
        item_id = _mkitem("relaunch without seed item")
        _mkrun(item_id, f"sid-noseed-{item_id}", f"work-{item_id}", str(tmp_path),
               agent_started=False)
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        monkeypatch.setattr(work_launch, "start_kickoff", MagicMock())
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][4] is True
        assert "relaunch without seed item" in launcher.call_args[0][3]

    def test_a_relaunch_keeps_the_seed_file_it_already_has(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path / "launch"))
        item_id = _mkitem("relaunch with seed item")
        sid = f"sid-seeded-{item_id}"
        _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path), agent_started=False)
        terminal.launch_context_path(sid, "the original brief")
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        monkeypatch.setattr(work_launch, "start_kickoff", MagicMock())
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][3] == ""
        assert terminal.launch_context_path(sid, "") .endswith(f"{sid}.md")
        assert open(terminal.launch_context_path(sid, "")).read() == "the original brief"

    def test_a_relaunch_never_reopens_a_task_the_operator_closed(self, tmp_path):
        """The relaunch is decided before the launch lock is taken, and the
        operator can close the task in that window."""
        item_id = _mkitem("closed while resuming item")
        run_id = _mkrun(item_id, f"sid-closed-{item_id}", f"work-{item_id}",
                        str(tmp_path), agent_started=False)
        db.execute("UPDATE work_items SET state = 'done' WHERE id = ?", (item_id,))
        assert work_store.mark_run_relaunched(run_id) is False
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "done"

    def test_a_claude_kickoff_that_failed_did_not_reach_an_agent(self, tmp_path):
        """Claude can start its session and then die before the kickoff hands
        it the objective. The session id exists and SessionStart landed, but
        no agent read the objective, so the item covers no work."""
        item_id = _mkitem("claude kickoff failed item")
        run_id = _mkrun(item_id, f"sid-kofail-{item_id}", f"work-{item_id}", str(tmp_path))
        assert work_store.run_reached_an_agent(run_id) is True
        work_store.mark_launch_failed(run_id, "kickoff never delivered")
        assert work_store.run_reached_an_agent(run_id) is False

    def test_a_codex_launch_that_failed_did_not_reach_an_agent(self, tmp_path):
        item_id = _mkitem("codex failed launch item")
        run_id = _mkrun(item_id, f"sid-codexfail-{item_id}", f"work-{item_id}",
                        str(tmp_path), agent_started=False, provider="codex")
        work_store.mark_launch_failed(run_id, "tmux did not start")
        assert work_store.run_reached_an_agent(run_id) is False

    def test_resume_of_a_finished_item_never_starts_an_agent(self, tmp_path, monkeypatch):
        """A task the operator closed keeps the resume it always had: opening
        its terminal must read the conversation back, not run an agent on it."""
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("closed never started item")
        sid = f"sid-resume-done-{item_id}"
        _mkrun(item_id, sid, f"work-{item_id}", str(tmp_path), agent_started=False)
        db.execute("UPDATE work_items SET state = 'done' WHERE id = ?", (item_id,))
        config = {"workspace": {"root": tmp_path}}
        monkeypatch.setattr(work_launch, "personal_config", lambda: config)
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        assert work_launch.resume_session(item_id) is True
        assert launcher.call_args[0][4] is False

    def test_resume_noop_while_agent_running(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        import core.terminal as terminal
        from services import work_launch
        item_id = _mkitem("resume alive item")
        _mkrun(item_id, f"sid-resume3-{item_id}", f"work-{item_id}", str(tmp_path))
        monkeypatch.setattr(work_launch, "personal_config",
                            lambda: {"workspace": {"root": tmp_path}})
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": True})
        launcher = MagicMock()
        monkeypatch.setattr(terminal, "launch_agent", launcher)
        assert work_launch.resume_session(item_id) is True
        launcher.assert_not_called()

    def _restore(self, monkeypatch, tmp_path, alive_keys=()):
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(work_launch, "personal_config",
                            lambda: {"workspace": {"root": tmp_path}})
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": k in alive_keys,
                                                       "agent_running": k in alive_keys})
        resumed = []
        monkeypatch.setattr(work_launch, "resume_session",
                            lambda item_id: resumed.append(item_id) or True)
        self.continued = []
        monkeypatch.setattr(work_launch, "_continue_interrupted", self.continued.extend)
        return work_launch.restore_open_sessions(), resumed

    def test_restore_tells_only_a_working_task_to_continue(self, tmp_path, monkeypatch):
        working = _mkitem("restore working item")
        _mkrun(working, f"sid-restore-work-{working}", f"work-{working}", str(tmp_path))
        db.execute("UPDATE work_items SET state = 'agent_working' WHERE id = ?", (working,))
        waiting = _mkitem("restore asking item")
        _mkrun(waiting, f"sid-restore-ask-{waiting}", f"work-{waiting}", str(tmp_path))
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (waiting,))
        out, resumed = self._restore(monkeypatch, tmp_path)
        assert {working, waiting} <= set(out)
        for _ in range(50):
            if (working, "claude") in self.continued:
                break
            time.sleep(0.02)
        assert (working, "claude") in self.continued
        assert all(item_id != waiting for item_id, _ in self.continued)

    def test_restore_keeps_a_working_task_from_the_stale_sweep(self, tmp_path, monkeypatch):
        item_id = _mkitem("restore stale working item")
        _mkrun(item_id, f"sid-restore-stale-{item_id}", f"work-{item_id}", str(tmp_path))
        old = (datetime.now(timezone.utc) - timedelta(hours=5)).isoformat()
        db.execute("UPDATE work_items SET state = 'agent_working', updated_at = ? WHERE id = ?",
                   (old, item_id))
        self._restore(monkeypatch, tmp_path)
        acted = [a["id"] for a in work_store.sweep_stale_items()]
        assert item_id not in acted
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "agent_working"

    def _continue(self, monkeypatch, running):
        import core.terminal as terminal
        from services import work_launch
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": running,
                                                       "agent_running": running})
        monkeypatch.setattr(work_launch, "REPLY_READY_POLLS", 2)
        monkeypatch.setattr(work_launch, "REPLY_READY_POLL_SECONDS", 0)
        monkeypatch.setattr(work_launch, "REPLY_SETTLE_SECONDS", 0)
        sent = []
        monkeypatch.setattr(work_store, "tmux_send",
                            lambda key, text: sent.append((key, text)) or True)
        return sent

    def test_continue_prompts_a_task_still_working(self, monkeypatch):
        from services import work_launch
        item_id = _mkitem("continue working item")
        db.execute("UPDATE work_items SET state = 'agent_working' WHERE id = ?", (item_id,))
        sent = self._continue(monkeypatch, running=True)
        assert work_launch._continue_interrupted([(item_id, "claude")]) == [item_id]
        assert sent == [(f"work-{item_id}", work_launch.RESTART_CONTINUE_PROMPT)]

    def test_continue_skips_a_task_that_left_agent_working(self, monkeypatch):
        from services import work_launch
        item_id = _mkitem("continue replied item")
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        sent = self._continue(monkeypatch, running=True)
        assert work_launch._continue_interrupted([(item_id, "claude")]) == []
        assert sent == []

    def test_continue_skips_an_agent_that_never_came_up(self, monkeypatch):
        from services import work_launch
        item_id = _mkitem("continue dead item")
        db.execute("UPDATE work_items SET state = 'agent_working' WHERE id = ?", (item_id,))
        sent = self._continue(monkeypatch, running=False)
        assert work_launch._continue_interrupted([(item_id, "claude")]) == []
        assert sent == []

    def test_restore_resumes_an_open_task_whose_session_is_gone(self, tmp_path, monkeypatch):
        item_id = _mkitem("restore waiting item")
        _mkrun(item_id, f"sid-restore-{item_id}", f"work-{item_id}", str(tmp_path))
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        out, resumed = self._restore(monkeypatch, tmp_path)
        assert item_id in out
        assert item_id in resumed

    def test_restore_leaves_a_live_session_alone(self, tmp_path, monkeypatch):
        item_id = _mkitem("restore live item")
        _mkrun(item_id, f"sid-restore-live-{item_id}", f"work-{item_id}", str(tmp_path))
        out, resumed = self._restore(monkeypatch, tmp_path, alive_keys=(f"work-{item_id}",))
        assert item_id not in out
        assert item_id not in resumed

    def test_restore_skips_closed_archived_proposed_and_never_started(self, tmp_path, monkeypatch):
        done = _mkitem("restore done item")
        _mkrun(done, f"sid-restore-done-{done}", f"work-{done}", str(tmp_path))
        work_store.apply_action(done, "done")
        archived = _mkitem("restore archived item")
        _mkrun(archived, f"sid-restore-arch-{archived}", f"work-{archived}", str(tmp_path))
        db.execute("UPDATE work_items SET archived_at = ? WHERE id = ?",
                   (datetime.now(timezone.utc).isoformat(), archived))
        proposed = _mkitem("restore proposed item")
        _mkrun(proposed, f"sid-restore-prop-{proposed}", f"work-{proposed}", str(tmp_path))
        db.execute("UPDATE work_items SET state = ? WHERE id = ?",
                   (work_store.PROPOSED_STATE, proposed))
        codex = _mkitem("restore codex item")
        _mkrun(codex, f"sid-restore-codex-{codex}", f"work-{codex}", str(tmp_path),
               provider="codex")
        never = _mkitem("restore never started item")
        _mkrun(never, f"sid-restore-never-{never}", f"work-{never}", str(tmp_path),
               agent_started=False)
        out, resumed = self._restore(monkeypatch, tmp_path)
        for item_id in (done, archived, proposed, codex, never):
            assert item_id not in resumed
        assert set(out) == set(resumed)

    def test_restore_waits_for_the_personal_instance(self, monkeypatch):
        from services import work_launch
        monkeypatch.setattr(work_launch, "personal_config", lambda: None)
        assert work_launch.restore_open_sessions() is None

    def test_resumed_session_start_keeps_the_waiting_state(self):
        item_id = _mkitem("resumed start item")
        sid = f"sid-resumed-start-{item_id}"
        work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp")
        work_store.record_event(sid, "Stop", {"message": "Claude is waiting for your input"})
        work_store.record_event(sid, "SessionStart", {"source": "resume"})
        row = db.query_one("SELECT i.state, r.status FROM work_items i JOIN work_runs r "
                           "ON r.work_item_id = i.id WHERE i.id = ?", (item_id,))
        assert (row["state"], row["status"]) == ("needs_you", "stopped")
        work_store.record_event(sid, "SessionStart", {"source": "startup"})
        assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                            (item_id,))["state"] == "agent_working"


def _panel(question, body_lines, done=True):
    hints = "  ←/→ to switch · c to copy · f to fork · Esc to close" if done \
        else "  ←/→ to switch · x to clear history · Esc to close"
    return ["● earlier output", "", f"  /btw {question}", ""] + \
        [f"    {ln}" for ln in body_lines] + ["", hints, "", "❯ "]


class _FakePane:
    def __init__(self, captures):
        self.captures = list(captures)
        self.keys: list[str] = []

    def capture(self, session):
        return self.captures.pop(0) if len(self.captures) > 1 else self.captures[0]

    def run(self, *args):
        import subprocess
        if args[0] == "send-keys":
            self.keys.append(args[-1])
        return subprocess.CompletedProcess(args, 0, "", "")


def _install_pane(monkeypatch, pane):
    monkeypatch.setattr(work_store, "_capture_pane", pane.capture)
    monkeypatch.setattr(work_store, "_tmux_run", pane.run)
    monkeypatch.setattr(work_store.time, "sleep", lambda s: None)


class TestBtwOverlay:
    def test_reads_question_and_body_when_done(self):
        panel = work_store.btw_overlay(_panel("what is 17 times 3?", ["51"]))
        assert panel["done"] is True
        assert panel["asked"] == "what is 17 times 3?"
        assert work_store._btw_answer_text(panel["body"]) == "51"

    def test_answering_panel_is_not_done(self):
        panel = work_store.btw_overlay(
            _panel("what is 17 times 3?", ["· Answering…"], done=False))
        assert panel["done"] is False

    def test_no_panel_returns_none(self):
        assert work_store.btw_overlay(["● just output", "❯ "]) is None

    def test_answer_text_keeps_relative_indent(self):
        panel = work_store.btw_overlay(_panel("q", ["def f():", "    return 1"]))
        assert work_store._btw_answer_text(panel["body"]) == "def f():\n    return 1"

    def test_merge_window_appends_only_new_lines(self):
        body = ["a", "b", "c"]
        assert work_store._merge_window(body, ["b", "c", "d"]) is True
        assert body == ["a", "b", "c", "d"]
        assert work_store._merge_window(body, ["b", "c", "d"]) is False
        assert body == ["a", "b", "c", "d"]


class TestAskBtw:
    def test_reads_answer_and_closes_panel(self, monkeypatch):
        idle = ["● just output", "❯ "]
        answering = _panel("capital of France?", ["· Answering…"], done=False)
        done = _panel("capital of France?", ["Paris"])
        pane = _FakePane([idle, answering, done])
        _install_pane(monkeypatch, pane)
        out = work_store.ask_btw("work-1", "capital of France?")
        assert out == {"answer": "Paris"}
        assert "/btw capital of France?" in pane.keys
        assert pane.keys.count("Escape") == 1

    def test_stitches_scrolled_lines(self, monkeypatch):
        idle = ["● just output", "❯ "]
        first = _panel("primes?", ["2", "3", "5"])
        second = _panel("primes?", ["3", "5", "7"])
        pane = _FakePane([idle, first, second])
        _install_pane(monkeypatch, pane)
        out = work_store.ask_btw("work-1", "primes?")
        assert out["answer"] == "2\n3\n5\n7"

    def test_answer_to_another_question_is_refused(self, monkeypatch):
        idle = ["● just output", "❯ "]
        stale = _panel("something else entirely", ["nope"])
        pane = _FakePane([idle, stale])
        _install_pane(monkeypatch, pane)
        out = work_store.ask_btw("work-1", "capital of France?")
        assert "different /btw question" in out["error"]

    def test_timeout_without_panel(self, monkeypatch):
        pane = _FakePane([["● just output", "❯ "]])
        _install_pane(monkeypatch, pane)
        out = work_store.ask_btw("work-1", "capital of France?", timeout=0.2)
        assert "no /btw answer" in out["error"]
        assert "Escape" not in pane.keys

    def test_timeout_with_open_panel_closes_it(self, monkeypatch):
        idle = ["● just output", "❯ "]
        answering = _panel("capital of France?", ["· Answering…"], done=False)
        pane = _FakePane([idle, answering])
        _install_pane(monkeypatch, pane)
        out = work_store.ask_btw("work-1", "capital of France?", timeout=0.2)
        assert "no /btw answer" in out["error"]
        assert "Escape" in pane.keys

    def test_answer_to_another_question_closes_panel(self, monkeypatch):
        idle = ["● just output", "❯ "]
        stale = _panel("something else entirely", ["nope"])
        pane = _FakePane([idle, stale])
        _install_pane(monkeypatch, pane)
        work_store.ask_btw("work-1", "capital of France?")
        assert "Escape" in pane.keys


class TestPaneHandover:
    def test_close_btw_panel_is_a_noop_without_a_panel(self, monkeypatch):
        pane = _FakePane([["● just output", "❯ "]])
        _install_pane(monkeypatch, pane)
        assert work_store.close_btw_panel("term-work-1") is True
        assert pane.keys == []

    def test_close_btw_panel_closes_an_open_one(self, monkeypatch):
        open_panel = _panel("capital of France?", ["Paris"])
        idle = ["● just output", "❯ "]
        pane = _FakePane([open_panel, idle])
        _install_pane(monkeypatch, pane)
        assert work_store.close_btw_panel("term-work-1") is True
        assert pane.keys == ["Escape"]

    def test_close_btw_panel_reports_a_stuck_panel(self, monkeypatch):
        pane = _FakePane([_panel("capital of France?", ["Paris"])])
        _install_pane(monkeypatch, pane)
        assert work_store.close_btw_panel("term-work-1") is False

    def test_send_refuses_while_a_panel_swallows_keys(self, monkeypatch):
        import subprocess
        from unittest.mock import MagicMock
        runner = MagicMock(return_value=subprocess.CompletedProcess([], 0, "", ""))
        monkeypatch.setattr(work_store.subprocess, "run", runner)
        monkeypatch.setattr(work_store, "close_btw_panel", lambda session: False)
        assert work_store.tmux_send("work-1", "use the staging bucket") is False
        assert not any("send-keys" in str(c) for c in runner.call_args_list)

    def test_send_proceeds_once_the_panel_is_closed(self, monkeypatch):
        import subprocess
        from unittest.mock import MagicMock
        runner = MagicMock(return_value=subprocess.CompletedProcess([], 0, "", ""))
        monkeypatch.setattr(work_store.subprocess, "run", runner)
        monkeypatch.setattr(work_store.time, "sleep", lambda s: None)
        monkeypatch.setattr(work_store, "close_btw_panel", lambda session: True)
        assert work_store.tmux_send("work-1", "use the staging bucket") is True
        assert any("use the staging bucket" in str(c) for c in runner.call_args_list)


class TestSideQuestion:
    def test_records_exchange(self, monkeypatch):
        item_id = _mkitem("side question item")
        work_store.add_run(item_id, f"sid-btw-{item_id}", f"work-{item_id}", "/tmp")
        db.execute("UPDATE work_items SET state = 'needs_you' WHERE id = ?", (item_id,))
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        monkeypatch.setattr(work_store, "ask_btw", lambda key, q: {"answer": "Paris"})
        out = work_store.side_question(item_id, "  capital of\n France? ")
        assert out["answer"] == "Paris"
        assert out["question"] == "capital of France?"
        row = db.query_one(
            "SELECT payload FROM work_events WHERE work_item_id = ? AND kind = 'btw'", (item_id,))
        assert '"answer": "Paris"' in row["payload"]
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"

    def test_dead_session_errors(self, monkeypatch):
        item_id = _mkitem("side question dead")
        work_store.add_run(item_id, f"sid-btwd-{item_id}", f"work-{item_id}", "/tmp")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        out = work_store.side_question(item_id, "hello?")
        assert "no live Claude" in out["error"]

    def test_empty_question_errors(self):
        item_id = _mkitem("side question empty")
        out = work_store.side_question(item_id, "   ")
        assert out["error"] == "empty question"

    def test_failed_ask_records_nothing(self, monkeypatch):
        item_id = _mkitem("side question failed")
        work_store.add_run(item_id, f"sid-btwf-{item_id}", f"work-{item_id}", "/tmp")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        monkeypatch.setattr(work_store, "ask_btw", lambda key, q: {"error": "tmux session gone"})
        out = work_store.side_question(item_id, "hello?")
        assert out["error"] == "tmux session gone"
        assert db.query_one(
            "SELECT payload FROM work_events WHERE work_item_id = ? AND kind = 'btw'",
            (item_id,)) is None


class TestIdleNotificationContinues:
    """An API error ends the turn with a Notification, not a Stop.

    Claude Code fires no Stop hook when the turn dies on an API error. It
    fires the idle Notification instead, so the autocontinue decision has to
    hang off both events or the item sits in needs_you forever.
    """

    def _transcript(self, tmp_path, item_id, text):
        import json as _json
        path = tmp_path / f"notif-{item_id}.jsonl"
        path.write_text(_json.dumps(
            {"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}
        ) + "\n")
        return path

    def test_idle_notification_is_an_idle_stop(self):
        assert work_store.is_idle_stop("Stop", {}) is True
        assert work_store.is_idle_stop(
            "Notification", {"message": "Claude is waiting for your input"}) is True

    def test_permission_notification_is_not_an_idle_stop(self):
        assert work_store.is_idle_stop(
            "Notification", {"message": "Claude needs your permission to use Bash"}) is False

    def test_operator_ask_without_a_question_mark_blocks(self):
        for tail in ("Restarted. Send another code when ready — the prompt appears soon.",
                     "Ready. Send me a fresh 6-digit code and I will write it in.",
                     "I am blocked. Paste the admin password and I will continue.",
                     "Waiting for your approval before the deploy.",
                     "Let me know which tenant to use."):
            assert work_store._blocked_on_operator(tail) is True, tail

    def test_progress_tail_is_not_an_operator_ask(self):
        for tail in ("Checkpoint: waiting on CI. The monitor fires when it finishes.",
                     "All background work finished.",
                     "Checkpoint: tests pass. Sent the branch to origin.",
                     "Reply posted to the PR comment.",
                     "Mac working tree already matches the target commit."):
            assert work_store._blocked_on_operator(tail) is False, tail

    def test_api_error_tail_is_not_read_as_a_question(self):
        tail = ("API Error: 529 Overloaded. This is a server-side issue, usually "
                "temporary — try again in a moment. If it persists, check "
                "https://status.claude.com.")
        assert work_store._blocked_on_operator(tail) is False

    def test_hook_continues_on_idle_notification(self, tmp_path):
        import json
        import os
        import subprocess
        import core.db as _db
        item_id = _mkitem("api error item")
        work_store.add_run(item_id, "sid-notif-1", "work-notif-1", "/tmp")
        transcript = self._transcript(tmp_path, item_id, "API Error: 529 Overloaded.")
        payload = json.dumps({
            "session_id": "sid-notif-1", "hook_event_name": "Notification",
            "message": "Claude is waiting for your input",
            "transcript_path": str(transcript),
        })
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**os.environ, "FRSHTY_DB": str(_db._DB_PATH)},
        )
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"
        assert item["stop_reason"] == "tmux session gone"

    def test_hook_leaves_permission_notification_to_the_operator(self, tmp_path):
        import json
        import os
        import subprocess
        import core.db as _db
        item_id = _mkitem("permission prompt item")
        work_store.add_run(item_id, "sid-notif-2", "work-notif-2", "/tmp")
        transcript = self._transcript(tmp_path, item_id, "Running the migration.")
        payload = json.dumps({
            "session_id": "sid-notif-2", "hook_event_name": "Notification",
            "message": "Claude needs your permission to use Bash",
            "transcript_path": str(transcript),
        })
        r = subprocess.run(
            [sys.executable, "scripts/work_hook.py"],
            input=payload, capture_output=True, text=True, timeout=15,
            env={**os.environ, "FRSHTY_DB": str(_db._DB_PATH)},
        )
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        kinds = {e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ?", (item_id,))}
        assert "auto_continued" not in kinds


class TestMissedAutocontinueSweep:
    def _stuck(self, tmp_path, tail_text="API Error: 529 Overloaded.", minutes=40,
               kind="Notification"):
        import json as _json
        item_id = _mkitem("missed autocontinue item")
        run_id = work_store.add_run(item_id, f"sid-miss-{item_id}", f"work-{item_id}", "/tmp")
        transcript = tmp_path / f"miss-{item_id}.jsonl"
        transcript.write_text(_json.dumps(
            {"type": "assistant", "message": {"content": [{"type": "text", "text": tail_text}]}}
        ) + "\n")
        db.execute("UPDATE work_runs SET transcript_path = ? WHERE id = ?",
                   (str(transcript), run_id))
        db.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, ?, '{}', ?)",
            (item_id, run_id, kind, work_store._now()))
        old = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
        db.execute("UPDATE work_items SET state = 'needs_you', updated_at = ? WHERE id = ?",
                   (old, item_id))
        return item_id, run_id, transcript

    def _cutoff(self):
        return (datetime.now(timezone.utc)
                - timedelta(minutes=work_store.STALE_AFTER_MINUTES)).isoformat()

    def test_missed_decision_is_run_late(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, _ = self._stuck(tmp_path)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        actions = work_store.retry_missed_autocontinues(self._cutoff())
        assert {"id": item_id, "action": "autocontinue_retry:continued"} in actions
        sender.assert_called_once()
        item = db.query_one("SELECT state, continues_used FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["continues_used"] == 1

    def test_sweep_runs_the_retry_pass(self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, _ = self._stuck(tmp_path)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "autocontinue_retry:continued"} in actions

    def _assert_skipped(self, item_id, monkeypatch, live=True):
        """The retry pass must not touch this item.

        Other tests leave their own eligible items in the session database,
        so the assertion is scoped to this item rather than to the whole
        action list.
        """
        from unittest.mock import MagicMock
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": live)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        actions = work_store.retry_missed_autocontinues(self._cutoff())
        assert [a for a in actions if a["id"] == item_id] == []
        item = db.query_one(
            "SELECT state, continues_used FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        return item

    def test_decision_already_recorded_is_skipped(self, tmp_path, monkeypatch):
        item_id, run_id, _ = self._stuck(tmp_path)
        db.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'question_detected', '{}', ?)",
            (item_id, run_id, work_store._now()))
        assert self._assert_skipped(item_id, monkeypatch)["continues_used"] == 0

    def test_dead_session_is_left_alone(self, tmp_path, monkeypatch):
        item_id, _, _ = self._stuck(tmp_path)
        self._assert_skipped(item_id, monkeypatch, live=False)

    def test_pending_question_is_left_for_the_operator(self, tmp_path, monkeypatch):
        item_id, _, _ = self._stuck(tmp_path)
        db.execute("UPDATE work_items SET pending_question = 'staging or prod?' WHERE id = ?",
                   (item_id,))
        self._assert_skipped(item_id, monkeypatch)

    def test_recent_item_is_left_for_the_hook(self, tmp_path, monkeypatch):
        item_id, _, _ = self._stuck(tmp_path, minutes=1)
        self._assert_skipped(item_id, monkeypatch)

    def test_capped_item_is_left_alone(self, tmp_path, monkeypatch):
        item_id, _, _ = self._stuck(tmp_path)
        db.execute("UPDATE work_items SET continues_used = continue_cap WHERE id = ?", (item_id,))
        self._assert_skipped(item_id, monkeypatch)

    def test_sweep_catches_a_gap_under_the_staleness_window(self, tmp_path, monkeypatch):
        """A missed decision is run late long before the staleness window.

        The sweep used to hand this pass the thirty-minute staleness cutoff,
        so an item whose decision was dropped sat in needs_you for half an
        hour, and one whose agent stopped inside that window was never picked
        up at all."""
        from unittest.mock import MagicMock
        item_id, _, _ = self._stuck(
            tmp_path, minutes=work_store.STALE_AFTER_MINUTES - 5)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "autocontinue_retry:continued"} in actions

    def test_sweep_leaves_a_decision_the_hook_may_still_be_making(
            self, tmp_path, monkeypatch):
        from unittest.mock import MagicMock
        item_id, _, _ = self._stuck(
            tmp_path, minutes=work_store.MISSED_DECISION_AFTER_MINUTES - 1)
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        actions = work_store.sweep_stale_items()
        assert [a for a in actions if a["id"] == item_id] == []
        item = db.query_one("SELECT state, continues_used FROM work_items WHERE id = ?",
                            (item_id,))
        assert item["state"] == "needs_you"
        assert item["continues_used"] == 0


class TestHookCrashIsReported:
    """A crash inside an agent hook must reach the event feed.

    The handler used to return 0 and write nothing. A crash in the idle-stop
    path then left the item parked in needs_you with no decision, and nothing
    anywhere said why."""

    def _module(self, name, path):
        import importlib.util
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def _run(self, objective, session_id, instance_key="acme"):
        item_id = _mkitem(objective, instance_key=instance_key)
        _mkrun(item_id, session_id, f"work-crash-{item_id}", "/tmp")
        return item_id

    def _events(self, item_id):
        return db.query_all(
            "SELECT event, summary, meta, instance_key, job FROM log_events "
            "WHERE event = 'work_hook_error' AND summary LIKE ?",
            (f"work item {item_id}:%",))

    def _transcript(self, tmp_path, name):
        path = tmp_path / f"{name}.jsonl"
        path.write_text(json.dumps(
            {"type": "assistant",
             "message": {"content": [{"type": "text", "text": "Still working."}]}}) + "\n")
        return path

    def _explode(self, monkeypatch, message):
        def boom(*args, **kwargs):
            raise RuntimeError(message)
        monkeypatch.setattr(work_store, "maybe_autocontinue", boom)

    def test_the_event_is_filed_under_the_instance_of_the_item(self):
        item_id = self._run("hook crash direct", "sid-crash-direct")
        assert work_store.record_hook_error(
            "sid-crash-direct", "work hook", ValueError("boom")) is True
        rows = self._events(item_id)
        assert len(rows) == 1
        assert rows[0]["instance_key"] == "acme"
        assert rows[0]["job"] == "acme"
        assert "ValueError: boom" in rows[0]["summary"]
        meta = json.loads(rows[0]["meta"])
        assert meta["where"] == "work hook"
        assert meta["work_item_id"] == item_id
        assert "ValueError: boom" in meta["traceback"]

    def test_an_item_that_names_no_instance_still_reaches_a_feed(self):
        """An event filed under an empty key is read by no feed.

        Both the per-instance feed and the global feed select events by
        instance key, so an unattributable crash goes to the instance the
        board creates its own items under."""
        item_id = self._run("hook crash no instance", "sid-crash-noinst",
                            instance_key=None)
        assert work_store.record_hook_error(
            "sid-crash-noinst", "work hook", ValueError("boom")) is True
        rows = self._events(item_id)
        assert len(rows) == 1
        assert rows[0]["instance_key"] == work_store.BOARD_INSTANCE_KEY
        assert rows[0]["job"] == work_store.BOARD_INSTANCE_KEY

    def test_a_lookup_that_cannot_run_still_reaches_a_feed(self, monkeypatch):
        def boom(*args, **kwargs):
            raise RuntimeError("database is locked")
        monkeypatch.setattr(work_store.db, "query_one", boom)
        assert work_store.record_hook_error(
            "sid-crash-nolookup", "work hook", ValueError("boom")) is False
        monkeypatch.undo()
        rows = db.query_all(
            "SELECT instance_key, job, summary FROM log_events "
            "WHERE event = 'work_hook_error' AND summary LIKE ?",
            ("session sid-crash-nolookup:%",))
        assert len(rows) == 1
        assert rows[0]["instance_key"] == work_store.BOARD_INSTANCE_KEY
        assert rows[0]["job"] == work_store.BOARD_INSTANCE_KEY
        assert "ValueError: boom" in rows[0]["summary"]

    def test_the_work_hook_reports_a_crash_in_the_idle_stop_path(
            self, tmp_path, monkeypatch):
        import io
        item_id = self._run("hook crash stop", "sid-crash-hook")
        hook = self._module("work_hook_crash_under_test", "scripts/work_hook.py")
        monkeypatch.setattr(hook, "DB_PATH", str(db._DB_PATH))
        self._explode(monkeypatch, "autocontinue exploded")
        payload = json.dumps({
            "session_id": "sid-crash-hook", "hook_event_name": "Stop",
            "transcript_path": str(self._transcript(tmp_path, "crash-hook")),
        })
        monkeypatch.setattr(sys, "stdin", io.StringIO(payload))
        out = io.StringIO()
        monkeypatch.setattr(sys, "stdout", out)
        assert hook.main() == 0
        assert out.getvalue() == ""
        rows = self._events(item_id)
        assert len(rows) == 1
        assert "work hook failed" in rows[0]["summary"]
        assert "RuntimeError: autocontinue exploded" in rows[0]["summary"]

    def test_the_codex_notify_program_reports_the_same_crash(self, monkeypatch):
        item_id = self._run("notify crash stop", "sid-crash-notify")
        notify = self._module("codex_notify_crash_under_test", "scripts/codex_notify.py")
        monkeypatch.setattr(notify, "DB_PATH", str(db._DB_PATH))
        self._explode(monkeypatch, "notify exploded")
        argv = ["codex_notify.py", "sid-crash-notify", json.dumps({
            "type": "agent-turn-complete",
            "last-assistant-message": "Still working.",
            "thread-id": "thr-crash-notify"})]
        assert notify.main(argv) == 0
        rows = self._events(item_id)
        assert len(rows) == 1
        assert "codex notify failed" in rows[0]["summary"]
        assert "RuntimeError: notify exploded" in rows[0]["summary"]
