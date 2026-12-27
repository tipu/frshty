"""Tests for the proposed state on the work board.

A proposal is a task frshty opened by itself. It sits on the board with no
run behind it until the operator approves it. These tests cover what the
board shows, what approval starts and what declining does. The tmux launch is
patched; nothing here starts an agent."""
import pathlib
import sqlite3
from unittest.mock import patch

import pytest

import core.db as db
import core.state as state
from services import work_debrief, work_launch, work_store


@pytest.fixture(autouse=True)
def _clean(fresh_db, tmp_path):
    state.init(tmp_path)
    state._default_instance_key = "personal"
    state._instance_key_cv.set("personal")
    yield


def _proposal(objective="Move WB-412 to the PLT board.", **kwargs):
    return work_store.create_proposal(
        objective, note="Proposed from Slack #platform: Ros asked",
        instance_key="astroco", contexts="astroco,slack",
        brief="\n\n## Slack conversation\n\nRos: please move it\n", **kwargs)


def _personal_config(tmp_path):
    root = tmp_path / "ws"
    root.mkdir(exist_ok=True)
    return {"job": {"key": "personal"}, "workspace": {"root": str(root)},
            "llm": {}, "_base_url": "http://localhost:8000"}


def test_a_proposal_lands_in_its_own_group_and_asks_for_attention():
    item_id = _proposal()
    groups = work_store.grouped_items()

    assert [row["id"] for row in groups["proposed"]] == [item_id]
    assert groups["agent_working"] == [], "a proposal has not started"
    assert work_store.attention_count() == 1
    assert db.query_one("SELECT state, launch_brief, current_checkpoint "
                        "FROM work_items WHERE id = ?",
                        (item_id,))["state"] == "proposed"


def test_a_proposal_has_no_run():
    item_id = _proposal()
    assert db.query_all("SELECT id FROM work_runs WHERE work_item_id = ?",
                        (item_id,)) == []


def test_declining_files_the_proposal_without_running_it():
    item_id = _proposal()
    result = work_store.apply_action(item_id, "decline")

    assert result == {"id": item_id, "action": "decline"}
    row = db.query_one("SELECT state, archived_at, stop_reason FROM work_items WHERE id = ?",
                       (item_id,))
    assert row["state"] == work_store.CANCELED_STATE, (
        "a proposal nobody ran is not completed work")
    assert row["archived_at"], "a declined proposal leaves the board"
    assert row["stop_reason"] == "Proposal declined"
    assert work_store.grouped_items()["proposed"] == []
    assert work_store.attention_count() == 0
    assert db.query_all("SELECT id FROM work_runs WHERE work_item_id = ?",
                        (item_id,)) == [], "declining never starts an agent"


def test_a_declined_proposal_is_archived_as_canceled_not_as_done():
    """The board reads a decline off the group the item lands in. Filing it in
    done put a task the operator turned down under Completed with a green
    tick, which is the state the work would have reached had an agent
    delivered it."""
    declined = _proposal()
    work_store.apply_action(declined, "decline")
    finished = work_store.create_item("a task that actually ran")
    work_store.apply_action(finished, "done")
    work_store.apply_action(finished, "archive")

    board = work_store.grouped_items(archived=True)
    assert [row["id"] for row in board[work_store.CANCELED_STATE]] == [declined]
    assert [row["id"] for row in board["done"]] == [finished]


@pytest.mark.parametrize("archived", [False, True])
def test_a_search_leaves_out_a_declined_or_withdrawn_proposal(archived):
    source = work_store.create_item("a source task")
    declined = _proposal("Move the billing board.")
    work_store.apply_action(declined, "decline")
    withdrawn = _proposal("Rename the billing board.", source_item_id=source)
    assert work_store.supersede_proposals(source, [withdrawn]) == [withdrawn]
    canceled = work_store.create_item("Merge the billing board.")
    work_store.apply_action(canceled, "cancel")
    started = _proposal("Split the billing board.")
    db.execute("UPDATE work_items SET state = 'agent_working' WHERE id = ?", (started,))
    work_store.apply_action(started, "cancel")

    found = work_store.grouped_items(q="billing", archived=archived)
    assert {row["id"] for rows in found.values() for row in rows} == {canceled, started}
    archive = work_store.grouped_items(archived=True)[work_store.CANCELED_STATE]
    assert {row["id"] for row in archive} == {declined, withdrawn, canceled, started}


def test_a_search_still_finds_an_open_proposal():
    item_id = _proposal("Move the billing board.")
    found = work_store.grouped_items(q="billing")
    assert [row["id"] for row in found["proposed"]] == [item_id]


def test_the_migration_files_an_old_declined_proposal_as_canceled(tmp_path):
    """Every proposal declined before this change is still filed as done."""
    migration = (pathlib.Path(__file__).resolve().parents[2]
                 / "migrations" / "049_declined_proposal_is_canceled.sql")
    conn = sqlite3.connect(tmp_path / "migration-049.db")
    conn.execute("CREATE TABLE work_items (id INTEGER PRIMARY KEY, "
                 "state TEXT NOT NULL, stop_reason TEXT NOT NULL)")
    conn.executemany("INSERT INTO work_items(id, state, stop_reason) VALUES (?, ?, ?)",
                     [(1, "done", work_store.DECLINED_REASON),
                      (2, "done", ""),
                      (3, "needs_ack", work_store.DECLINED_REASON),
                      (4, "proposed", "")])
    conn.executescript(migration.read_text())

    assert dict(conn.execute("SELECT id, state FROM work_items").fetchall()) == {
        1: work_store.CANCELED_STATE, 2: "done", 3: "needs_ack", 4: "proposed"}
    conn.close()


def test_only_a_proposal_can_be_declined():
    item_id = work_store.create_item("an ordinary task")
    assert work_store.apply_action(item_id, "decline") == {
        "error": "only a proposed task can be declined"}


def test_approving_starts_the_agent_on_the_stored_objective(tmp_path):
    item_id = _proposal()
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.terminal, "launch_agent") as launch_agent, \
         patch.object(work_launch.terminal, "session_healthy", return_value={"alive": True}), \
         patch.object(work_launch.threading, "Thread"):
        result = work_launch.launch_proposed(item_id)

    assert result["item_id"] == item_id
    assert result["state"] == "agent_working"
    context = launch_agent.call_args[0][3]
    assert "Move WB-412 to the PLT board." in context
    assert "Ros: please move it" in context, "the brief reaches the session"
    row = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
    assert row["state"] == "agent_working"
    assert len(db.query_all("SELECT id FROM work_runs WHERE work_item_id = ?",
                            (item_id,))) == 1


def test_a_second_approval_finds_nothing_to_approve(tmp_path):
    item_id = _proposal()
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.terminal, "launch_agent"), \
         patch.object(work_launch.terminal, "session_healthy", return_value={"alive": True}), \
         patch.object(work_launch.threading, "Thread"):
        work_launch.launch_proposed(item_id)
        second = work_launch.launch_proposed(item_id)

    assert "not awaiting approval" in second["error"]
    assert len(db.query_all("SELECT id FROM work_runs WHERE work_item_id = ?",
                            (item_id,))) == 1, "one approval, one run"


def test_a_refused_launch_leaves_the_proposal_on_the_board():
    item_id = _proposal()
    with patch.object(work_launch, "personal_config", return_value=None):
        result = work_launch.launch_proposed(item_id)

    assert "personal instance" in result["error"]
    assert work_store.grouped_items()["proposed"][0]["id"] == item_id


def test_claiming_a_proposal_twice_succeeds_once():
    item_id = _proposal()
    assert work_store.claim_proposal(item_id) is True
    assert work_store.claim_proposal(item_id) is False


def test_releasing_returns_a_claimed_proposal():
    item_id = _proposal()
    work_store.claim_proposal(item_id)
    work_store.release_proposal(item_id)
    assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                        (item_id,))["state"] == "proposed"


def test_a_declined_proposal_never_enters_the_debrief_queue():
    declined = _proposal()
    work_store.apply_action(declined, "decline")
    ran = work_store.create_item("a task that actually ran")
    work_store.add_run(ran, "sess-debrief", "work-debrief", "/tmp")
    work_store.apply_action(ran, "done")

    assert work_debrief._pending_done_items() == [ran], (
        "a task with no run has no dialogue to debrief")


def test_a_proposal_refuses_every_action_but_decline():
    item_id = _proposal()
    for action in ("done", "snooze", "reopen", "archive", "autocontinue_off"):
        result = work_store.apply_action(item_id, action, until="2000-01-01T00:00:00+00:00")
        assert result == {"error": "a proposal can only be approved or declined"}, action
    assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                        (item_id,))["state"] == "proposed"


def test_a_launch_that_raises_puts_the_proposal_back(tmp_path):
    """The claim happens before the session is built. An artifact directory
    that cannot be written raises after the claim, and the proposal would
    otherwise sit in agent_working with no run, where the stale sweep cannot
    reach it."""
    item_id = _proposal()
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.work_artifacts, "item_dir",
                      side_effect=PermissionError("read-only artifact root")):
        with pytest.raises(PermissionError):
            work_launch.launch_proposed(item_id)

    assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                        (item_id,))["state"] == "proposed"
    assert work_store.grouped_items()["proposed"][0]["id"] == item_id


def test_a_launch_that_raises_after_the_agent_started_keeps_the_task(tmp_path):
    """_start can raise after the session is live, when the kickoff thread
    fails. Releasing then would show a running agent as still waiting for
    approval, and the operator could decline it or approve it twice."""
    item_id = _proposal()
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.terminal, "launch_agent"), \
         patch.object(work_launch.terminal, "session_healthy", return_value={"alive": True}), \
         patch.object(work_launch.threading, "Thread",
                      side_effect=RuntimeError("cannot start thread")):
        with pytest.raises(RuntimeError):
            work_launch.launch_proposed(item_id)

    assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                        (item_id,))["state"] == "agent_working"
    assert len(db.query_all("SELECT id FROM work_runs WHERE work_item_id = ?",
                            (item_id,))) == 1


def test_the_sweep_fails_a_task_whose_launch_never_made_a_run():
    """The launch writes the item, then the run. A process killed between the
    two leaves a row every other sweep pass joins away."""
    stranded = work_store.create_item("killed between the item and the run")
    ran = work_store.create_item("a normal running task")
    work_store.add_run(ran, "sess-sweep", "work-sweep", "/tmp")
    old = "2020-01-01T00:00:00+00:00"
    db.execute("UPDATE work_items SET updated_at = ? WHERE id IN (?, ?)",
               (old, stranded, ran))

    actions = work_store.fail_runless_items("2026-01-01T00:00:00+00:00")

    assert actions == [{"id": stranded, "action": "failed_without_run"}]
    assert db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?",
                        (stranded,))["stop_reason"] == "The launch never started a session"
    assert db.query_one("SELECT state FROM work_items WHERE id = ?",
                        (ran,))["state"] == "agent_working"


def test_approving_a_followup_proposal_runs_it_on_the_source_agent(tmp_path):
    """A proposal the board wrote from a codex task's debrief continues that
    task. The approve button sends whichever agent the intake box last showed,
    so the proposal's own source decides which agent runs it."""
    source = work_store.create_item("the task that ran on codex")
    work_store.add_run(source, "sess-codex", "work-codex", str(tmp_path), provider="codex")
    item_id = _proposal(source_item_id=source)
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.terminal, "launch_agent"), \
         patch.object(work_launch.terminal, "session_healthy", return_value={"alive": True}), \
         patch.object(work_launch.threading, "Thread"):
        result = work_launch.launch_proposed(item_id, agent="claude")

    assert result["item_id"] == item_id
    assert db.query_one("SELECT provider FROM work_runs WHERE work_item_id = ?",
                        (item_id,))["provider"] == "codex"


def test_approving_a_proposal_with_no_source_uses_the_agent_the_operator_picked(tmp_path):
    item_id = _proposal()
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.terminal, "launch_agent"), \
         patch.object(work_launch.terminal, "session_healthy", return_value={"alive": True}), \
         patch.object(work_launch.threading, "Thread"):
        work_launch.launch_proposed(item_id, agent="codex")

    assert db.query_one("SELECT provider FROM work_runs WHERE work_item_id = ?",
                        (item_id,))["provider"] == "codex"


def test_approving_a_followup_proposal_survives_a_collected_worktree(tmp_path):
    """The proposal waits for the operator, and the worktree it recorded can
    be reclaimed while it waits. A recorded directory that has gone is
    dropped, the way a follow-up drops an inherited directory that no longer
    exists, so the operator can still approve the task."""
    source = work_store.create_item("the task whose worktree was reclaimed")
    gone = tmp_path / "collected-worktree"
    work_store.add_run(source, "sess-gone", "work-gone", str(gone))
    item_id = _proposal(source_item_id=source)
    with db.tx() as c:
        c.execute("UPDATE work_items SET launch_cwd = ? WHERE id = ?",
                  (str(gone), item_id))
    config = _personal_config(tmp_path)
    with patch.object(work_launch, "personal_config", return_value=config), \
         patch.object(work_launch, "project_entries", return_value=[]), \
         patch.object(work_launch.terminal, "launch_agent"), \
         patch.object(work_launch.terminal, "session_healthy", return_value={"alive": True}), \
         patch.object(work_launch.threading, "Thread"):
        result = work_launch.launch_proposed(item_id)

    assert "error" not in result, result
    assert result["state"] == "agent_working"
    assert db.query_one("SELECT cwd FROM work_runs WHERE work_item_id = ?",
                        (item_id,))["cwd"] == str(config["workspace"]["root"])


@pytest.mark.parametrize("item_state, running", [
    ("agent_working", True), ("needs_you", True), ("waiting_external", True),
    ("failed_stale", False), ("needs_ack", False), ("done", False),
    (work_store.CANCELED_STATE, False)])
def test_is_running_tells_a_live_task_from_a_finished_one(item_state, running):
    item_id = work_store.create_item("Review pull request #1.", instance_key="personal")
    db.execute("UPDATE work_items SET state = ? WHERE id = ?", (item_state, item_id))
    assert work_store.is_running(item_id) is running


def test_an_unknown_task_is_not_running():
    assert work_store.is_running(987654) is False


def test_the_migration_keys_an_old_proposal_on_its_stage(tmp_path):
    """Proposals keyed on the step label before this change still hold their
    work, so a declined one keeps the next debrief from asking again."""
    migration = (pathlib.Path(__file__).resolve().parents[2]
                 / "migrations" / "053_proposal_key_stage.sql")
    conn = sqlite3.connect(tmp_path / "migration-053.db")
    conn.execute("CREATE TABLE work_items (id INTEGER PRIMARY KEY, "
                 "proposal_key TEXT NOT NULL DEFAULT '')")
    conn.executemany("INSERT INTO work_items(id, proposal_key) VALUES (?, ?)",
                     [(1, "commit:item/9861"), (2, "pr:item/9861"),
                      (3, "merge:github.com/acme/app/7"), (4, "work:item/9425"),
                      (5, "release:item/9861"), (6, ""), (7, "push:item/9861")])
    conn.executescript(migration.read_text())

    assert dict(conn.execute("SELECT id, proposal_key FROM work_items").fetchall()) == {
        1: "deliver:item/9861", 2: "deliver:item/9861",
        3: "deliver:github.com/acme/app/7", 4: "deliver:item/9425",
        5: "release:item/9861", 6: "", 7: "deliver:item/9861"}
    conn.close()
