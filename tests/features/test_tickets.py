import subprocess
from datetime import datetime, timedelta, timezone
from unittest.mock import patch, MagicMock

import pytest

import core.state as state
from features import ticket_states, tickets
from tests.conftest import make_ticket, make_ticket_state


@pytest.fixture(autouse=True)
def _stub_work_type_classifier():
    """check() classifies work_type through run_haiku, which shells out to the
    claude CLI. Unstubbed, these tests pass only on machines where that binary
    exists and fail on CI with FileNotFoundError, which check() swallows into
    ticket_check_error so nothing persists. Tests that assert on the
    classification patch run_haiku themselves; that patch nests inside this."""
    with patch("features.tickets.run_haiku", return_value="code"):
        yield


class TestMakeSlug:
    def test_basic(self):
        assert tickets._make_slug("PROJ-1", "Fix the login bug") == "PROJ-1-fix-the-login-bug"

    def test_truncates_to_7_words(self):
        slug = tickets._make_slug("T-1", "one two three four five six seven eight nine")
        parts = slug.replace("T-1-", "").split("-")
        assert len(parts) <= 7

    def test_special_chars(self):
        slug = tickets._make_slug("T-1", "Fix: the @#$ thing!!!")
        assert "@" not in slug
        assert "#" not in slug

    def test_empty_summary(self):
        assert tickets._make_slug("T-1", "") == "T-1"

    def test_drops_urls(self):
        assert tickets._make_slug("T-1", "See HTTPS://acme.example.com/x for the bug") == \
            "T-1-see-for-the-bug"


class TestResolveStatus:
    def test_mapped_status(self):
        config = {"job": {"ticket_system": "jira"}, "jira": {"status_map": {"In Progress": "planning"}}}
        assert tickets._resolve_status(config, "In Progress") == "planning"

    def test_unmapped_returns_none(self):
        config = {"job": {"ticket_system": "jira"}, "jira": {"status_map": {"Done": "done"}}}
        assert tickets._resolve_status(config, "In Progress") is None

    def test_no_status_map(self):
        config = {"job": {"ticket_system": "jira"}, "jira": {}}
        assert tickets._resolve_status(config, "In Progress") is None

    def test_no_ticket_system(self):
        config = {"job": {}}
        assert tickets._resolve_status(config, "In Progress") is None


class TestImageFilename:
    def test_from_alt(self):
        assert tickets._image_filename("Screenshot", "http://x/img") == "Screenshot.png"

    def test_from_url(self):
        result = tickets._image_filename("", "http://x/image.jpg")
        assert result == "image.jpg"

    def test_dedup(self):
        seen = set()
        f1 = tickets._image_filename("pic", "http://x/a", seen)
        f2 = tickets._image_filename("pic", "http://x/b", seen)
        assert f1 != f2
        assert "_2" in f2


class TestLocalizeImages:
    def test_replaces_remote_with_local(self, tmp_path):
        docs = tmp_path / "docs"
        att = docs / "attachments"
        att.mkdir(parents=True)
        (att / "pic.png").write_bytes(b"fake")
        md = "![pic](https://example.com/pic.png)"
        result = tickets._localize_images(md, docs)
        assert "attachments/pic.png" in result

    def test_keeps_undownloaded(self, tmp_path):
        docs = tmp_path / "docs"
        docs.mkdir(parents=True)
        md = "![pic](https://example.com/missing.png)"
        result = tickets._localize_images(md, docs)
        assert "https://example.com/missing.png" in result


class TestRepoGate:
    """Per-repo serialization gate: at most one ticket per instance can be in
    an actively-LLM-modifying state (planning, reviewing). pr_ready and in_review
    are waiting states (PR open, awaiting human merge or CI) and do not occupy
    the gate — this prevents deadlock on instances with auto_merge=false where
    in_review tickets accumulate indefinitely.
    """

    def test_gate_clear_when_no_other_tickets(self, fresh_db):
        import core.state as state
        state.init("inst")
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_gate_clear_when_other_tickets_terminal(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "merged", "slug": "x", "branch": "x",
                                   "merged_external_status": "Done"})
        state.save_ticket("T-3", {"status": "done", "slug": "x", "branch": "x"})
        state.save_ticket("T-4", {"status": "pr_failed", "slug": "x", "branch": "x"})
        state.save_ticket("T-5", {"status": "new"})
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_gate_clear_when_other_new_with_slug(self, fresh_db):
        """new+slug no longer occupies the gate — concurrent transition into
        planning is prevented at runtime by start_planning's gate-lock +
        status re-check inside the threading.Lock at core/tasks/tickets.py:187,
        so the enqueue-time gate doesn't need to serialize new+slug states.
        """
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "new", "slug": "T-2-slug", "branch": "T-2"})
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_gate_blocked_when_other_in_planning(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "planning", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_gate_blocked_when_other_in_reviewing(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "reviewing", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_gate_clear_when_other_in_pr_ready(self, fresh_db):
        """pr_ready is a brief waiting state between reviewing and PR creation;
        the worktree is already final, so it does not occupy the gate."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "pr_ready", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_gate_clear_when_other_in_review(self, fresh_db):
        """in_review means the PR is open and awaiting human merge or external CI;
        the LLM has stopped modifying the worktree, so it does not occupy the gate.
        Without this, instances with auto_merge=false deadlocked because every
        new ticket accumulated in new+slug behind a permanently-in_review ticket."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "in_review", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_gate_excludes_self(self, fresh_db):
        """A ticket already in the pipeline can advance — the gate only blocks
        OTHER tickets, not the ticket itself transitioning further."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "planning", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_two_occupying_tickets_elect_one_holder(self, fresh_db):
        """Two tickets can reach an occupying status in one poll cycle. Asking
        only whether some OTHER ticket occupies the gate answered yes for
        both, each naming the other, and neither could queue the step that
        would take it out of that status. One of them must hold the gate."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "proving", "slug": "x", "branch": "x"})
        state.save_ticket("T-2", {"status": "proving", "slug": "x", "branch": "x"})
        answers = [tickets._repo_gate_blocked("inst", k) for k in ("T-1", "T-2")]
        assert answers.count(None) == 1
        assert set(answers) - {None} <= {"T-1", "T-2"}

    def test_holder_is_the_ticket_that_entered_the_gate_first(self, fresh_db):
        """The holder is elected from ticket_transitions, not from updated_at:
        every poll cycle writes every ticket back, so updated_at records the
        scan order rather than the order the tickets entered the pipeline."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "proving")
        state.save_ticket("T-1", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-1", "proving")
        state.save_ticket("T-2", {"status": "proving", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-2") is None
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_holder_keeps_the_gate_as_it_advances(self, fresh_db):
        """The lease is the entry into the occupying set, not the entry into
        the current status. Keyed on the current status, every advance would
        restart the holder's clock and hand the gate to a ticket that entered
        later, so the two would take turns instead of serializing."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "new", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "planning")
        state.save_ticket("T-1", {"status": "new", "slug": "x", "branch": "x"})
        state.transition_ticket("T-1", "planning")
        state.transition_ticket("T-2", "reviewing")
        assert tickets._repo_gate_blocked("inst", "T-2") is None
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_gate_passes_to_the_next_ticket_when_the_holder_leaves(self, fresh_db):
        """A holder that leaves the occupying set gives up the lease, and a
        holder that re-enters takes a new one, so the gate always drains."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "proving")
        state.save_ticket("T-1", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-1", "proving")
        state.transition_ticket("T-2", "pr_ready")
        assert tickets._repo_gate_blocked("inst", "T-1") is None
        state.transition_ticket("T-2", "proving")
        assert tickets._repo_gate_blocked("inst", "T-1") is None
        assert tickets._repo_gate_blocked("inst", "T-2") == "T-1"

    def test_gate_still_blocks_a_ticket_that_does_not_occupy(self, fresh_db):
        """Electing a holder must not open the gate for a ticket that is not
        in an occupying status at all."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.save_ticket("T-2", {"status": "proving", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_auto_merge_elects_one_holder_across_the_wider_set(self, fresh_db):
        """auto_merge widens the occupying set to pr_ready and in_review, so
        the election widens with it and still names one holder."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.save_ticket("T-2", {"status": "in_review", "slug": "x", "branch": "x"})
        config = {"pr": {"auto_merge": True}}
        answers = [tickets._repo_gate_blocked("inst", k, config)
                   for k in ("T-1", "T-2")]
        assert answers.count(None) == 1

    def test_enqueue_stage_queues_scope_fix_for_the_holding_proving_ticket(self, fresh_db):
        """The wedge this election removes: a proving ticket whose scope
        review failed must be able to queue its correction while a sibling
        ticket is also proving."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "proving")
        state.save_ticket("T-1", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-1", "proving")
        with patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("core.queue.enqueue_job", return_value=7) as eq:
            assert tickets._enqueue_stage("inst", "T-2", "fix_scope_findings") == 7
            assert tickets._enqueue_stage("inst", "T-1", "fix_scope_findings") is None
        assert eq.call_count == 1

    def test_ticket_held_behind_a_foreign_pr_is_never_elected(self, fresh_db):
        """A held ticket skips every task until a human closes the PR, so it
        cannot drain. Elected as holder, it blocked every new ticket."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "pr_ready", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "proving")
        state.save_ticket("T-2", {"status": "proving", "slug": "x", "branch": "x",
                                   state.FOREIGN_PRS_KEY: [{"repo": "r", "id": 1, "url": ""}]})
        assert tickets._repo_gate_blocked("inst", "T-1") is None
        state.save_ticket("T-2", {"status": "proving", "slug": "x", "branch": "x"})
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_epic_is_never_elected(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "planning", "slug": "x", "branch": "x",
                                   "issue_type": "Epic"})
        assert tickets._repo_gate_blocked("inst", "T-1") is None

    def test_released_ticket_queues_behind_the_holder_elected_while_it_was_held(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "new", "slug": "x", "branch": "x"})
        state.transition_ticket("T-1", "planning")
        state.save_ticket("T-2", {"status": "new", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "planning")
        released = (datetime.now(timezone.utc) + timedelta(seconds=1)).isoformat()
        state.save_ticket("T-1", {"status": "planning", "slug": "x", "branch": "x",
                                   "foreign_prs_released_at": released})
        assert tickets._repo_gate_blocked("inst", "T-2") is None
        assert tickets._repo_gate_blocked("inst", "T-1") == "T-2"

    def test_planning_handler_parks_an_epic(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "new", "slug": "x", "branch": "x"})
        state.transition_ticket("T-2", "planning")
        state.save_ticket("T-3", {"status": "new", "slug": "y", "branch": "y",
                                  "issue_type": "Epic"})
        state.transition_ticket("T-3", "planning")
        with patch("features.tickets._enqueue_stage") as eq:
            ts, stop = ticket_states._handle_planning_ticket(
                {}, {"key": "T-2", "issue_type": "Epic"}, state.load_ticket("T-2"),
                "", "inst", True)
            ts_persisted, stop_persisted = ticket_states._handle_planning_ticket(
                {}, {"key": "T-3"}, state.load_ticket("T-3"),
                "", "inst", True)
        assert stop is True and stop_persisted is True
        assert ts["status"] == ts_persisted["status"] == "epic"
        assert state.load_ticket("T-2")["status"] == "epic"
        assert state.load_ticket("T-3")["status"] == "epic"
        eq.assert_not_called()

    def test_gate_isolates_per_instance(self, fresh_db):
        """A ticket in a different instance does not block this one."""
        import core.state as state
        state.init("inst-a")
        state.save_ticket("T-A1", {"status": "planning", "slug": "x", "branch": "x"})
        state.init("inst-b")
        assert tickets._repo_gate_blocked("inst-b", "T-B1") is None

    def test_enqueue_stage_skips_setup_prd_ticket_when_blocked(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "planning", "slug": "x", "branch": "x"})
        with patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "setup_prd_ticket")
            eq.assert_not_called()

    def test_enqueue_stage_skips_start_planning_when_blocked(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "planning", "slug": "x", "branch": "x"})
        with patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "start_planning")
            eq.assert_not_called()

    def test_enqueue_stage_skips_mark_ready_when_blocked(self, fresh_db):
        import core.state as state
        state.init("inst")
        state.save_ticket("T-2", {"status": "reviewing", "slug": "x", "branch": "x"})
        with patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "mark_ready")
            eq.assert_not_called()

    def test_enqueue_stage_proceeds_when_gate_clear(self, fresh_db):
        import core.state as state
        state.init("inst")
        with patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "start_planning")
            eq.assert_called_once_with("inst", "start_planning", ticket_key="T-1", payload=None,
                                       once=True)

    def test_advance_ticket_not_blocked_by_own_running_job(self, fresh_db):
        """advance_ticket runs as a job that is itself 'running'; that must not
        trip the running-job guard, or chaining is a silent no-op."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "planning", "slug": "t-1",
                                  "discovered_at": "2026-01-01T00:00:00+00:00"})
        calls = []
        with patch("core.queue.jobs_for_ticket",
                   return_value=[{"task": "advance_ticket", "status": "running"}]), \
             patch.object(tickets, "_enqueue_stage",
                          side_effect=lambda i, k, t: calls.append(t)):
            tickets.advance_ticket({"_base_url": "http://b", "workspace": {}}, "inst", "T-1")
        assert "start_planning" in calls

    def test_advance_after_start_dev_setup_classifies_stored_text(self, fresh_db):
        """Observed on astroco 2026-09-30: start-dev wrote the bare _setup_ticket
        result over LSC-124, the next advance classified an empty text as
        'unknown' without calling the model, and the ticket never planned."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "new", "slug": "t-1", "summary": "Add SDK",
                                  "description": "Wire the SDK into the UI."})
        setup = {"status": "new", "slug": "t-1", "branch": "t-1",
                 "discovered_at": "2026-01-01T00:00:00+00:00"}
        state.update_ticket("T-1", lambda cur: tickets._merge_setup(cur, setup))
        calls = []
        with patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets.run_haiku", return_value="code") as haiku, \
             patch.object(tickets, "_enqueue_stage",
                          side_effect=lambda i, k, t: calls.append(t)):
            tickets.advance_ticket({"_base_url": "http://b", "workspace": {}}, "inst", "T-1")
        assert haiku.call_count == 1
        assert "Add SDK" in haiku.call_args.args[0]
        stored = state.load_ticket("T-1")
        assert stored["work_type"] == "code"
        assert stored["summary"] == "Add SDK"
        assert "start_planning" in calls

    def test_new_ticket_setup_keeps_stored_fields(self, fresh_db):
        import core.state as state
        from features import ticket_states
        state.init("inst")
        ts = {"status": "new", "summary": "Add SDK", "description": "d",
              "source": "jira", "blocked_by": []}
        setup = {"status": "new", "slug": "t-1", "branch": "t-1",
                 "discovered_at": "2026-01-01T00:00:00+00:00"}
        with patch.object(tickets, "_find_pre_merged_pr", return_value=None), \
             patch.object(tickets, "_setup_ticket", return_value=setup), \
             patch.object(tickets, "_approval_required", return_value=False), \
             patch.object(tickets, "_enqueue_stage"), \
             patch("features.ticket_states._pm_pre_approval_needed", return_value=False):
            out, _ = ticket_states._handle_new_ticket(
                {"_base_url": "http://b", "workspace": {}},
                {"key": "T-1", "summary": "Add SDK", "description": "d"},
                ts, "http://b", "inst", True)
        assert out["summary"] == "Add SDK"
        assert out["description"] == "d"
        assert out["blocked_by"] == []
        assert out["discovered_at"] == "2026-01-01T00:00:00+00:00"

    def test_enqueue_stage_does_not_gate_non_pipeline_tasks(self, fresh_db):
        """resolve_conflicts, fix_ci_failures etc. happen DURING in_review for
        the active ticket — they must not be gated."""
        import core.state as state
        state.init("inst")
        state.save_ticket("T-1", {"status": "in_review", "slug": "x", "branch": "x"})
        for task in ("resolve_conflicts", "fix_ci_failures", "validate_merged_ticket"):
            with patch("core.queue.jobs_for_ticket", return_value=[]), \
                 patch("core.queue.enqueue_job") as eq:
                tickets._enqueue_stage("inst", "T-1", task)
                eq.assert_called_once()


class TestEnqueueStage:
    def test_enqueues_when_no_existing(self):
        with patch("core.queue.jobs_for_ticket", return_value=[]) as qj, \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "start_planning")
            qj.assert_called_once_with("inst", "T-1", limit=200)
            eq.assert_called_once_with("inst", "start_planning", ticket_key="T-1", payload=None,
                                       once=True)

    def test_skips_when_already_queued(self):
        import core.queue as q
        job_id = q.enqueue_job("inst", "start_planning", ticket_key="SKIP-Q")
        q._db.execute("UPDATE jobs SET status = 'queued' WHERE id = ?", (job_id,))
        try:
            assert tickets._enqueue_stage("inst", "SKIP-Q", "start_planning") is None
        finally:
            q.mark_done(job_id, "ok", {})

    def test_skips_when_already_running(self):
        import core.queue as q
        job_id = q.enqueue_job("inst", "start_planning", ticket_key="SKIP-R")
        q._db.execute("UPDATE jobs SET status = 'running' WHERE id = ?", (job_id,))
        try:
            assert tickets._enqueue_stage("inst", "SKIP-R", "start_planning") is None
        finally:
            q.mark_done(job_id, "ok", {})

    def test_enqueues_when_only_finished_exist(self):
        with patch("core.queue.jobs_for_ticket",
                   return_value=[{"task": "start_planning", "status": "ok"}]), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "start_planning")
            eq.assert_called_once()

    def test_caps_at_5_consecutive_recent_failures(self):
        from datetime import datetime, timezone
        recent = datetime.now(timezone.utc).isoformat()
        jobs = [{"task": "non_llm_task", "status": "failed", "finished_at": recent}] * 5
        with patch("core.queue.jobs_for_ticket", return_value=jobs), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "non_llm_task")
            eq.assert_not_called()

    def test_old_failures_age_out_of_cap_window(self):
        from datetime import datetime, timezone, timedelta
        old = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
        jobs = [{"task": "non_llm_task", "status": "failed", "finished_at": old}] * 5
        with patch("core.queue.jobs_for_ticket", return_value=jobs), \
             patch("core.queue.enqueue_job") as eq:
            tickets._enqueue_stage("inst", "T-1", "non_llm_task")
            eq.assert_called_once()


class TestCreatePr:
    def test_no_diff_marks_merged(self, tmp_path, fake_config):
        fake_config["workspace"]["root"] = tmp_path
        slug = "PROJ-1-slug"
        wt = tmp_path / "tickets" / slug / "myrepo"
        wt.mkdir(parents=True)

        ts = make_ticket_state(status="pr_ready", slug=slug, branch="PROJ-1-slug")
        ticket = make_ticket()

        mock_platform = MagicMock()
        mock_subprocess = MagicMock(returncode=0, stdout=b"")
        diff_result = MagicMock(returncode=0, stdout="")

        def fake_run(cmd, *a, **kw):
            if "diff" in cmd:
                return diff_result
            return mock_subprocess

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.get_repos", return_value=[{"name": "myrepo", "path": tmp_path / "myrepo"}]), \
             patch("features.tickets.ticket_worktree_path", return_value=wt), \
             patch("features.tickets.subprocess.run", side_effect=fake_run), \
             patch("features.tickets.run_haiku", return_value="Short summary"), \
             patch("features.tickets.log"):
            result = tickets._create_pr(fake_config, ticket, ts, "http://base")
        assert result["status"] == "merged"

    def test_pr_failure_increments_attempts(self, tmp_path, fake_config):
        fake_config["workspace"]["root"] = tmp_path
        slug = "PROJ-1-slug"
        wt = tmp_path / "tickets" / slug / "myrepo"
        wt.mkdir(parents=True)

        ts = make_ticket_state(status="pr_ready", slug=slug, branch="PROJ-1-slug")
        ticket = make_ticket()

        mock_platform = MagicMock()
        mock_platform.push_branch.return_value = {"ok": True}
        mock_platform.create_pr.return_value = {"error": "something broke"}

        diff_result = MagicMock(returncode=0, stdout="file.py | 5 +++++")

        def fake_run(cmd, *a, **kw):
            if "diff" in cmd:
                return diff_result
            return MagicMock(returncode=0, stdout=b"PROJ-1-slug\n")

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.get_repos", return_value=[{"name": "myrepo", "path": tmp_path / "myrepo"}]), \
             patch("features.tickets.ticket_worktree_path", return_value=wt), \
             patch("features.tickets.subprocess.run", side_effect=fake_run), \
             patch("features.tickets.run_haiku", return_value="Summary"), \
             patch("features.tickets.log"):
            result = tickets._create_pr(fake_config, ticket, ts, "http://base")
        assert result.get("pr_attempts", 0) >= 1


class TestReconcilePrs:
    def test_match_by_branch_populates_prs(self):
        open_prs = [
            {"repo": "r", "id": 99, "branch": "other-branch", "url": "u1"},
            {"repo": "r", "id": 100, "branch": "PROJ-1-do-the-thing", "url": "u2"},
        ]
        ts = make_ticket_state(status="in_review", branch="PROJ-1-do-the-thing",
                               prs=[{"repo": "r", "id": 100, "branch": "PROJ-1-do-the-thing", "url": "u2"}])

        result = tickets._reconcile_prs(ts, open_prs)

        assert result["prs"] == [{"repo": "r", "id": 100, "branch": "PROJ-1-do-the-thing", "url": "u2"}]

    def test_no_match_leaves_ts_unchanged(self):
        open_prs = [
            {"repo": "r", "id": 99, "branch": "other-branch", "url": "u1"},
        ]
        ts = make_ticket_state(status="in_review", branch="PROJ-1-do-the-thing")

        result = tickets._reconcile_prs(ts, open_prs)

        assert "prs" not in result

    def test_multiple_matches_all_included(self):
        open_prs = [
            {"repo": "a", "id": 1, "branch": "shared-branch", "url": "u1"},
            {"repo": "b", "id": 2, "branch": "shared-branch", "url": "u2"},
            {"repo": "c", "id": 3, "branch": "other", "url": "u3"},
        ]
        ts = make_ticket_state(status="in_review", branch="shared-branch",
                               prs=[{"repo": "a", "id": 1, "branch": "shared-branch", "url": "u1"},
                                    {"repo": "b", "id": 2, "branch": "shared-branch", "url": "u2"}])

        result = tickets._reconcile_prs(ts, open_prs)

        assert len(result["prs"]) == 2
        assert {p["repo"] for p in result["prs"]} == {"a", "b"}

    def test_advances_pr_ready_and_resets_counters(self):
        open_prs = [{"repo": "r", "id": 100, "branch": "PROJ-1", "url": "u"}]
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")
        ts["conflict_resolution_attempts"] = 2
        ts["ci_fix_attempts"] = 2
        ts["ci_passed"] = True
        ts["checks_started_at"] = "2026-01-01T00:00:00+00:00"

        result = tickets._reconcile_prs(ts, open_prs, first_sighting=True)

        assert result["status"] == "in_review"
        assert result["conflict_resolution_attempts"] == 0
        assert result["ci_fix_attempts"] == 0
        assert "ci_passed" not in result
        assert "checks_started_at" not in result

    def test_same_pr_same_status_preserves_counters(self):
        open_prs = [{"repo": "r", "id": 100, "branch": "PROJ-1", "url": "u"}]
        ts = make_ticket_state(status="in_review", branch="PROJ-1",
                               prs=[{"repo": "r", "id": 100, "branch": "PROJ-1", "url": "u"}])
        ts["conflict_resolution_attempts"] = 1
        ts["ci_fix_attempts"] = 1

        result = tickets._reconcile_prs(ts, open_prs)

        assert result["conflict_resolution_attempts"] == 1
        assert result["ci_fix_attempts"] == 1

    def test_new_pr_identity_holds_the_ticket(self):
        open_prs = [{"repo": "r", "id": 200, "branch": "PROJ-1", "url": "u2"}]
        ts = make_ticket_state(status="in_review", branch="PROJ-1",
                               prs=[{"repo": "r", "id": 100, "branch": "PROJ-1", "url": "u1"}])
        ts["conflict_resolution_attempts"] = 2
        ts["ci_fix_attempts"] = 2
        ts["ci_passed"] = True

        with patch("features.tickets.log.emit") as emit:
            result = tickets._reconcile_prs(ts, open_prs)

        assert result["prs"][0]["id"] == 100
        assert result[state.FOREIGN_PRS_KEY] == [{"repo": "r", "id": 200, "url": "u2"}]
        assert result["conflict_resolution_attempts"] == 2
        assert result["ci_passed"] is True
        assert [c.args[0] for c in emit.call_args_list] == ["ticket_foreign_pr_held"]

    def test_foreign_pr_on_pr_ready_ticket_holds_without_adopting(self):
        open_prs = [{"repo": "dev-tools", "id": 5, "branch": "PROJ-1", "url": "u"}]
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")

        with patch("features.tickets.log.emit") as emit:
            result = tickets._reconcile_prs(ts, open_prs, "PROJ-1")

        assert result["status"] == "pr_ready"
        assert "prs" not in result
        assert result[state.FOREIGN_PRS_KEY] == [{"repo": "dev-tools", "id": 5, "url": "u"}]
        emit.assert_called_once()
        assert emit.call_args.args[0] == "ticket_foreign_pr_held"

    def test_held_foreign_pr_emits_once(self):
        open_prs = [{"repo": "r", "id": 5, "branch": "PROJ-1", "url": "u"}]
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")

        with patch("features.tickets.log.emit") as emit:
            ts = tickets._reconcile_prs(ts, open_prs, "PROJ-1")
            ts = tickets._reconcile_prs(ts, open_prs, "PROJ-1")

        assert emit.call_count == 1
        assert ts[state.FOREIGN_PRS_KEY] == [{"repo": "r", "id": 5, "url": "u"}]

    def test_hold_keeps_a_held_pr_missing_from_a_partial_listing(self):
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")
        ts[state.FOREIGN_PRS_KEY] = [{"repo": "a", "id": 1, "url": "u1"},
                                     {"repo": "b", "id": 2, "url": "u2"}]
        open_prs = [{"repo": "b", "id": 2, "branch": "PROJ-1", "url": "u2"}]

        with patch("features.tickets.log.emit") as emit:
            result = tickets._reconcile_prs(ts, open_prs, "PROJ-1")

        assert {p["id"] for p in result[state.FOREIGN_PRS_KEY]} == {1, 2}
        emit.assert_not_called()

    def test_release_keeps_hold_while_a_foreign_pr_is_open(self):
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")
        ts[state.FOREIGN_PRS_KEY] = [{"repo": "r", "id": 5, "url": "u"}]
        platform = MagicMock()
        platform.get_pr_state.return_value = "OPEN"

        with patch("features.tickets.make_platform", return_value=platform):
            result = tickets._release_foreign_pr_hold({}, "PROJ-1", ts, "http://b")

        assert result[state.FOREIGN_PRS_KEY] == [{"repo": "r", "id": 5, "url": "u"}]

    def test_release_lifts_hold_once_every_foreign_pr_is_closed(self):
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")
        ts[state.FOREIGN_PRS_KEY] = [{"repo": "r", "id": 5, "url": "u"}]
        platform = MagicMock()
        platform.get_pr_state.return_value = "DECLINED"

        with patch("features.tickets.make_platform", return_value=platform), \
             patch("features.tickets.log.emit") as emit:
            result = tickets._release_foreign_pr_hold({}, "PROJ-1", ts, "http://b")

        assert state.FOREIGN_PRS_KEY not in result
        assert emit.call_args.args[0] == "ticket_foreign_pr_released"

    def test_release_keeps_hold_when_the_state_read_fails(self):
        ts = make_ticket_state(status="pr_ready", branch="PROJ-1")
        ts[state.FOREIGN_PRS_KEY] = [{"repo": "r", "id": 5, "url": "u"}]
        platform = MagicMock()
        platform.get_pr_state.side_effect = RuntimeError("boom")

        with patch("features.tickets.make_platform", return_value=platform), \
             patch("features.tickets.log.emit") as emit:
            result = tickets._release_foreign_pr_hold({}, "PROJ-1", ts, "http://b")

        assert result[state.FOREIGN_PRS_KEY] == [{"repo": "r", "id": 5, "url": "u"}]
        assert emit.call_args.args[0] == "ticket_foreign_pr_state_failed"

    def test_key_fallback_matches_diverged_branch(self):
        open_prs = [
            {"repo": "r", "id": 147, "branch": "dakota/feature/PROJ-1-realtime", "title": "PROJ-1: rework", "url": "u"},
        ]
        ts = make_ticket_state(status="pr_ready", branch="dakota/feature/PROJ-1-old-name")

        result = tickets._reconcile_prs(ts, open_prs, "PROJ-1", first_sighting=True)

        assert result["status"] == "in_review"
        assert result["prs"][0]["id"] == 147

    def test_union_exact_branch_and_key_on_other_branch(self):
        open_prs = [
            {"repo": "a", "id": 1, "branch": "DSC-127-main", "title": "", "url": "u1"},
            {"repo": "b", "id": 2, "branch": "DSC-127-ui-variant", "title": "", "url": "u2"},
            {"repo": "c", "id": 3, "branch": "unrelated", "title": "", "url": "u3"},
        ]
        ts = make_ticket_state(status="in_review", branch="DSC-127-main")

        result = tickets._reconcile_prs(ts, open_prs, "DSC-127", first_sighting=True)

        assert {p["id"] for p in result["prs"]} == {1, 2}

    def test_key_fallback_ignores_numeric_prefix_collision(self):
        open_prs = [
            {"repo": "r", "id": 5, "branch": "dakota/feature/PROJ-10-other", "title": "PROJ-10: x", "url": "u"},
        ]
        ts = make_ticket_state(status="pr_ready", branch="dakota/feature/PROJ-1-old")

        result = tickets._reconcile_prs(ts, open_prs, "PROJ-1")

        assert "prs" not in result
        assert result["status"] == "pr_ready"


def _own_prs_seen(prs: list[dict], **seen) -> None:
    """Record what the own-PR engine knows about each PR. The merge gate
    holds a PR the engine has not read."""
    state.save("own_prs", {f"{p['repo']}/{p['id']}": {"comments_read_ok": True, **seen}
                           for p in prs})


class TestMerge:
    def test_all_merged(self, fake_config, tmp_state):
        mock_platform = MagicMock()
        mock_platform.merge_pr.return_value = {"status": "merged"}
        mock_platform.get_pr_comments.return_value = []
        ts = make_ticket_state(status="in_review", prs=[{"repo": "r", "id": 1, "url": "u"}])
        _own_prs_seen(ts["prs"])

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.ticket_pr.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._merge(fake_config, make_ticket(), ts, "http://base")
        assert result["status"] == "merged"

    def test_merge_error_stays(self, fake_config, tmp_state):
        mock_platform = MagicMock()
        mock_platform.merge_pr.return_value = {"error": "conflict"}
        mock_platform.get_pr_comments.return_value = []
        ts = make_ticket_state(status="in_review", prs=[{"repo": "r", "id": 1, "url": "u"}])
        _own_prs_seen(ts["prs"])

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.ticket_pr.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._merge(fake_config, make_ticket(), ts, "http://base")
        assert result["status"] == "in_review"

    def test_merge_refused_behind_base_marks_the_pr(self, fake_config, tmp_state):
        mock_platform = MagicMock()
        mock_platform.merge_pr.return_value = {"error": '{"type": "error", "error": {"message": '
            '"1 failed merge check", "fields": {"merge_checks": ["At most 0 commits behind destination"]}}}'}
        mock_platform.get_pr_comments.return_value = []
        ts = make_ticket_state(status="in_review", prs=[{"repo": "r", "id": 1, "url": "u"}])
        _own_prs_seen(ts["prs"])

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.ticket_pr.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._merge(fake_config, make_ticket(), ts, "http://base")
        assert result["prs"][0]["merge_behind_base"] is True

    def test_other_merge_error_clears_the_behind_mark(self, fake_config, tmp_state):
        mock_platform = MagicMock()
        mock_platform.merge_pr.return_value = {"error": "conflict"}
        mock_platform.get_pr_comments.return_value = []
        ts = make_ticket_state(status="in_review",
                               prs=[{"repo": "r", "id": 1, "url": "u", "merge_behind_base": True}])
        _own_prs_seen(ts["prs"])

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.ticket_pr.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._merge(fake_config, make_ticket(), ts, "http://base")
        assert "merge_behind_base" not in result["prs"][0]

    def test_no_prs_noop(self, fake_config):
        ts = make_ticket_state(status="in_review")
        result = tickets._merge(fake_config, make_ticket(), ts, "http://base")
        assert result["status"] == "in_review"


class TestCheckSkipsBusyTicket:
    """The busy guard is observable in the saved ticket. A ticket the guard
    skips keeps the record it had; a ticket the guard lets through has its
    record refreshed from the external ticket."""

    def _check(self, fake_config, running):
        state.save("tickets", {"PROJ-1": make_ticket_state(status="planning",
                                                           slug="PROJ-1-do-the-thing")})
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets.get_repos", return_value=[]), \
             patch("core.queue.jobs_for_ticket", return_value=running), \
             patch("features.tickets._enqueue_stage") as eq:
            tickets.check(fake_config, instance_key="inst")
        return eq, state.load_ticket("PROJ-1")

    def test_skips_ticket_with_running_job(self, fake_config, tmp_state):
        eq, saved = self._check(
            fake_config, [{"task": "start_planning", "status": "running"}])
        eq.assert_not_called()
        assert "external_status" not in saved
        assert "summary" not in saved

    def test_processes_ticket_with_no_running_job(self, fake_config, tmp_state):
        _, saved = self._check(fake_config, [])
        assert saved["external_status"] == "In Progress"
        assert saved["summary"] == "Do the thing"


class TestCheckParksAnInProgressEpic:
    def test_first_sighting_of_an_in_progress_epic_parks_it(self, fake_config, tmp_state):
        with patch("features.tickets._fetch_tickets",
                   return_value=[make_ticket(issue_type="Epic")]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos", return_value=[{"name": "r"}]), \
             patch("features.tickets._process_ticket_comments"), \
             patch("features.tickets._resolve_status", return_value="planning"), \
             patch("features.tickets._setup_ticket") as setup, \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._enqueue_stage") as eq:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        assert state.load_ticket("PROJ-1")["status"] == "epic"
        setup.assert_not_called()
        eq.assert_not_called()


class TestCheckDoneTicketResurrection:
    """A ticket frshty merged and marked done must stay done while its upstream
    status is unchanged; it may only be revived into the active pipeline when
    the external status moves or new upstream comments arrive (a genuine
    reopen). A revived ticket whose PRs already merged must go through the
    merged reingest path, not in_review."""

    def _run(self, fake_config, tmp_state, external_status, extra_state=None,
             ticket_overrides=None, fetch_comments=None, resolved=None):
        import core.state as state
        slug = "PROJ-1-do-the-thing"
        state.save_ticket("PROJ-1", make_ticket_state(
            status="done", slug=slug, branch=slug,
            merged_external_status="In Review",
            prs=[{"repo": "r", "id": 1, "branch": slug, "url": "http://u"}],
            **(extra_state or {}),
        ))
        with patch("features.tickets._fetch_tickets",
                   return_value=[make_ticket(status=external_status,
                                             **(ticket_overrides or {}))]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos", return_value=[]), \
             patch("features.tickets._process_ticket_comments"), \
             patch("features.tickets._resolve_status", return_value=resolved), \
             patch("features.tickets._fetch_ticket_comments",
                   return_value=fetch_comments or []) as fc, \
             patch("features.tickets._reingest_merged_ticket",
                   side_effect=lambda c, t, ts, u: {**ts, "status": "new"}) as ri, \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._enqueue_stage") as eq:
            tickets.check({**fake_config, "_base_url": "http://base"},
                          instance_key="inst")
        return state.load_ticket("PROJ-1"), eq, ri, fc

    def test_stays_done_when_external_status_unchanged(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(fake_config, tmp_state, "In Review")
        assert saved["status"] == "done"
        eq.assert_not_called()

    def test_revives_when_external_status_changed(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(fake_config, tmp_state, "In Progress")
        assert saved["status"] != "done"

    def test_forward_move_past_review_stays_done(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In DEV",
            extra_state={"merged_at": "2026-06-29T00:00:00+00:00",
                         "merged_comment_snapshot": {"count": 0, "latest_created_at": None}},
            resolved="in_review")
        assert saved["status"] == "done"
        ri.assert_not_called()
        eq.assert_not_called()

    def test_forward_move_with_new_comment_reingests(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In DEV",
            extra_state={"merged_at": "2026-06-29T00:00:00+00:00",
                         "merged_comment_snapshot": {"count": 0, "latest_created_at": None}},
            ticket_overrides={"updated_at": "2026-07-01T00:00:00+00:00"},
            fetch_comments=[{"id": "1", "created_at": "2026-07-01T00:00:00+00:00",
                             "body": "qa failed"}],
            resolved="in_review")
        ri.assert_called_once()
        eq.assert_called_once_with("inst", "PROJ-1", "start_planning")

    def test_move_back_to_planning_reingests(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In Progress",
            extra_state={"merged_at": "2026-06-29T00:00:00+00:00"},
            resolved="planning")
        ri.assert_called_once()
        eq.assert_called_once_with("inst", "PROJ-1", "start_planning")

    def test_status_change_with_merged_prs_reingests(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In Progress",
            extra_state={"merged_at": "2026-06-29T00:00:00+00:00"})
        ri.assert_called_once()
        assert saved["status"] == "new"
        eq.assert_called_once_with("inst", "PROJ-1", "start_planning")

    def test_new_comment_reopens_when_status_unchanged(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In Review",
            extra_state={
                "merged_at": "2026-06-29T00:00:00+00:00",
                "merged_comment_snapshot": {
                    "count": 1, "latest_created_at": "2026-06-29T00:00:00+00:00",
                    "comment_ids": ["1"]},
            },
            ticket_overrides={"updated_at": "2026-07-01T00:00:00+00:00"},
            fetch_comments=[
                {"id": "1", "created_at": "2026-06-29T00:00:00+00:00", "body": "a"},
                {"id": "2", "created_at": "2026-07-01T00:00:00+00:00", "body": "qa failed"},
            ])
        ri.assert_called_once()
        assert saved["status"] == "new"
        eq.assert_called_once_with("inst", "PROJ-1", "start_planning")

    def test_no_new_comment_stays_done_and_marks_checked(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In Review",
            extra_state={
                "merged_at": "2026-06-29T00:00:00+00:00",
                "merged_comment_snapshot": {
                    "count": 1, "latest_created_at": "2026-06-29T00:00:00+00:00",
                    "comment_ids": ["1"]},
            },
            ticket_overrides={"updated_at": "2026-07-01T00:00:00+00:00"},
            fetch_comments=[
                {"id": "1", "created_at": "2026-06-29T00:00:00+00:00", "body": "a"},
            ])
        assert saved["status"] == "done"
        assert saved["done_reopen_checked_updated_at"] == "2026-07-01T00:00:00+00:00"
        ri.assert_not_called()
        eq.assert_not_called()

    def test_comment_check_gated_on_updated_at_marker(self, fake_config, tmp_state):
        saved, eq, ri, fc = self._run(
            fake_config, tmp_state, "In Review",
            extra_state={
                "merged_at": "2026-06-29T00:00:00+00:00",
                "merged_comment_snapshot": {
                    "count": 1, "latest_created_at": "2026-06-29T00:00:00+00:00",
                    "comment_ids": ["1"]},
                "done_reopen_checked_updated_at": "2026-07-01T00:00:00+00:00",
            },
            ticket_overrides={"updated_at": "2026-07-01T00:00:00+00:00"})
        assert saved["status"] == "done"
        fc.assert_not_called()


class TestCheckRebuildsMissingTicketDir:
    def test_planning_with_missing_dir_triggers_setup(self, fake_config, tmp_state):
        import core.state as state
        from tests.conftest import make_ticket
        slug = "PROJ-1-do-the-thing"
        state.save("tickets", {"PROJ-1": make_ticket_state(status="planning", slug=slug)})

        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}) as setup, \
             patch("features.tickets._enqueue_stage") as eq:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        setup.assert_called_once()
        eq.assert_any_call("inst", "PROJ-1", "start_planning")
        saved = state.load_ticket("PROJ-1")
        assert saved is not None
        assert saved["status"] == "planning"

    def test_planning_with_existing_dir_skips_setup(self, fake_config, tmp_state):
        import core.state as state
        from tests.conftest import make_ticket
        slug = "PROJ-1-do-the-thing"
        (fake_config["workspace"]["root"] / "tickets" / slug).mkdir(parents=True)
        state.save("tickets", {"PROJ-1": make_ticket_state(status="planning", slug=slug)})

        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._reconcile_prs", side_effect=lambda ts, _prs, *_a: ts), \
             patch("features.tickets._setup_ticket") as setup, \
             patch("features.tickets._enqueue_stage") as eq:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        setup.assert_not_called()
        eq.assert_any_call("inst", "PROJ-1", "start_planning")

    def test_new_ticket_mapped_to_planning_runs_setup(self, fake_config, tmp_state):
        """When Jira status 'In Progress' maps to 'planning', a freshly
        assigned ticket must still run _setup_ticket to create its dir
        rather than fast-forwarding past setup."""
        import core.state as state
        from tests.conftest import make_ticket
        fake_config["jira"]["status_map"] = {"In Progress": "planning"}
        slug = "PROJ-1-do-the-thing"

        with patch("features.tickets._fetch_tickets",
                   return_value=[make_ticket(status="In Progress")]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._reconcile_prs", side_effect=lambda ts, _prs, *_a: ts), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}) as setup, \
             patch("features.tickets._enqueue_stage") as eq:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        setup.assert_called_once()
        eq.assert_any_call("inst", "PROJ-1", "start_planning")
        saved = state.load_ticket("PROJ-1")
        assert saved is not None
        assert saved["status"] == "planning"
        assert saved["slug"] == slug
        assert saved["discovered_at"] == "2026-04-22T00:00:00Z"

    def test_reviewing_with_missing_dir_triggers_setup(self, fake_config, tmp_state):
        import core.state as state
        from tests.conftest import make_ticket
        slug = "PROJ-1-do-the-thing"
        state.save("tickets", {"PROJ-1": make_ticket_state(status="reviewing", slug=slug)})

        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}) as setup, \
             patch("features.tickets._enqueue_stage"):
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        setup.assert_called_once()
        saved = state.load_ticket("PROJ-1")
        assert saved is not None
        assert saved["status"] == "reviewing"


class TestCheckEmitsTicketFoundOnce:
    @staticmethod
    def _found_calls(emit_mock):
        return [c for c in emit_mock.call_args_list
                if c.args and c.args[0] == "ticket_found"]

    def test_fresh_ticket_emits_once(self, fake_config, tmp_state):
        slug = "PROJ-1-do-the-thing"
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}), \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit") as emit:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        found = self._found_calls(emit)
        assert len(found) == 1, (
            f"expected 1 ticket_found emit on first sighting, got {len(found)}: "
            f"{emit.call_args_list}"
        )

    def test_existing_ticket_does_not_re_emit(self, fake_config, tmp_state):
        import core.state as state
        slug = "PROJ-1-do-the-thing"
        state.save("tickets", {"PROJ-1": make_ticket_state(status="new", slug=slug)})
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}), \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit") as emit:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        found = self._found_calls(emit)
        assert len(found) == 0, (
            f"expected 0 ticket_found emits for already-known ticket, "
            f"got {len(found)}: {emit.call_args_list}"
        )

    def test_two_consecutive_check_cycles_emit_exactly_once(self, fake_config, tmp_state):
        import core.state as state
        slug = "PROJ-1-do-the-thing"
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}), \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit") as emit:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
            saved_after_first = state.load("tickets")
            assert "PROJ-1" in saved_after_first, (
                f"precondition broken: PROJ-1 not persisted after first check(), "
                f"got keys={list(saved_after_first)}"
            )
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        found = self._found_calls(emit)
        assert len(found) == 1, (
            f"expected exactly 1 ticket_found across two check() cycles, "
            f"got {len(found)}: {emit.call_args_list}"
        )

    def test_rebuild_path_does_not_emit_ticket_found(self, fake_config, tmp_state):
        import core.state as state
        slug = "PROJ-1-do-the-thing"
        state.save("tickets", {"PROJ-1": make_ticket_state(status="planning", slug=slug)})
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}), \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit") as emit:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        found = self._found_calls(emit)
        assert len(found) == 0, (
            f"expected 0 ticket_found emits on ticket_dir_rebuild path, "
            f"got {len(found)}: {emit.call_args_list}"
        )


class TestCheckNewTicketIdempotency:
    def test_setup_ticket_called_at_most_once_across_two_cycles(self, fake_config, tmp_state):
        slug = "PROJ-1-do-the-thing"
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "discovered_at": "2026-04-22T00:00:00Z"}) as setup, \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit") as emit:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        emit_summary = [(c.args[0], c.kwargs.get("meta", {}).get("ticket"))
                        for c in emit.call_args_list if c.args]
        assert setup.call_count <= 1, (
            f"_setup_ticket called {setup.call_count} times across two check() cycles "
            f"for a ticket whose first setup succeeded (discovered_at set); expected at "
            f"most 1. Each extra call re-emits ticket_worktree_created/error and spams "
            f"log_events. emits={emit_summary}"
        )

    def test_setup_ticket_not_re_invoked_after_persistent_failure(self, fake_config, tmp_state):
        slug = "PROJ-1-do-the-thing"
        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "myrepo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._setup_ticket",
                   return_value={"status": "new", "slug": slug, "branch": slug,
                                 "setup_failed_at": "2026-04-22T00:00:00Z"}) as setup, \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit") as emit:
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        emit_summary = [(c.args[0], c.kwargs.get("meta", {}).get("ticket"))
                        for c in emit.call_args_list if c.args]
        assert setup.call_count <= 1, (
            f"_setup_ticket called {setup.call_count} times across two check() cycles "
            f"for a ticket whose first setup FAILED (setup_failed_at set, no "
            f"discovered_at); expected at most 1. Persistent worktree-creation "
            f"failures (e.g. branch already exists) should not spam "
            f"ticket_worktree_error every poll. emits={emit_summary}"
        )


class TestEmitOnce:
    def test_emits_on_first_call_and_sets_marker(self):
        ts = {"status": "new"}
        with patch("features.tickets.log.emit") as emit:
            result = tickets.emit_once(
                ts, "test_marker", "test_event", "summary",
                links={"l": 1}, meta={"ticket": "T-1"},
            )
        assert result is True
        assert emit.call_count == 1
        call = emit.call_args_list[0]
        assert call.args[0] == "test_event"
        assert call.args[1] == "summary"
        assert call.kwargs["links"] == {"l": 1}
        assert call.kwargs["meta"] == {"ticket": "T-1"}
        assert ts.get("test_marker"), "marker not set after emit"

    def test_suppresses_on_second_call_with_same_marker(self):
        ts = {"status": "new", "test_marker": "2026-01-01T00:00:00Z"}
        with patch("features.tickets.log.emit") as emit:
            result = tickets.emit_once(ts, "test_marker", "test_event", "summary")
        assert result is False, "emit_once must return False when marker already set"
        assert emit.call_count == 0, (
            f"emit_once must not call log.emit when marker is set; "
            f"got {emit.call_args_list}"
        )
        assert ts["test_marker"] == "2026-01-01T00:00:00Z", "existing marker overwritten"

    def test_two_consecutive_calls_emit_exactly_once(self):
        ts = {"status": "new"}
        with patch("features.tickets.log.emit") as emit:
            tickets.emit_once(ts, "marker_x", "event_x", "summary")
            tickets.emit_once(ts, "marker_x", "event_x", "summary")
        events = [c.args[0] for c in emit.call_args_list]
        assert events == ["event_x"], (
            f"expected exactly one event_x emit across two calls; got {events}"
        )


class TestHasHumanReopenAfter:
    MERGED = "2026-05-04T23:20:07Z"

    def test_no_reopen_when_history_empty(self):
        assert tickets._has_human_reopen_after([], self.MERGED) is None

    def test_no_reopen_when_only_pre_merge_transitions(self):
        h = [{"created_at": "2026-05-04T20:00:00Z", "to_state": "In Progress", "actor_email": "u@x.com"}]
        assert tickets._has_human_reopen_after(h, self.MERGED) is None

    def test_no_reopen_when_actor_is_null_automation(self):
        h = [{"created_at": "2026-05-05T10:00:00Z", "to_state": "In Progress", "actor_email": ""}]
        assert tickets._has_human_reopen_after(h, self.MERGED) is None, (
            "actor=null means Linear integration; should not count as reopen"
        )

    def test_no_reopen_when_human_moved_to_post_pr_state(self):
        h = [{"created_at": "2026-05-12T16:00:00Z", "to_state": "QA", "actor_email": "dakota@x.com"}]
        assert tickets._has_human_reopen_after(h, self.MERGED) is None, (
            "human moved to QA (post-PR wait state); not a reopen — this is the SC-3100 case"
        )

    def test_detects_reopen_when_human_moves_to_active_work(self):
        h = [{"created_at": "2026-05-06T10:00:00Z", "to_state": "In Progress",
              "actor_email": "dakota@x.com", "from_state": "Done"}]
        match = tickets._has_human_reopen_after(h, self.MERGED)
        assert match is not None and match["actor_email"] == "dakota@x.com"


class TestFindPreMergedPr:
    def _ticket(self):
        return {"key": "PROJ-1", "summary": "x", "status": "In Review", "url": ""}

    def _make_platform(self, return_value):
        plat = MagicMock()
        type(plat).find_merged_pr_by_key = MagicMock(return_value=return_value)
        return plat

    def _make_ticket_system(self, history):
        ts_sys = MagicMock()
        type(ts_sys).fetch_state_history = MagicMock(return_value=history)
        return ts_sys

    def test_returns_pr_when_no_human_reopen_in_history(self):
        pr = {"id": 702, "merged_at": "2026-05-04T23:20:07Z", "url": "u", "branch": "b", "repo": "r"}
        history = [{"created_at": "2026-05-12T16:00:00Z", "to_state": "QA",
                    "actor_email": "dakota@x.com", "from_state": "In Review"}]
        with patch("features.tickets.make_platform", return_value=self._make_platform(pr)), \
             patch("features.tickets.make_ticket_system", return_value=self._make_ticket_system(history)):
            result = tickets._find_pre_merged_pr({}, self._ticket())
        assert result == pr, (
            "guard must return PR when human only moved to post-PR states (SC-3100 scenario)"
        )

    def test_returns_none_when_no_merged_pr_found(self):
        with patch("features.tickets.make_platform", return_value=self._make_platform(None)):
            result = tickets._find_pre_merged_pr({}, self._ticket())
        assert result is None

    def test_returns_none_when_human_reopened_to_active_state(self):
        pr = {"id": 702, "merged_at": "2026-05-04T23:20:07Z", "url": "u", "branch": "b", "repo": "r"}
        history = [{"created_at": "2026-05-06T10:00:00Z", "to_state": "In Progress",
                    "actor_email": "dakota@x.com", "from_state": "Done"}]
        with patch("features.tickets.make_platform", return_value=self._make_platform(pr)), \
             patch("features.tickets.make_ticket_system", return_value=self._make_ticket_system(history)), \
             patch("features.tickets.log.emit") as emit:
            result = tickets._find_pre_merged_pr({}, self._ticket())
        assert result is None, "guard must skip when human moved to active-work state post-merge"
        events = [c.args[0] for c in emit.call_args_list]
        assert "merged_pr_guard_skipped_reopen" in events

    def test_returns_pr_when_only_automation_changed_state_post_merge(self):
        pr = {"id": 702, "merged_at": "2026-05-04T23:20:07Z", "url": "u", "branch": "b", "repo": "r"}
        history = [{"created_at": "2026-05-05T14:31:00Z", "to_state": "In Progress",
                    "actor_email": "", "from_state": "QA"}]
        with patch("features.tickets.make_platform", return_value=self._make_platform(pr)), \
             patch("features.tickets.make_ticket_system", return_value=self._make_ticket_system(history)):
            result = tickets._find_pre_merged_pr({}, self._ticket())
        assert result == pr, "guard must fire when only automation (actor=null) touched the ticket"

    def test_returns_none_when_platform_has_no_finder(self):
        plat = object()
        with patch("features.tickets.make_platform", return_value=plat):
            result = tickets._find_pre_merged_pr({}, self._ticket())
        assert result is None

    def test_returns_none_when_finder_raises(self):
        plat = MagicMock()
        type(plat).find_merged_pr_by_key = MagicMock(side_effect=RuntimeError("boom"))
        with patch("features.tickets.make_platform", return_value=plat), \
             patch("features.tickets.log.emit") as emit:
            result = tickets._find_pre_merged_pr({}, self._ticket())
        assert result is None
        events = [c.args[0] for c in emit.call_args_list]
        assert "merged_pr_guard_error" in events


class TestBreakCycles:
    def test_keeps_non_cyclic_edges(self):
        out = tickets._break_cycles({"B": ["A"], "C": ["A"]})
        assert out == {"B": ["A"], "C": ["A"]}

    def test_drops_direct_cycle(self):
        out = tickets._break_cycles({"A": ["B"], "B": ["A"]})
        assert out == {"A": ["B"]} or out == {"B": ["A"]}, (
            "exactly one direction of a 2-node cycle should survive"
        )

    def test_drops_transitive_cycle(self):
        out = tickets._break_cycles({"A": ["B"], "B": ["C"], "C": ["A"]})
        edges = sum(len(v) for v in out.values())
        assert edges == 2, f"3-node cycle should drop exactly one edge; got {out}"


class TestDependencyBlocked:
    def _save_ticket(self, key, status, blocked_by=None, ranked_at=None):
        from core import state
        ts = {"status": status, "summary": "x"}
        if blocked_by is not None:
            ts["blocked_by"] = blocked_by
        if ranked_at is not None:
            ts["blocked_by_ranked_at"] = ranked_at
        if status == "merged":
            ts["merged_external_status"] = "X"
        state.save_ticket(key, ts)

    def test_returns_none_when_no_blocked_by(self, tmp_state):
        self._save_ticket("PROJ-1", "new")
        assert tickets._dependency_blocked("test", "PROJ-1") is None

    def test_returns_blocker_when_blocker_non_terminal(self, tmp_state):
        from datetime import datetime, timezone
        self._save_ticket("PROJ-A", "planning")
        self._save_ticket("PROJ-B", "new", blocked_by=["PROJ-A"],
                          ranked_at=datetime.now(timezone.utc).isoformat())
        assert tickets._dependency_blocked("test", "PROJ-B") == "PROJ-A"

    def test_returns_none_when_blocker_terminal(self, tmp_state):
        from datetime import datetime, timezone
        self._save_ticket("PROJ-A", "merged")
        self._save_ticket("PROJ-B", "new", blocked_by=["PROJ-A"],
                          ranked_at=datetime.now(timezone.utc).isoformat())
        assert tickets._dependency_blocked("test", "PROJ-B") is None

    def test_auto_clears_stale_blocked_by_after_timeout(self, tmp_state):
        from datetime import datetime, timezone, timedelta
        old_ts = (datetime.now(timezone.utc) - timedelta(hours=25)).isoformat()
        self._save_ticket("PROJ-A", "planning")
        self._save_ticket("PROJ-B", "new", blocked_by=["PROJ-A"], ranked_at=old_ts)
        with patch("features.tickets.log.emit") as emit:
            result = tickets._dependency_blocked("test", "PROJ-B")
        assert result is None, "stale blocked_by must be auto-cleared after 24h"
        events = [c.args[0] for c in emit.call_args_list]
        assert "blocked_by_auto_cleared" in events
        from core import state
        ts = state.load_ticket("PROJ-B")
        assert ts["blocked_by"] == [], "blocked_by must be cleared on the row"


class TestRankNewTickets:
    def _save_new(self, key, summary, description=""):
        from core import state
        state.save_ticket(key, {"status": "new", "summary": summary, "description": description})

    def test_no_op_when_no_new_tickets(self, tmp_state):
        from core import state
        result = tickets._rank_new_tickets(state._active_key())
        assert result["ranked"] == 0
        assert result["reason"] == "no_non_terminal_tickets"

    def test_single_new_ticket_gets_empty_blocked_by(self, tmp_state):
        from core import state
        self._save_new("PROJ-1", "Lonely ticket")
        with patch("features.tickets.run_haiku") as haiku:
            result = tickets._rank_new_tickets(state._active_key())
        assert haiku.call_count == 0, "should not call LLM when only one ticket"
        from core import state
        ts = state.load_ticket("PROJ-1")
        assert ts["blocked_by"] == []
        assert "blocked_by_ranked_at" in ts

    def test_writes_blocked_by_from_llm_response(self, tmp_state):
        from core import state
        self._save_new("PROJ-A", "Add users table migration")
        self._save_new("PROJ-B", "Add user filter API on top of users table")
        llm_response = '{"dependencies": [{"key": "PROJ-B", "blocked_by": ["PROJ-A"], "reason": "needs table"}]}'
        with patch("features.tickets.run_haiku", return_value=llm_response):
            result = tickets._rank_new_tickets(state._active_key())
        from core import state
        a = state.load_ticket("PROJ-A")
        b = state.load_ticket("PROJ-B")
        assert a["blocked_by"] == []
        assert b["blocked_by"] == ["PROJ-A"]
        assert result["ranked"] >= 1

    def test_only_mutates_status_new_tickets(self, tmp_state):
        from core import state
        self._save_new("PROJ-A", "foundation")
        self._save_new("PROJ-X", "extra to force >1 in_scope")
        state.save_ticket("PROJ-B", {"status": "planning", "summary": "feat B", "blocked_by": []})
        llm_response = '{"dependencies": [{"key": "PROJ-B", "blocked_by": ["PROJ-A"], "reason": "x"}]}'
        with patch("features.tickets.run_haiku", return_value=llm_response):
            tickets._rank_new_tickets(state._active_key())
        b = state.load_ticket("PROJ-B")
        assert b["blocked_by"] == [], "blocked_by must be immutable once status leaves new"

    def test_drops_unknown_keys_from_llm(self, tmp_state):
        from core import state
        self._save_new("PROJ-A", "real")
        self._save_new("PROJ-B", "real")
        llm_response = '{"dependencies": [{"key": "PROJ-B", "blocked_by": ["GHOST-99"], "reason": "x"}]}'
        with patch("features.tickets.run_haiku", return_value=llm_response):
            tickets._rank_new_tickets(state._active_key())
        from core import state
        b = state.load_ticket("PROJ-B")
        assert b["blocked_by"] == [], "unknown blocker keys must be filtered out"


class TestEnqueueStageDependencyGate:
    def test_skip_start_planning_when_dependency_blocked(self, tmp_state):
        from core import state
        from datetime import datetime, timezone
        state.save_ticket("PROJ-A", {"status": "planning", "summary": "x"})
        state.save_ticket("PROJ-B", {"status": "new", "summary": "y",
                                      "blocked_by": ["PROJ-A"],
                                      "blocked_by_ranked_at": datetime.now(timezone.utc).isoformat()})
        with patch("core.queue.enqueue_job") as enqueue, \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._repo_gate_blocked", return_value=None):
            tickets._enqueue_stage("test", "PROJ-B", "start_planning")
        assert enqueue.call_count == 0, "must NOT enqueue while blocked_by holds non-terminal blocker"

    def test_enqueue_start_planning_when_blocker_terminal(self, tmp_state):
        from core import state
        from datetime import datetime, timezone
        state.save_ticket("PROJ-A", {"status": "merged", "summary": "x", "merged_external_status": "X"})
        state.save_ticket("PROJ-B", {"status": "new", "summary": "y",
                                      "blocked_by": ["PROJ-A"],
                                      "blocked_by_ranked_at": datetime.now(timezone.utc).isoformat()})
        with patch("core.queue.enqueue_job") as enqueue, \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets._repo_gate_blocked", return_value=None):
            tickets._enqueue_stage("test", "PROJ-B", "start_planning")
        assert enqueue.call_count == 1, "must enqueue once blocker reaches terminal status"


class TestCheckIdempotentSecondCycle:
    @pytest.mark.parametrize("status", ["new", "planning", "reviewing", "pr_ready", "in_review"])
    def test_second_check_cycle_emits_no_ticket_events(
        self, status, fake_config, tmp_state, tmp_log
    ):
        import core.db as db
        import core.state as state

        slug = "PROJ-1-do-the-thing"
        fake_config["pr"]["auto_pr"] = False
        ticket_dir = fake_config["workspace"]["root"] / "tickets" / slug
        ticket_dir.mkdir(parents=True, exist_ok=True)

        if status != "new":
            seeded = make_ticket_state(status=status, slug=slug, branch=slug)
            if status == "in_review":
                seeded["prs"] = [{"repo": "repo", "id": 99, "branch": slug, "url": "http://u"}]
            state.save("tickets", {"PROJ-1": seeded})

        def setup_ticket(*args, **kwargs):
            tickets.log.emit(
                "ticket_worktree_created",
                f"Workspace ready for {slug}",
                meta={"ticket": "PROJ-1", "slug": slug, "branch": slug},
            )
            return {
                "status": "new",
                "slug": slug,
                "branch": slug,
                "discovered_at": "2026-04-22T00:00:00Z",
            }

        mock_platform = MagicMock()
        mock_platform.monitor_ci.side_effect = lambda _ticket, ts, _base_url: ts
        mock_platform.get_pr_info.return_value = {"state": "OPEN", "approvers": [], "mergeable": "MERGEABLE"}
        mock_platform.get_pr_comments.return_value = []
        instance = state.active_instance_key()

        with patch("features.tickets._fetch_tickets", return_value=[make_ticket()]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos",
                   return_value=[{"name": "repo", "path": tmp_state / "repo"}]), \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("core.queue.enqueue_job"), \
             patch("features.tickets._setup_ticket", side_effect=setup_ticket), \
             patch("features.tickets._process_ticket_comments"), \
             patch("features.tickets.make_platform", return_value=mock_platform):
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="test")
            after_first = db.query_all(
                "SELECT id FROM log_events WHERE instance_key=? AND json_extract(meta, '$.ticket')=?",
                (instance, "PROJ-1"),
            )
            expect_msg = (
                f"first check() precondition failed for status={status}: "
                "expected PROJ-1 to be persisted before the idempotency assertion"
            )
            assert state.load_ticket("PROJ-1") is not None, expect_msg

            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="test")
            after_second = db.query_all(
                "SELECT event, summary, meta FROM log_events "
                "WHERE instance_key=? AND json_extract(meta, '$.ticket')=? "
                "AND id NOT IN ({}) ORDER BY ts ASC".format(
                    ",".join("?" for _ in after_first) or "''"
                ),
                (instance, "PROJ-1", *(r["id"] for r in after_first)),
            )

        assert after_second == [], (
            f"second check() cycle for status={status} emitted ticket log_events; "
            f"expected zero. emits={after_second}"
        )


class TestCommentSnapshot:
    def test_empty(self):
        assert tickets._comment_snapshot([]) == {"count": 0, "latest_created_at": None, "comment_ids": []}

    def test_picks_max_date(self):
        snap = tickets._comment_snapshot([
            {"created_at": "2026-04-20T00:00:00Z", "id": "c1"},
            {"created_at": "2026-04-22T00:00:00Z", "id": "c2"},
            {"created_at": "2026-04-21T00:00:00Z", "id": "c3"},
        ])
        assert snap == {"count": 3, "latest_created_at": "2026-04-22T00:00:00Z", "comment_ids": ["c1", "c2", "c3"]}

    def test_ignores_missing_dates(self):
        snap = tickets._comment_snapshot([
            {"created_at": "2026-04-20T00:00:00Z", "id": "c1"}, {"id": "c2"},
        ])
        assert snap == {"count": 2, "latest_created_at": "2026-04-20T00:00:00Z", "comment_ids": ["c1", "c2"]}


class TestWriteCommentsMd:
    def test_empty(self, tmp_path):
        tickets._write_comments_md(tmp_path, [])
        assert (tmp_path / "comments.md").read_text() == "# Comments\n\nNo upstream comments.\n"

    def test_rendered(self, tmp_path):
        tickets._write_comments_md(tmp_path, [
            {"author": "Alice", "created_at": "2026-04-20T18:00:00Z", "body": "First"},
            {"author": "Bob", "created_at": "2026-04-21T09:00:00Z", "body": "Reply"},
        ])
        out = (tmp_path / "comments.md").read_text()
        assert "# Comments" in out
        assert "## Alice — 2026-04-20T18:00:00Z" in out
        assert "First" in out
        assert "## Bob — 2026-04-21T09:00:00Z" in out
        assert "Reply" in out


class TestWriteReferencedTicketsMd:
    def _ts(self):
        ts = MagicMock()
        ts.fetch_ticket.side_effect = lambda k: {
            "INFRA-323": {"key": "INFRA-323", "summary": "Change checklist",
                          "description": "Seven steps", "status": "Done"},
        }.get(k)
        ts.fetch_comments.side_effect = lambda k: [
            {"author_name": "DVD", "created_at": "2026-11-01T00:00:00Z", "body": "Step 7: use Ref INFRA-n"},
        ] if k == "INFRA-323" else []
        return ts

    def test_keys_skip_own_and_dedupe(self):
        refs = tickets._referenced_ticket_keys("INFRA-424", [
            {"body": "Do the INFRA-323 steps first. INFRA-424 scope only."},
            {"body": "See https://linear.app/acme/issue/INFRA-323/slug and INFRA-12"},
            {"body": None},
        ])
        assert refs == ["INFRA-323", "INFRA-12"]

    def test_writes_description_and_comments(self, tmp_path, fake_config):
        ts = self._ts()
        with patch("features.tickets.make_ticket_system", return_value=ts):
            tickets._write_referenced_tickets_md(fake_config, tmp_path, "INFRA-424", [
                {"body": "Do the seven INFRA-323 steps first. UTF-8 is fine."},
            ])
        out = (tmp_path / "referenced-tickets.md").read_text()
        assert "## INFRA-323: Change checklist" in out
        assert "Seven steps" in out
        assert "#### DVD — 2026-11-01T00:00:00Z" in out
        assert "Step 7: use Ref INFRA-n" in out
        assert "UTF-8" not in out

    def test_unresolved_refs_do_not_use_up_the_cap(self, tmp_path, fake_config):
        ts = self._ts()
        noise = " ".join(f"ISO-{n}" for n in range(1, 15))
        with patch("features.tickets.make_ticket_system", return_value=ts):
            tickets._write_referenced_tickets_md(fake_config, tmp_path, "INFRA-424", [
                {"body": f"{noise} then INFRA-323"},
            ])
        assert "## INFRA-323: Change checklist" in (tmp_path / "referenced-tickets.md").read_text()

    def test_lookups_are_bounded(self):
        refs = tickets._referenced_ticket_keys("INFRA-424", [
            {"body": " ".join(f"ZZ-{n}" for n in range(300))},
        ])
        assert len(refs) == tickets._MAX_REFERENCED_TICKET_LOOKUPS

    def test_no_refs_removes_stale_file(self, tmp_path, fake_config):
        (tmp_path / "referenced-tickets.md").write_text("stale")
        with patch("features.tickets.make_ticket_system") as mk:
            tickets._write_referenced_tickets_md(fake_config, tmp_path, "INFRA-424", [{"body": "no refs"}])
        mk.assert_not_called()
        assert not (tmp_path / "referenced-tickets.md").exists()


class TestMarkTicketMerged:
    def test_stores_snapshot(self, fake_config):
        ts = {"status": "in_review"}
        ticket = make_ticket()
        comments = [
            {"created_at": "2026-04-20T00:00:00Z", "body": "a"},
            {"created_at": "2026-04-21T00:00:00Z", "body": "b"},
        ]
        with patch("features.tickets._fetch_ticket_comments", return_value=comments):
            result = tickets._mark_ticket_merged(fake_config, ticket, ts)
        assert result["status"] == "merged"
        assert result["merged_comment_snapshot"] == {
            "count": 2, "latest_created_at": "2026-04-21T00:00:00Z", "comment_ids": []
        }
        assert "merged_at" in result

    def test_clears_ci_passed(self, fake_config):
        ts = {"status": "in_review", "ci_passed": True}
        with patch("features.tickets._fetch_ticket_comments", return_value=[]):
            result = tickets._mark_ticket_merged(fake_config, make_ticket(), ts)
        assert "ci_passed" not in result


class TestClearReingestDocs:
    def test_deletes_only_targeted(self, tmp_path, fake_config):
        fake_config["workspace"]["root"] = tmp_path
        slug = "PROJ-1-slug"
        docs = tmp_path / "tickets" / slug / "docs"
        docs.mkdir(parents=True)
        for name in ("ticket.md", "technical-plan.md", "change-manifest.md",
                     "tri-review.md", "epic.md", "other.md"):
            (docs / name).write_text("x")
        (docs / "attachments").mkdir()
        (docs / "attachments" / "pic.png").write_bytes(b"p")

        deleted = tickets._clear_reingest_docs(fake_config, slug)
        assert set(deleted) == {"ticket.md", "technical-plan.md",
                                "change-manifest.md", "tri-review.md"}
        assert (docs / "epic.md").exists()
        assert (docs / "other.md").exists()
        assert (docs / "attachments" / "pic.png").exists()

    def test_missing_docs_dir_noop(self, tmp_path, fake_config):
        fake_config["workspace"]["root"] = tmp_path
        assert tickets._clear_reingest_docs(fake_config, "nope") == []


class TestReingestMergedTicket:
    def _prep(self, tmp_path, fake_config, slug="PROJ-1-slug"):
        fake_config["workspace"]["root"] = tmp_path
        docs = tmp_path / "tickets" / slug / "docs"
        docs.mkdir(parents=True)
        for name in ("ticket.md", "technical-plan.md", "change-manifest.md", "tri-review.md"):
            (docs / name).write_text("old")
        return docs

    def test_resets_status_and_emits_requeued(self, tmp_path, fake_config):
        docs = self._prep(tmp_path, fake_config)
        ts = make_ticket_state(status="merged", slug="PROJ-1-slug",
                               merged_comment_snapshot={"count": 1,
                                                        "latest_created_at": "2026-04-20T00:00:00Z"},
                               merged_at="2026-04-20T01:00:00Z")
        ticket = make_ticket(status="Prioritized")

        fresh_comments = [
            {"id": "1", "author": "Alice", "body": "old", "created_at": "2026-04-20T00:00:00Z"},
            {"id": "2", "author": "Bob", "body": "new feedback", "created_at": "2026-04-22T00:00:00Z"},
        ]
        with patch("features.tickets._fetch_ticket_comments", return_value=fresh_comments), \
             patch("features.tickets._setup_ticket", return_value={"status": "new",
                                                                    "slug": "PROJ-1-slug",
                                                                    "branch": "PROJ-1-slug",
                                                                    "discovered_at": "2026-04-22T09:00:00Z"}), \
             patch("features.tickets.log") as mlog:
            result = tickets._reingest_merged_ticket(fake_config, ticket, ts, "http://base")

        assert result["status"] == "new"
        assert result["reopened_count"] == 1
        assert result["last_merged_at"] == "2026-04-20T01:00:00Z"
        assert result["last_merged_comment_snapshot"]["count"] == 1
        assert "merged_at" not in result
        assert "merged_comment_snapshot" not in result
        for name in ("ticket.md", "technical-plan.md", "change-manifest.md", "tri-review.md"):
            assert not (docs / name).exists()
        events = [c.args[0] for c in mlog.emit.call_args_list]
        assert "ticket_requeued" in events
        assert "ticket_requeued_without_comment" not in events

    def test_emits_stale_when_no_new_comment(self, tmp_path, fake_config):
        self._prep(tmp_path, fake_config)
        ts = make_ticket_state(status="merged", slug="PROJ-1-slug",
                               merged_comment_snapshot={"count": 2,
                                                        "latest_created_at": "2026-04-21T00:00:00Z"})
        ticket = make_ticket(status="Prioritized")
        comments = [
            {"id": "1", "author": "A", "body": "x", "created_at": "2026-04-20T00:00:00Z"},
            {"id": "2", "author": "B", "body": "y", "created_at": "2026-04-21T00:00:00Z"},
        ]
        with patch("features.tickets._fetch_ticket_comments", return_value=comments), \
             patch("features.tickets._setup_ticket", return_value={"status": "new",
                                                                    "slug": "PROJ-1-slug",
                                                                    "branch": "PROJ-1-slug"}), \
             patch("features.tickets.log") as mlog:
            tickets._reingest_merged_ticket(fake_config, ticket, ts, "http://base")
        events = [c.args[0] for c in mlog.emit.call_args_list]
        assert "ticket_requeued" in events
        assert "ticket_requeued_without_comment" in events

    def test_skips_stale_when_no_snapshot(self, tmp_path, fake_config):
        self._prep(tmp_path, fake_config)
        ts = make_ticket_state(status="merged", slug="PROJ-1-slug")
        ticket = make_ticket(status="Prioritized")
        with patch("features.tickets._fetch_ticket_comments", return_value=[]), \
             patch("features.tickets._setup_ticket", return_value={"status": "new",
                                                                    "slug": "PROJ-1-slug",
                                                                    "branch": "PROJ-1-slug"}), \
             patch("features.tickets.log") as mlog:
            tickets._reingest_merged_ticket(fake_config, ticket, ts, "http://base")
        events = [c.args[0] for c in mlog.emit.call_args_list]
        assert "ticket_requeued" in events
        assert "ticket_requeued_without_comment" not in events
        meta = mlog.emit.call_args_list[0].kwargs["meta"]
        assert meta["comment_check"] == "skipped_no_merge_snapshot"


class TestCheckRequeue:
    def _run_check(self, tmp_path, fake_config, saved_state, external_status,
                   setup_return=None, repos=None):
        import core.state as state
        state.init(tmp_path)
        fake_config["workspace"]["root"] = tmp_path
        slug = saved_state.get("slug", "PROJ-1-slug")
        docs = tmp_path / "tickets" / slug / "docs"
        docs.mkdir(parents=True, exist_ok=True)
        (docs / "ticket.md").write_text("old")

        state.save_ticket("PROJ-1", saved_state)
        ticket = make_ticket(status=external_status)
        repos = repos if repos is not None else [{"name": "myrepo", "path": tmp_path / "repo"}]
        setup_return = setup_return or {"status": "new", "slug": slug, "branch": slug}

        with patch("features.tickets._fetch_tickets", return_value=[ticket]), \
             patch("features.tickets._fetch_open_prs", return_value=[]), \
             patch("features.tickets.get_repos", return_value=repos), \
             patch("features.tickets._fetch_ticket_comments", return_value=[]), \
             patch("features.tickets._setup_ticket", return_value=setup_return), \
             patch("features.tickets._enqueue_stage") as menq, \
             patch("core.queue.jobs_for_ticket", return_value=[]), \
             patch("features.tickets.log"):
            tickets.check({**fake_config, "_base_url": "http://base"}, instance_key="inst")
        return state.load_ticket("PROJ-1"), menq

    def test_same_external_status_enqueues_validation(self, tmp_path, fake_config):
        saved, menq = self._run_check(tmp_path, fake_config,
            saved_state={"status": "merged", "slug": "PROJ-1-slug", "branch": "PROJ-1-slug",
                         "merged_external_status": "QA"},
            external_status="QA")
        assert saved is not None
        assert saved["status"] == "merged"
        assert saved["merged_external_status"] == "QA"
        assert "reopened_count" not in saved
        menq.assert_any_call("inst", "PROJ-1", "validate_merged_ticket")

    def test_changed_external_status_reingests(self, tmp_path, fake_config):
        saved, menq = self._run_check(tmp_path, fake_config,
            saved_state={"status": "merged", "slug": "PROJ-1-slug", "branch": "PROJ-1-slug",
                         "merged_external_status": "QA",
                         "merged_comment_snapshot": {"count": 0, "latest_created_at": None}},
            external_status="Prioritized")
        assert saved is not None
        assert saved["status"] == "new"
        assert saved["reopened_count"] == 1
        assert saved["last_merged_external_status"] == "QA"
        assert "merged_external_status" not in saved
        menq.assert_any_call("inst", "PROJ-1", "start_planning")

    def test_forward_external_status_keeps_merged(self, tmp_path, fake_config):
        fake_config["jira"] = {"status_map": {"QA": "in_review", "In DEV": "in_review"}}
        saved, menq = self._run_check(tmp_path, fake_config,
            saved_state={"status": "merged", "slug": "PROJ-1-slug", "branch": "PROJ-1-slug",
                         "merged_external_status": "QA",
                         "merged_comment_snapshot": {"count": 0, "latest_created_at": None}},
            external_status="In DEV")
        assert saved is not None
        assert saved["status"] == "merged"
        assert saved["merged_external_status"] == "QA"
        assert "reopened_count" not in saved
        menq.assert_any_call("inst", "PROJ-1", "validate_merged_ticket")


class TestRenderPrdTicketMd:
    """Renderer must not produce a near-empty `# Untitled` ticket.md when the
    saved ts dict has no usable content but is linked to a prd_section that
    does. Observed live: PRD-5_MOCK_STUB_CATALOGUE-20 went into planning with
    docs/ticket.md == '# Untitled\\n' (11 bytes) because gen_ticket landed
    with empty summary/description/AC/source_text — the linked section had
    4726 chars of content that never reached the worktree."""

    def _seed_section(self, fresh_db, header: str, content: str) -> int:
        import core.db as db
        db.execute(
            "INSERT INTO prd(instance_key, file_path) VALUES(?, ?)",
            ("inst", "/tmp/prd.md"),
        )
        prd_row = db.query_one("SELECT id FROM prd WHERE instance_key='inst'")
        db.execute(
            "INSERT INTO prd_section(prd_id, stable_key, header, content, content_hash) "
            "VALUES(?, ?, ?, ?, ?)",
            (prd_row["id"], "5-mock-stub-catalogue", header, content, "h"),
        )
        row = db.query_one(
            "SELECT id FROM prd_section WHERE prd_id=? AND stable_key=?",
            (prd_row["id"], "5-mock-stub-catalogue"),
        )
        return row["id"]

    def test_empty_ts_with_section_renders_section_content(self, fresh_db):
        section_header = "5. Mock / stub catalogue"
        section_content = (
            "Need a single registry of mock vendors used across tests so we can "
            "avoid duplication and divergence. Cover: payment provider mocks, "
            "shipping provider mocks, identity provider mocks."
        )
        section_id = self._seed_section(fresh_db, section_header, section_content)
        ts = {
            "summary": "",
            "description": "",
            "acceptance_criteria_json": None,
            "acceptance_criteria_source_text": "",
            "prd_section_id": section_id,
        }
        md = tickets.render_prd_ticket_md(ts)
        assert section_header in md, f"expected section header in ticket.md, got: {md!r}"
        assert "Mock vendors" in md or "mock vendors" in md, \
            f"expected section content in ticket.md, got: {md!r}"
        assert md.strip() != "# Untitled", \
            f"renderer fell back to # Untitled instead of using section: {md!r}"
        assert len(md) > 200, \
            f"ticket.md should have meaningful content, got {len(md)} chars: {md!r}"

    def test_populated_ts_unaffected(self, fresh_db):
        """When ts already has summary/description, renderer keeps using them
        and does not overwrite with section content."""
        section_id = self._seed_section(fresh_db, "Section header", "Section body")
        ts = {
            "summary": "Real ticket title",
            "description": "Real ticket description",
            "acceptance_criteria_json": {"criteria": [
                {"criterion": "Real criterion", "playwright": [], "tests_required": []}
            ]},
            "acceptance_criteria_source_text": "Real source text",
            "prd_section_id": section_id,
        }
        md = tickets.render_prd_ticket_md(ts)
        assert "Real ticket title" in md
        assert "Real ticket description" in md
        assert "Real criterion" in md
        assert "Real source text" in md
        assert "Section body" not in md

    def test_empty_ts_without_section_id_still_renders_safely(self, fresh_db):
        """No prd_section_id and no content fields — renderer should still
        return a non-crashing string. Documents the existing degenerate
        behavior so we don't regress to crashes."""
        ts = {"summary": "", "description": ""}
        md = tickets.render_prd_ticket_md(ts)
        assert isinstance(md, str)
        assert "Untitled" in md

    def test_hydrates_via_link_table_when_prd_section_id_missing(self, fresh_db):
        """Observed live: tickets created via _create_generated_ticket lost
        their prd_section_id field somewhere in the save/transition path —
        e.g. PRD-5_MOCK_STUB_CATALOGUE-20 had no prd_section_id in
        tickets.data but was linked in prd_section_ticket. Renderer must
        find the section via that link table when given (instance_key,
        ticket_key)."""
        import core.db as db
        section_header = "5. Mock / stub catalogue"
        section_content = "Single registry of mock vendors. Cover payment, shipping, identity."
        section_id = self._seed_section(fresh_db, section_header, section_content)
        db.execute(
            "INSERT INTO prd_section_ticket(prd_section_id, instance_key, ticket_key) "
            "VALUES(?, ?, ?)",
            (section_id, "lynxinv", "PRD-5_MOCK_STUB_CATALOGUE-20"),
        )
        ts = {"summary": "", "description": ""}
        md = tickets.render_prd_ticket_md(
            ts, instance_key="lynxinv", ticket_key="PRD-5_MOCK_STUB_CATALOGUE-20",
        )
        assert section_header in md, f"expected section header, got: {md!r}"
        assert "Single registry of mock vendors" in md
        assert md.strip() != "# Untitled"


class TestRecheckPrFailed:
    """A pr_failed ticket must not be terminal in scan_tickets — observed on
    someclient 2026-05-12: 13 pr_failed tickets in DB included SC-3039 (PR #691
    MERGED ~1h before the page load), SC-3098 (PR #697 MERGED May 4, 8 days
    stale), and SC-3064 (PR #692 still OPEN). The check() loop short-circuits
    at `if ts['status'] == TicketStatus.pr_failed: continue`, so a previously
    closed PR that gets reopened or merged is never re-examined and the ticket
    stays in pr_failed forever. _recheck_pr_failed re-fetches PR state on each
    scan and transitions out of pr_failed when reality has moved on."""

    def _ts(self, **overrides):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[{"repo": "repo", "id": 99, "branch": "PROJ-1", "url": "http://u/99"}],
        )
        ts.update(overrides)
        return ts

    def _ticket(self):
        return {"key": "PROJ-1", "summary": "Do thing", "url": "http://j/PROJ-1",
                "status": "In Review"}

    def test_pr_now_merged_recovers_to_merged(self, fake_config):
        ts = self._ts()
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {"state": "MERGED", "approvers": []}
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets._fetch_ticket_comments", return_value=[]):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "merged", (
            "tracked PR is now MERGED on the platform; pr_failed ticket must "
            f"recover to merged. got: {ts['status']}"
        )

    def test_pr_reopened_recovers_to_in_review(self, fake_config):
        ts = self._ts()
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {"state": "OPEN", "approvers": []}
        with patch("features.tickets.make_platform", return_value=mock_platform):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "in_review", (
            "tracked PR is now OPEN (was previously closed); pr_failed ticket "
            f"must recover to in_review so the normal review-loop picks it back "
            f"up. got: {ts['status']}"
        )

    def test_still_closed_unmerged_stays_pr_failed(self, fake_config):
        ts = self._ts()
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {"state": "CLOSED", "approvers": []}
        with patch("features.tickets.make_platform", return_value=mock_platform):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "pr_failed", (
            f"tracked PR is still CLOSED unmerged; ticket must stay pr_failed. "
            f"got: {ts['status']}"
        )

    def test_no_prs_stays_pr_failed(self, fake_config):
        ts = self._ts(prs=[])
        mock_platform = MagicMock()
        with patch("features.tickets.make_platform", return_value=mock_platform):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "pr_failed"
        assert mock_platform.get_pr_info.call_count == 0, (
            "with no tracked PRs there's nothing to re-check; must not hit the platform"
        )

    def test_ci_failed_same_head_still_red_stays_parked(self, fake_config, tmp_state):
        """Observed on astroco 2026-08-21: LSC-46 flip-flopped pr_failed ↔
        in_review every scan cycle for a full day. Recovery on an OPEN PR
        whose CI is still failing on the exact head that spent the fix budget
        re-enters the capped in_review path, which parks it again: churn and
        log spam with no repair. It must stay parked until reality changes."""
        ts = self._ts(pr_failed_reason="ci_failed",
                      ci_fix_heads={"repo/99": "sha2"})
        _own_prs_seen(ts["prs"], ci_cap_emitted=True)
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "approvers": [], "head_sha": "sha2"}
        mock_platform.get_pr_checks.return_value = [
            {"name": "build", "state": "FAILURE"}]
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log") as mock_log:
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "pr_failed"
        assert mock_log.emit.call_count == 0

    def _recheck_checks(self, fake_config, triaged, failing):
        ts = self._ts(pr_failed_reason="ci_failed",
                      ci_fix_heads={"repo/99": "sha2"}, ci_triaged_checks=triaged)
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "approvers": [], "head_sha": "sha2"}
        mock_platform.get_pr_checks.return_value = [
            {"name": name, "state": "FAILURE"} for name in failing]
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            return tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")

    def test_ci_failed_head_moved_recovers(self, fake_config):
        ts = self._ts(pr_failed_reason="ci_failed",
                      ci_fix_heads={"repo/99": "sha2"})
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "approvers": [], "head_sha": "sha3"}
        mock_platform.get_pr_checks.return_value = [
            {"name": "build", "state": "FAILURE"}]
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "in_review", (
            "new commits landed on the PR branch; the ticket must recover so "
            f"the CI fix path gets a fresh budget. got: {ts['status']}"
        )

    def test_ci_failed_now_green_recovers(self, fake_config):
        ts = self._ts(pr_failed_reason="ci_failed",
                      ci_fix_heads={"repo/99": "sha2"})
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "approvers": [], "head_sha": "sha2"}
        mock_platform.get_pr_checks.return_value = [
            {"name": "build", "state": "SUCCESS"}]
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "in_review", (
            f"CI recovered on the platform; ticket must recover. got: {ts['status']}"
        )

    def test_platform_error_stays_pr_failed(self, fake_config):
        ts = self._ts()
        mock_platform = MagicMock()
        mock_platform.get_pr_info.side_effect = RuntimeError("boom")
        with patch("features.tickets.make_platform", return_value=mock_platform):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "pr_failed", (
            "transient platform error must not cause spurious recovery; "
            f"stay pr_failed and retry next scan. got: {ts['status']}"
        )

    def test_mixed_one_merged_one_open_recovers_to_in_review(self, fake_config):
        ts = self._ts(prs=[
            {"repo": "repo", "id": 99, "branch": "PROJ-1", "url": "http://u/99"},
            {"repo": "repo2", "id": 42, "branch": "PROJ-1", "url": "http://u/42"},
        ])
        mock_platform = MagicMock()
        def info(repo, pr_id):
            return {"state": "MERGED" if pr_id == 99 else "OPEN", "approvers": []}
        mock_platform.get_pr_info.side_effect = info
        with patch("features.tickets.make_platform", return_value=mock_platform):
            ts = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert ts["status"] == "in_review", (
            "with one MERGED and one OPEN, the ticket is not fully merged but "
            "the other PR is healthy; recover to in_review so the normal "
            f"review-loop picks it back up. got: {ts['status']}"
        )


class TestPrFailedReason:
    """pr_failed is overloaded — it covers four distinct failure modes that need
    different remediation (no PR created vs. PR rejected vs. merge conflict
    exhausted vs. CI exhausted). The pr_failed_reason field tags each transition
    site so /today and the ticket detail can show the cause at a glance.
    Clears on recovery (success, reopen, or manual Restart)."""

    def test_create_failed_tags_reason(self, tmp_path, fake_config):
        fake_config["workspace"]["root"] = tmp_path
        slug = "PROJ-1-slug"
        (tmp_path / "tickets" / slug / "myrepo").mkdir(parents=True)
        ts = make_ticket_state(status="pr_ready", slug=slug, branch=slug, pr_attempts=2)

        mock_platform = MagicMock()
        mock_platform.push_branch.return_value = {"ok": True}
        mock_platform.create_pr.return_value = {"error": "auth"}
        diff_result = MagicMock(returncode=0, stdout="file.py | 5 +++++")

        def fake_run(cmd, *a, **kw):
            if "diff" in cmd:
                return diff_result
            return MagicMock(returncode=0, stdout=b"PROJ-1-slug\n")

        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.get_repos", return_value=[{"name": "myrepo", "path": tmp_path / "myrepo"}]), \
             patch("features.tickets.ticket_worktree_path", return_value=tmp_path / "tickets" / slug / "myrepo"), \
             patch("features.tickets.subprocess.run", side_effect=fake_run), \
             patch("features.tickets.run_haiku", return_value="Summary"), \
             patch("features.tickets.log"):
            result = tickets._create_pr(fake_config, make_ticket(), ts, "http://base")
        assert result["status"] == "pr_failed"
        assert result.get("pr_failed_reason") == "create_failed", (
            "3× failed _create_pr must tag pr_failed_reason='create_failed' so /today shows "
            f"the cause as a creation failure, not CI/conflict/rejection. got: {result.get('pr_failed_reason')!r}"
        )

    def test_pr_rejected_tags_reason(self, fake_config):
        ts = make_ticket_state(
            status="in_review",
            prs=[{"repo": "r", "id": 1, "branch": "b", "url": "http://u/1"}],
        )
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {"state": "CLOSED", "approvers": []}
        mock_platform.get_pr_comments.return_value = []
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._check_in_review(fake_config, make_ticket(), ts, "http://base")
        assert result["status"] == "pr_failed"
        assert result.get("pr_failed_reason") == "pr_rejected", (
            "PR closed unmerged on the platform must tag pr_failed_reason='pr_rejected'. "
            f"got: {result.get('pr_failed_reason')!r}"
        )

    def test_recovery_to_merged_clears_reason(self, fake_config):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[{"repo": "r", "id": 1, "branch": "b", "url": "http://u/1"}],
            pr_failed_reason="ci_failed",
        )
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {"state": "MERGED", "approvers": []}
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets._fetch_ticket_comments", return_value=[]), \
             patch("features.tickets.log"):
            result = tickets._recheck_pr_failed(fake_config, {"key": "PROJ-1", "summary": "", "url": "", "status": ""}, ts, "http://b")
        assert result["status"] == "merged"
        assert "pr_failed_reason" not in result, (
            "recovering pr_failed → merged must clear pr_failed_reason; a merged ticket "
            f"has no failure cause. got reason still set: {result.get('pr_failed_reason')!r}"
        )

    def test_recovery_to_in_review_clears_reason(self, fake_config):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[{"repo": "r", "id": 1, "branch": "b", "url": "http://u/1"}],
            pr_failed_reason="pr_rejected",
        )
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {"state": "OPEN", "approvers": []}
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._recheck_pr_failed(fake_config, {"key": "PROJ-1", "summary": "", "url": "", "status": ""}, ts, "http://b")
        assert result["status"] == "in_review"
        assert "pr_failed_reason" not in result, (
            "recovering pr_failed → in_review (PR reopened) must clear pr_failed_reason. "
            f"got reason still set: {result.get('pr_failed_reason')!r}"
        )


class TestRecheckPrFailedConflictLoop:
    """Observed live on astroco 2026-05-20: FRG-186 PR #1180 bounced between
    in_review and pr_failed every 5-7m for 1h+. _resolve_conflicts hit
    MAX_CONFLICT_ATTEMPTS=2 with the PR still CONFLICTING → pr_failed
    (reason=conflict_failed). _recheck_pr_failed then saw the PR still OPEN
    and transitioned back to in_review without resetting
    conflict_resolution_attempts — next scan re-triggered the cap check and
    bounced again. Fix: if the failure was conflict-related and the PR is
    still CONFLICTING, stay parked; only recover when the underlying state
    actually changed. When recovery does fire, reset the attempts counter so
    a fresh round is available if needed."""

    def _ticket(self):
        return {"key": "FRG-186", "summary": "Stuck conflict", "url": "http://j/FRG-186",
                "status": "In Review"}

    def test_conflict_failed_still_conflicting_stays_pr_failed(self, fake_config, tmp_state):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[{"repo": "r", "id": 1, "branch": "b", "url": "http://u/1"}],
            pr_failed_reason="conflict_failed",
            conflict_resolution_attempts=2,
        )
        _own_prs_seen(ts["prs"], base_sync_attempts=2)
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "mergeable": "CONFLICTING", "approvers": [],
        }
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert result["status"] == "pr_failed", (
            "PR is OPEN but still CONFLICTING and the failure cause was "
            "conflict_failed; recovery would just bounce back into the same "
            f"failure on the next scan. got: {result['status']}"
        )
        assert result.get("pr_failed_reason") == "conflict_failed", (
            "non-recovery must leave pr_failed_reason intact for /today display"
        )
        assert result.get("conflict_resolution_attempts") == 2, (
            "non-recovery must not reset attempts — counter only resets when "
            "the ticket actually moves out of pr_failed"
        )

    def test_conflict_failed_now_mergeable_recovers_and_resets(self, fake_config):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[{"repo": "r", "id": 1, "branch": "b", "url": "http://u/1"}],
            pr_failed_reason="conflict_failed",
            conflict_resolution_attempts=2,
            last_conflict_error="merge boom",
        )
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "mergeable": "MERGEABLE", "approvers": [],
        }
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert result["status"] == "in_review", (
            "PR conflict has been resolved upstream (mergeable=MERGEABLE); "
            f"recover to in_review. got: {result['status']}"
        )
        assert result.get("conflict_resolution_attempts") == 0, (
            "recovery must reset conflict_resolution_attempts so the ticket "
            "gets a fresh budget if a future conflict re-occurs"
        )
        assert "last_conflict_error" not in result, (
            "recovery must clear last_conflict_error — the cause is gone"
        )
        assert "pr_failed_reason" not in result

    def test_non_conflict_failure_recovers_even_if_conflicting(self, fake_config):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[{"repo": "r", "id": 1, "branch": "b", "url": "http://u/1"}],
            pr_failed_reason="pr_rejected",
            conflict_resolution_attempts=0,
        )
        mock_platform = MagicMock()
        mock_platform.get_pr_info.return_value = {
            "state": "OPEN", "mergeable": "CONFLICTING", "approvers": [],
        }
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert result["status"] == "in_review", (
            "the still-CONFLICTING guard must only apply to conflict_failed "
            "tickets; a pr_rejected→reopened ticket must still recover even "
            f"if mergeable=CONFLICTING. got: {result['status']}"
        )

    def test_mixed_one_conflicting_one_healthy_stays_pr_failed(self, fake_config, tmp_state):
        ts = make_ticket_state(
            status="pr_failed",
            prs=[
                {"repo": "r1", "id": 1, "branch": "b", "url": "http://u/1"},
                {"repo": "r2", "id": 2, "branch": "b", "url": "http://u/2"},
            ],
            pr_failed_reason="conflict_failed",
            conflict_resolution_attempts=2,
        )
        _own_prs_seen(ts["prs"], base_sync_attempts=2)
        mock_platform = MagicMock()
        def info(repo, pr_id):
            return {
                "state": "OPEN",
                "mergeable": "CONFLICTING" if pr_id == 1 else "MERGEABLE",
                "approvers": [],
            }
        mock_platform.get_pr_info.side_effect = info
        with patch("features.tickets.make_platform", return_value=mock_platform), \
             patch("features.tickets.log"):
            result = tickets._recheck_pr_failed(fake_config, self._ticket(), ts, "http://b")
        assert result["status"] == "pr_failed", (
            "observed live on astroco 2026-07-07 (DSC-127): recovering on 'any "
            "healthy open PR' resets the attempts counter while the conflicted "
            "PR is unchanged, so the ticket bounces in_review ↔ pr_failed every "
            "scan; stay parked until NO open PR is conflicting. "
            f"got: {result['status']}"
        )
        assert result.get("conflict_resolution_attempts") == 2


class TestResolveStatusInvalidEntry:
    """The pr_created state was removed in 31e69ac (collapsed into in_review),
    but a stale status_map entry mapping an external status to 'pr_created'
    crashed the per-ticket scan loop with ValueError. _resolve_status must
    validate the mapped value against TicketStatus and treat invalid entries
    as unmapped (with a one-time log) so a stale config doesn't take down
    ticket processing."""

    def test_invalid_mapped_returns_none(self):
        config = {"job": {"ticket_system": "jira"}, "jira": {"status_map": {"Foo": "pr_created"}}}
        with patch("features.tickets.log"):
            tickets._logged_invalid_status_map.clear()
            assert tickets._resolve_status(config, "Foo") is None

    def test_invalid_mapped_logs_once_per_unique_entry(self):
        config = {"job": {"ticket_system": "jira"}, "jira": {"status_map": {"Foo": "pr_created"}}}
        tickets._logged_invalid_status_map.clear()
        with patch("features.tickets.log") as mock_log:
            tickets._resolve_status(config, "Foo")
            tickets._resolve_status(config, "Foo")
            tickets._resolve_status(config, "Foo")
        emit_calls = [c for c in mock_log.emit.call_args_list if c.args[0] == "invalid_status_map_entry"]
        assert len(emit_calls) == 1, (
            "must log once per unique (system, external, mapped) triple to "
            f"avoid spamming the event feed on every scan. got: {len(emit_calls)}"
        )

    def test_valid_mapped_still_works(self):
        config = {"job": {"ticket_system": "jira"}, "jira": {"status_map": {"In Progress": "planning"}}}
        assert tickets._resolve_status(config, "In Progress") == "planning"


class TestClipText:
    def test_short_text_is_returned_whole(self):
        assert tickets.clip_text("  a bug  ", 100) == ("a bug", 5)

    def test_long_text_is_cut_and_reports_the_full_length(self):
        clipped, full = tickets.clip_text("x" * 50, 10)
        assert clipped == "x" * 10 + " …"
        assert full == 50


class TestIsIssueComment:
    def test_yes_carries_the_reason_the_model_gave(self):
        with patch("features.tickets.run_haiku",
                   return_value="yes\nThe export button times out after the merge."):
            verdict = tickets._is_issue_comment("still broken", "Export CSV", [])
        assert verdict == {"issue": True,
                           "reason": "The export button times out after the merge."}

    def test_no_carries_no_reason(self):
        with patch("features.tickets.run_haiku", return_value="no"):
            assert tickets._is_issue_comment("looks good", "Export CSV", []) == {
                "issue": False, "reason": ""}

    def test_a_yes_without_a_reason_still_counts(self):
        with patch("features.tickets.run_haiku", return_value="yes"):
            assert tickets._is_issue_comment("broken", "Export CSV", []) == {
                "issue": True, "reason": ""}

    def test_an_empty_body_is_not_an_issue(self):
        assert tickets._is_issue_comment("", "Export CSV", []) == {
            "issue": False, "reason": ""}


class TestIssueDetectedEvent:
    """The event a bug report writes has to carry enough for the ticket
    timeline to say which comment triggered the fix pass and what it said."""

    COMMENT = {
        "id": "17285",
        "author_name": "Sam Reviewer",
        "body": "The export button times out on staging after the merge.",
        "created_at": "2026-09-01T18:20:00+00:00",
        "updated_at": "2026-09-01T18:20:00+00:00",
    }

    def _run(self, fake_config, comment, reason="The export times out on staging."):
        ts = {"slug": "DEV-1-export", "status": "in_review"}
        ticket = make_ticket(key="DEV-1", summary="Export report to CSV")
        detection = {"new": [comment], "edited": [], "deleted": [], "unchanged_count": 0}
        emitted = []
        with patch("features.tickets.get_repos", return_value=[{"name": "repo"}]), \
             patch("features.tickets._fetch_ticket_comments", return_value=[comment]), \
             patch("features.tickets.comments.fetch_and_detect_comments", return_value=detection), \
             patch("features.tickets.comments.mark_comment_processing"), \
             patch("features.tickets.comments.mark_comment_processed"), \
             patch("features.tickets._is_issue_comment",
                   return_value={"issue": True, "reason": reason}), \
             patch("features.tickets._ensure_worktree", return_value={"ok": True}), \
             patch("features.tickets._enqueue_stage"), \
             patch("features.tickets.log.emit",
                   side_effect=lambda *a, **k: emitted.append((a, k))):
            tickets._process_ticket_comments(fake_config, "DEV-1", ts, ticket,
                                             "http://localhost:8000", "test")
        return [e for e in emitted if e[0][0] == "ticket_issue_detected"]

    def test_meta_names_the_comment_its_author_and_the_stage_it_starts(self, fake_config):
        events = self._run(fake_config, dict(self.COMMENT))
        assert len(events) == 1
        args, kwargs = events[0]
        meta = kwargs["meta"]
        assert meta["comment_id"] == "17285"
        assert meta["comment_author"] == "Sam Reviewer"
        assert meta["comment_created_at"] == "2026-09-01T18:20:00+00:00"
        assert meta["comment_change"] == "new"
        assert meta["comment_excerpt"] == self.COMMENT["body"]
        assert meta["comment_chars"] == len(self.COMMENT["body"])
        assert meta["issue_reason"] == "The export times out on staging."
        assert meta["ticket_summary"] == "Export report to CSV"
        assert meta["triggers"] == "fix_reported_bug"
        assert args[1].endswith("The export times out on staging.")

    def test_a_long_comment_is_cut_and_the_full_length_is_kept(self, fake_config):
        comment = dict(self.COMMENT, body="y" * 5000)
        meta = self._run(fake_config, comment)[0][1]["meta"]
        assert meta["comment_chars"] == 5000
        assert meta["comment_excerpt"] == "y" * tickets.ISSUE_COMMENT_EXCERPT_CHARS + " …"
        assert meta["comment_excerpt_chars"] == tickets.ISSUE_COMMENT_EXCERPT_CHARS + 2

    def test_an_edited_comment_is_marked_as_edited(self, fake_config):
        comment = dict(self.COMMENT, previously_at="2026-09-01T17:00:00+00:00")
        meta = self._run(fake_config, comment)[0][1]["meta"]
        assert meta["comment_change"] == "edited"

    def test_without_a_reason_the_summary_falls_back_to_the_comment(self, fake_config):
        events = self._run(fake_config, dict(self.COMMENT), reason="")
        assert events[0][0][1].endswith(self.COMMENT["body"])


