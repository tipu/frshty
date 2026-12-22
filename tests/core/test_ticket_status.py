import pytest

from core.ticket_status import TicketStatus, can_transition, transition, _ALLOWED


class TestTransitionValid:
    def test_new_to_planning(self):
        assert transition("new", "planning") == "planning"

    def test_planning_to_reviewing(self):
        assert transition("planning", "reviewing") == "reviewing"

    def test_reviewing_to_pr_ready(self):
        assert transition("reviewing", "pr_ready") == "pr_ready"

    def test_reviewing_to_planning(self):
        assert transition("reviewing", "planning") == "planning"

    def test_pr_ready_to_in_review(self):
        assert transition("pr_ready", "in_review") == "in_review"

    def test_pr_ready_to_pr_failed(self):
        assert transition("pr_ready", "pr_failed") == "pr_failed"

    def test_pr_ready_to_merged(self):
        assert transition("pr_ready", "merged") == "merged"

    def test_in_review_to_merged(self):
        assert transition("in_review", "merged") == "merged"

    def test_in_review_to_proving(self):
        assert transition("in_review", "proving") == "proving"

    def test_in_review_self_loop(self):
        assert transition("in_review", "in_review") == "in_review"

    def test_in_review_to_pr_failed(self):
        assert transition("in_review", "pr_failed") == "pr_failed"

    def test_pr_failed_to_pr_ready(self):
        assert transition("pr_failed", "pr_ready") == "pr_ready"

    def test_pr_failed_to_in_review(self):
        assert transition("pr_failed", "in_review") == "in_review"


class TestTransitionDone:
    @pytest.mark.parametrize("status", [s.value for s in TicketStatus])
    def test_done_reachable_from_any(self, status):
        assert transition(status, "done") == "done"


class TestTransitionIllegal:
    @pytest.mark.parametrize("current,target", [
        ("new", "reviewing"),
        ("new", "pr_ready"),
        ("planning", "pr_ready"),
        ("planning", "merged"),
        ("merged", "planning"),
        ("epic", "planning"),  # epics are terminal — can only reach done
        ("epic", "reviewing"),
    ])
    def test_illegal_raises(self, current, target):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition(current, target)


class TestSelfTransition:
    """A transition to the status you're already at must be a no-op, not a raise.

    The task registry's on_entry_status fires every time a task is claimed,
    so e.g. start_planning on a ticket already at 'planning' (from a prior
    failed run) would otherwise raise and block every retry.
    """

    @pytest.mark.parametrize("status", [s.value for s in TicketStatus])
    def test_self_transition_is_legal(self, status):
        assert transition(status, status) == status


class TestTransitionLegalized:
    @pytest.mark.parametrize("current,target", [
        ("pr_ready", "reviewing"), # rewind to re-review before opening PR
        ("pr_failed", "merged"),   # manual match-state
        ("merged", "new"),         # requeue
        ("done", "new"),           # revive on upstream reopen
        ("done", "pr_ready"),      # revive with slug
        ("done", "in_review"),     # revive with PRs
        ("new", "merged"),         # pre-merged short-circuit (existing PRs)
        ("new", "epic"),           # issue_type=Epic detected at discovery time
    ])
    def test_now_legal(self, current, target):
        assert transition(current, target) == target


class TestTransitionInvalidEnum:
    def test_invalid_current(self):
        with pytest.raises(ValueError):
            transition("nonexistent", "planning")

    def test_invalid_target(self):
        with pytest.raises(ValueError):
            transition("new", "nonexistent")


class TestAllowedGraph:
    def test_merged_proceeds_to_validation_or_recovers(self):
        assert _ALLOWED[TicketStatus.merged] == {TicketStatus.validation, TicketStatus.new}

    def test_validation_finishes_or_recovers(self):
        assert _ALLOWED[TicketStatus.validation] == {TicketStatus.done, TicketStatus.new}

    def test_pending_approval_approve_or_reject(self):
        assert _ALLOWED[TicketStatus.pending_approval] == {TicketStatus.new, TicketStatus.done}

    def test_done_revivals(self):
        assert _ALLOWED[TicketStatus.done] == {TicketStatus.new, TicketStatus.pr_ready, TicketStatus.testing, TicketStatus.proving, TicketStatus.in_review}

    def test_all_states_have_entries(self):
        for s in TicketStatus:
            assert s in _ALLOWED


class TestTestingState:
    """New tests state inserted between reviewing and pr_ready.

    Acceptance criteria 1-2, 9 from docs/technical-plan.md.
    """

    def test_testing_status_in_enum(self):
        assert TicketStatus.testing.value == "testing"

    def test_tests_failed_status_in_enum(self):
        assert TicketStatus.tests_failed.value == "tests_failed"

    def test_reviewing_to_testing(self):
        assert transition("reviewing", "testing") == "testing"

    def test_reviewing_to_pr_ready_still_legal_for_backward_compat(self):
        """Pre-feature in-flight tickets and manual operator overrides need
        this edge preserved."""
        assert transition("reviewing", "pr_ready") == "pr_ready"

    def test_testing_to_pr_ready(self):
        assert transition("testing", "pr_ready") == "pr_ready"

    def test_testing_to_tests_failed(self):
        assert transition("testing", "tests_failed") == "tests_failed"

    def test_testing_to_reviewing_for_regress(self):
        """Manual operator path: send back to reviewing if the test plan
        revealed a real design issue."""
        assert transition("testing", "reviewing") == "reviewing"

    def test_tests_failed_to_testing_retry(self):
        assert transition("tests_failed", "testing") == "testing"

    def test_tests_failed_to_reviewing(self):
        assert transition("tests_failed", "reviewing") == "reviewing"

    def test_tests_failed_to_pr_ready_force_through(self):
        """Operator decision: ship without tests."""
        assert transition("tests_failed", "pr_ready") == "pr_ready"

    def test_tests_failed_to_done(self):
        assert transition("tests_failed", "done") == "done"

    def test_pr_ready_to_testing_manual_recycle(self):
        """Operator can send a ready ticket back through tests."""
        assert transition("pr_ready", "testing") == "testing"

    def test_done_to_testing_for_revival(self):
        """Mirrors existing `done → pr_ready` revival edge."""
        assert transition("done", "testing") == "testing"

    def test_illegal_testing_to_planning(self):
        """testing only routes to pr_ready, tests_failed, reviewing —
        never directly back to planning."""
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("testing", "planning")

    def test_illegal_planning_to_testing(self):
        """planning still only flows to reviewing."""
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("planning", "testing")

    def test_illegal_new_to_testing(self):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("new", "testing")


class TestProvingState:
    """New proving state inserted between testing and pr_ready when a
    PROOF.md exists at workspace.root. AC 11."""

    def test_proving_status_in_enum(self):
        assert TicketStatus.proving.value == "proving"

    def test_testing_to_proving(self):
        assert transition("testing", "proving") == "proving"

    def test_testing_to_pr_ready_still_legal_for_skip_path(self):
        """When PROOF.md is absent, enter_proving routes testing → pr_ready
        directly without entering the proving state."""
        assert transition("testing", "pr_ready") == "pr_ready"

    def test_proving_to_pr_ready(self):
        assert transition("proving", "pr_ready") == "pr_ready"

    def test_proving_to_testing_for_regress(self):
        """Operator path: send back to testing if proof reveals a real
        product issue."""
        assert transition("proving", "testing") == "testing"

    def test_proving_to_reviewing_for_regress(self):
        assert transition("proving", "reviewing") == "reviewing"

    def test_pr_ready_to_proving_manual_recycle(self):
        assert transition("pr_ready", "proving") == "proving"

    def test_done_to_proving_revival(self):
        assert transition("done", "proving") == "proving"

    def test_illegal_proving_to_planning(self):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("proving", "planning")

    def test_illegal_new_to_proving(self):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("new", "proving")

    def test_illegal_reviewing_to_proving(self):
        """Proving is only reached via testing (with a passing test run),
        never directly from reviewing."""
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("reviewing", "proving")


class TestBlockedResume:
    """A block is a pause, not a loss.

    `_release_gate_on_failure` parks a ticket in `blocked` from planning,
    reviewing, testing or proving so the per-repo gate clears. When `new` was
    the only exit, the operator's single recovery re-ran consensus planning,
    the flow doc, the tri-review and the test plan over work that was already
    on disk and already committed. DEV-743 stopped in `testing` because one
    generated test failed basedpyright; after that one line was fixed there was
    no legal way back to `testing`.

    A resume goes back to the stage the ticket was parked from and nowhere
    else, so it re-enters a pipeline whose own preconditions still run. Every
    other exit stays what it was: `new`, or `done`.
    """

    def test_blocked_resumes_every_status_it_can_be_entered_from(self):
        entries = sorted(src.value for src, dsts in _ALLOWED.items()
                         if TicketStatus.blocked in dsts)
        assert entries
        for status in entries:
            assert transition("blocked", status, blocked_from=status) == status

    def test_blocked_still_restarts_at_new_without_a_recorded_stage(self):
        assert transition("blocked", "new") == "new"

    def test_resume_needs_a_recorded_stage(self):
        """A ticket that was never parked by a failing stage — an upstream
        status_map may name `blocked` directly — has no stage to go back to,
        so `new` stays its only exit."""
        for status in ("planning", "reviewing", "testing", "proving"):
            with pytest.raises(ValueError, match="Illegal transition"):
                transition("blocked", status)

    def test_resume_cannot_pick_a_different_stage(self):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("blocked", "proving", blocked_from="planning")

    def test_can_transition_agrees_with_transition(self):
        assert can_transition("blocked", "testing", blocked_from="testing")
        assert not can_transition("blocked", "testing")
        assert not can_transition("blocked", "testing", blocked_from="planning")

    def test_blocked_goes_to_pr_ready_where_its_parked_stage_could(self):
        """LSC-34 timed out in `proving` after its proof was written. The
        operator could move a `proving` ticket to `pr_ready`, so the block
        that parked it does not take that move away."""
        for stage in ("reviewing", "testing", "proving"):
            assert transition("blocked", "pr_ready", blocked_from=stage,
                              operator=True) == "pr_ready"

    def test_only_the_operator_moves_blocked_to_pr_ready(self):
        """A task that finishes after the operator blocked the ticket must
        not carry it on to `pr_ready`."""
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("blocked", "pr_ready", blocked_from="proving")

    def test_blocked_cannot_skip_ahead_to_pr_ready(self):
        """Without a stage that may reach `pr_ready`, the block is not a
        shortcut past the gates."""
        for stage in (None, "planning", "pr_ready", "bogus"):
            with pytest.raises(ValueError, match="Illegal transition"):
                transition("blocked", "pr_ready", blocked_from=stage, operator=True)

    def test_blocked_cannot_skip_ahead_to_in_review(self):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("blocked", "in_review", blocked_from="in_review")

    def test_blocked_cannot_declare_itself_merged(self):
        with pytest.raises(ValueError, match="Illegal transition"):
            transition("blocked", "merged", blocked_from="merged")


# The graph the product is meant to have, written out here so the test does not
# read its answer from the code under test. Every status may also stay where it
# is and may always reach done; those two universal rules are applied below.
EXPECTED_EDGES = {
    "pending_approval": {"new", "done"},
    "new": {"planning", "researching", "merged", "epic"},
    "researching": {"done", "new"},
    "planning": {"reviewing", "blocked", "epic"},
    "reviewing": {"testing", "pr_ready", "planning", "blocked"},
    "testing": {"proving", "pr_ready", "tests_failed", "reviewing", "blocked"},
    "tests_failed": {"testing", "reviewing", "pr_ready", "done"},
    "proving": {"pr_ready", "testing", "reviewing", "blocked"},
    "pr_ready": {"testing", "proving", "reviewing", "in_review", "pr_failed", "merged"},
    "in_review": {"merged", "in_review", "pr_failed", "proving"},
    "merged": {"validation", "new"},
    "validation": {"done", "new"},
    "pr_failed": {"pr_ready", "in_review", "merged"},
    "done": {"new", "pr_ready", "testing", "proving", "in_review"},
    "epic": set(),
    "ignored": {"new"},
    "blocked": {"new", "planning", "reviewing", "testing", "proving", "pr_ready"},
}


class TestGraphDefinition:
    """The literal table above must stay in step with the shipped graph.

    Without this, an edge added to core/ticket_status.py and copied into the
    table would look reviewed when nobody reviewed it; without the literal
    table, TestFullMatrix would read its expectation out of the code it tests
    and pass for any graph at all.
    """

    def test_every_status_is_in_the_table(self):
        assert set(EXPECTED_EDGES) == {s.value for s in TicketStatus}

    def test_the_table_matches_the_shipped_graph(self):
        shipped = {src.value: {d.value for d in dsts} for src, dsts in _ALLOWED.items()}
        assert shipped == EXPECTED_EDGES

    def test_every_named_target_is_a_real_status(self):
        names = {s.value for s in TicketStatus}
        for src, dsts in EXPECTED_EDGES.items():
            assert dsts <= names, f"{src} names a status that does not exist: {dsts - names}"


class TestFullMatrix:
    """Parametrized over every (src, dst) pair, checked against EXPECTED_EDGES.

    A transition is legal iff dst == src, or dst == done, or dst is listed for
    src in the literal table. Adding or removing an edge in
    core/ticket_status.py fails TestGraphDefinition until the table is updated,
    which is what makes a graph change intentional.

    The table states which shapes of transition exist. A resume out of
    `blocked` also needs the stage the ticket was parked from, so these pairs
    are asked with that stage supplied; TestBlockedResume covers what happens
    when it is absent or names a different stage.
    """

    @pytest.mark.parametrize(
        "src,dst",
        [(s.value, d.value) for s in TicketStatus for d in TicketStatus],
    )
    def test_pair(self, src, dst):
        expected_legal = (
            dst == src
            or dst == "done"
            or dst in EXPECTED_EDGES[src]
        )
        blocked_from = dst if src == "blocked" else None
        operator = src == "blocked" and dst == "pr_ready"
        if operator:
            blocked_from = "proving"
        if expected_legal:
            assert transition(src, dst, blocked_from=blocked_from, operator=operator) == dst
        else:
            with pytest.raises(ValueError, match="Illegal transition"):
                transition(src, dst, blocked_from=blocked_from, operator=operator)
