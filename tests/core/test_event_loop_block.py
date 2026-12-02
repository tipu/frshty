"""A failure event that repeats LOOP_THRESHOLD times with the same text on one
ticket stops its source and files one board item, the way a job loop does.
The case mirrors a ticket whose merge the platform refused every scan because
the branch was behind its base: 2,280 ticket_merge_error events, each one a
merge call that could not succeed."""
import json
from unittest.mock import MagicMock, patch

import pytest

import core.blocked as blocked
import core.db as db
import core.log as log
import core.loops as loops
import core.state as state
from features import tickets
from services import work_store
from tests.conftest import make_ticket, make_ticket_state

N = loops.LOOP_THRESHOLD
KEY = "PROJ-1"
BEHIND = ('{"type": "error", "error": {"message": "1 failed merge check", "fields": '
          '{"merge_checks": ["At most 0 commits behind destination"]}}}')


@pytest.fixture()
def instance(fresh_db):
    state.init("t")
    token = state._instance_key_cv.set("t")
    yield
    state._instance_key_cv.reset(token)


@pytest.fixture()
def platform():
    p = MagicMock()
    p.merge_pr.return_value = {"error": BEHIND}
    p.get_pr_comments.return_value = []
    with patch("features.tickets.make_platform", return_value=p), \
         patch("features.ticket_pr.make_platform", return_value=p):
        yield p


def _events(event: str) -> list[dict]:
    rows = db.query_all("SELECT summary, meta FROM log_events WHERE event=? ORDER BY ts",
                        (event,))
    return [{"summary": r["summary"], "meta": json.loads(r["meta"])} for r in rows]


def _items() -> list[dict]:
    return db.query_all("SELECT id, objective, state, proposal_key FROM work_items"
                        " WHERE proposal_key LIKE 'event-loop:%'", ())


def _seed(**extra) -> None:
    ts = make_ticket_state(status="in_review", prs=[{"repo": "r", "id": 1, "url": "u"}], **extra)
    state.save_ticket(KEY, ts)
    state.save("own_prs", {"r/1": {"comments_read_ok": True}})


def _scan(config, force: bool = False) -> None:
    """One scan of the ticket: merge, then save what the merge left."""
    ts = tickets._merge(config, make_ticket(), state.load_ticket(KEY), "http://base", force=force)
    state.save_ticket(KEY, ts)


def test_a_repeated_merge_error_blocks_the_merge_and_files_one_item(instance, platform, fake_config):
    _seed()
    for _ in range(N):
        _scan(fake_config)
    assert platform.merge_pr.call_count == N
    [loop] = _events(loops.LOOP_EVENT)
    assert loop["meta"] == {"loop": "retry", "event": "ticket_merge_error", "ticket": KEY,
                            "count": N, "blocked": True}
    [item] = _items()
    assert item["state"] == work_store.PROPOSED_STATE
    assert item["proposal_key"] == f"event-loop:t:ticket_merge_error:{KEY}"
    assert f"ticket_merge_error on {KEY}" in item["objective"]
    assert _events(loops.LOOP_ITEM_FILE_ERROR) == []

    for _ in range(3):
        _scan(fake_config)
    assert platform.merge_pr.call_count == N, "a blocked merge calls the platform no more"
    assert len(_events("ticket_merge_blocked")) == 3
    assert len(_events("ticket_merge_error")) == N


def test_a_ticket_that_changes_every_scan_stays_blocked(instance, platform, fake_config):
    _seed()
    for _ in range(N):
        _scan(fake_config)
    for i in range(3):
        ts = state.load_ticket(KEY)
        ts["prs"][0]["poll_count"] = i + 1
        state.save_ticket(KEY, ts)
        _scan(fake_config)
    assert platform.merge_pr.call_count == N


def _lapse() -> None:
    db.execute("UPDATE blocked_attempts SET last_at='2000-01-01T00:00:00+00:00'")


def test_a_lapsed_block_that_fails_the_same_way_blocks_again(instance, platform, fake_config):
    _seed()
    for _ in range(N):
        _scan(fake_config)
    _lapse()
    _scan(fake_config)
    assert platform.merge_pr.call_count == N + 1, "the lapse buys one more try"
    assert len(_events("event_blocked_again")) == 1
    _scan(fake_config)
    assert platform.merge_pr.call_count == N + 1, "the same failure after the lapse blocks at once"
    assert len(_items()) == 1


def test_a_forced_merge_clears_the_block(instance, platform, fake_config):
    _seed()
    for _ in range(N):
        _scan(fake_config)
    platform.merge_pr.return_value = {"status": "merged"}
    _scan(fake_config, force=True)
    assert platform.merge_pr.call_count == N + 1
    assert blocked.find(KEY, blocked.EVENT_PREFIX + "ticket_merge_error") == []


def test_a_loop_that_returns_while_its_item_is_open_files_no_second_item(instance, platform,
                                                                         fake_config):
    _seed()
    for _ in range(N):
        _scan(fake_config)
    platform.merge_pr.return_value = {"error": "conflict"}
    _lapse()
    for _ in range(N):
        _scan(fake_config)
    assert platform.merge_pr.call_count == 2 * N
    assert len(_events(loops.LOOP_EVENT)) == 2
    assert len(_items()) == 1


def test_an_event_whose_source_reads_no_block_files_no_item(instance):
    for _ in range(N):
        log.emit("ticket_pr_comment_push_failed", "push refused", meta={"ticket": KEY})
    [loop] = _events(loops.LOOP_EVENT)
    assert loop["meta"]["blocked"] is False
    assert _items() == []
    assert db.query_all("SELECT 1 FROM blocked_attempts", ()) == []


def test_a_merged_sibling_pr_keeps_the_block_of_the_failing_pr(instance, platform, fake_config):
    ts = make_ticket_state(status="in_review", prs=[{"repo": "r", "id": 1, "url": "u"},
                                                     {"repo": "r", "id": 2, "url": "u2"}])
    state.save_ticket(KEY, ts)
    state.save("own_prs", {"r/1": {"comments_read_ok": True}, "r/2": {"comments_read_ok": True}})
    platform.merge_pr.side_effect = lambda repo, pr_id: (
        {"error": BEHIND} if pr_id == 1 else {"status": "merged"})
    for _ in range(N + 3):
        _scan(fake_config)
    assert platform.merge_pr.call_count == 2 * N
    assert len(_events("ticket_merge_blocked")) == 3
