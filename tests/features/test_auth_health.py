"""Tests for services.auth_health — the sign-in panel and its one task per
outage."""
import asyncio
import subprocess
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest

import core.db as db
import core.log as log
import core.state as state
import core.upwork_client as upwork_client
from features import billcom, direct_inbox, upwork_inbox
from features.platforms import GitHubPlatform
from services import auth_health, work_peers, work_store

NOW = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _clean(fresh_db, tmp_path):
    state.init(tmp_path)
    state._default_instance_key = "personal"
    state._instance_key_cv.set("personal")
    log.init(tmp_path, "personal")


def _row(integration, instance_key="personal"):
    return db.query_one("SELECT * FROM auth_health WHERE instance_key = ?"
                        " AND integration = ?", (instance_key, integration))


def _item(item_id):
    return db.query_one("SELECT * FROM work_items WHERE id = ?", (item_id,))


def _proposals():
    return db.query_all("SELECT * FROM work_items WHERE state = 'proposed'")


def test_an_expired_login_opens_one_task_for_the_whole_outage():
    first = auth_health.record_broken("gvoice", "exited 2", "personal", NOW)
    assert first is not None
    item = _item(first)
    assert item["state"] == work_store.PROPOSED_STATE
    assert item["objective"] == "Sign in to Google Voice again on personal"
    assert "gvoice-login config/personal.toml" in item["launch_brief"]
    for minutes in (30, 60, 90):
        assert auth_health.record_broken("gvoice", "exited 2", "personal",
                                         NOW + timedelta(minutes=minutes)) is None
    assert [r["id"] for r in _proposals()] == [first]
    row = _row("gvoice")
    assert row["state"] == auth_health.BROKEN
    assert row["work_item_id"] == first
    assert row["broken_since"] == NOW.isoformat()


def test_a_declined_task_does_not_reopen_while_the_login_stays_broken():
    first = auth_health.record_broken("gmail", "OAuth session expired", "personal", NOW)
    with db.tx() as c:
        c.execute("UPDATE work_items SET state = 'canceled', stop_reason = ? WHERE id = ?",
                  (work_store.DECLINED_REASON, first))
    assert auth_health.record_broken("gmail", "OAuth session expired", "personal",
                                     NOW + timedelta(hours=1)) is None
    assert _row("gmail")["work_item_id"] == first


def test_a_working_login_closes_the_task_and_the_next_outage_opens_a_new_one():
    first = auth_health.record_broken("billcom", "401", "souvarklabs", NOW)
    auth_health.record_ok("billcom", "souvarklabs", NOW + timedelta(hours=1))
    item = _item(first)
    assert item["state"] == work_store.CANCELED_STATE
    assert item["stop_reason"] == auth_health.RECOVERED_REASON
    row = _row("billcom", "souvarklabs")
    assert row["state"] == auth_health.OK
    assert row["work_item_id"] is None
    assert row["broken_since"] is None
    second = auth_health.record_broken("billcom", "401", "souvarklabs", NOW + timedelta(hours=2))
    assert second is not None and second != first


def test_an_approved_task_stays_open_when_the_login_recovers():
    first = auth_health.record_broken("gh", "exit 4", "souvarklabs", NOW)
    assert work_store.claim_proposal(first)
    auth_health.record_ok("gh", "souvarklabs", NOW + timedelta(minutes=5))
    assert _item(first)["state"] == "agent_working"
    assert _row("gh", "souvarklabs")["state"] == auth_health.OK


def test_a_kind_with_a_grace_period_waits_before_it_opens_the_task():
    assert auth_health.record_broken("peer:peerhost", "timeout", "personal", NOW) is None
    assert auth_health.record_broken("peer:peerhost", "timeout", "personal",
                                      NOW + timedelta(minutes=10)) is None
    opened = auth_health.record_broken("peer:peerhost", "timeout", "personal",
                                       NOW + timedelta(minutes=15))
    assert opened is not None
    assert _item(opened)["objective"] == "Reconnect the peerhost link on personal"


def test_a_recovery_inside_the_grace_period_opens_no_task():
    auth_health.record_broken("upwork", "logged out", "personal", NOW)
    auth_health.record_ok("upwork", "personal", NOW + timedelta(minutes=5))
    auth_health.record_broken("upwork", "logged out", "personal", NOW + timedelta(minutes=20))
    assert auth_health.record_broken("upwork", "logged out", "personal",
                                     NOW + timedelta(minutes=40)) is None
    assert _proposals() == []


def test_the_panel_lists_broken_rows_first_with_their_fix():
    auth_health.record_ok("gmail", "personal", NOW)
    auth_health.record_broken("gvoice", "exited 2", "personal", NOW)
    auth_health.record_ok("billcom", "souvarklabs", NOW)
    rows = auth_health.rows()
    assert [(r["instance_key"], r["integration"]) for r in rows] == [
        ("personal", "gvoice"), ("personal", "gmail"), ("souvarklabs", "billcom")]
    assert rows[0]["state"] == "broken" and "gvoice-login" in rows[0]["fix"]
    assert rows[1]["state"] == "ok" and rows[1]["fix"] == ""


def test_gvoice_signed_out_reports_broken_and_a_read_reports_ok():
    config = {"direct_inbox": {}}
    out = SimpleNamespace(returncode=2, stderr="signed out", stdout="")
    with patch.object(subprocess, "run", return_value=out):
        direct_inbox._gvoice(config, "personal")
    assert _row("gvoice")["state"] == "broken"
    good = SimpleNamespace(returncode=0, stderr="", stdout='{"messages": []}')
    with patch.object(subprocess, "run", return_value=good):
        direct_inbox._gvoice(config, "personal")
    assert _row("gvoice")["state"] == "ok"


def test_gvoice_timeout_is_not_a_sign_in_failure():
    out = SimpleNamespace(returncode=1, stderr="page.goto: Timeout", stdout="")
    with patch.object(subprocess, "run", return_value=out), \
            patch.object(direct_inbox, "_signed_out", return_value=False):
        direct_inbox._gvoice({"direct_inbox": {}}, "personal")
    assert _row("gvoice") is None


def test_gmail_tool_error_in_the_answer_reports_broken_not_ok():
    config = {"llm": {"provider": "claude"}, "direct_inbox": {}}
    answer = '{"gmail_error": "Gmail connector is not connected", "threads": []}'
    with patch.object(direct_inbox, "run_agentic", return_value=answer):
        conversations, error = direct_inbox.read_emails(config, "personal", NOW)
    assert conversations == [] and "not connected" in error
    assert _row("gmail")["state"] == "broken"


def test_gmail_oauth_failure_reports_broken():
    config = {"llm": {"provider": "claude"}, "direct_inbox": {}}
    with patch.object(direct_inbox, "run_agentic", return_value=None), \
            patch.object(direct_inbox, "consume_last_error",
                         return_value="Failed to authenticate: OAuth session expired"):
        direct_inbox.read_emails(config, "personal", NOW)
    assert _row("gmail")["state"] == "broken"


def test_gh_auth_exit_reports_broken_per_account():
    platform = GitHubPlatform({"github": {"repo": "o/r", "account": "acct"},
                               "workspace": {}})
    bad = subprocess.CompletedProcess(["gh"], 4, "", "To get started with GitHub CLI, please run:  gh auth login")
    with patch.object(platform, "_gh_env", return_value=None), \
            patch.object(subprocess, "run", return_value=bad):
        platform._run_gh(["pr", "checks"])
    assert _row("gh:acct")["state"] == "broken"
    good = subprocess.CompletedProcess(["gh"], 0, "[]", "")
    with patch.object(platform, "_gh_env", return_value=None), \
            patch.object(subprocess, "run", return_value=good):
        platform._run_gh(["pr", "checks"])
    assert _row("gh:acct")["state"] == "ok"


def test_gh_other_failure_is_not_a_sign_in_failure():
    platform = GitHubPlatform({"github": {"repo": "o/r"}, "workspace": {}})
    bad = subprocess.CompletedProcess(["gh"], 1, "", "no pull requests found")
    with patch.object(platform, "_gh_env", return_value=None), \
            patch.object(subprocess, "run", return_value=bad):
        platform._run_gh(["pr", "view"])
    assert _row("gh") is None


def test_upwork_auth_error_reports_broken_and_skips_the_reader_alert():
    config = {"features": {"upwork": True}, "upwork": {"unreachable_scans": 1}}
    with patch.object(upwork_inbox, "_fetch_rooms",
                      side_effect=upwork_client.UpworkAuthError("logged out")), \
            patch.object(upwork_inbox, "_raise_alert") as alert:
        upwork_inbox.check(config, instance_key="personal", now=NOW)
    assert _row("upwork")["state"] == "broken"
    alert.assert_not_called()


def test_billcom_retries_a_401_on_a_fresh_login_before_it_reports():
    calls = []

    def handler(request):
        calls.append(request.url.path)
        if request.url.path.endswith("/login"):
            return httpx.Response(200, json={"sessionId": f"s{len(calls)}"})
        if len([c for c in calls if c.endswith("/invoices")]) == 1:
            return httpx.Response(401)
        return httpx.Response(200, json=[])

    transport = httpx.MockTransport(handler)

    def aclient(provider, **kwargs):
        return httpx.AsyncClient(transport=transport, **kwargs)

    billcom._session_id = "stale"
    billcom._session_ts = 10 ** 12
    with patch.object(billcom.external_log, "aclient", side_effect=aclient):
        assert asyncio.run(billcom.list_invoices()) == []
    assert _row("billcom")["state"] == "ok"
    billcom._session_id = None


def test_billcom_refused_login_reports_broken():
    transport = httpx.MockTransport(lambda request: httpx.Response(400, json={"error": "bad"}))

    def aclient(provider, **kwargs):
        return httpx.AsyncClient(transport=transport, **kwargs)

    billcom._session_id = None
    with patch.object(billcom.external_log, "aclient", side_effect=aclient):
        with pytest.raises(httpx.HTTPStatusError):
            asyncio.run(billcom.list_invoices())
    assert _row("billcom")["state"] == "broken"


def test_peer_failure_and_answer_update_the_link_row():
    with patch.object(work_peers, "resolve", return_value=("http://peer/api/work/x", "")), \
            patch.object(httpx.AsyncClient, "get", side_effect=httpx.ConnectError("refused")):
        status, _ = asyncio.run(work_peers.request("peerhost", "GET", "api/work/x"))
    assert status == 502
    assert _row("peer:peerhost")["state"] == "broken"
    with patch.object(work_peers, "resolve", return_value=("http://peer/api/work/x", "")), \
            patch.object(httpx.AsyncClient, "get", return_value=httpx.Response(200, json={})):
        status, _ = asyncio.run(work_peers.request("peerhost", "GET", "api/work/x"))
    assert status == 200
    assert _row("peer:peerhost")["state"] == "ok"


def test_a_failed_health_write_never_reaches_the_caller():
    with patch.object(auth_health.db, "tx", side_effect=RuntimeError("db not initialized")):
        assert auth_health.record_broken("gh", "exit 4", "personal", NOW) is None
        auth_health.record_ok("gh", "personal", NOW)
    assert _row("gh") is None


def _upwork_scan(when, rooms_error=None, stories_error=None):
    config = {"features": {"upwork": True}, "upwork": {"unreachable_scans": 1}}
    room = {"roomId": "r1", "recentTimestamp": int(when.timestamp() * 1000)}
    rooms = (patch.object(upwork_client, "rooms", side_effect=rooms_error) if rooms_error
             else patch.object(upwork_client, "rooms", return_value={"rooms": [room]}))
    stories = patch.object(upwork_client, "stories", side_effect=stories_error
                           or upwork_client.UpworkAuthError("logged out"))
    with rooms, stories, patch.object(upwork_inbox, "run_haiku"):
        return upwork_inbox.check(config, instance_key="personal", now=when)


def test_upwork_story_auth_failures_keep_the_outage_open_until_the_task():
    for minutes in (0, 20, 40):
        _upwork_scan(NOW + timedelta(minutes=minutes))
    row = _row("upwork")
    assert row["state"] == "broken"
    assert row["broken_since"] == NOW.isoformat()
    assert row["work_item_id"] is not None
    assert len(_proposals()) == 1


def test_a_mixed_upwork_outage_opens_one_task():
    auth = upwork_client.UpworkAuthError("logged out")
    other = RuntimeError("connect ECONNREFUSED")
    for minutes, error in ((0, auth), (10, other), (20, other), (40, auth), (50, other)):
        _upwork_scan(NOW + timedelta(minutes=minutes), rooms_error=error)
    assert len(_proposals()) == 1


def test_peer_5xx_is_a_broken_link():
    with patch.object(work_peers, "resolve", return_value=("http://peer/api/work/x", "")), \
            patch.object(httpx.AsyncClient, "get",
                         return_value=httpx.Response(502, json={"error": "bad gateway"})):
        asyncio.run(work_peers.request("peerhost", "GET", "api/work/x"))
    assert _row("peer:peerhost")["state"] == "broken"


def test_a_recovery_right_after_an_ok_write_still_closes_the_task():
    auth_health.record_ok("gh", "personal", NOW)
    item_id = auth_health.record_broken("gh", "exit 4", "personal", NOW + timedelta(seconds=1))
    auth_health.record_ok("gh", "personal", NOW + timedelta(seconds=2))
    assert _row("gh")["state"] == "ok"
    assert _item(item_id)["state"] == work_store.CANCELED_STATE


def test_an_auth_outage_that_turns_into_connection_errors_still_opens_its_task():
    _upwork_scan(NOW, rooms_error=upwork_client.UpworkAuthError("logged out"))
    for minutes in (10, 20, 30, 40):
        _upwork_scan(NOW + timedelta(minutes=minutes),
                     rooms_error=RuntimeError("connect ECONNREFUSED"))
    assert len(_proposals()) == 1
    assert _row("upwork")["work_item_id"] == _proposals()[0]["id"]


def test_a_reader_task_opened_first_is_adopted_by_the_sign_in_row():
    for minutes in (0, 10):
        _upwork_scan(NOW + timedelta(minutes=minutes),
                     rooms_error=RuntimeError("connect ECONNREFUSED"))
    reader = _proposals()
    assert len(reader) == 1
    for minutes in (20, 40, 60):
        _upwork_scan(NOW + timedelta(minutes=minutes),
                     rooms_error=upwork_client.UpworkAuthError("logged out"))
    assert [r["id"] for r in _proposals()] == [reader[0]["id"]]
    assert _row("upwork")["work_item_id"] == reader[0]["id"]


def test_a_reader_task_left_open_by_an_ended_outage_is_adopted():
    _upwork_scan(NOW, rooms_error=RuntimeError("connect ECONNREFUSED"))
    reader = _proposals()
    assert len(reader) == 1
    with patch.object(upwork_client, "rooms", return_value={"rooms": []}), \
            patch.object(upwork_inbox, "run_haiku"):
        upwork_inbox.check({"features": {"upwork": True}, "upwork": {"unreachable_scans": 1}},
                           instance_key="personal", now=NOW + timedelta(minutes=10))
    for minutes in (20, 30, 40, 50):
        _upwork_scan(NOW + timedelta(minutes=minutes),
                     rooms_error=upwork_client.UpworkAuthError("logged out"))
    assert [r["id"] for r in _proposals()] == [reader[0]["id"]]
    assert _row("upwork")["work_item_id"] == reader[0]["id"]
