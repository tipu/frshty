import json
import sys
import urllib.parse

import httpx
import pytest

import core.log as log
import core.slack_capture as slack_capture
import core.state as state
import web.slack_app as slack_app


TOKENS = {"vogaillabs": {"token": "xoxc-v", "cookie": "d=v, d-s=1"},
          "homundcorp": {"token": "xoxc-h", "cookie": "d=h"},
          "glepreaware": {"token": "xoxc-g", "cookie": "d=g"}}


@pytest.fixture()
def slack_int(tmp_path):
    folder = tmp_path / "slack_int"
    folder.mkdir()
    (folder / "tokens.json").write_text(json.dumps(TOKENS))
    return folder


@pytest.fixture()
def client(tmp_path, slack_int):
    state.init(tmp_path)
    state._default_instance_key = "test"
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
        "job": {"key": "test"}, "features": {"slack": True},
        "container": {"slack_int": str(slack_int)},
        "slack": {"workspaces": [{"workspace": "vogaillabs"}],
                  "client_workspaces": ["homundcorp", "missingco"]},
        "_state_dir": tmp_path, "_base_url": "http://localhost:8000",
    })
    return TestClient(frshty.app, raise_server_exceptions=False)


@pytest.fixture()
def calls(monkeypatch):
    seen = []
    replies = []

    def handler(req):
        seen.append(req)
        return httpx.Response(200, content=replies.pop(0) if replies else json.dumps({"ok": True}).encode())

    monkeypatch.setattr(slack_app, "_http", httpx.Client(transport=httpx.MockTransport(handler)))
    return seen, replies


def test_client_workspaces_join_every_slack_key():
    config = {"slack": {"workspace": "vogaillabs", "workspaces": [{"workspace": "homundcorp"}, {"workspace": "vogaillabs"}],
                        "client_workspaces": ["glepreaware"]}}
    assert slack_capture.client_workspaces(config) == ["vogaillabs", "homundcorp", "glepreaware"]


def test_workspaces_list_the_configured_ones_with_their_session(client):
    r = client.get("/api/slack-app/workspaces")
    assert r.json() == {"workspaces": [
        {"workspace": "vogaillabs", "signed_in": True},
        {"workspace": "homundcorp", "signed_in": True},
        {"workspace": "missingco", "signed_in": False},
    ]}


def test_a_method_outside_the_allowlist_never_reaches_slack(client, calls):
    seen, _ = calls
    r = client.post("/api/slack-app/vogaillabs/call/admin.users.remove", json={"user": "U1"})
    assert r.status_code == 403
    assert seen == []


def test_a_workspace_the_instance_does_not_name_is_refused(client, calls):
    seen, _ = calls
    r = client.post("/api/slack-app/glepreaware/call/auth.test", json={})
    assert r.status_code == 404
    assert r.json()["error"] == "not_signed_in"
    assert seen == []


def test_a_call_carries_the_captured_session(client, calls):
    seen, replies = calls
    replies.append(json.dumps({"ok": True, "channels": []}).encode())
    r = client.post("/api/slack-app/vogaillabs/call/conversations.history",
                    json={"channel": "C1", "limit": 50})
    assert r.json() == {"ok": True, "channels": []}
    req = seen[0]
    assert str(req.url) == "https://vogaillabs.slack.com/api/conversations.history"
    assert req.headers["Cookie"] == "d=v; d-s=1"
    body = urllib.parse.parse_qs(req.content.decode())
    assert body == {"channel": ["C1"], "limit": ["50"], "token": ["xoxc-v"]}


def test_an_object_parameter_is_sent_as_json(client, calls):
    seen, _ = calls
    client.post("/api/slack-app/homundcorp/call/users.profile.set",
                json={"profile": {"status_text": "lunch", "status_emoji": ":taco:"}})
    body = urllib.parse.parse_qs(seen[0].content.decode())
    assert json.loads(body["profile"][0]) == {"status_text": "lunch", "status_emoji": ":taco:"}


def test_a_failed_write_reaches_the_event_feed(client, calls, monkeypatch):
    _, replies = calls
    emitted = []
    monkeypatch.setattr(slack_app.log, "emit", lambda event, summary, **kw: emitted.append((event, summary)))
    replies.append(json.dumps({"ok": False, "error": "not_in_channel"}).encode())
    r = client.post("/api/slack-app/vogaillabs/call/reactions.add", json={"channel": "C1", "name": "eyes"})
    assert r.json() == {"ok": False, "error": "not_in_channel"}
    assert emitted == [("slack_app_error", "Slack reactions.add in vogaillabs failed: not_in_channel")]


def test_a_failed_read_is_returned_without_an_event(client, calls, monkeypatch):
    _, replies = calls
    emitted = []
    monkeypatch.setattr(slack_app.log, "emit", lambda event, summary, **kw: emitted.append(event))
    replies.append(json.dumps({"ok": False, "error": "channel_not_found"}).encode())
    r = client.post("/api/slack-app/vogaillabs/call/conversations.info", json={"channel": "C9"})
    assert r.json()["error"] == "channel_not_found"
    assert emitted == []


@pytest.mark.parametrize("url", ["https://attacker.test/x.png", "https://[::1/"])
def test_the_file_proxy_only_fetches_slack_files(client, calls, url):
    seen, _ = calls
    r = client.get("/api/slack-app/vogaillabs/file", params={"url": url})
    assert r.status_code == 400
    assert seen == []


def test_a_file_url_httpx_refuses_is_a_502(client, calls):
    r = client.get("/api/slack-app/vogaillabs/file", params={"url": "https://files.slack.com/\x01"})
    assert r.status_code == 502


def test_the_file_proxy_fetches_with_the_session(client, monkeypatch):
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(200, content=b"PNG", headers={"Content-Type": "image/png"})

    monkeypatch.setattr(slack_app, "_http", httpx.Client(transport=httpx.MockTransport(handler)))
    url = "https://files.slack.com/files-pri/T1-F1/a.png"
    r = client.get("/api/slack-app/vogaillabs/file", params={"url": url})
    assert r.status_code == 200
    assert r.content == b"PNG"
    assert r.headers["content-type"] == "image/png"
    assert r.headers["content-security-policy"].startswith("sandbox;")
    assert r.headers["x-content-type-options"] == "nosniff"
    assert seen[0].headers["Authorization"] == "Bearer xoxc-v"


def test_the_file_proxy_does_not_follow_a_redirect_off_slack(client, monkeypatch):
    seen = []

    def handler(req):
        seen.append(str(req.url))
        return httpx.Response(302, headers={"Location": "https://attacker.test/steal"})

    monkeypatch.setattr(slack_app, "_http", httpx.Client(transport=httpx.MockTransport(handler)))
    r = client.get("/api/slack-app/vogaillabs/file",
                   params={"url": "https://files.slack.com/files-pri/T1-F1/a.png"})
    assert r.status_code == 502
    assert seen == ["https://files.slack.com/files-pri/T1-F1/a.png"]


def test_the_threads_view_passes_the_allowlist(client, calls):
    seen, replies = calls
    replies.append(json.dumps({"ok": True, "threads": [], "has_more": False}).encode())
    r = client.post("/api/slack-app/vogaillabs/call/subscriptions.thread.getView", json={"limit": 25})
    assert r.json()["threads"] == []
    assert str(seen[0].url) == "https://vogaillabs.slack.com/api/subscriptions.thread.getView"


def test_user_search_asks_the_edge_api_with_the_session(client, calls):
    seen, replies = calls
    replies.append(json.dumps({"ok": True, "results": [{"id": "U1", "name": "pat"}]}).encode())
    r = client.post("/api/slack-app/vogaillabs/users/search", json={"team": "E123", "query": "pa"})
    assert r.json() == {"ok": True, "results": [{"id": "U1", "name": "pat"}]}
    req = seen[0]
    assert str(req.url) == "https://edgeapi.slack.com/cache/E123/users/search"
    assert req.headers["Cookie"] == "d=v; d-s=1"
    body = json.loads(req.content)
    assert body["token"] == "xoxc-v"
    assert body["query"] == "pa"


@pytest.mark.parametrize("team", ["", "../T1", "t123", "T1/x"])
def test_user_search_refuses_a_bad_team_id(client, calls, team):
    seen, _ = calls
    r = client.post("/api/slack-app/vogaillabs/users/search", json={"team": team, "query": "a"})
    assert r.status_code == 400
    assert seen == []


def test_user_search_for_an_unnamed_workspace_is_refused(client, calls):
    seen, _ = calls
    r = client.post("/api/slack-app/glepreaware/users/search", json={"team": "T1", "query": "a"})
    assert r.status_code == 404
    assert seen == []


def test_a_failed_user_search_reaches_the_event_feed(client, monkeypatch):
    emitted = []
    monkeypatch.setattr(slack_app.log, "emit", lambda event, summary, **kw: emitted.append(event))
    monkeypatch.setattr(slack_app, "_http", httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(500))))
    r = client.post("/api/slack-app/vogaillabs/users/search", json={"team": "T1", "query": "a"})
    assert r.status_code == 502
    assert emitted == ["slack_app_error"]
