"""The Slack client page: a thin proxy from the browser to the Slack Web API.

The browser never holds a Slack token. It names a workspace and a Web API
method, and this router calls that method with the session slack_int captured
for the workspace. Only the methods in METHODS pass, and only for the
workspaces core.slack_capture.client_workspaces names for the instance.
"""
import json
import re
import urllib.parse

import httpx
from fastapi import APIRouter
from fastapi.responses import JSONResponse, Response

import core.log as log
import core.slack_capture as slack_capture
from web.state import _config


router = APIRouter()

API_TIMEOUT = 30
FILE_TIMEOUT = 60

READ_METHODS = {
    "auth.test", "team.info", "client.userBoot", "client.counts", "users.conversations",
    "conversations.history", "conversations.replies", "conversations.info",
    "conversations.members", "users.info", "users.profile.get",
    "users.getPresence", "emoji.list", "search.messages", "bots.info",
    "subscriptions.thread.getView",
}
WRITE_METHODS = {
    "chat.postMessage", "chat.update", "chat.delete", "reactions.add",
    "reactions.remove", "conversations.mark", "conversations.open",
    "users.profile.set", "users.setPresence", "subscriptions.thread.mark",
}
METHODS = READ_METHODS | WRITE_METHODS

FILE_HOSTS = ("files.slack.com",)
EDGE_URL = "https://edgeapi.slack.com/cache/{team}/users/search"
TEAM_ID = re.compile(r"^[TE][A-Z0-9]+$")
SEARCH_COUNT = 25
FILE_REDIRECTS = 3

_http = httpx.Client(timeout=API_TIMEOUT, limits=httpx.Limits(max_connections=64, max_keepalive_connections=32))


def _session(workspace: str) -> dict | None:
    if workspace not in slack_capture.client_workspaces(_config):
        return None
    creds = slack_capture.tokens(_config).get(workspace)
    if not isinstance(creds, dict) or not creds.get("token"):
        return None
    return creds


def _cookie(creds: dict) -> str:
    return str(creds.get("cookie") or "").replace(", ", "; ")


def call(workspace: str, creds: dict, method: str, params: dict) -> dict:
    """One Slack Web API call with the captured session of a workspace."""
    body = {k: v if isinstance(v, str) else json.dumps(v) for k, v in params.items()
            if v is not None}
    body["token"] = creds["token"]
    resp = _http.post(f"https://{workspace}.slack.com/api/{method}", data=body,
                      headers={"Cookie": _cookie(creds)})
    return resp.json()


def _is_file_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlparse(url)
        return parsed.scheme == "https" and parsed.hostname in FILE_HOSTS
    except ValueError:
        return False


@router.get("/api/slack-app/workspaces")
def api_workspaces():
    held = slack_capture.tokens(_config)
    return {"workspaces": [{"workspace": name, "signed_in": bool((held.get(name) or {}).get("token"))}
                           for name in slack_capture.client_workspaces(_config)]}


@router.post("/api/slack-app/{workspace}/call/{method}")
def api_call(workspace: str, method: str, body: dict):
    if method not in METHODS:
        return JSONResponse({"ok": False, "error": f"method {method} is not allowed"}, status_code=403)
    creds = _session(workspace)
    if not creds:
        return JSONResponse({"ok": False, "error": "not_signed_in"}, status_code=404)
    try:
        result = call(workspace, creds, method, body or {})
    except (httpx.HTTPError, ValueError) as e:
        log.emit("slack_app_error", f"Slack {method} in {workspace} failed: {e}",
                 links={"detail": f"{_config['_base_url']}/slack/app"},
                 meta={"workspace": workspace, "method": method, "error": str(e)})
        return JSONResponse({"ok": False, "error": str(e)}, status_code=502)
    if method in WRITE_METHODS and not result.get("ok"):
        log.emit("slack_app_error", f"Slack {method} in {workspace} failed: {result.get('error')}",
                 links={"detail": f"{_config['_base_url']}/slack/app"},
                 meta={"workspace": workspace, "method": method, "error": result.get("error")})
    elif method == "chat.postMessage":
        log.emit("slack_app_sent", f"Sent in {workspace} {body.get('channel', '')}: "
                 f"{str(body.get('text', ''))[:80]}",
                 links={"detail": f"{_config['_base_url']}/slack/app"},
                 meta={"workspace": workspace, "channel": body.get("channel"),
                       "thread_ts": body.get("thread_ts"), "ts": result.get("ts")})
    return result


@router.post("/api/slack-app/{workspace}/users/search")
def api_users_search(workspace: str, body: dict):
    """People whose names match a query, from Slack's edge user search, for
    the @ suggestions in the composer."""
    team = str((body or {}).get("team") or "")
    if not TEAM_ID.match(team):
        return JSONResponse({"ok": False, "error": "bad team id"}, status_code=400)
    creds = _session(workspace)
    if not creds:
        return JSONResponse({"ok": False, "error": "not_signed_in"}, status_code=404)
    try:
        resp = _http.post(EDGE_URL.format(team=team), headers={"Cookie": _cookie(creds)}, json={
            "token": creds["token"], "query": str(body.get("query") or ""), "count": SEARCH_COUNT,
            "fuzz": 1, "filter": "NOT deactivated",
        })
        resp.raise_for_status()
        result = resp.json()
    except (httpx.HTTPError, ValueError) as e:
        log.emit("slack_app_error", f"Slack user search in {workspace} failed: {e}",
                 links={"detail": f"{_config['_base_url']}/slack/app"},
                 meta={"workspace": workspace, "error": str(e)})
        return JSONResponse({"ok": False, "error": str(e)}, status_code=502)
    return {"ok": True, "results": result.get("results") or []}


@router.get("/api/slack-app/{workspace}/file")
def api_file(workspace: str, url: str):
    """A private Slack file, fetched with the workspace session so an <img>
    on the page can show it."""
    if not _is_file_url(url):
        return JSONResponse({"error": "not a Slack file url"}, status_code=400)
    creds = _session(workspace)
    if not creds:
        return JSONResponse({"error": "not_signed_in"}, status_code=404)
    headers = {"Cookie": _cookie(creds), "Authorization": f"Bearer {creds['token']}"}
    try:
        resp = _http.get(url, headers=headers, timeout=FILE_TIMEOUT)
        for _ in range(FILE_REDIRECTS):
            if not resp.is_redirect:
                break
            target = urllib.parse.urljoin(url, resp.headers.get("Location", ""))
            if not _is_file_url(target):
                raise httpx.HTTPError(f"redirect outside Slack files: {target}")
            resp = _http.get(target, headers=headers, timeout=FILE_TIMEOUT)
        resp.raise_for_status()
        data = resp.content
        content_type = resp.headers.get("Content-Type", "application/octet-stream")
    except (httpx.HTTPError, httpx.InvalidURL) as e:
        log.emit("slack_app_error", f"Slack file in {workspace} failed: {e}",
                 links={"detail": f"{_config['_base_url']}/slack/app"},
                 meta={"workspace": workspace, "url": url, "error": str(e)})
        return JSONResponse({"error": str(e)}, status_code=502)
    return Response(data, media_type=content_type, headers={
        "Cache-Control": "private, max-age=86400",
        "Content-Security-Policy": "sandbox; default-src 'none'; img-src data:; style-src 'unsafe-inline'",
        "X-Content-Type-Options": "nosniff",
    })
