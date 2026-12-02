import mimetypes
import os
import shlex
import threading
import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Body, Request, WebSocket
from fastapi.responses import (FileResponse, HTMLResponse, JSONResponse,
                               RedirectResponse, Response, StreamingResponse)

import core.db as db
import core.log as log
import core.state as state
import core.terminal as terminal
from services import (auth_health, disk_usage, work_artifacts, work_debrief, work_explain,
                      work_launch, work_peers, work_store, work_tickets,
                      work_worktree)
from web.pages import _template
from web.sandbox import origin_is_opaque, policy_for
from web.tickets import schedule_discuss_kill


router = APIRouter()



def _fresh(resp: HTMLResponse) -> HTMLResponse:
    resp.headers["Cache-Control"] = "no-store"
    return resp


REDESIGNS = (1, 2, 3)


@router.get("/tasks", response_class=HTMLResponse)
def tasks_page():
    return _fresh(_template("work.html"))


@router.get("/tasks/design/{n}", response_class=HTMLResponse)
def tasks_redesign_page(n: int):
    if n not in REDESIGNS:
        return HTMLResponse("unknown design", status_code=404)
    return _fresh(_template(f"redesign_{n}.html"))


@router.get("/threads", response_class=HTMLResponse)
def threads_page():
    return _fresh(_template("threads.html"))


@router.get("/threads/{root_id}", response_class=HTMLResponse)
def thread_detail_page(root_id: int):
    return _fresh(_template("thread_detail.html"))


@router.get("/work")
def work_page():
    return RedirectResponse("/tasks", status_code=308)


DONE_PAGE_SIZE = 20


@router.get("/api/work/peers")
def api_work_peers():
    """The remote task boards this host can read and write.

    The board asks every source for its own items and merges them in the
    browser, so a peer that is asleep costs one failed request instead of
    stalling the local board. A board that is not [work] admin federates
    nobody, so it names no other instance."""
    return {"peers": work_peers.peers() if work_launch.board_admin() else []}


NOT_ADMIN = "this board is not [work] admin; it reads no peer"


@router.get("/api/work/peers/{key}/api/work/artifact_file/{name:path}")
async def api_work_peer_artifact_file(key: str, name: str, request: Request):
    if not work_launch.board_admin():
        return JSONResponse({"error": NOT_ADMIN}, status_code=403)
    status, headers, body, error = await work_peers.open_file(
        key, "api/work/artifact_file/" + name, request.headers.get("range", ""))
    if error:
        return JSONResponse({"error": error}, status_code=status)
    return StreamingResponse(body, status_code=status, headers=headers)


@router.get("/api/work/peers/{key}/{path:path}")
async def api_work_peer_get(key: str, path: str, request: Request):
    if not work_launch.board_admin():
        return JSONResponse({"error": NOT_ADMIN}, status_code=403)
    status, payload = await work_peers.request(key, "GET", path,
                                               params=dict(request.query_params))
    return JSONResponse(payload, status_code=status)


@router.post("/api/work/peers/{key}/{path:path}")
async def api_work_peer_post(key: str, path: str, request: Request,
                             body: dict | None = Body(default=None)):
    if not work_launch.board_admin():
        return JSONResponse({"error": NOT_ADMIN}, status_code=403)
    timeout = (work_explain.EXPLAIN_TIMEOUT + work_peers.DEFAULT_TIMEOUT
               if path.endswith("/explain") else work_peers.DEFAULT_TIMEOUT)
    status, payload = await work_peers.request(key, "POST", path,
                                               params=dict(request.query_params),
                                               body=body or {}, timeout=timeout)
    return JSONResponse(payload, status_code=status)


@router.websocket("/ws/peers/{key}/terminal/{term_key}")
async def ws_work_peer_terminal(websocket: WebSocket, key: str, term_key: str):
    if origin_is_opaque(websocket.headers.get("origin", "")):
        await websocket.close(code=1008, reason="opaque origin")
        return
    if not work_launch.board_admin():
        await websocket.close(code=1008, reason=NOT_ADMIN)
        return
    await work_peers.relay_terminal(websocket, key, term_key)


TODO_KV_KEY = "work_todo"
_todo_lock = threading.Lock()


def _todo_items() -> list:
    return state.load(TODO_KV_KEY).get("items") or []


@router.get("/api/work/todo")
def api_work_todo():
    return {"items": _todo_items()}


@router.post("/api/work/todo")
def api_work_todo_add(body: dict):
    text = (body.get("text") or "").strip()
    if not text:
        return JSONResponse({"error": "todo text is empty"}, status_code=400)
    with _todo_lock:
        items = _todo_items()
        items.append({"id": uuid.uuid4().hex, "text": text,
                      "created_at": datetime.now(timezone.utc).isoformat()})
        state.save(TODO_KV_KEY, {"items": items})
    return {"items": items}


@router.post("/api/work/todo/{todo_id}/delete")
def api_work_todo_delete(todo_id: str):
    with _todo_lock:
        items = _todo_items()
        kept = [it for it in items if it.get("id") != todo_id]
        if len(kept) == len(items):
            return JSONResponse({"error": "no such todo"}, status_code=404)
        state.save(TODO_KV_KEY, {"items": kept})
    return {"items": kept}


FAVORITES_KV_KEY = "work_artifact_favorites"
_favorites_lock = threading.Lock()


def _favorite_items() -> list:
    return state.load(FAVORITES_KV_KEY).get("items") or []


@router.get("/api/work/artifact_favorites")
def api_work_artifact_favorites():
    return {"items": _favorite_items()}


@router.post("/api/work/artifact_favorites")
def api_work_artifact_favorite_add(body: dict):
    artifact_id = body.get("artifact_id")
    if not isinstance(artifact_id, int) or isinstance(artifact_id, bool) or artifact_id <= 0:
        return JSONResponse({"error": "artifact_id must be a positive integer"}, status_code=400)
    peer = body.get("peer") or ""
    if not isinstance(peer, str):
        return JSONResponse({"error": "peer must be a string"}, status_code=400)
    title = str(body.get("title") or "").strip() or f"artifact #{artifact_id}"
    with _favorites_lock:
        items = _favorite_items()
        if not any(it.get("artifact_id") == artifact_id and it.get("peer", "") == peer
                   for it in items):
            items.append({"id": uuid.uuid4().hex, "artifact_id": artifact_id,
                          "peer": peer, "title": title})
            state.save(FAVORITES_KV_KEY, {"items": items})
    return {"items": items}


@router.post("/api/work/artifact_favorites/{favorite_id}/delete")
def api_work_artifact_favorite_delete(favorite_id: str):
    with _favorites_lock:
        items = _favorite_items()
        kept = [it for it in items if it.get("id") != favorite_id]
        if len(kept) == len(items):
            return JSONResponse({"error": "no such favorite"}, status_code=404)
        state.save(FAVORITES_KV_KEY, {"items": kept})
    return {"items": kept}


@router.get("/api/work/threads")
def api_work_threads():
    return {"threads": work_store.threads(),
            "attention": work_store.attention_count()}


@router.get("/api/work/threads/{root_id}")
def api_work_thread(root_id: int):
    result = work_store.thread_detail(root_id)
    if "error" in result:
        return JSONResponse(result, status_code=404)
    result["rail_attention"] = work_store.attention_count()
    result["personal_loaded"] = work_launch.personal_config() is not None
    result["projects"] = work_launch.project_entries()
    result["agents"] = list(terminal.AGENTS)
    result["slack_available"] = work_launch.slack_available()
    return result


@router.post("/api/work/threads/{root_id}/tasks")
def api_work_thread_task(root_id: int, body: dict):
    """Launch a task into a thread.

    Thread membership is the follow-up chain, so a new member has to continue
    an existing one. The newest completed task is the source: its summary and
    artifacts are the compressed context the design asks a thread to pass on."""
    thread = work_store.thread_detail(root_id)
    if "error" in thread:
        return JSONResponse(thread, status_code=404)
    if thread["continue_from"] is None:
        return JSONResponse(
            {"error": "no completed task in this thread yet; a new task continues a completed one"},
            status_code=409)
    result = work_launch.launch_followup(thread["continue_from"], body.get("text") or "",
                                         cwd=body.get("cwd") or "",
                                         contexts=body.get("contexts"),
                                         slack=body.get("slack"),
                                         agent=body.get("agent") or "",
                                         critical=body.get("critical"),
                                         images=body.get("images"))
    if "error" in result:
        status = 503 if "personal instance" in result["error"] else (
            500 if "launch failed" in result["error"] else 400)
        return JSONResponse(result, status_code=status)
    return result


@router.post("/api/work/threads/{root_id}/archive")
def api_work_thread_archive(root_id: int):
    """Archive every completed task in one thread.

    A thread page lists the whole chain, so the operator who reads it there is
    the one who wants it off the board. The call archives the completed tasks
    only, so an unacknowledged task stays where the operator can read it."""
    result = work_store.archive_thread(root_id)
    if "error" in result:
        return JSONResponse(result, status_code=404)
    return result


@router.get("/api/work/items")
def api_work_items(q: str = "", projects: str = "", done_page: int = 1, archive: int = 0,
                   snoozed: int = 0):
    groups = work_store.grouped_items(q=q, projects=projects, archived=bool(archive))
    snoozed_count = sum(row["board_snoozed"] for rows in groups.values() for row in rows)
    if not snoozed:
        groups = {g: [row for row in rows if not row["board_snoozed"]]
                  for g, rows in groups.items()}
    threads = work_store.thread_map()
    for rows in groups.values():
        for row in rows:
            row["thread"] = threads.get(row["id"])
    counts = {g: len(rows) for g, rows in groups.items()}
    counts["snoozed"] = snoozed_count
    done_pages = max(1, -(-counts["done"] // DONE_PAGE_SIZE))
    done_page = min(max(1, done_page), done_pages)
    start = (done_page - 1) * DONE_PAGE_SIZE
    groups["done"] = groups["done"][start:start + DONE_PAGE_SIZE]
    shown = [row for rows in groups.values() for row in rows]
    tickets = work_tickets.for_items(shown)
    for row in shown:
        row["tickets"] = tickets.get(row["id"], [])
    return {"groups": groups, "counts": counts,
            "filter": {"q": q, "projects": projects},
            "done_page": done_page, "done_pages": done_pages,
            "personal_loaded": work_launch.personal_config() is not None,
            "board_instance": work_launch.BOARD_PROJECT_KEY,
            "projects": work_launch.project_entries(),
            "agents": list(terminal.AGENTS),
            "slack_available": work_launch.slack_available()}


@router.get("/api/work/auth_health")
def api_work_auth_health():
    return {"rows": auth_health.rows()}


@router.get("/api/work/disk")
def api_work_disk(refresh: int = 0):
    return disk_usage.refresh(force=True) if refresh else disk_usage.latest()


@router.post("/api/work/items/archive-completed")
def api_work_archive_completed():
    return {"archived": work_store.archive_completed()}


@router.post("/api/work/items/{item_id}/action")
def api_work_action(item_id: int, body: dict):
    """Apply one operator action to one task.

    Cancel goes through work_launch, because it is the only action that has to
    reach outside the database: it kills the tmux session the agent runs in.
    Every other action is a state change and nothing else."""
    action = (body.get("action") or "").strip()
    if action == "cancel":
        result = work_launch.cancel(item_id)
    else:
        result = work_store.apply_action(item_id, action, until=body.get("until"))
    if "error" in result:
        return JSONResponse(result, status_code=400)
    return result


@router.post("/api/work/items/{item_id}/projects")
def api_work_projects(item_id: int, body: dict):
    result = work_launch.set_projects(item_id, body.get("projects"))
    if "error" in result:
        status = 404 if result["error"] == "unknown work item" else 400
        return JSONResponse(result, status_code=status)
    return result


@router.post("/api/work/items/{item_id}/approve")
def api_work_approve(item_id: int, body: dict | None = Body(default=None)):
    """Approve a proposal frshty opened by itself and start the agent on it.

    A proposal is the only task on the board that has never run. Approval is
    what turns it into a normal task, so it goes through the same launch every
    other task uses."""
    result = work_launch.launch_proposed(item_id,
                                         agent=(body or {}).get("agent") or "claude",
                                         objective=(body or {}).get("objective"))
    if "error" in result:
        error = result["error"]
        status = 503 if "personal instance" in error else (
            500 if "launch failed" in error else (
                409 if "awaiting approval" in error else 400))
        return JSONResponse(result, status_code=status)
    return result


@router.post("/api/work/proposals")
def api_work_propose(body: dict):
    result = work_launch.propose(body.get("objective") or "", body.get("contexts"),
                                 note=body.get("note") or "",
                                 proposal_key=body.get("proposal_key") or "")
    if "error" in result:
        return JSONResponse(result, status_code=409 if "item_id" in result else 400)
    return result


@router.post("/api/work/items/{item_id}/worktree")
def api_work_worktree(item_id: int, body: dict):
    """Hand one task a worktree of the repository it tried to write into.

    The work hook runs as its own process and resolves no instance config, so
    it cannot work out a project's base branch or dependency commands and
    cannot create a worktree itself. It asks here instead. The repository
    comes from the file the session tried to change, which names the
    repository even for a project that holds several."""
    repo_path = (body.get("repo_path") or "").strip()
    if not repo_path:
        return JSONResponse({"error": "repo_path is required"}, status_code=400)
    # Deliberately outside work_store.launch_lock. Creating a worktree fetches
    # from the remote and installs dependencies, and holding the global launch
    # lock across either would stall every launch, resume and other write gate
    # behind it, until their own HTTP calls time out. The task asking here has
    # a live session, and gc keeps any worktree whose holder has one.
    row = work_worktree.ensure_for_repo(
        item_id, repo_path, entries=work_launch.project_entries())
    if row.get("unowned"):
        return {"shared": False, "repo_path": row["unowned"]}
    if not row.get("path"):
        return JSONResponse(
            {"error": row.get("error") or f"no worktree could be created for {repo_path}"},
            status_code=409)
    work_worktree.adopt_run(item_id, row["path"])
    return {"path": row["path"], "branch": row["branch"],
            "base_branch": row["base_branch"], "repo_path": row["repo_path"]}


@router.post("/api/work/intake")
def api_work_intake(body: dict):
    result = work_launch.launch(body.get("text") or "", cwd=body.get("cwd") or "",
                                contexts=body.get("contexts") or [],
                                slack=bool(body.get("slack")),
                                agent=body.get("agent") or "claude",
                                repo=body.get("repo") or "",
                                no_worktree=bool(body.get("no_worktree")),
                                critical=bool(body.get("critical")),
                                images=body.get("images"))
    if "error" in result:
        status = 503 if "personal instance" in result["error"] else (
            500 if "launch failed" in result["error"] else 400)
        return JSONResponse(result, status_code=status)
    result["counts"] = {g: len(rows) for g, rows in work_store.grouped_items().items()}
    return result


@router.post("/api/work/items/{item_id}/reply")
def api_work_reply(item_id: int, body: dict):
    text = (body.get("text") or "").strip()
    if not text:
        return JSONResponse({"error": "empty reply"}, status_code=400)
    try:
        result = work_launch.reply(item_id, text, body.get("question"))
    except Exception as e:
        log.emit("work_reply_failed",
                 f"work item {item_id}: reply failed: {type(e).__name__}: {e}")
        return JSONResponse(
            {"error": f"the reply failed: {type(e).__name__}: {e}"}, status_code=500)
    if "error" in result:
        return JSONResponse(result, status_code=409)
    return result


@router.post("/api/work/items/{item_id}/btw")
def api_work_btw(item_id: int, body: dict):
    result = work_store.side_question(item_id, body.get("text") or "")
    if "error" in result:
        return JSONResponse(result, status_code=409)
    return result


@router.post("/api/work/items/{item_id}/followup")
def api_work_followup(item_id: int, body: dict):
    """Launch a task that continues one finished task.

    The board offers this on a task the agent reported done and on a
    completed task, where the operator has read the report and wants the next
    run without leaving the board. Archiving a completed task only files it,
    so the archive view offers it too and the operator never has to unarchive
    finished work to continue it. A body that carries no projects and no agent
    inherits both from the source task, so the follow-up runs where its source
    ran."""
    result = work_launch.launch_followup(item_id, body.get("text") or "",
                                         cwd=body.get("cwd") or "",
                                         contexts=body.get("contexts"),
                                         slack=body.get("slack"),
                                         agent=body.get("agent") or "",
                                         critical=body.get("critical"),
                                         images=body.get("images"))
    if "error" in result:
        status = 503 if "personal instance" in result["error"] else (
            500 if "launch failed" in result["error"] else 400)
        return JSONResponse(result, status_code=status)
    return result


@router.post("/api/work/items/{item_id}/resume")
def api_work_resume(item_id: int):
    """Restart the agent session of one task when its pane holds no agent.

    Opening the terminal page does the same thing, but the operator who
    continues a finished task from the board wants to type into Correct, not
    to open a terminal first. A task whose session cannot be brought back
    reports that, so Correct does not fail later with no reason."""
    try:
        resumed = work_launch.resume_session(item_id)
    except Exception as e:
        log.emit("work_resume_failed",
                 f"work item {item_id}: restart failed: {type(e).__name__}: {e}")
        return JSONResponse(
            {"error": f"the agent session could not be restarted: {type(e).__name__}: {e}"},
            status_code=500)
    if not resumed:
        return JSONResponse(
            {"error": "the agent session could not be restarted; "
                      "open the terminal to see why"}, status_code=409)
    return {"resumed": True}


def _session_state(runs: list[dict]) -> dict | None:
    """Whether the newest run's pane still holds a live agent process.

    The board offers Ask and Correct on an open task, and both refuse once the
    agent process is gone. The pane is no help in telling that: it keeps the
    agent's last screen after the process exits, so a dead session looks
    exactly like a working one and the refusal reads as a lie about a terminal
    that is plainly still there. A task that never ran has no pane to report
    on."""
    if not runs:
        return None
    run = runs[-1]
    if not run["tmux_key"]:
        return None
    return terminal.session_healthy(run["tmux_key"], agent=run["provider"] or "claude")


@router.get("/api/work/items/{item_id}/detail")
def api_work_detail(item_id: int):
    result = work_store.item_detail(item_id)
    if "error" in result:
        return JSONResponse(result, status_code=404)
    result["followups"] = work_debrief.followups_for(item_id)
    result["debrief_status"] = work_debrief.debrief_status(item_id)
    result["projects"] = work_launch.project_entries()
    result["agents"] = list(terminal.AGENTS)
    result["slack_available"] = work_launch.slack_available()
    result["system_prompt"] = work_launch.read_system_prompt(result["runs"])
    result["launch_command"] = work_launch.read_launch_command(result["runs"])
    result["thread"] = work_store.thread_map().get(item_id)
    result["attention"] = work_store.attention_count()
    result["worktree"] = work_worktree.for_item(item_id)
    result["tickets"] = work_tickets.for_items([result["item"]])[item_id]
    result["session"] = _session_state(result["runs"])
    return result


@router.get("/api/work/items/{item_id}/transcript-image/{image_id}")
def api_work_transcript_image(item_id: int, image_id: str):
    run = db.query_one(
        "SELECT id, transcript_path, provider, cwd, started_at, agent_session_id "
        "FROM work_runs WHERE work_item_id = ? ORDER BY id DESC LIMIT 1", (item_id,))
    image = work_store.transcript_image(
        work_store.resolve_transcript_path(run), image_id) if run else None
    if image is None:
        return JSONResponse({"error": "transcript image not found"}, status_code=404)
    data, media_type = image
    return Response(content=data, media_type=media_type, headers={
        "Cache-Control": "private, max-age=3600",
        "Content-Security-Policy": "sandbox",
        "X-Content-Type-Options": "nosniff",
    })


@router.get("/tasks/{item_id}", response_class=HTMLResponse)
def task_detail_page(item_id: int):
    return _fresh(_template("work_detail.html"))


@router.get("/tasks/{item_id}/terminal", response_class=HTMLResponse)
def task_terminal_page(item_id: int):
    return _fresh(_template("work_terminal.html"))


@router.get("/tasks/{item_id}/discuss", response_class=HTMLResponse)
def task_discuss_page(item_id: int):
    return _fresh(_template("work_discuss.html"))


def _discuss_context(item: dict, runs: list[dict], artifacts: list[dict],
                     worktree: dict | None) -> str:
    lines = [
        f"The operator opened this session from the board to discuss work item "
        f"{item['id']}. Answer questions about the task, its run and the "
        "artifacts it created. Read the transcript and the artifacts before you "
        "answer a question about them. This session is not the task's agent: "
        "do not change the task's worktree unless the operator asks.",
        "",
        f"Objective: {item['objective'] or ''}",
        f"State: {item['state'] or ''}",
    ]
    if item.get("current_checkpoint"):
        lines.append(f"Checkpoint: {item['current_checkpoint']}")
    if item.get("stop_reason"):
        lines.append(f"Stop reason: {item['stop_reason']}")
    if item.get("summary"):
        lines += ["", "Summary:", item["summary"]]
    if worktree:
        lines += ["", f"Worktree: {worktree['path']} on branch {worktree['branch']}"]
    lines += ["", "Runs:"]
    for run in runs:
        lines.append(
            f"- run {run['id']}: provider {run['provider'] or 'claude'}, "
            f"started {run['started_at'] or ''}, cwd {run['cwd'] or ''}, "
            f"transcript {work_store.resolve_transcript_path(run) or 'none'}")
    if not runs:
        lines.append("- none")
    lines += ["", "Artifacts:"]
    for a in artifacts:
        lines.append(f"- {a['path']}" + (f" — {a['note']}" if a["note"] else ""))
    if not artifacts:
        lines.append("- none")
    return "\n".join(lines)


@router.post("/api/work/items/{item_id}/discuss/start")
def api_work_discuss_start(item_id: int, restart: bool = False):
    item = db.query_one(
        "SELECT id, objective, state, summary, current_checkpoint, stop_reason "
        "FROM work_items WHERE id = ?", (item_id,))
    if not item:
        return JSONResponse({"error": "unknown work item"}, status_code=404)
    config = work_launch.personal_config()
    if config is None:
        return JSONResponse({"error": "personal instance not loaded"}, status_code=409)
    runs = db.query_all(
        "SELECT id, provider, cwd, transcript_path, started_at, agent_session_id "
        "FROM work_runs WHERE work_item_id = ? ORDER BY id", (item_id,))
    artifacts = db.query_all(
        "SELECT path, note FROM work_artifacts WHERE work_item_id = ? ORDER BY id",
        (item_id,))
    worktree = work_worktree.for_item(item_id)
    cwd = (worktree["path"] if worktree and os.path.isdir(worktree["path"])
           else str(work_artifacts.item_dir(item_id)))
    key = f"discuss-{item_id}"
    if restart:
        terminal.kill_terminal(key)
    if not terminal.session_healthy(key)["agent_running"]:
        ctx_path = terminal.launch_context_path(
            key, _discuss_context(item, runs, artifacts, worktree))
        try:
            terminal.launch_pane_command(
                key, cwd,
                f"{terminal.claude_cmd(config, cwd=cwd)} --append-system-prompt "
                f"\"$(cat {shlex.quote(ctx_path)})\"")
        except RuntimeError as e:
            log.emit("work_discuss_failed", f"work item {item_id}: {e}")
            return JSONResponse({"error": str(e)}, status_code=500)
    schedule_discuss_kill(key)
    return {"status": "ok", "key": key, "cwd": cwd}


@router.get("/work/{item_id}")
def work_detail_page(item_id: int):
    return RedirectResponse(f"/tasks/{item_id}", status_code=308)


@router.get("/work/{item_id}/terminal")
def work_terminal_page(item_id: int):
    return RedirectResponse(f"/tasks/{item_id}/terminal", status_code=308)



@router.get("/api/work/linkmap")
def api_work_linkmap():
    return work_launch.link_map()


@router.get("/api/work/artifacts")
def api_work_artifacts(q: str = ""):
    return {"artifacts": work_store.find_artifacts(q)}


@router.get("/tasks/{item_id}/summary", response_class=HTMLResponse)
def task_summary_page(item_id: int):
    return _fresh(_template("work_summary.html"))


@router.get("/work/{item_id}/summary")
def work_summary_page(item_id: int):
    return RedirectResponse(f"/tasks/{item_id}/summary", status_code=308)


@router.get("/api/work/items/{item_id}/summary")
def api_work_summary(item_id: int):
    item = db.query_one(
        "SELECT id, objective, state, summary, updated_at FROM work_items WHERE id = ?",
        (item_id,))
    if not item:
        return JSONResponse({"error": "unknown work item"}, status_code=404)
    artifacts = db.query_all(
        "SELECT id, path, note FROM work_artifacts WHERE work_item_id = ? ORDER BY id",
        (item_id,))
    return {"item": item, "artifacts": artifacts,
            "followups": work_debrief.followups_for(item_id)}


_SCRATCH_ROOT = "/tmp/"
_INLINE_TYPES = ("text/", "image/", "audio/", "video/",
                 "application/json", "application/pdf")


def _media_type(path: str) -> str:
    guessed = mimetypes.guess_type(path)[0]
    if guessed and guessed.startswith(_INLINE_TYPES):
        return guessed
    with open(path, "rb") as f:
        head = f.read(8192)
    if b"\x00" not in head:
        return "text/plain"
    return guessed or "application/octet-stream"


def _artifact_roots(artifact_id: int) -> list[str]:
    roots = [str(work_artifacts.root()) + os.sep, _SCRATCH_ROOT,
             os.path.realpath(work_artifacts.legacy_root()) + os.sep]
    rows = db.query_all(
        "SELECT r.cwd FROM work_artifacts a "
        "JOIN work_runs r ON r.work_item_id = a.work_item_id "
        "WHERE a.id = ? AND r.cwd != ''", (artifact_id,))
    candidates = [r["cwd"] for r in rows]
    candidates += [e["root"] for e in work_launch.project_entries() if e["root"]]
    for path in candidates:
        root = os.path.realpath(path) + os.sep
        if root not in roots:
            roots.append(root)
    return roots


def _serve_artifact(artifact_id: int, real: str, shown: str):
    if not os.path.isfile(real):
        return JSONResponse({"error": f"file missing: {shown}"}, status_code=404)
    if not any(real.startswith(root) for root in _artifact_roots(artifact_id)):
        return JSONResponse(
            {"error": f"artifact path outside the run's workspace: {shown}"},
            status_code=403)
    resp = FileResponse(real, media_type=_media_type(real),
                        filename=os.path.basename(real),
                        content_disposition_type="inline")
    resp.headers["Content-Security-Policy"] = policy_for(real)
    return resp


@router.get("/api/work/artifact_file/{artifact_id}")
def api_work_artifact_file(artifact_id: int):
    row = db.query_one("SELECT path FROM work_artifacts WHERE id = ?", (artifact_id,))
    if not row:
        return JSONResponse({"error": "unknown artifact"}, status_code=404)
    real = os.path.realpath(row["path"])
    if real.lower().endswith((".html", ".htm")):
        return RedirectResponse(f"/api/work/artifact_file/{artifact_id}/",
                                status_code=307)
    return _serve_artifact(artifact_id, real, row["path"])


@router.get("/api/work/artifact_file/{artifact_id}/{name:path}")
def api_work_artifact_asset(artifact_id: int, name: str):
    row = db.query_one("SELECT path FROM work_artifacts WHERE id = ?", (artifact_id,))
    if not row:
        return JSONResponse({"error": "unknown artifact"}, status_code=404)
    real = os.path.realpath(row["path"])
    if not name:
        return _serve_artifact(artifact_id, real, row["path"])
    folder = os.path.dirname(real) + os.sep
    asset = os.path.realpath(os.path.join(folder, name))
    if not asset.startswith(folder):
        return JSONResponse(
            {"error": f"asset path outside the artifact folder: {name}"},
            status_code=403)
    return _serve_artifact(artifact_id, asset, name)


@router.get("/artifacts/{artifact_id}", response_class=HTMLResponse)
@router.get("/artifacts/{artifact_id}/{name}", response_class=HTMLResponse)
def artifact_viewer_page(artifact_id: int, name: str = ""):
    return _fresh(_template("work_artifact.html"))


@router.get("/api/work/artifacts/{artifact_id}")
def api_work_artifact(artifact_id: int):
    row = db.query_one(
        "SELECT id, work_item_id, path, note FROM work_artifacts WHERE id = ?",
        (artifact_id,))
    if not row:
        return JSONResponse({"error": "unknown artifact"}, status_code=404)
    return row


@router.post("/api/work/artifacts/{artifact_id}/claude/start")
def api_artifact_claude_start(artifact_id: int, restart: bool = False):
    row = db.query_one(
        "SELECT a.path, a.note, a.work_item_id, i.objective FROM work_artifacts a "
        "LEFT JOIN work_items i ON i.id = a.work_item_id WHERE a.id = ?",
        (artifact_id,))
    if not row:
        return JSONResponse({"error": "unknown artifact"}, status_code=404)
    real = os.path.realpath(row["path"])
    if not os.path.isfile(real):
        return JSONResponse({"error": f"file missing: {row['path']}"}, status_code=404)
    if not any(real.startswith(root) for root in _artifact_roots(artifact_id)):
        return JSONResponse(
            {"error": f"artifact path outside the run's workspace: {row['path']}"},
            status_code=403)
    config = work_launch.personal_config()
    if config is None:
        return JSONResponse({"error": "personal instance not loaded"}, status_code=409)
    key = f"artifact-{artifact_id}"
    if restart:
        terminal.kill_terminal(key)
    if not terminal.session_healthy(key)["agent_running"]:
        context = (
            f"The operator opened this session from the board to ask about one "
            f"artifact of work item {row['work_item_id']}.\n\n"
            f"Artifact: {real}\nNote: {row['note'] or ''}\n"
            f"Objective of the work item: {row['objective'] or ''}\n\n"
            "Read the artifact before you answer a question about it.")
        ctx_path = terminal.launch_context_path(key, context)
        try:
            terminal.launch_pane_command(
                key, os.path.dirname(real),
                f"{terminal.claude_cmd(config, cwd=os.path.dirname(real))} --append-system-prompt "
                f"\"$(cat {shlex.quote(ctx_path)})\"")
        except RuntimeError as e:
            log.emit("work_artifact_claude_failed",
                     f"artifact {artifact_id}: {e}")
            return JSONResponse({"error": str(e)}, status_code=500)
    schedule_discuss_kill(key)
    return {"status": "ok", "key": key, "path": real}


@router.post("/api/work/items/{item_id}/debrief")
def api_work_debrief(item_id: int):
    result = work_debrief.run_debrief(item_id)
    if "error" in result:
        return JSONResponse(result, status_code=409)
    return result


@router.post("/api/work/followups/{followup_id}/send")
def api_followup_send(followup_id: int, body: dict):
    result = work_debrief.send_followup(followup_id, text=(body.get("text") or ""),
                                        contexts=body.get("contexts") or [],
                                        slack=bool(body.get("slack")),
                                        agent=body.get("agent") or "claude",
                                        images=body.get("images"))
    if "error" in result:
        return JSONResponse(result, status_code=409)
    return result


@router.post("/api/work/followups/{followup_id}/explain")
def api_followup_explain(followup_id: int):
    result = work_explain.explain_followup(followup_id)
    if "error" in result:
        return JSONResponse(result, status_code=404 if result["error"] == "unknown followup" else 502)
    return result


@router.post("/api/work/items/{item_id}/explain")
def api_work_explain(item_id: int):
    result = work_explain.explain_item(item_id)
    if "error" in result:
        return JSONResponse(result, status_code=404 if result["error"] == "unknown work item" else 502)
    return result


@router.post("/api/work/followups/{followup_id}/dismiss")
def api_followup_dismiss(followup_id: int):
    result = work_debrief.dismiss_followup(followup_id)
    if "error" in result:
        return JSONResponse(result, status_code=409)
    return result


@router.get("/api/work/items/{item_id}/events")
def api_work_events(item_id: int):
    rows = db.query_all(
        "SELECT id, work_run_id, kind, payload, created_at FROM work_events "
        "WHERE work_item_id = ? ORDER BY id DESC LIMIT 100",
        (item_id,),
    )
    return {"events": rows}
