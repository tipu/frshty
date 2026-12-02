import json
import sys
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import core.blocked as _blocked
import core.db as _db
import core.loops as _loops
from core.state import _instance_key_cv as _instance_key_cv

_default_job_key: str = ""

_job_key_cv: ContextVar[str | None] = ContextVar("frshty_log_job_key", default=None)


def init(state_dir: Path, job_key: str):
    global _default_job_key
    _default_job_key = job_key
    logs_dir = state_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)


def use(state_dir: Path, job_key: str):
    logs_dir = state_dir / "logs"
    logs_dir.mkdir(parents=True, exist_ok=True)
    k_token = _job_key_cv.set(job_key)
    return (k_token,)


def reset(tokens):
    (k,) = tokens
    _job_key_cv.reset(k)


def _active_job_key() -> str:
    k = _job_key_cv.get()
    return k if k is not None else _default_job_key


def _active_instance_key() -> str:
    k = _instance_key_cv.get()
    if k is not None:
        return k
    import core.state as _state
    try:
        return _state.active_instance_key()
    except RuntimeError:
        return ""


def emit(event: str, summary: str, links: dict | None = None, meta: dict | None = None,
         job: str = "", instance_key: str = "", conn=None):
    """Write one event to the feed.

    `job` and `instance_key` name the feed the event belongs to. They default
    to the ones this process was started with. A process that holds none, such
    as an agent hook, states them instead, because an event filed under an
    empty key is read by no feed.

    `conn` writes the event on a caller's open transaction. db.tx holds an
    immediate lock, so a write on a second connection would wait for it.

    A failure event that repeats with the same text for one ticket is a retry
    loop, and core.loops says when to add one loop_detected event for it. The
    loop blocks the source of the event on that ticket and files one board
    item, the same way the worker stops a job loop. The event, the check, the
    block and the loop event share one transaction, so two failures written
    at once cannot both count the same streak."""
    if conn is None and _loops.is_retry_event(event):
        try:
            with _db.tx() as c:
                return emit(event, summary, links, meta, job, instance_key, conn=c)
        except Exception as e:
            print(f"[{job}] log_emit_failed: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
    clean_links = {k: v for k, v in (links or {}).items() if v}
    job = job or _active_job_key()
    instance_key = instance_key or _active_instance_key()
    ts = datetime.now(timezone.utc).isoformat()
    record_id = uuid4().hex[:12]
    record = {
        "ts": ts,
        "job": job,
        "event": event,
        "id": record_id,
        "summary": summary,
        "links": clean_links,
        "meta": meta or {},
    }
    sql = "INSERT OR IGNORE INTO log_events(id, instance_key, job, event, summary, links, meta, ts) VALUES(?,?,?,?,?,?,?,?)"
    params = (record_id, instance_key, job, event, summary, json.dumps(clean_links), json.dumps(meta or {}), ts)
    written = False
    try:
        if conn is not None:
            conn.execute(sql, params)
        else:
            _db.execute(sql, params)
        written = True
    except Exception as e:
        print(f"[{job}] log_emit_failed: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
    print(f"[{job}] {event}: {summary}", flush=True)
    if written and _loops.is_retry_event(event):
        _flag_retry(event, summary, instance_key, job, (meta or {}).get("ticket"), conn)
    return record


def _flag_retry(event: str, summary: str, instance_key: str, job: str, ticket, conn) -> None:
    if conn is None:
        try:
            with _db.tx() as c:
                return _flag_retry(event, summary, instance_key, job, ticket, c)
        except Exception as e:
            print(f"[{job}] log_emit_failed: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            return
    try:
        looping = _loops.retry_loop(instance_key, event, ticket, conn)
        if looping:
            stopped = _blocked.block_event(conn, instance_key, ticket, event, summary)
        else:
            stopped = _blocked.after_event(conn, instance_key, ticket, event, summary)
    except Exception as e:
        emit(_loops.LOOP_CHECK_ERROR, f"{event}: {type(e).__name__}: {e}",
             job=job, instance_key=instance_key, conn=conn)
        return
    if not looping:
        if stopped:
            emit("event_blocked_again",
                 f"{event} on {ticket} failed the same way after its block woke: {summary[:200]}",
                 meta={"ticket": ticket, "event": event},
                 job=job, instance_key=instance_key, conn=conn)
        return
    emit(_loops.LOOP_EVENT,
         f"{event} repeated {_loops.LOOP_THRESHOLD} times in a row with the same text"
         f"{(' on ' + str(ticket)) if ticket else ''} and nothing changed between them"
         f"{'; its source waits ' + str(_blocked.JOB_BLOCK_HOURS) + ' hours' if stopped else ''}",
         meta={"loop": "retry", "event": event, "ticket": ticket,
               "count": _loops.LOOP_THRESHOLD, "blocked": stopped},
         job=job, instance_key=instance_key, conn=conn)
    if stopped:
        _file_event_loop_item(event, summary, instance_key, job, ticket, conn)


def _file_event_loop_item(event: str, summary: str, instance_key: str, job: str,
                          ticket, conn) -> None:
    """File one board item for an event loop the block stopped, on the
    transaction that wrote the block. The proposal key names the instance,
    event and ticket, so a loop that comes back while its item is open files
    no second item. A savepoint keeps a failed filing from leaving half an
    item in the transaction that commits the event.

    services.work_store is imported here, not at the top, because it imports
    core.llm and core.llm imports this module: a top-level import breaks
    `import core.llm` when that module loads first."""
    from services import work_store as _work_store
    text = summary[:300]
    conn.execute("SAVEPOINT event_loop_item")
    try:
        _work_store.create_proposal(
            f"Event loop on {instance_key}: {event} on {ticket} repeated "
            f"{_loops.LOOP_THRESHOLD} times with the same text",
            note=f"frshty stopped the source of {event} on {ticket} for "
                 f"{_blocked.JOB_BLOCK_HOURS} hours at a time: {text}",
            instance_key=_work_store.BOARD_INSTANCE_KEY,
            brief=f"The {event} event on ticket {ticket} of instance {instance_key} repeated "
                  f"{_loops.LOOP_THRESHOLD} times in a row with the same text. Last text: "
                  f"{text}. frshty stopped the source of {event} on {ticket} for "
                  f"{_blocked.JOB_BLOCK_HOURS} hours, and each try after that which fails "
                  f"the same way stops it again. Find why the event repeats and fix the "
                  f"cause.",
            proposal_key=f"event-loop:{instance_key}:{event}:{ticket}", conn=conn)
    except (_work_store.ProposalKeyHeld, _work_store.ProposalSuppressed):
        pass
    except Exception as e:
        conn.execute("ROLLBACK TO event_loop_item")
        emit(_loops.LOOP_ITEM_FILE_ERROR,
             f"{event} ticket={ticket}: could not file the loop item: {type(e).__name__}: {e}",
             meta={"ticket": ticket, "event": event},
             job=job, instance_key=instance_key, conn=conn)
    conn.execute("RELEASE event_loop_item")


MAX_LOG_LINES = 50000

NOISE_RETENTION_DAYS = 7
EVENT_RETENTION_DAYS = 60
INVOCATION_TEXT_RETENTION_DAYS = 30
PRUNE_BATCH = 5000


def _prune_batches(sql: str, *params) -> int:
    """Run one bounded write per transaction until it touches no row.

    A small batch keeps each write lock short, so the worker threads that
    emit events keep running while a large backlog is pruned."""
    total = 0
    while True:
        with _db.tx() as conn:
            n = conn.execute(sql, (*params, PRUNE_BATCH)).rowcount
        total += n
        if n < PRUNE_BATCH:
            return total


def prune(now: datetime | None = None) -> dict:
    """Delete noise events older than NOISE_RETENTION_DAYS, every event older
    than EVENT_RETENTION_DAYS, the read state of every event that no longer
    exists, and blank the prompt and output of model calls older than
    INVOCATION_TEXT_RETENTION_DAYS.

    The model call row stays, so its cost, tokens and duration still count."""
    now = now or datetime.now(timezone.utc)
    noise = _prune_batches(
        "DELETE FROM log_events WHERE rowid IN ("
        "  SELECT rowid FROM log_events WHERE ts < ?"
        "  AND json_extract(meta, '$.category') = 'noise' LIMIT ?)",
        (now - timedelta(days=NOISE_RETENTION_DAYS)).isoformat())
    expired = _prune_batches(
        "DELETE FROM log_events WHERE rowid IN ("
        "  SELECT rowid FROM log_events WHERE ts < ? LIMIT ?)",
        (now - timedelta(days=EVENT_RETENTION_DAYS)).isoformat())
    orphaned = _prune_batches(
        "DELETE FROM log_read_state WHERE rowid IN ("
        "  SELECT r.rowid FROM log_read_state r WHERE NOT EXISTS ("
        "    SELECT 1 FROM log_events e"
        "    WHERE e.instance_key = r.instance_key AND e.id = r.event_id) LIMIT ?)")
    blanked = _prune_batches(
        "UPDATE claude_invocations SET prompt = '', output = '' WHERE rowid IN ("
        "  SELECT rowid FROM claude_invocations WHERE started_at < ?"
        "  AND (prompt != '' OR COALESCE(output, '') != '') LIMIT ?)",
        (now - timedelta(days=INVOCATION_TEXT_RETENTION_DAYS)).isoformat())
    return {"noise_deleted": noise, "expired_deleted": expired,
            "read_state_deleted": orphaned, "invocations_blanked": blanked}


def get_events(limit: int = 100, after: str | None = None, unread_only: bool = False) -> list[dict]:
    instance_key = _active_instance_key()
    job = _active_job_key()
    if not instance_key or not job:
        return []

    query = """
        SELECT e.id, e.job, e.event, e.summary, e.ts,
               COALESCE(json_extract(e.links, '$'), '{}') as links,
               COALESCE(json_extract(e.meta, '$'), '{}') as meta,
               (r.event_id IS NOT NULL) as read
        FROM log_events e
        LEFT JOIN log_read_state r ON r.instance_key=e.instance_key AND r.event_id=e.id
        WHERE e.instance_key=? AND e.job=?
    """
    params = [instance_key, job]

    if after:
        query += " AND e.ts > ?"
        params.append(after)

    query += " ORDER BY e.ts DESC LIMIT ?"
    params.append(MAX_LOG_LINES)

    rows = _db.query_all(query, tuple(params))
    events = []
    for row in rows:
        ev = dict(row)
        ev["links"] = json.loads(ev.get("links") or "{}")
        ev["meta"] = json.loads(ev.get("meta") or "{}")
        ev["read"] = bool(ev["read"])
        if unread_only and ev["read"]:
            continue
        events.append(ev)

    return events[:limit]


def get_events_for_ticket(ticket_key: str, limit: int = 200) -> list[dict]:
    """Events that reference a ticket, filtered at the SQL level so they are
    found regardless of how many unrelated (mostly noise) events were emitted
    since. get_events() fetches the globally-most-recent N then filters in
    Python, which loses a ticket's events behind the firehose of job churn.
    Excludes category=noise job churn so meaningful events aren't crowded out."""
    instance_key = _active_instance_key()
    job = _active_job_key()
    if not instance_key or not job:
        return []
    like = f"%{ticket_key}%"
    rows = _db.query_all(
        """
        SELECT e.id, e.job, e.event, e.summary, e.ts,
               COALESCE(json_extract(e.links, '$'), '{}') as links,
               COALESCE(json_extract(e.meta, '$'), '{}') as meta,
               (r.event_id IS NOT NULL) as read
        FROM log_events e
        LEFT JOIN log_read_state r ON r.instance_key=e.instance_key AND r.event_id=e.id
        WHERE e.instance_key=? AND e.job=?
          AND (e.summary LIKE ? OR e.meta LIKE ?)
          AND COALESCE(json_extract(e.meta, '$.category'), '') != 'noise'
        ORDER BY e.ts DESC LIMIT ?
        """,
        (instance_key, job, like, like, limit),
    )
    events = []
    for row in rows:
        ev = dict(row)
        ev["links"] = json.loads(ev.get("links") or "{}")
        ev["meta"] = json.loads(ev.get("meta") or "{}")
        ev["read"] = bool(ev["read"])
        events.append(ev)
    return events


def get_all_events_for_ticket(ticket_key: str, limit: int = 5000) -> list[dict]:
    """Every non-noise event for a ticket, oldest first.

    get_events_for_ticket() answers "what happened lately" and caps at 200
    newest-first, which is the wrong shape for a timeline: a ticket with 150
    PR-comment events loses its own creation. This returns the whole record
    in the order it happened."""
    instance_key = _active_instance_key()
    job = _active_job_key()
    if not instance_key or not job:
        return []
    like = f"%{ticket_key}%"
    rows = _db.query_all(
        """
        SELECT e.id, e.job, e.event, e.summary, e.ts,
               COALESCE(json_extract(e.links, '$'), '{}') as links,
               COALESCE(json_extract(e.meta, '$'), '{}') as meta
        FROM log_events e
        WHERE e.instance_key=? AND e.job=?
          AND (e.summary LIKE ? OR e.meta LIKE ?)
          AND COALESCE(json_extract(e.meta, '$.category'), '') != 'noise'
        ORDER BY e.ts ASC LIMIT ?
        """,
        (instance_key, job, like, like, limit),
    )
    events = []
    for row in rows:
        ev = dict(row)
        ev["links"] = json.loads(ev.get("links") or "{}")
        ev["meta"] = json.loads(ev.get("meta") or "{}")
        events.append(ev)
    return events


def get_events_for_comment(comment_id: str, limit: int = 100) -> list[dict]:
    """Events for a single comment ('sub-ticket'), assembled from log_events
    whose meta.comment_id matches. This is the per-comment lifecycle timeline
    (detected -> code written -> pushed -> resolved). Ordered oldest-first so
    the UI reads top-to-bottom as the work progressed."""
    instance_key = _active_instance_key()
    job = _active_job_key()
    if not instance_key or not job:
        return []
    rows = _db.query_all(
        """
        SELECT e.id, e.job, e.event, e.summary, e.ts,
               COALESCE(json_extract(e.links, '$'), '{}') as links,
               COALESCE(json_extract(e.meta, '$'), '{}') as meta,
               (r.event_id IS NOT NULL) as read
        FROM log_events e
        LEFT JOIN log_read_state r ON r.instance_key=e.instance_key AND r.event_id=e.id
        WHERE e.instance_key=? AND e.job=?
          AND CAST(json_extract(e.meta, '$.comment_id') AS TEXT) = ?
        ORDER BY e.ts ASC LIMIT ?
        """,
        (instance_key, job, str(comment_id), limit),
    )
    events = []
    for row in rows:
        ev = dict(row)
        ev["links"] = json.loads(ev.get("links") or "{}")
        ev["meta"] = json.loads(ev.get("meta") or "{}")
        ev["read"] = bool(ev["read"])
        events.append(ev)
    return events


def dismiss(event_id: str):
    _dismiss_ids({event_id})


def dismiss_ids(event_ids) -> int:
    """Dismiss a batch in a single atomic write. Returns how many were added."""
    ids = set(event_ids) if not isinstance(event_ids, set) else event_ids
    return _dismiss_ids(ids)


def _dismiss_ids(new_ids: set) -> int:
    instance_key = _active_instance_key()
    if not instance_key:
        return 0
    existing = {r["event_id"] for r in _db.query_all(
        "SELECT event_id FROM log_read_state WHERE instance_key=?", (instance_key,)
    )}
    to_add = new_ids - existing
    for eid in to_add:
        _db.execute("INSERT OR IGNORE INTO log_read_state(instance_key, event_id) VALUES(?,?)", (instance_key, eid))
    return len(to_add)


def dismiss_all():
    instance_key = _active_instance_key()
    job = _active_job_key()
    if not instance_key or not job:
        return
    with _db.tx() as conn:
        conn.execute(
            "INSERT OR IGNORE INTO log_read_state(instance_key, event_id) "
            "SELECT instance_key, id FROM log_events WHERE instance_key=? AND job=?",
            (instance_key, job)
        )
        conn.execute(
            "DELETE FROM log_events WHERE instance_key=? AND job=? AND id NOT IN ("
            "  SELECT id FROM log_events WHERE instance_key=? AND job=? ORDER BY ts DESC LIMIT ?"
            ")",
            (instance_key, job, instance_key, job, MAX_LOG_LINES)
        )
