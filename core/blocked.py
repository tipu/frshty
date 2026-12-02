"""A durable record of an action that was tried and blocked.

A cron tick decides from outside state alone whether work is owed. Without a
record of the last try, a blocked action looks the same as an action that was
never tried, and the next tick runs it again. DEV-624 ran sync_pr_base 74,762
times in 6 days this way. One PR with commits by another author had its
push refused 235 times, two more each time main moved.

One row names a resource (a ticket key, or a PR as "repo#id"), an action and
the blocker that stopped it. The wake column holds the input that has to
change before one more try is worth it: the PR branch head for a base sync,
the ticket digest for a job the loop detector stopped. A job block also
lapses after JOB_BLOCK_HOURS, so an outside cause that clears with no ticket
change (a provider outage) costs one run per window, not a stuck ticket. A
failure event block has no wake input and wakes only at that lapse, because
the scan that emits the event writes the ticket on every pass. An operator
retry clears the block. A new commit on main
is not a wake input, because it does not change a foreign author, a dirty
worktree or a missing token.

A write here never fails its caller. A database error is emitted as an event
and the caller goes on. A gate that cannot read the record lets the job run,
and says so on the event feed.
"""
from datetime import datetime, timedelta, timezone

import core.db as db
import core.log as log
import core.loops as loops
import core.state as state

SYNC_BASE = "sync_base"
JOB_PREFIX = "job:"
EVENT_PREFIX = "event:"
BLOCKABLE_EVENTS = ("ticket_merge_error",)
UNBLOCKED_TASKS = ("advance_ticket",)
JOB_BLOCK_HOURS = 2


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _resolve(instance_key: str) -> str:
    if instance_key:
        return instance_key
    try:
        return state.active_instance_key()
    except RuntimeError:
        return ""


def _failed(what: str, resource: str, action: str, error: Exception) -> None:
    log.emit("blocked_attempts_failed",
             f"Could not {what} the blocked record {action} {resource}: "
             f"{type(error).__name__}: {error}",
             meta={"resource": resource, "action": action, "what": what,
                   "error": f"{type(error).__name__}: {error}"})


def blocker_of(result: str, error: str = "") -> str:
    """The key of one blocker: the outcome and its error without the parts
    that change between tries of the same blocker."""
    text = loops.normalize_reason(error)
    return f"{result}: {text}" if text else result


def record(resource: str, action: str, blocker: str, error: str = "", wake: str = "",
           *, instance_key: str = "") -> int:
    """Count one blocked try. Returns the tries on record for this blocker,
    or 0 when the row could not be written."""
    key = _resolve(instance_key)
    if not key or not resource:
        return 0
    try:
        with db.tx() as c:
            return _record_in(c, key, resource, action, blocker, error, wake)
    except Exception as e:
        _failed("write", resource, action, e)
        return 0


def _record_in(c, instance_key: str, resource: str, action: str, blocker: str,
               error: str, wake: str) -> int:
    now = _now()
    c.execute(
        "INSERT INTO blocked_attempts"
        " (instance_key, resource, action, blocker, error, wake, attempts, first_at, last_at)"
        " VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?)"
        " ON CONFLICT(instance_key, resource, action, blocker) DO UPDATE SET"
        "  error=excluded.error, wake=excluded.wake,"
        "  attempts=blocked_attempts.attempts+1, last_at=excluded.last_at",
        (instance_key, resource, action, blocker, error[:500], wake, now, now))
    row = c.execute(
        "SELECT attempts FROM blocked_attempts"
        " WHERE instance_key=? AND resource=? AND action=? AND blocker=?",
        (instance_key, resource, action, blocker)).fetchone()
    return int(row["attempts"]) if row else 0


def find(resource: str, action: str, *, instance_key: str = "") -> list[dict]:
    key = _resolve(instance_key)
    if not key or not resource:
        return []
    return db.query_all(
        "SELECT * FROM blocked_attempts WHERE instance_key=? AND resource=? AND action=?"
        " ORDER BY last_at DESC", (key, resource, action))


def clear(resource: str, action: str, *, instance_key: str = "") -> None:
    """Forget every blocker of this action: it succeeded, or its blocker
    went away."""
    key = _resolve(instance_key)
    if not key or not resource:
        return
    try:
        db.execute("DELETE FROM blocked_attempts WHERE instance_key=? AND resource=? AND action=?",
                   (key, resource, action))
    except Exception as e:
        _failed("clear", resource, action, e)


def _ticket_digest(instance_key: str, ticket_key: str) -> str:
    with db.cursor() as c:
        return loops.ticket_digest_in(c, instance_key, ticket_key)


def job_blocker(status: str, reason: str | None) -> str:
    return blocker_of("failed" if status in ("failed", "partial") else status, reason or "")


def block_job(instance_key: str, ticket_key: str | None, task: str, status: str,
              reason: str | None) -> bool:
    """Stop the next run of a task the loop detector caught. The block holds
    until the ticket state changes. Returns whether a block was written."""
    if not ticket_key or task in UNBLOCKED_TASKS:
        return False
    try:
        wake = _ticket_digest(instance_key, ticket_key)
    except Exception as e:
        _failed("read the ticket for", ticket_key, JOB_PREFIX + task, e)
        return False
    return record(ticket_key, JOB_PREFIX + task, job_blocker(status, reason), reason or "",
                  wake, instance_key=instance_key) > 0


def job_blocked(instance_key: str, ticket_key: str | None, task: str) -> dict | None:
    """The block that stops this job, or None. A block whose ticket state
    has changed since it was written, or that is older than JOB_BLOCK_HOURS,
    no longer stops the job: the change or the lapse buys one more try."""
    if not ticket_key or task in UNBLOCKED_TASKS:
        return None
    return _active_block(instance_key, ticket_key, JOB_PREFIX + task, by_digest=True)


def _active_block(instance_key: str, ticket_key: str, action: str,
                  by_digest: bool) -> dict | None:
    try:
        rows = find(ticket_key, action, instance_key=instance_key)
        if not rows:
            return None
        digest = _ticket_digest(_resolve(instance_key), ticket_key) if by_digest else ""
    except Exception as e:
        _failed("read", ticket_key, action, e)
        return None
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=JOB_BLOCK_HOURS)).isoformat()
    for row in rows:
        if row["wake"] == digest and row["last_at"] >= cutoff:
            return row
    return None


def clear_job(instance_key: str, ticket_key: str, task: str) -> None:
    clear(ticket_key, JOB_PREFIX + task, instance_key=instance_key)


def after_job(instance_key: str, ticket_key: str | None, task: str, status: str,
              reason: str | None) -> bool:
    """Settle the block of a job that ran after its wake. The same failure
    again blocks the task again at once, so a woken loop costs one run, not
    another LOOP_THRESHOLD runs. Any other outcome clears the block. Returns
    whether the task is blocked again."""
    if not ticket_key or task in UNBLOCKED_TASKS:
        return False
    try:
        rows = find(ticket_key, JOB_PREFIX + task, instance_key=instance_key)
    except Exception as e:
        _failed("read", ticket_key, JOB_PREFIX + task, e)
        return False
    if not rows:
        return False
    blocker = job_blocker(status, reason)
    if status in ("failed", "partial") and any(r["blocker"] == blocker for r in rows):
        return block_job(instance_key, ticket_key, task, status, reason)
    clear(ticket_key, JOB_PREFIX + task, instance_key=instance_key)
    return False


def block_event(c, instance_key: str, ticket_key: str | None, event: str,
                summary: str) -> bool:
    """Stop the source of a failure event the loop detector caught. c is the
    open transaction that wrote the event. The block holds for
    JOB_BLOCK_HOURS. The ticket digest is no wake input here: the scan that
    emits the event also counts its polls into the ticket, so the digest
    changes on every pass. Only an event in BLOCKABLE_EVENTS is blocked,
    because only its source reads event_blocked. Returns whether a block was
    written."""
    if not ticket_key or event not in BLOCKABLE_EVENTS:
        return False
    return _record_in(c, instance_key, ticket_key, EVENT_PREFIX + event,
                      blocker_of(event, summary), summary, "") > 0


def event_blocked(ticket_key: str | None, event: str, *, instance_key: str = "") -> dict | None:
    """The block that stops the source of this event on this ticket, or None.
    A block older than JOB_BLOCK_HOURS buys one more try."""
    if not ticket_key or event not in BLOCKABLE_EVENTS:
        return None
    return _active_block(instance_key, ticket_key, EVENT_PREFIX + event, by_digest=False)


def clear_event(ticket_key: str, event: str, *, instance_key: str = "") -> None:
    clear(ticket_key, EVENT_PREFIX + event, instance_key=instance_key)


def after_event(c, instance_key: str, ticket_key: str | None, event: str,
                summary: str) -> bool:
    """Settle the block of an event source that ran after its wake. The same
    failure again blocks the source again at once, so a woken loop costs one
    try, not another LOOP_THRESHOLD tries. A different failure clears the
    block. Returns whether the source is blocked again."""
    if not ticket_key or event not in BLOCKABLE_EVENTS:
        return False
    rows = c.execute(
        "SELECT blocker FROM blocked_attempts WHERE instance_key=? AND resource=? AND action=?",
        (instance_key, ticket_key, EVENT_PREFIX + event)).fetchall()
    if not rows:
        return False
    if any(r["blocker"] == blocker_of(event, summary) for r in rows):
        return block_event(c, instance_key, ticket_key, event, summary)
    c.execute("DELETE FROM blocked_attempts WHERE instance_key=? AND resource=? AND action=?",
              (instance_key, ticket_key, EVENT_PREFIX + event))
    return False
