"""The sign-in health of every integration that frshty reads through a login.

Each integration reports to this module where it already talks to its
service: record_ok when a call went through, record_broken when the service
said the login is gone. One row per instance and integration holds the result,
and the board shows the rows as the sign-in panel.

An integration whose login is gone opens one proposal on /tasks that names
the fix. The row keeps that task's id until the login works again, so the
outage opens no second task, whatever the operator does with the first one.
The first record_ok after the outage clears the row and closes the task when
nobody has approved it yet. The next outage opens a new task.

An integration id is a kind from INTEGRATIONS, or a kind and a name joined by
a colon: `gh:<account>` for one gh account and `peer:<key>` for the link to
one federated board. A kind with a grace period opens its task only when the
row has been broken that long, because one failed call of it is often a blip:
a browser that is still loading, or a peer that restarts.
"""
import sys
from datetime import datetime, timedelta, timezone

import core.db as db
import core.log as log
import core.state as state
from services import work_store

OK = "ok"
BROKEN = "broken"
RECOVERED_REASON = "Sign-in works again"
BROKEN_EVENT = "auth_broken"
RECOVERED_EVENT = "auth_recovered"
TASK_EVENT = "auth_task_opened"
OK_WRITE_SECONDS = 300
MAX_ERROR_CHARS = 500

INTEGRATIONS = {
    "upwork": {
        "label": "Upwork",
        "grace_minutes": 30,
        "fix": ("Open the Chrome that the Upwork reader drives on the host (the"
                " [upwork] cdp_url of the instance config) and sign in to"
                " upwork.com. When a fresh upwork.com tab there shows the Cloudflare"
                " \"Verify you are human\" check, tick it by hand. The next"
                " upwork_scan clears this row."),
    },
    "gvoice": {
        "label": "Google Voice",
        "grace_minutes": 0,
        "fix": ("Run `scripts/instance.py gvoice-login config/{instance}.toml` on"
                " the host and sign in to Google Voice. The next"
                " direct_inbox_scan clears this row."),
    },
    "gmail": {
        "label": "Gmail",
        "grace_minutes": 0,
        "fix": ("When the error says \"Failed to authenticate\", the claude login of"
                " the instance expired: run `docker exec -it frshty-{instance} claude`"
                " on the host and log in. Otherwise reconnect the Gmail connector at"
                " claude.ai, Settings, Connectors, with the account that this"
                " instance's claude runs as. The next direct_inbox_scan clears this row."),
    },
    "billcom": {
        "label": "Bill.com",
        "grace_minutes": 0,
        "fix": ("Sign in at bill.com with BILLCOM_EMAIL and BILLCOM_PASSWORD from"
                " the instance secrets. Update the secrets when the password"
                " changed, then reload the instance. The next Bill.com call clears"
                " this row."),
    },
    "gh": {
        "label": "gh CLI{name_suffix}",
        "grace_minutes": 0,
        "fix": ("Run `docker exec -it frshty-{instance} gh auth login` on the host,"
                " or refresh the token of the gh account{name_suffix}. The next gh"
                " call clears this row."),
    },
    "peer": {
        "label": "{name} link",
        "objective": "Reconnect the {label} on {instance}",
        "grace_minutes": 15,
        "fix": ("Check that the {name} host is awake and its frshty answers at the"
                " base_url in config/peers.toml. The next board call to {name}"
                " clears this row."),
    },
}

OBJECTIVE = "Sign in to {label} again on {instance}"
BRIEF = """

## What happened

- instance: {instance}
- integration: {label}
- broken since: {since}
- last error: {error}

## How to fix it

{fix}

frshty closes this task by itself when the {label} sign-in works again, and
opens no second task for this outage.
"""

def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat()


def _split(integration: str) -> tuple[str, str]:
    kind, _, name = integration.partition(":")
    return kind, name


def describe(integration: str, instance_key: str) -> dict:
    """The label, the fix and the grace period of one integration id."""
    kind, name = _split(integration)
    spec = INTEGRATIONS[kind]
    values = {"instance": instance_key or "this instance", "name": name,
              "name_suffix": f" {name}" if name else ""}
    label = spec["label"].format(**values)
    return {"label": label,
            "objective": spec.get("objective", OBJECTIVE).format(label=label, **values),
            "fix": spec["fix"].format(**values),
            "grace_minutes": spec["grace_minutes"]}


def _open_task(c, instance_key: str, integration: str, row: dict,
               stamp: str) -> int | None:
    info = describe(integration, instance_key)
    objective = info["objective"]
    brief = BRIEF.format(instance=instance_key or "(unknown)", label=info["label"],
                         since=row["broken_since"], error=row["last_error"] or "(none)",
                         fix=info["fix"])
    note = f"{info['label']} sign-in broken since {row['broken_since']}"
    try:
        item_id = work_store.create_proposal(
            objective, note=note, instance_key=instance_key,
            contexts=instance_key, brief=brief, conn=c, now=stamp,
            decline_hold=False)
    except work_store.ProposalKeyHeld:
        return None
    c.execute("UPDATE auth_health SET work_item_id = ? WHERE instance_key = ?"
              " AND integration = ?", (item_id, instance_key, integration))
    log.emit(TASK_EVENT,
             f"[{instance_key}] the {info['label']} sign-in is broken; opened task {item_id}",
             links={"detail": f"/tasks/{item_id}"},
             meta={"integration": integration, "work_item_id": item_id},
             instance_key=instance_key, conn=c)
    return item_id


def _failed(where: str, integration: str, e: Exception) -> None:
    print(f"auth_health_{where}_failed: {integration}: {type(e).__name__}: {e}",
          file=sys.stderr, flush=True)


def record_broken(integration: str, error: str, instance_key: str | None = None,
                  now: datetime | None = None, covered_by: int | None = None) -> int | None:
    """Record that the integration's login is gone. Returns the id of the task
    this call opened, or None when it opened none. `covered_by` is a task the
    caller already opened for the same outage: the row adopts it instead of
    opening a second one. A failure to write the row is printed and never
    raised, because the caller is in the middle of its own call to the
    service."""
    try:
        return _record_broken(integration, error, instance_key, now, covered_by)
    except Exception as e:
        _failed("record_broken", integration, e)
        return None


def _record_broken(integration: str, error: str, instance_key: str | None,
                   now: datetime | None, covered_by: int | None) -> int | None:
    instance_key = instance_key if instance_key is not None else state.active_instance_key()
    now = now or _now()
    stamp = _iso(now)
    error = (error or "").strip()[:MAX_ERROR_CHARS]
    info = describe(integration, instance_key)
    with db.tx() as c:
        row = c.execute("SELECT * FROM auth_health WHERE instance_key = ?"
                        " AND integration = ?", (instance_key, integration)).fetchone()
        if row is None or row["state"] != BROKEN:
            c.execute(
                "INSERT INTO auth_health(instance_key, integration, state, broken_since,"
                " last_error, last_checked_at) VALUES (?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(instance_key, integration) DO UPDATE SET state = excluded.state,"
                " broken_since = excluded.broken_since, last_error = excluded.last_error,"
                " last_checked_at = excluded.last_checked_at, work_item_id = NULL",
                (instance_key, integration, BROKEN, stamp, error, stamp))
            log.emit(BROKEN_EVENT, f"[{instance_key}] the {info['label']} sign-in is broken: {error}",
                     meta={"integration": integration, "error": error},
                     instance_key=instance_key, conn=c)
        else:
            c.execute("UPDATE auth_health SET last_error = ?, last_checked_at = ?"
                      " WHERE instance_key = ? AND integration = ?",
                      (error, stamp, instance_key, integration))
        row = dict(c.execute("SELECT * FROM auth_health WHERE instance_key = ?"
                             " AND integration = ?", (instance_key, integration)).fetchone())
        if row["work_item_id"] is not None:
            return None
        if covered_by is not None:
            c.execute("UPDATE auth_health SET work_item_id = ? WHERE instance_key = ?"
                      " AND integration = ?", (covered_by, instance_key, integration))
            return None
        since = datetime.fromisoformat(row["broken_since"])
        if now - since < timedelta(minutes=info["grace_minutes"]):
            return None
        return _open_task(c, instance_key, integration, row, stamp)


def _close_task(c, item_id: int, stamp: str) -> bool:
    closed = c.execute(
        "UPDATE work_items SET state = ?, stop_reason = ?, pending_question = '',"
        " snoozed_until = NULL, archived_at = ?, updated_at = ? WHERE id = ? AND state = ?",
        (work_store.CANCELED_STATE, RECOVERED_REASON, stamp, stamp, item_id,
         work_store.PROPOSED_STATE))
    if closed.rowcount != 1:
        return False
    c.execute("INSERT INTO work_events(work_item_id, kind, payload, created_at)"
              " VALUES (?, 'auth_recovered', '{}', ?)", (item_id, stamp))
    return True


def record_ok(integration: str, instance_key: str | None = None,
              now: datetime | None = None) -> None:
    """Record that a call through the integration's login went through. A row
    that is already ok is written at most once per OK_WRITE_SECONDS, because
    some integrations report on every call. A failure to
    write the row is printed and never raised, as in record_broken."""
    try:
        _record_ok(integration, instance_key, now)
    except Exception as e:
        _failed("record_ok", integration, e)


def _record_ok(integration: str, instance_key: str | None,
               now: datetime | None) -> None:
    instance_key = instance_key if instance_key is not None else state.active_instance_key()
    now = now or _now()
    held = db.query_one("SELECT state, last_checked_at FROM auth_health"
                        " WHERE instance_key = ? AND integration = ?",
                        (instance_key, integration))
    if (held is not None and held["state"] == OK
            and now - datetime.fromisoformat(held["last_checked_at"])
            < timedelta(seconds=OK_WRITE_SECONDS)):
        return
    stamp = _iso(now)
    info = describe(integration, instance_key)
    with db.tx() as c:
        row = c.execute("SELECT * FROM auth_health WHERE instance_key = ?"
                        " AND integration = ?", (instance_key, integration)).fetchone()
        c.execute(
            "INSERT INTO auth_health(instance_key, integration, state, last_ok_at,"
            " last_checked_at) VALUES (?, ?, ?, ?, ?)"
            " ON CONFLICT(instance_key, integration) DO UPDATE SET state = excluded.state,"
            " broken_since = NULL, last_error = '', last_ok_at = excluded.last_ok_at,"
            " last_checked_at = excluded.last_checked_at, work_item_id = NULL",
            (instance_key, integration, OK, stamp, stamp))
        if row is not None and row["state"] == BROKEN:
            item_id = row["work_item_id"]
            closed = item_id is not None and _close_task(c, item_id, stamp)
            tail = (f"; closed task {item_id}" if closed
                    else f"; task {item_id} stays open" if item_id is not None else "")
            log.emit(RECOVERED_EVENT,
                     f"[{instance_key}] the {info['label']} sign-in works again"
                     f" (broken since {row['broken_since']}){tail}",
                     meta={"integration": integration, "work_item_id": item_id,
                           "closed": closed},
                     instance_key=instance_key, conn=c)


def is_broken(integration: str, instance_key: str | None = None) -> bool:
    """Whether the row of this integration holds a sign-in outage now."""
    instance_key = instance_key if instance_key is not None else state.active_instance_key()
    row = db.query_one("SELECT state FROM auth_health WHERE instance_key = ?"
                       " AND integration = ?", (instance_key, integration))
    return row is not None and row["state"] == BROKEN


def rows() -> list[dict]:
    """The sign-in panel: every integration of every instance this process
    serves that reported, broken ones first."""
    out = []
    for row in db.query_all("SELECT * FROM auth_health"
                            " ORDER BY state = 'ok', instance_key, integration"):
        if _split(row["integration"])[0] not in INTEGRATIONS:
            continue
        info = describe(row["integration"], row["instance_key"])
        out.append({"instance_key": row["instance_key"],
                    "integration": row["integration"], "label": info["label"],
                    "state": row["state"], "broken_since": row["broken_since"],
                    "last_error": row["last_error"], "last_ok_at": row["last_ok_at"],
                    "last_checked_at": row["last_checked_at"],
                    "work_item_id": row["work_item_id"],
                    "fix": info["fix"] if row["state"] == BROKEN else ""})
    return out
