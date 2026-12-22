"""SQLite-backed state store for frshty features.

Preserves the legacy API:
    state.init(state_dir_path)
    state.load("tickets") -> dict
    state.save("tickets", {...})

Behind the scenes, every (instance_key, module) pair is stored as a JSON blob
row in the `kv` table of ~/.frshty/frshty.db. EXCEPT "tickets" which lives in
its own per-row `tickets` table — see load_ticket/save_ticket/update_ticket
below. Concurrent writers must use update_ticket (or save_ticket per ticket)
to avoid lost updates; the legacy state.save("tickets", whole_dict) is kept
as a compatibility shim for cold call sites only.

Contextvar overlay (state.use / state.reset) switches the active instance_key
per request for --multi mode.

Back-compat: init() accepts a Path (the legacy state_dir) and uses its
directory name as the instance_key.
"""
import json
from contextvars import ContextVar
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import core.db as db
from core.paths import db_path
from core.ticket_status import TicketStatus as _TicketStatus
from core.ticket_status import transition as _transition

FOREIGN_PRS_KEY = "foreign_prs"

_BLOCKED = _TicketStatus.blocked.value

_default_instance_key: str | None = None
_instance_key_cv: ContextVar[str | None] = ContextVar("frshty_instance_key", default=None)
_DB_INITIALIZED = False
_TICKETS_MIGRATED: set[str] = set()


def _ensure_db():
    global _DB_INITIALIZED
    if _DB_INITIALIZED:
        return
    if getattr(db, "_DB_PATH", None) is None:
        migrations = Path(__file__).resolve().parent.parent / "migrations"
        db.init(db_path(), migrations)
    _DB_INITIALIZED = True


def init(state_dir) -> None:
    """state_dir can be a Path (legacy) or the instance_key string."""
    global _default_instance_key
    if isinstance(state_dir, Path):
        _default_instance_key = state_dir.name
        state_dir.mkdir(parents=True, exist_ok=True)
    else:
        _default_instance_key = str(state_dir)
    _ensure_db()


def use(state_dir_or_key):
    """Per-request override for --multi mode. Accepts Path or instance_key string."""
    if isinstance(state_dir_or_key, Path):
        key = state_dir_or_key.name
        state_dir_or_key.mkdir(parents=True, exist_ok=True)
    else:
        key = str(state_dir_or_key)
    _ensure_db()
    return _instance_key_cv.set(key)


def reset(token) -> None:
    _instance_key_cv.reset(token)


def _active_key() -> str:
    k = _instance_key_cv.get()
    if k is not None:
        return k
    if _default_instance_key is None:
        raise RuntimeError("core.state not initialized; call state.init(state_dir) first")
    return _default_instance_key


def load(module: str) -> dict:
    _ensure_db()
    if module == "tickets":
        return list_tickets()
    row = db.query_one(
        "SELECT data FROM kv WHERE instance_key=? AND key=?",
        (_active_key(), module),
    )
    if not row or not row.get("data"):
        return {}
    try:
        val = json.loads(row["data"])
    except json.JSONDecodeError:
        try:
            import core.log as _log
            _log.emit(
                "state_load_corrupt",
                f"kv['{module}'] for instance {_active_key()} is not valid JSON; returning empty dict",
                meta={"module": module},
            )
        except Exception:
            pass
        return {}
    return val if isinstance(val, dict) else {}


def save(module: str, data: dict) -> None:
    _ensure_db()
    if module == "tickets":
        _save_tickets_dict(data)
        return
    now = datetime.now(timezone.utc).isoformat()
    payload = json.dumps(data, default=str)
    db.execute(
        "INSERT INTO kv(instance_key, key, data, updated_at) VALUES (?, ?, ?, ?) "
        "ON CONFLICT(instance_key, key) DO UPDATE SET data=excluded.data, updated_at=excluded.updated_at",
        (_active_key(), module, payload, now),
    )


def active_instance_key() -> str:
    return _active_key()


# --- per-ticket row API ---------------------------------------------------

def _migrate_kv_to_rows(instance: str) -> None:
    """One-time copy of kv['tickets'] → tickets rows for an instance."""
    if instance in _TICKETS_MIGRATED:
        return
    has_rows = db.query_one(
        "SELECT 1 AS x FROM tickets WHERE instance_key=? LIMIT 1", (instance,)
    )
    if has_rows:
        _TICKETS_MIGRATED.add(instance)
        return
    kv_row = db.query_one(
        "SELECT data FROM kv WHERE instance_key=? AND key='tickets'", (instance,)
    )
    if kv_row and kv_row.get("data"):
        try:
            existing = json.loads(kv_row["data"])
        except json.JSONDecodeError:
            existing = {}
        if isinstance(existing, dict) and existing:
            now = datetime.now(timezone.utc).isoformat()
            with db.tx() as c:
                for k, v in existing.items():
                    if not isinstance(v, dict):
                        continue
                    c.execute(
                        "INSERT OR IGNORE INTO tickets"
                        "(instance_key, ticket_key, status, slug, branch, url, external_status, auto_pr, data, updated_at)"
                        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (instance, k, v.get("status", "new"), v.get("slug"), v.get("branch"),
                         v.get("url"), v.get("external_status"),
                         (1 if v.get("auto_pr") else 0) if v.get("auto_pr") is not None else None,
                         json.dumps(v, default=str), now),
                    )
    _TICKETS_MIGRATED.add(instance)


_STALE_TICKET_KEYS = (
    "triage_count", "last_triage_at",
    "last_scrollback_hash", "last_scrollback_change_at",
    "stuck_logged", "restart_count", "last_restart_at",
)

_PR_SCHEDULED_OWNERS = {"new", "planning", "reviewing", "pr_ready", "merged"}


def _strip_stale(data: dict) -> dict:
    """Opportunistic removal of pre-refactor ticket fields. Converges old blobs
    to clean shape on next write; no migration script needed."""
    for k in _STALE_TICKET_KEYS:
        data.pop(k, None)
    if (data.get("status") or "new") not in _PR_SCHEDULED_OWNERS:
        data.pop("pr_scheduled_at", None)
    return data


_AUDITED_CO_FIELDS = (
    "ci_passed", "pr_scheduled_at", "external_status", "approval_status",
    "obsolete_at", "merged_external_status",
    "ci_fix_attempts", "conflict_resolution_attempts", "pr_attempts",
)


def _co_field_diff(prior: dict, new: dict) -> dict:
    diff: dict = {}
    p = prior or {}
    n = new or {}
    for f in _AUDITED_CO_FIELDS:
        pv, nv = p.get(f), n.get(f)
        if pv != nv:
            diff[f] = {"prior": pv, "new": nv}
    pp = len(p.get("prs") or [])
    np_ = len(n.get("prs") or [])
    if pp != np_:
        diff["prs_count"] = {"prior": pp, "new": np_}
    return diff


def _record_transition(
    instance: str,
    key: str,
    prior_status: str | None,
    new_status: str,
    prior: dict,
    new: dict,
    *,
    rejected: bool = False,
    rejection_reason: str = "",
    reason: str = "",
    conn=None,
) -> None:
    if not rejected and prior_status == new_status:
        return
    actor = ""
    try:
        import core.log as _log
        actor = _log._active_job_key() or ""
    except Exception:
        pass
    diff = {} if rejected else _co_field_diff(prior, new)
    sql = (
        "INSERT INTO ticket_transitions"
        "(instance_key, ticket_key, prior_status, new_status, rejected,"
        " rejection_reason, actor, reason, co_field_diff, ts) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
    )
    params = (
        instance, key, prior_status, new_status,
        1 if rejected else 0, rejection_reason or "",
        actor, reason or "",
        json.dumps(diff, default=str),
        datetime.now(timezone.utc).isoformat(),
    )
    try:
        if conn is not None:
            conn.execute(sql, params)
        else:
            db.execute(sql, params)
    except Exception as e:
        try:
            import core.log as _log
            _log.emit(
                "ticket_transition_log_failed",
                f"audit insert failed for {key}: {type(e).__name__}: {e}",
                meta={"ticket": key, "error": type(e).__name__},
            )
        except Exception:
            pass


def _row_to_ticket(row: dict, key: str = "") -> dict:
    raw = row.get("data") or "{}"
    corrupt = False
    try:
        v = json.loads(raw)
    except json.JSONDecodeError:
        v, corrupt = {}, True
    if not isinstance(v, dict):
        v, corrupt = {}, True
    if corrupt:
        try:
            import core.log as _log
            _log.emit(
                "ticket_state_corrupt",
                f"ticket {key or row.get('ticket_key') or '?'} for instance {_active_key()} "
                f"has unreadable state; NOT treating as a fresh ticket",
                meta={"ticket": key or row.get("ticket_key", ""), "raw": str(raw)[:300]},
            )
        except Exception:
            pass
    return v


def load_ticket(key: str) -> dict | None:
    _ensure_db()
    instance = _active_key()
    _migrate_kv_to_rows(instance)
    row = db.query_one(
        "SELECT data FROM tickets WHERE instance_key=? AND ticket_key=?",
        (instance, key),
    )
    return _row_to_ticket(row, key) if row else None


def list_tickets() -> dict:
    _ensure_db()
    instance = _active_key()
    _migrate_kv_to_rows(instance)
    rows = db.query_all(
        "SELECT ticket_key, data FROM tickets WHERE instance_key=?",
        (instance,),
    )
    return {r["ticket_key"]: _row_to_ticket(r, r["ticket_key"]) for r in rows}


class TicketStateError(ValueError):
    """Raised when a ticket write violates status invariants."""


def _validate_ticket_invariants(data: dict, key: str = "") -> None:
    status = data.get("status")
    if status == "merged" and not data.get("merged_external_status"):
        raise TicketStateError(
            f"ticket {key or '?'}: status=merged requires merged_external_status"
        )


def _maybe_fire_release_trigger(instance: str, key: str,
                                new_status: str | None,
                                prior_status: str | None) -> None:
    """Fire the release-inspection trigger if status transitioned. Best-effort:
    failures are logged but never raised so they can't break the ticket write.
    Called from save_ticket, update_ticket, and _save_tickets_dict."""
    if prior_status == new_status:
        return
    try:
        from features import releases as _releases
        _releases.maybe_trigger_inspect(instance, key, new_status, prior_status)
    except Exception as _e:
        try:
            import core.log as _log
            _log.emit(
                "release_trigger_error",
                f"maybe_trigger_inspect failed for {key}: {type(_e).__name__}: {_e}",
                meta={"ticket": key},
            )
        except Exception:
            pass


def save_ticket(key: str, data: dict) -> None:
    _ensure_db()
    instance = _active_key()
    _migrate_kv_to_rows(instance)
    _strip_stale(data)
    _validate_ticket_invariants(data, key)
    transition_reason = data.pop("_transition_reason", "")
    now = datetime.now(timezone.utc).isoformat()
    auto_pr = data.get("auto_pr")
    with db.tx() as c:
        prior_row = c.execute(
            "SELECT data, status FROM tickets WHERE instance_key=? AND ticket_key=?",
            (instance, key),
        ).fetchone()
        prior_status = prior_row["status"] if prior_row else None
        prior_data = _row_to_ticket(dict(prior_row)) if prior_row else {}
        c.execute(
            "INSERT INTO tickets"
            "(instance_key, ticket_key, status, slug, branch, url, external_status, auto_pr,"
            " source, approval_status, obsolete_at, release_key, data, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(instance_key, ticket_key) DO UPDATE SET"
            "  status=excluded.status, slug=excluded.slug, branch=excluded.branch, url=excluded.url,"
            "  external_status=excluded.external_status, auto_pr=excluded.auto_pr,"
            "  source=excluded.source, approval_status=excluded.approval_status,"
            "  obsolete_at=excluded.obsolete_at, release_key=excluded.release_key,"
            "  data=excluded.data, updated_at=excluded.updated_at",
            (instance, key, data.get("status", "new"), data.get("slug"), data.get("branch"),
             data.get("url"), data.get("external_status"),
             (1 if auto_pr else 0) if auto_pr is not None else None,
             data.get("source", "jira"), data.get("approval_status"), data.get("obsolete_at"),
             data.get("release_key"), json.dumps(data, default=str), now),
        )
    _record_transition(
        instance, key, prior_status, data.get("status", "new"),
        prior_data, data, reason=transition_reason,
    )
    _maybe_fire_release_trigger(instance, key, data.get("status", "new"), prior_status)


def delete_ticket(key: str) -> None:
    _ensure_db()
    instance = _active_key()
    db.execute(
        "DELETE FROM tickets WHERE instance_key=? AND ticket_key=?",
        (instance, key),
    )


def _record_block_origin(merged: dict, prior_status: str) -> None:
    """Remember which stage parked a ticket in `blocked`, and forget it on the
    way out.

    `blocked` is entered from planning, reviewing, testing or proving when a
    task hard-fails and the repo gate has to be released. The stage is the only
    thing that says where a resume may go, and the status column alone does not
    carry it, so an operator resuming a blocked ticket would otherwise be
    choosing a stage rather than returning to one.
    """
    if merged.get("status") == _BLOCKED:
        if prior_status != _BLOCKED:
            merged["blocked_from"] = prior_status
        return
    merged.pop("blocked_from", None)


def _blocked_origin(key: str, current: dict) -> str | None:
    """The stage a blocked ticket was parked from.

    `_record_block_origin` writes it onto the row from now on. A ticket that was
    already blocked when that started has no such field, and reading it as "no
    history" would strand it: its only exit would be `new`, which is the
    restart this exists to avoid. The transition that parked it is recorded, so
    read the stage from there instead. Called outside the ticket transaction —
    `update_ticket` holds a write lock that a second connection would wait on.
    """
    recorded = current.get("blocked_from")
    if recorded or current.get("status") != _BLOCKED:
        return recorded
    row = db.query_one(
        "SELECT prior_status FROM ticket_transitions"
        " WHERE instance_key=? AND ticket_key=? AND new_status=? AND rejected=0"
        " ORDER BY id DESC LIMIT 1",
        (_active_key(), key, _BLOCKED),
    )
    return row["prior_status"] if row else None


def transition_ticket(key: str, new_status: str, *, reason: str = "",
                      in_tx: Callable[[Any], None] | None = None,
                      operator: bool = False, **fields) -> dict:
    """Atomically transition a ticket to new_status with optional co-field updates.

    Enforces the legal-transition graph via core.ticket_status.transition() and
    the per-status invariants via _validate_ticket_invariants. Raises
    TicketStateError if the ticket doesn't exist, the transition is illegal,
    or a required co-field is missing after the merge.
    """
    current = load_ticket(key)
    if current is None:
        raise TicketStateError(f"ticket {key}: not found, cannot transition")
    prior_status = current.get("status", "new")
    blocked_from = _blocked_origin(key, current)
    try:
        _transition(prior_status, new_status, blocked_from=blocked_from,
                    operator=operator)
    except ValueError as e:
        _record_transition(
            _active_key(), key, prior_status, new_status,
            current, current,
            rejected=True, rejection_reason=str(e), reason=reason,
        )
        raise TicketStateError(str(e)) from e

    def _mutate(cur: dict) -> dict:
        if not cur:
            raise TicketStateError(f"ticket {key}: not found, cannot transition")
        merged = dict(cur)
        cur_status = cur.get("status", "new")
        try:
            merged["status"] = _transition(
                cur_status, new_status,
                blocked_from=cur.get("blocked_from") or blocked_from,
                operator=operator)
        except ValueError as e:
            raise TicketStateError(str(e)) from e
        _record_block_origin(merged, cur_status)
        for k, v in fields.items():
            if v is None:
                merged.pop(k, None)
            else:
                merged[k] = v
        if reason:
            merged["_transition_reason"] = reason
        return merged
    result = update_ticket(key, _mutate, in_tx=in_tx)
    if result is None:
        raise TicketStateError(f"ticket {key}: vanished during transition")
    return result


def reset_ticket(key: str, *, target: str = "new", reason: str = "", **fields) -> dict:
    """Force a ticket to an earlier status WITHOUT the legal-transition check.

    For explicit user-initiated resets (add-note, restart) where the re-plan
    pipeline's own preconditions/postconditions are the real correctness gate,
    not the forward-pipeline transition graph. Per-status invariants are still
    enforced and the transition is still recorded (via update_ticket).
    """
    current = load_ticket(key)
    if current is None:
        raise TicketStateError(f"ticket {key}: not found, cannot reset")

    def _mutate(cur: dict) -> dict:
        if not cur:
            raise TicketStateError(f"ticket {key}: not found, cannot reset")
        merged = dict(cur)
        merged["status"] = target
        for k, v in fields.items():
            if v is None:
                merged.pop(k, None)
            else:
                merged[k] = v
        if reason:
            merged["_transition_reason"] = reason
        return merged

    result = update_ticket(key, _mutate)
    if result is None:
        raise TicketStateError(f"ticket {key}: vanished during reset")
    return result


def update_ticket(key: str, mutate: Callable[[dict], dict | None], *,
                  in_tx: Callable[[Any], None] | None = None) -> dict | None:
    """Transactional read-modify-write on a single ticket. Atomic against
    other update_ticket / save_ticket calls. Pass a mutator that takes the
    current dict (or {} if missing) and returns the new dict, or None to
    delete. Returns the saved dict, or None if deleted/no-op. in_tx, when
    given, runs on the same connection after the ticket row is written, so
    its writes commit or roll back together with the ticket."""
    _ensure_db()
    instance = _active_key()
    _migrate_kv_to_rows(instance)
    now = datetime.now(timezone.utc).isoformat()
    with db.tx() as c:
        row = c.execute(
            "SELECT data FROM tickets WHERE instance_key=? AND ticket_key=?",
            (instance, key),
        ).fetchone()
        current = _row_to_ticket(dict(row)) if row else {}
        new = mutate(current)
        if new is None:
            c.execute(
                "DELETE FROM tickets WHERE instance_key=? AND ticket_key=?",
                (instance, key),
            )
            return None
        _strip_stale(new)
        _validate_ticket_invariants(new, key)
        transition_reason = new.pop("_transition_reason", "")
        auto_pr = new.get("auto_pr")
        c.execute(
            "INSERT INTO tickets"
            "(instance_key, ticket_key, status, slug, branch, url, external_status, auto_pr,"
            " source, approval_status, obsolete_at, release_key, data, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
            " ON CONFLICT(instance_key, ticket_key) DO UPDATE SET"
            "  status=excluded.status, slug=excluded.slug, branch=excluded.branch, url=excluded.url,"
            "  external_status=excluded.external_status, auto_pr=excluded.auto_pr,"
            "  source=excluded.source, approval_status=excluded.approval_status,"
            "  obsolete_at=excluded.obsolete_at, release_key=excluded.release_key,"
            "  data=excluded.data, updated_at=excluded.updated_at",
            (instance, key, new.get("status", "new"), new.get("slug"), new.get("branch"),
             new.get("url"), new.get("external_status"),
             (1 if auto_pr else 0) if auto_pr is not None else None,
             new.get("source", "jira"), new.get("approval_status"), new.get("obsolete_at"),
             new.get("release_key"), json.dumps(new, default=str), now),
        )
        prior_status = current.get("status") if current else None
        _record_transition(
            instance, key, prior_status, new.get("status", "new"),
            current, new, reason=transition_reason, conn=c,
        )
        if in_tx is not None:
            in_tx(c)
        _maybe_fire_release_trigger(instance, key, new.get("status"), prior_status)
        return new


def _save_tickets_dict(data: dict) -> None:
    """Compatibility shim for legacy state.save('tickets', whole_dict).
    Diffs against current rows: upserts everything in data, deletes rows not
    present. NOT safe under concurrent writers — prefer save_ticket /
    update_ticket. Kept so cold call sites keep working without churn."""
    _ensure_db()
    instance = _active_key()
    _migrate_kv_to_rows(instance)
    now = datetime.now(timezone.utc).isoformat()
    with db.tx() as c:
        existing = {r["ticket_key"] for r in c.execute(
            "SELECT ticket_key FROM tickets WHERE instance_key=?", (instance,)
        ).fetchall()}
        new_keys = set(data.keys())
        for k in existing - new_keys:
            c.execute(
                "DELETE FROM tickets WHERE instance_key=? AND ticket_key=?",
                (instance, k),
            )
        for k, v in data.items():
            if not isinstance(v, dict):
                continue
            _strip_stale(v)
            auto_pr = v.get("auto_pr")
            c.execute(
                "INSERT INTO tickets"
                "(instance_key, ticket_key, status, slug, branch, url, external_status, auto_pr,"
                " source, approval_status, obsolete_at, release_key, data, updated_at)"
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                " ON CONFLICT(instance_key, ticket_key) DO UPDATE SET"
                "  status=excluded.status, slug=excluded.slug, branch=excluded.branch, url=excluded.url,"
                "  external_status=excluded.external_status, auto_pr=excluded.auto_pr,"
                "  source=excluded.source, approval_status=excluded.approval_status,"
                "  obsolete_at=excluded.obsolete_at, release_key=excluded.release_key,"
                "  data=excluded.data, updated_at=excluded.updated_at",
                (instance, k, v.get("status", "new"), v.get("slug"), v.get("branch"),
                 v.get("url"), v.get("external_status"),
                 (1 if auto_pr else 0) if auto_pr is not None else None,
                 v.get("source", "jira"), v.get("approval_status"), v.get("obsolete_at"),
                 v.get("release_key"), json.dumps(v, default=str), now),
            )
