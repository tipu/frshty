"""Boot helpers for the event-driven worker system.

Call start_events(instance_configs) to initialize the shared SQLite DB, build
the Instances registry, start the dispatcher, and start the worker pool.

Safe to call once per process. Re-entrancy is guarded.
"""
from __future__ import annotations
import os
import random
import signal
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import core.db as db
import core.drain as drain
import core.log as log
from core.git_util import own_worktree_root
from core.paths import db_path
import core.queue as q
import core.scheduler as scheduler
import core.slack_capture as slack_capture
import core.tasks  # noqa: F401  (registers tasks + routes)
import core.tz as _ctz
from core.beat import BeatThread
from core.event_bus import Dispatcher
from core.registry import Instances
from core.worker import WorkerPool
import features.autopilot as autopilot
from services import live_check, memory_history, work_dream

DEFAULT_DB_PATH = db_path()
DEFAULT_MIGRATIONS = Path(__file__).resolve().parent.parent / "migrations"

_started_lock = threading.Lock()
_started = False
_instances: Instances | None = None
_pool: WorkerPool | None = None
_dispatcher: Dispatcher | None = None
_cron_stop = threading.Event()
_drain_lock = threading.Lock()


def instances() -> Instances | None:
    return _instances


def pool() -> WorkerPool | None:
    return _pool


_DEFAULT_QUIET_HOURS = (20, 7)
_DEFAULT_QUIET_CADENCE = 1800
# Active-hours base cadence. Historically the ticker emitted on a fixed
# random 300-420s wake; _DEFAULT_TICK_INTERVAL preserves that ~6 min default.
# A workspace can opt into a faster pulse with [job].tick_interval (seconds).
_DEFAULT_TICK_INTERVAL = 360
# Floor on how often the ticker thread itself wakes. The base sleep is the
# smallest per-instance interval, clamped here so a misconfigured 1s value
# can't busy-spin the thread.
_MIN_TICK_FLOOR = 15
_SLACK_WATCH_INTERVAL = 15
_SLACK_SETTLE_MARGIN = 5


def _quiet_hours_for(config: dict) -> tuple[int, int] | None:
    raw = (config.get("job") or {}).get("quiet_hours", list(_DEFAULT_QUIET_HOURS))
    if not raw:
        return None
    return (int(raw[0]), int(raw[1]))


def _quiet_cadence_for(config: dict) -> int:
    return int((config.get("job") or {}).get("quiet_cadence", _DEFAULT_QUIET_CADENCE))


def _tick_interval_for(config: dict) -> int:
    return int((config.get("job") or {}).get("tick_interval", _DEFAULT_TICK_INTERVAL))


def _in_quiet_hours(now_local: datetime, quiet: tuple[int, int]) -> bool:
    start, end = quiet
    if start == end:
        return False
    h = now_local.hour
    if start < end:
        return start <= h < end
    return h >= start or h < end


def _is_quiet_now(config: dict, now_local: datetime) -> bool:
    quiet = _quiet_hours_for(config)
    return quiet is not None and _in_quiet_hours(now_local, quiet)


def _slack_watched(config: dict) -> bool:
    return bool((config.get("features") or {}).get("slack")) and any(
        _watched_capture(view) for view in slack_capture.workspace_configs(config))


def _slack_conversations():
    """features.slack_conversations, imported at call time.

    It reaches back into this module through services.work_launch, so an
    import at the top of core.runtime is a cycle."""
    from features import slack_conversations
    return slack_conversations


def _watched_capture(config: dict) -> str:
    """The Slack capture file this watch reads, or "" when there is none.

    Only slack_int's filtered log is watched. Its raw log keeps every
    intercepted frame, pings and typing included, so its size and its time
    move whether or not anybody said anything. Watching it would raise a scan
    on every wake and would push the settle deadline out for as long as the
    workspace stayed connected. An instance whose capture slack_int has not
    filtered keeps the cron cadence and nothing else changes for it."""
    path = _slack_conversations().capture_path(config)
    if not path or not slack_capture.is_filtered(path):
        return ""
    return path


def _capture_mark(path: str) -> tuple[int, int]:
    """Size and modification time of one Slack capture file.

    slack_int appends a line to the filtered log for each message, so the pair
    changes exactly when a message lands, and a rotation changes it too
    because the new file starts empty. A file that cannot be read marks as
    (0, 0); the scan itself is what reports a capture it could not read."""
    try:
        stat = os.stat(path)
    except OSError:
        return (0, 0)
    return (stat.st_size, stat.st_mtime_ns)


def _slack_pulse(mark: tuple[int, int], seen: tuple[int, int] | None,
                 pending: list[float], settle_seconds: int,
                 now_ts: float) -> tuple[bool, list[float]]:
    """Whether to scan this instance's Slack capture now, and the settle
    windows still to run out after it.

    Two moments are worth a scan. One is a capture that grew, which puts the
    message into the conversation index while it is new. The other is the end
    of the settle window that message opened, which is when the conversation
    it belongs to first becomes something the judge may read. Between them
    there is nothing to do, so nothing is emitted.

    Each write to the capture opens its own window, and every open window is
    kept. One window per instance would be wrong: the next message in the
    workspace would push the deadline of a request that had already stopped
    moving out to its own, and the request would wait for the cron backstop
    instead. That message is usually in another conversation entirely, and a
    bot posting into a channel does it too.

    The list bounds itself. A wake appends at most one deadline, because the
    mark is compared once per wake, and a deadline lives at most
    settle_seconds + _SLACK_SETTLE_MARGIN. Wakes are at least _MIN_TICK_FLOOR
    apart, so the list holds at most one entry per floor-length step of one
    settle window. Nothing is dropped to keep it short: the newest deadline is
    the one the newest message needs, and no later write recreates it once
    the workspace goes quiet.

    A mark this process has not seen before counts as growth. That is what a
    restart looks like from here, and the scan it triggers is what picks up a
    conversation that settled while the process was down.

    The cron fan-out still schedules the same scan on its own cadence, so a
    conversation that needs another scan for a reason no file records — a
    judgement allowance spent, a back-off that has run out — is not left to
    this."""
    windows = list(pending)
    pulse = False
    if seen is None or mark != seen:
        pulse = True
        due = now_ts + settle_seconds + _SLACK_SETTLE_MARGIN
        if due not in windows:
            windows.append(due)
    if any(due <= now_ts for due in windows):
        pulse = True
    return pulse, sorted(due for due in windows if due > now_ts)


def _should_emit_cron(config: dict, last_emit_ts: float, now_ts: float, now_local: datetime) -> bool:
    quiet = _quiet_hours_for(config)
    elapsed = now_ts - last_emit_ts
    if quiet is None or not _in_quiet_hours(now_local, quiet):
        # Active hours: honour the per-workspace tick interval so a fast
        # workspace (e.g. tick_interval=30) emits every ~30s while a default
        # one stays at ~6 min, even though the ticker thread wakes more often.
        return elapsed >= _tick_interval_for(config)
    return elapsed >= _quiet_cadence_for(config)


def _ticker_sleep_seconds() -> int:
    """Base sleep for the ticker thread: the smallest per-instance tick
    interval (so the fastest workspace can actually fire at its cadence),
    floored to avoid busy-spinning. Each instance is still gated by
    _should_emit_cron, so waking often is cheap when nothing is due.

    An instance that watches a Slack capture pulls the sleep down to
    _SLACK_WATCH_INTERVAL, because that watch is what decides how long a
    Slack message waits before the scan that reads it runs."""
    intervals = [_DEFAULT_TICK_INTERVAL]
    if _instances is not None:
        for k in _instances.keys():
            try:
                config = _instances.get(k).config
                intervals.append(_tick_interval_for(config))
                if _slack_watched(config):
                    intervals.append(_SLACK_WATCH_INTERVAL)
            except Exception:
                pass
    return max(_MIN_TICK_FLOOR, min(intervals))


def _cron_ticker(interval: int = 240) -> None:
    last_emit: dict[str, float] = {}
    marks: dict[str, tuple[int, int]] = {}
    pending: dict[str, list[float]] = {}
    while not _cron_stop.is_set():
        if _instances is not None:
            now_ts = time.time()
            now_local = datetime.now(_ctz.local_tz())
            for instance_key in _instances.keys():
                try:
                    config = _instances.get(instance_key).config
                    if _should_emit_cron(config, last_emit.get(instance_key, 0.0), now_ts, now_local):
                        q.emit_event(source="cron", kind="cron_tick",
                                      payload={"at": datetime.now(timezone.utc).isoformat()},
                                      instance_key=instance_key)
                        last_emit[instance_key] = now_ts
                    _emit_slack_tick(instance_key, config, marks, pending,
                                     now_ts, now_local)
                except Exception as e:
                    log.emit("cron_emit_error", f"{type(e).__name__}: {e}")
        wait_time = _ticker_sleep_seconds() if interval > 0 else interval
        if _cron_stop.wait(wait_time):
            return


def _emit_slack_tick(instance_key: str, config: dict, marks: dict,
                     pending: dict, now_ts: float, now_local: datetime) -> None:
    """Raise slack_tick for one instance when its capture asks for a scan.

    Quiet hours are left alone. The cron cadence already drops to
    quiet_cadence at night, and a fast path that ignored that would make
    frshty open tasks at 3am that it did not open before."""
    if not (config.get("features") or {}).get("slack"):
        return
    if _is_quiet_now(config, now_local):
        return
    pulse = False
    for view in slack_capture.workspace_configs(config):
        path = _watched_capture(view)
        if not path:
            continue
        key = f"{instance_key}:{slack_capture.scope(view)}" if slack_capture.scope(view) else instance_key
        mark = _capture_mark(path)
        fired, windows = _slack_pulse(mark, marks.get(key), pending.get(key, []),
                                      _slack_conversations().settle_seconds(view),
                                      now_ts)
        marks[key] = mark
        if windows:
            pending[key] = windows
        else:
            pending.pop(key, None)
        pulse = pulse or fired
    if pulse:
        q.emit_event(source="slack_watch", kind="slack_tick",
                     payload={"at": datetime.now(timezone.utc).isoformat()},
                     instance_key=instance_key)


_beat: BeatThread | None = None


def _enforce_git_identity(instance_configs: list[dict]) -> set[str]:
    """Write and verify each instance's commit identity, and report the
    instances that could not prove theirs.

    frshty is not the only committer in its worktrees — the headless agent and
    the tmux panes run their own `git commit` — so the identity is written to
    each repo's local config, which all of them read, rather than passed around
    our own subprocesses. An instance that cannot prove the identity is not
    loaded at all: a commit authored by the wrong person is not recoverable
    once the branch is pushed. Instances without a [git] block keep whatever
    the machine already gives them and are never gated.

    Two passes on purpose. Everything is resolved and every collision is known
    before the first repo is written, so a config that will be rejected never
    leaves a half-applied identity behind.

    Two gaps remain by choice. A repo that appears under projects_dir after
    startup is not configured until the next restart, and a raw `git push` run
    by a person or the agent skips the pre-push guard in features.platforms.
    Neither is worth chasing: the identity lives in repo-local config, so every
    later `git commit` in a configured repo reads it whoever runs it."""
    from core.config import get_repos
    from core.git_util import configure_repo_identity, git_common_dir

    failed: set[str] = set()
    planned: list[tuple[str, dict, str, str, str]] = []
    claimed: dict[str, list[tuple[str, str, str]]] = {}

    for config in instance_configs:
        key = (config.get("job") or {}).get("key") or "<unknown>"
        if "git" not in config:
            continue
        git_cfg = config.get("git") or {}
        name, email = git_cfg.get("name", ""), git_cfg.get("email", "")
        if not (name and email):
            # A typo in either field must not read as "no identity wanted".
            log.emit("git_identity_incomplete",
                     f"[{key}] [git] needs both name and email; got "
                     f"name={name!r} email={email!r}",
                     meta={"instance_key": key})
            failed.add(key)
            continue
        want = f"{name} <{email}>"
        injected = sorted(
            k for k in ((config.get("llm") or {}).get("claude") or {}).get("env", {})
            if str(k).startswith(("GIT_AUTHOR_", "GIT_COMMITTER_"))
        )
        if injected:
            # The agent commits inside the worktree, so anything we hand its
            # process outranks the repo config we just wrote.
            log.emit("git_identity_env_conflict",
                     f"[{key}] [llm.claude.env] sets {', '.join(injected)}, which "
                     f"overrides the identity this instance declares",
                     meta={"instance_key": key, "keys": injected})
            failed.add(key)
            continue
        try:
            repos = get_repos(config)
        except Exception as e:
            log.emit("git_identity_error",
                     f"[{key}] could not list repos: {type(e).__name__}: {e}",
                     meta={"instance_key": key})
            failed.add(key)
            continue
        for repo in repos:
            try:
                common = git_common_dir(repo["path"])
            except Exception as e:
                log.emit("git_identity_error",
                         f"[{key}] {repo['name']}: {type(e).__name__}: {e}",
                         meta={"instance_key": key, "repo": repo["name"]})
                failed.add(key)
                continue
            if common:
                claimed.setdefault(common, []).append((key, want, repo["name"]))
            planned.append((key, repo, name, email, want))

    for common, claimants in claimed.items():
        wants = {want for _, want, _ in claimants}
        if len(wants) < 2:
            continue
        # Every claimant fails, not just the newest: one config file cannot hold
        # two identities, and there is no way to tell which claimant is right.
        for key, want, repo_name in claimants:
            log.emit("git_identity_collision",
                     f"[{key}] {repo_name} shares the git directory {common} with "
                     f"other instances claiming {sorted(wants - {want})}; this "
                     f"instance claims {want!r}. One clone cannot hold two "
                     f"identities.",
                     meta={"instance_key": key, "repo": repo_name,
                           "common_dir": common, "claims": sorted(wants)})
            failed.add(key)

    for key, repo, name, email, want in planned:
        if key in failed:
            continue
        try:
            ok, detail = configure_repo_identity(repo["path"], name, email)
        except Exception as e:
            log.emit("git_identity_error",
                     f"[{key}] {repo['name']}: {type(e).__name__}: {e}",
                     meta={"instance_key": key, "repo": repo["name"]})
            failed.add(key)
            continue
        if ok:
            log.emit("git_identity_set",
                     f"[{key}] {repo['name']} commits as {detail}",
                     meta={"instance_key": key, "repo": repo["name"],
                           "category": "noise"})
        else:
            log.emit("git_identity_unverified",
                     f"[{key}] {repo['name']}: {detail}",
                     meta={"instance_key": key, "repo": repo["name"]})
            failed.add(key)
    return failed


def mark_killed_invocations() -> None:
    db.execute(
        "UPDATE claude_invocations SET status='error', finished_at=?, "
        "output=COALESCE(output,'') || '[killed by restart]' "
        "WHERE status IN ('running','queued') AND function_name != 'work_task'",
        (datetime.now(timezone.utc).isoformat(),),
    )


def standby() -> bool:
    """FRSHTY_STANDBY=1 runs the board and its database only. No worker,
    dispatcher, beat, cron or recurring schedule starts, so a second copy of
    an instance shows its tasks and never acts on a ticket, a PR or a
    message that the live copy also acts on."""
    return os.environ.get("FRSHTY_STANDBY", "") == "1"


def start_events(
    instance_configs: list[dict],
    db_path: Path = DEFAULT_DB_PATH,
    migrations_dir: Path = DEFAULT_MIGRATIONS,
    worker_count: int = int(os.environ.get("FRSHTY_WORKER_COUNT", "4")),
    cron_interval: int = 240,
    beat_interval: int = 60,
) -> Instances:
    global _started, _instances, _pool, _dispatcher, _beat
    with _started_lock:
        if _started:
            return _instances  # type: ignore[return-value]
        db.init(db_path, migrations_dir)
        try:
            mark_killed_invocations()
        except Exception as e:
            log.emit("claude_invocation_recovery_failed",
                     f"could not mark stuck claude invocations: {e}")
        unverified = _enforce_git_identity(instance_configs)
        for key in sorted(unverified):
            try:
                dropped = scheduler.delete_instance(key)
                if dropped:
                    log.emit("scheduler_rows_dropped",
                             f"[{key}] removed {dropped} scheduled row(s); the "
                             f"instance is not loaded, so beat would fire them "
                             f"into nothing",
                             meta={"instance_key": key, "rows": dropped})
            except Exception as e:
                log.emit("scheduler_cleanup_failed",
                         f"[{key}] could not drop scheduled rows: "
                         f"{type(e).__name__}: {e}",
                         meta={"instance_key": key})
            log.emit("instance_not_loaded",
                     f"[{key}] not loaded: its commit identity could not be "
                     f"verified. No job runs and no host routes to it until "
                     f"the identity is fixed and frshty restarts.",
                     meta={"instance_key": key})
        instance_configs = [
            c for c in instance_configs
            if ((c.get("job") or {}).get("key") or "<unknown>") not in unverified
        ]
        _instances = Instances()
        for c in instance_configs:
            _instances.add(c)
            own_worktree_root(c["workspace"]["root"])

        try:
            from core.preflight import run_preflight
            run_preflight(instance_configs)
        except Exception as e:
            log.emit("preflight_error",
                     f"preflight stage crashed: {type(e).__name__}: {e}")

        if standby():
            log.emit("events_standby",
                     f"event system in standby: {len(instance_configs)} instance(s), "
                     f"no workers, dispatcher, beat or cron")
            _started = True
            return _instances  # type: ignore[return-value]

        _seed_recurring_schedules(instance_configs)

        registries_by_key = {k: _instances.get(k) for k in _instances.keys()}
        _pool = WorkerPool(registries_by_key, size=worker_count)
        _dispatcher = Dispatcher(registries_by_key)
        _pool.start()
        _dispatcher.start()

        if beat_interval > 0:
            _beat = BeatThread(interval=beat_interval)
            _beat.start()

        if cron_interval > 0:
            cron = threading.Thread(target=_cron_ticker, args=(cron_interval,),
                                     daemon=True, name="cron-ticker")
            cron.start()

        log.emit("events_started",
                 f"event system up: {len(instance_configs)} instance(s), {worker_count} workers, "
                 f"cron={'off' if cron_interval <= 0 else f'{cron_interval}s'}, "
                 f"beat={'off' if beat_interval <= 0 else f'{beat_interval}s'}")
        _started = True
        return _instances  # type: ignore[return-value]


def _seed_recurring_schedules(instance_configs: list[dict]) -> None:
    """For each instance with features.billing or features.timesheet enabled,
    upsert a recurring scheduler row so the beat thread owns its firing."""
    from datetime import datetime as _dt
    from features.billing import _next_fire as billing_next_fire, FIRE_TZ as BILLING_TZ
    import core.tz as _ctz

    local_tz = _ctz.local_tz()
    now_billing = _dt.now(BILLING_TZ)
    now_pst = _dt.now(local_tz)

    for c in instance_configs:
        key = c["job"]["key"]
        feats = c.get("features", {})
        if feats.get("billing"):
            freq = c.get("billing", {}).get("billing_freq", "weekly")
            next_fire = billing_next_fire(now_billing, freq)
            if next_fire is not None:
                scheduler.upsert_recurring(key, "billing_check", "billing_check",
                                            cadence=freq, next_run_at=next_fire)
        else:
            scheduler.delete(key, "billing_check")
        if feats.get("timesheet"):
            candidate = now_pst.replace(hour=19, minute=0, second=0, microsecond=0)
            if candidate <= now_pst:
                from datetime import timedelta as _td
                candidate = candidate + _td(days=1)
            scheduler.upsert_recurring(key, "timesheet_check", "timesheet_check",
                                        cadence="daily_19pst", next_run_at=candidate)
        else:
            scheduler.delete(key, "timesheet_check")
        pm_cfg = c.get("pm_agent") or {}
        prd_enabled = (c.get("prd") or {}).get("enabled")
        if pm_cfg.get("enabled", True) and prd_enabled:
            cadence = pm_cfg.get("post_shipping_cadence", "weekly")
            from datetime import timedelta as _td
            next_fire = now_billing + (_td(weeks=1) if cadence == "weekly" else _td(days=1))
            scheduler.upsert_recurring(key, "pm_post_shipping", "pm_post_shipping",
                                        cadence=cadence, next_run_at=next_fire)
        else:
            scheduler.delete(key, "pm_post_shipping")
        mgr_cfg = c.get("manager") or {}
        if mgr_cfg.get("enabled"):
            cadence = mgr_cfg.get("cadence", "daily_9_local")
            hour = 9
            if cadence.startswith("daily_") and cadence.endswith("_local"):
                try:
                    hour = int(cadence[len("daily_"):-len("_local")])
                except ValueError:
                    hour = 9
            candidate = now_pst.replace(hour=hour, minute=0, second=0, microsecond=0)
            if candidate <= now_pst:
                from datetime import timedelta as _td
                candidate = candidate + _td(days=1)
            scheduler.upsert_recurring(key, "manager_daily_digest", "manager_daily_digest",
                                        cadence=cadence, next_run_at=candidate)
        else:
            scheduler.delete(key, "manager_daily_digest")
        watch_cfg = c.get("global_watch") or {}
        if watch_cfg.get("enabled"):
            minutes = int(watch_cfg.get("interval_minutes", 15))
            next_run = now_pst + timedelta(minutes=minutes)
            existing = scheduler.run_at(key, "global_watch")
            if existing is not None and existing <= next_run:
                next_run = existing
            scheduler.upsert_recurring(key, "global_watch", "global_watch",
                                        cadence=f"every_{minutes}m",
                                        next_run_at=next_run)
        else:
            scheduler.delete(key, "global_watch")
        if live_check.enabled(c):
            minutes = live_check.LIVE_CHECK_INTERVAL_MINUTES
            next_run = now_pst + timedelta(minutes=minutes)
            existing = scheduler.run_at(key, "work_live_check")
            if existing is not None and existing <= next_run:
                next_run = existing
            scheduler.upsert_recurring(key, "work_live_check", "work_live_check",
                                        cadence=f"every_{minutes}m",
                                        next_run_at=next_run)
        else:
            scheduler.delete(key, "work_live_check")
        if memory_history.enabled(c):
            minutes = memory_history.MEMORY_CHECK_INTERVAL_MINUTES
            next_run = scheduler.run_at(key, "memory_stale_check") or now_pst + timedelta(minutes=5)
            scheduler.upsert_recurring(key, "memory_stale_check", "memory_stale_check",
                                        cadence=f"every_{minutes}m",
                                        next_run_at=next_run)
        else:
            scheduler.delete(key, "memory_stale_check")
        if work_dream.enabled(c):
            dream_at = now_pst.replace(hour=work_dream.DREAM_HOUR, minute=0, second=0,
                                       microsecond=0)
            if dream_at <= now_pst:
                dream_at += timedelta(days=1)
            scheduler.upsert_recurring(key, "work_dream", "work_dream",
                                       cadence=f"daily_{work_dream.DREAM_HOUR}_local",
                                       next_run_at=dream_at)
        else:
            scheduler.delete(key, "work_dream")
        today_cfg = c.get("today_agent") or {}
        if today_cfg.get("enabled"):
            cadence = today_cfg.get("cadence", "daily_8_local")
            hour = 8
            if cadence.startswith("daily_") and cadence.endswith("_local"):
                try:
                    hour = int(cadence[len("daily_"):-len("_local")])
                except ValueError:
                    hour = 8
            candidate = now_pst.replace(hour=hour, minute=0, second=0, microsecond=0)
            if candidate <= now_pst:
                from datetime import timedelta as _td
                candidate = candidate + _td(days=1)
            scheduler.upsert_recurring(key, "today_agent_tick", "today_agent_tick",
                                        cadence=cadence, next_run_at=candidate)
        else:
            scheduler.delete(key, "today_agent_tick")
        if autopilot.enabled(c):
            existing = scheduler.run_at(key, "autopilot_sweep")
            next_run = existing if existing is not None and existing > now_pst else \
                autopilot.first_run_at(c, now_pst)
            scheduler.upsert_recurring(key, "autopilot_sweep", "autopilot_sweep",
                                       cadence=autopilot.cadence(c), next_run_at=next_run)
        else:
            scheduler.delete(key, "autopilot_sweep")
        retention = now_pst.replace(hour=3, minute=0, second=0, microsecond=0)
        if retention <= now_pst:
            retention += timedelta(days=1)
        scheduler.upsert_recurring(key, "log_retention", "log_retention",
                                   cadence="daily_3_local", next_run_at=retention)
        standup_cfg = c.get("standup") or {}
        if standup_cfg.get("enabled"):
            for name, setting, default, roll_up in (
                    ("standup_open", "open_at", "09:00", False),
                    ("standup_close", "close_at", "18:30", True)):
                hour, minute = _clock(standup_cfg.get(setting, default), default)
                if roll_up and minute:
                    hour = (hour + 1) % 24
                candidate = now_pst.replace(hour=hour, minute=0, second=0, microsecond=0)
                if candidate <= now_pst:
                    from datetime import timedelta as _td
                    candidate = candidate + _td(days=1)
                scheduler.upsert_recurring(key, name, name,
                                           cadence=f"daily_{hour}_local",
                                           next_run_at=candidate)
        else:
            scheduler.delete(key, "standup_open")
            scheduler.delete(key, "standup_close")


def _clock(value: str, fallback: str) -> tuple[int, int]:
    """An "HH:MM" setting as whole hours and minutes.

    A schedule fires on the hour, so a close set at 18:30 registers at 19:00:
    the day must not close before the time the operator named."""
    for candidate in (value, fallback):
        hour, _, minute = str(candidate or "").partition(":")
        try:
            h, m = int(hour), int(minute or 0)
        except ValueError:
            continue
        if 0 <= h <= 23 and 0 <= m <= 59:
            return h, m
    return 0, 0


def drain_and_exit(timeout: float = drain.DRAIN_SECONDS) -> None:
    """Stop claiming jobs, wait up to timeout seconds for the live jobs to
    finish, and then send SIGTERM to this process so uvicorn shuts down. The
    board keeps answering while the jobs drain. A process still alive
    drain.EXIT_GRACE seconds after the SIGTERM exits with os._exit, because
    uvicorn waits without limit for a request task that never ends. A second
    call returns at once."""
    if not _drain_lock.acquire(blocking=False):
        return
    log.emit("drain_started", f"stop claiming jobs; wait up to {timeout:.0f}s for live jobs")
    left = _pool.drain(timeout) if _pool else []
    if left:
        log.emit("drain_deadline_passed",
                 f"{len(left)} job(s) still running after {timeout:.0f}s: "
                 f"job_ids={','.join(map(str, left))}")
    else:
        log.emit("drain_finished", "no live jobs; exiting")
    os.kill(os.getpid(), signal.SIGTERM)
    time.sleep(drain.EXIT_GRACE)
    log.emit("drain_exit_forced",
             f"server still running {drain.EXIT_GRACE:.0f}s after SIGTERM; exiting hard")
    os._exit(1)


def install_drain_handler() -> None:
    """Run drain_and_exit on a thread of its own when DRAIN_SIGNAL arrives."""
    signal.signal(drain.DRAIN_SIGNAL, lambda signum, frame: threading.Thread(
        target=drain_and_exit, name="drain", daemon=True).start())


def stop_events() -> None:
    global _started
    _cron_stop.set()
    if _beat:
        _beat.stop()
    if _pool:
        _pool.stop()
    if _dispatcher:
        _dispatcher.stop()
    _started = False
