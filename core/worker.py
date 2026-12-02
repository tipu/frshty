import json
import os
import signal
import threading
import time
from datetime import datetime, timezone
from typing import Callable

import core.blocked as blocked_attempts
import core.db as db
import core.llm as llm
import core.log as log
import core.loops as loops
import core.queue as q
import core.state as state
import core.tasks.registry as registry
from core.job_logs import job_pid_path
from services import work_store

ORPHAN_POLL_INTERVAL = 60
FAILURE_REPORT_INTERVAL = 3600
LOOP_ITEM_FILE_ERROR = loops.LOOP_ITEM_FILE_ERROR

normalize_reason = loops.normalize_reason


class FailureStreaks:
    """Collapse a job that fails the same way on every run into one event.

    A streak is keyed by (instance, task, ticket, normalized reason). The
    first failure is reported. Repeats are noise, except one report each
    FAILURE_REPORT_INTERVAL seconds. The next ok of the same (instance, task,
    ticket) ends every streak it holds and reports one recovery."""

    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._lock = threading.Lock()
        self._streaks: dict[tuple, dict] = {}

    def failed(self, instance_key: str, task: str, ticket_key, reason: str | None) -> tuple[str, int]:
        """Record one failure. Returns (kind, count): kind is "first",
        "still" (due for the periodic report) or "repeat"."""
        key = (instance_key, task, ticket_key, normalize_reason(reason))
        now = self._clock()
        with self._lock:
            streak = self._streaks.get(key)
            if streak is None:
                self._streaks[key] = {"count": 1, "reported": now}
                return "first", 1
            streak["count"] += 1
            if now - streak["reported"] >= FAILURE_REPORT_INTERVAL:
                streak["reported"] = now
                return "still", streak["count"]
            return "repeat", streak["count"]

    def succeeded(self, instance_key: str, task: str, ticket_key) -> list[tuple[str, int]]:
        """End the streaks of this job. Returns (normalized reason, count)
        for each streak that ended."""
        with self._lock:
            ended = [k for k in self._streaks if k[:3] == (instance_key, task, ticket_key)]
            return [(k[3], self._streaks.pop(k)["count"]) for k in ended]
ALIVE_INTERVAL = 3600


def transition_ticket_and_emit(ticket_key: str | None, instance_key: str | None, *,
                               target: str | None = None,
                               mutate: Callable[[dict], dict] | None = None,
                               reason: str = "",
                               job_id: int | None = None,
                               job_status: str = "ok",
                               job_response: dict | None = None,
                               next_events: list[dict] | None = None,
                               advance: bool = True,
                               source: str = "task",
                               **fields) -> dict | None:
    """Move a ticket forward and schedule its next stage in one SQLite
    transaction.

    The ticket write, the job completion and the successor events commit
    together or not at all. A crash between them can no longer leave a
    finished job or a moved ticket with nothing queued to act on it.

    target runs the checked transition of state.transition_ticket with fields
    as co-field updates. mutate runs an unchecked state.update_ticket. With
    neither, no ticket row is written. job_id marks that job finished with
    job_status and job_response, and with the digest core.loops compares,
    read from the ticket row this transaction just wrote. next_events are extra events to insert; each
    needs a "kind" and takes this instance_key unless it names its own.
    advance inserts a ticket_advance event for ticket_key when an
    instance_key is known. Returns the saved ticket, or None when no ticket
    row was written.
    """
    if target is not None and mutate is not None:
        raise ValueError("pass target or mutate, not both")

    def _commit(c) -> None:
        if job_id is not None:
            digest = (loops.ticket_digest_in(c, state.active_instance_key(), ticket_key)
                      if ticket_key else None)
            q.finish_job(c, job_id, job_status, job_response or {}, digest)
        for ev in next_events or []:
            q.insert_event(c, source, ev["kind"], ev.get("payload", {}),
                           ev.get("instance_key", instance_key))
        if advance and ticket_key and instance_key:
            q.insert_event(c, source, "ticket_advance", {"ticket_key": ticket_key},
                           instance_key)

    if target is not None:
        return state.transition_ticket(ticket_key, target, reason=reason,
                                       in_tx=_commit, **fields)
    if mutate is not None:
        def _apply(cur: dict) -> dict:
            new = mutate(cur)
            if reason:
                new["_transition_reason"] = reason
            return new
        return state.update_ticket(ticket_key, _apply, in_tx=_commit)
    with db.tx() as c:
        _commit(c)
    return None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def _read_pid(path) -> int | None:
    try:
        s = path.read_text().strip()
        return int(s) if s else None
    except (OSError, ValueError):
        return None


def _job_age_seconds(started_at: str | None) -> float:
    if not started_at:
        return 0.0
    try:
        t = datetime.fromisoformat(started_at)
    except ValueError:
        return 0.0
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - t).total_seconds()


class WorkerPool:
    def __init__(self, registries: dict, size: int = 4, poll_interval: float = 1.0):
        self.registries = registries
        self.size = size
        self.poll_interval = poll_interval
        self._threads: list[threading.Thread] = []
        self._stop = threading.Event()
        self._live_jobs: set[int] = set()
        self._live_lock = threading.Lock()
        self._failures = FailureStreaks()
        self._alive_at: dict[str, float] = {}

    def _alive_due(self, instance_key: str) -> bool:
        """True at most once per ALIVE_INTERVAL for an instance.

        A successful job writes no event. One noise event an hour keeps the
        feed of a working instance from looking silent to global_watch."""
        now = time.monotonic()
        with self._live_lock:
            last = self._alive_at.get(instance_key)
            if last is not None and now - last < ALIVE_INTERVAL:
                return False
            self._alive_at[instance_key] = now
            return True

    def start(self) -> None:
        self._reconcile_orphans()
        for i in range(self.size):
            t = threading.Thread(target=self._run, args=(i,), daemon=True, name=f"worker-{i}")
            t.start()
            self._threads.append(t)
        sweep = threading.Thread(target=self._orphan_poll_loop, daemon=True, name="orphan-poll")
        sweep.start()
        self._threads.append(sweep)

    def stop(self, join_timeout: float = 2.0) -> None:
        """Signal every thread to stop, then wait up to join_timeout seconds
        per thread for it to finish its current job. Without the join, a
        worker mid-job keeps running after stop() returns and writes its
        completion (mark_done, ticket_advance event) into whatever database
        the module globals point at by then — in the test suite that is the
        NEXT test's freshly initialized DB."""
        self._stop.set()
        for t in self._threads:
            if t is threading.current_thread():
                continue
            t.join(join_timeout)

    def drain(self, timeout: float) -> list[int]:
        """Stop claiming jobs and wait up to timeout seconds in all for the
        live jobs to finish. Returns the ids of the jobs still running at the
        deadline."""
        self._stop.set()
        deadline = time.monotonic() + timeout
        for t in self._threads:
            if t is threading.current_thread():
                continue
            t.join(max(0.0, deadline - time.monotonic()))
        with self._live_lock:
            return sorted(self._live_jobs)

    def _reconcile_orphans(self) -> None:
        try:
            jobs = q.running_jobs()
        except Exception as e:
            log.emit("orphan_recover_query_error", f"{type(e).__name__}: {e}")
            return
        for job in jobs:
            try:
                self._finalize_orphan(job)
            except Exception as e:
                log.emit("orphan_recover_error",
                         f"job_id={job['id']}: {type(e).__name__}: {e}")

    def _orphan_poll_loop(self) -> None:
        while not self._stop.is_set():
            if self._stop.wait(ORPHAN_POLL_INTERVAL):
                return
            try:
                jobs = q.running_jobs()
            except Exception as e:
                log.emit("orphan_poll_query_error", f"{type(e).__name__}: {e}")
                continue
            for job in jobs:
                with self._live_lock:
                    if job["id"] in self._live_jobs:
                        continue
                try:
                    self._finalize_orphan(job)
                except Exception as e:
                    log.emit("orphan_poll_error",
                             f"job_id={job['id']}: {type(e).__name__}: {e}")

    def _finalize_orphan(self, job: dict) -> None:
        import core.state as state
        instance_key = job["instance_key"]
        reg = self.registries.get(instance_key)
        if not reg:
            return

        pid_path = job_pid_path(instance_key, job["id"])
        pid = _read_pid(pid_path)
        task_def = registry.get_task(job["task"])
        timeout = (task_def or {}).get("timeout", 1800)

        if pid and _pid_alive(pid):
            age = _job_age_seconds(job.get("started_at"))
            if age <= timeout:
                return
            try:
                os.killpg(os.getpgid(pid), signal.SIGTERM)
            except OSError:
                pass
            for _ in range(20):
                if not _pid_alive(pid):
                    break
                time.sleep(0.1)
            if _pid_alive(pid):
                try:
                    os.killpg(os.getpgid(pid), signal.SIGKILL)
                except OSError:
                    pass
            log.emit("orphan_timeout_killed",
                     f"job_id={job['id']} task={job['task']} age={age:.0f}s pid={pid}",
                     meta={"ticket": job.get("ticket_key")})

        try:
            pid_path.unlink(missing_ok=True)
        except OSError:
            pass

        state_dir = reg.config.get("_state_dir")
        state_token = state.use(state_dir) if state_dir is not None else None
        log_tokens = log.use(state_dir, instance_key) if state_dir is not None else None
        try:
            payload = job.get("payload")
            if isinstance(payload, str):
                payload = json.loads(payload or "{}")
            elif payload is None:
                payload = {}
            ctx = registry.TaskContext(
                instance_key=instance_key,
                ticket_key=job["ticket_key"],
                task=job["task"],
                payload=payload,
                job_id=job["id"],
                triggering_event_id=job["triggering_event_id"],
                config=reg.config,
                registry=reg,
                now=datetime.now(timezone.utc),
            )
            self._finalize_via_postconditions(ctx, task_def)
        finally:
            if log_tokens is not None:
                log.reset(log_tokens)
            if state_token is not None:
                state.reset(state_token)

    def _drop_orphan_session(self, ctx: registry.TaskContext) -> None:
        """Forget the Claude session an orphaned task held. The orphan ended
        without its postcondition, often because its session ran out of
        context, so a retry that resumes that session fails at once."""
        if not ctx.ticket_key:
            return
        ticket = state.load_ticket(ctx.ticket_key) or {}
        if ctx.task not in (ticket.get("llm_sessions") or {}):
            return

        def _drop(t: dict) -> dict:
            sessions = dict(t.get("llm_sessions") or {})
            sessions.pop(ctx.task, None)
            t["llm_sessions"] = sessions
            return t

        state.update_ticket(ctx.ticket_key, _drop)

    def _finalize_via_postconditions(self, ctx: registry.TaskContext, task_def: dict | None) -> None:
        import core.state as state
        if not task_def:
            q.mark_done(ctx.job_id, "failed",
                        {"reason": "orphaned: unknown task on restart"})
            log.emit("orphan_unknown_task",
                     f"job_id={ctx.job_id} task={ctx.task} marked failed",
                     meta={"ticket": ctx.ticket_key})
            return

        postconds = task_def.get("postconditions") or []
        if not postconds:
            q.mark_done(ctx.job_id, "failed",
                        {"reason": "orphaned: no postconditions to verify completion"})
            log.emit("orphan_no_postconditions",
                     f"job_id={ctx.job_id} task={ctx.task} marked failed",
                     meta={"ticket": ctx.ticket_key})
            return

        for p in postconds:
            try:
                ok, reason = p(ctx)
            except Exception as e:
                q.mark_done(ctx.job_id, "failed",
                            {"reason": f"orphan postcondition errored: {type(e).__name__}: {e}"})
                self._drop_orphan_session(ctx)
                log.emit("orphan_postcondition_error",
                         f"job_id={ctx.job_id} {type(e).__name__}: {e}",
                         meta={"ticket": ctx.ticket_key})
                return
            if not ok:
                q.mark_done(ctx.job_id, "failed",
                            {"reason": f"orphan postcondition: {reason}"})
                self._drop_orphan_session(ctx)
                log.emit("orphan_postcondition_failed",
                         f"job_id={ctx.job_id} task={ctx.task}: {reason}",
                         meta={"ticket": ctx.ticket_key})
                if ctx.task in registry._BEST_EFFORT_TASKS:
                    new_id = q.enqueue_job(ctx.instance_key, ctx.task, ctx.payload,
                                           ticket_key=ctx.ticket_key)
                    log.emit("orphan_requeued",
                             f"job_id={ctx.job_id} task={ctx.task} requeued as job_id={new_id}",
                             meta={"ticket": ctx.ticket_key})
                return

        recovered = registry.TaskResult("ok")
        if task_def.get("on_success") is not None:
            task_def["on_success"](ctx, recovered)
        on_success = task_def.get("on_success_status")
        target = on_success(ctx, recovered) if callable(on_success) else on_success
        has_target = isinstance(target, str) and bool(target) and bool(ctx.ticket_key)
        try:
            transition_ticket_and_emit(
                ctx.ticket_key, ctx.instance_key,
                target=target if has_target else None,
                job_id=ctx.job_id,
                job_response={"reason": "orphan recovered: postconditions met after restart"},
                advance=ctx.task != "advance_ticket",
                **registry.status_fields(target if has_target else None),
            )
        except state.TicketStateError as e:
            q.mark_done(ctx.job_id, "failed",
                        {"reason": f"orphan recovery: transition to {target}: {e}"})
            log.emit("orphan_transition_failed",
                     f"job_id={ctx.job_id} task={ctx.task} target={target}: {e}",
                     meta={"ticket": ctx.ticket_key})
            return
        log.emit("orphan_recovered",
                 f"job_id={ctx.job_id} task={ctx.task} status=ok",
                 meta={"ticket": ctx.ticket_key})

    def _run(self, worker_idx: int) -> None:
        while not self._stop.is_set():
            job = None
            try:
                job = q.claim_next()
            except Exception as e:
                log.emit("worker_claim_error", f"w{worker_idx}: {type(e).__name__}: {e}")
            if not job:
                if self._stop.wait(self.poll_interval):
                    return
                continue
            try:
                self._run_one(job)
            except Exception as e:
                log.emit("worker_run_error", f"w{worker_idx}: job_id={job['id']}: "
                         f"{type(e).__name__}: {e}")

    def _emit_job_finished(self, job: dict, result: registry.TaskResult) -> None:
        instance_key, task, ticket_key = job["instance_key"], job["task"], job["ticket_key"]
        summary = (f"{task} ticket={ticket_key} job_id={job['id']} status={result.status}"
                   f"{(' reason='+result.reason) if result.reason else ''}")
        meta = None
        if result.status == "ok":
            for reason, count in self._failures.succeeded(instance_key, task, ticket_key):
                log.emit("job_recovered",
                         f"{task} ticket={ticket_key} job_id={job['id']} "
                         f"recovered after {count} failure{'s' if count != 1 else ''}: {reason}")
            if self._alive_due(instance_key):
                log.emit("worker_alive", summary, meta={"category": "noise"})
            return
        if result.status in ("failed", "partial"):
            kind, count = self._failures.failed(instance_key, task, ticket_key,
                                                result.reason or result.status)
            if kind == "still":
                summary += f" still failing x{count}"
            elif kind == "repeat":
                meta = {"category": "noise", "repeat": count}
        log.emit("job_finished", summary, meta=meta)

    def _flag_loop(self, job: dict, result: registry.TaskResult) -> None:
        """Emit loop_detected once when this job makes a loop, and block the
        next run of the task on that ticket until the ticket state changes.
        A run after the block woke that fails the same way blocks it again."""
        found = loops.job_loop(job)
        if not found:
            if blocked_attempts.after_job(job["instance_key"], job["ticket_key"], job["task"],
                                          result.status, result.reason):
                log.emit("job_blocked_again",
                         f"{job['task']} ticket={job['ticket_key']} job_id={job['id']} failed "
                         f"the same way after its block woke: {(result.reason or '')[:200]}",
                         meta={"ticket": job["ticket_key"], "task": job["task"]})
            return
        stopped = blocked_attempts.block_job(job["instance_key"], found["ticket_key"],
                                             found["task"], found["status"], found["reason"])
        log.emit(loops.LOOP_EVENT,
                 f"{found['task']} ticket={found['ticket_key']} ended {found['status']} "
                 f"{found['count']} times in a row with no state change"
                 f"{(': ' + found['reason'][:200]) if found['reason'] else ''}"
                 f"{'; the next run waits for a ticket change' if stopped else ''}",
                 meta={"loop": "job", "task": found["task"], "ticket": found["ticket_key"],
                       "count": found["count"], "first_job_id": found["first_job_id"],
                       "last_job_id": found["last_job_id"], "blocked": stopped})
        if stopped:
            self._file_loop_item(job["instance_key"], found)

    def _file_loop_item(self, instance_key: str, found: dict) -> None:
        """File one board item for a loop the block stopped.

        The block stops the jobs, but only the feed said so, and a loop that
        nobody reads about wakes again after its block lapses. The proposal
        key names the instance, task and ticket, so a loop that comes back
        while its item is open files no second item, and a declined item
        holds the same objective for DECLINE_HOLD_DAYS. The objective names
        the instance in words, not as a bracketed tag, so the class mute does
        not read it as a health nag."""
        task, ticket = found["task"], found["ticket_key"]
        reason = (found["reason"] or found["status"])[:300]
        try:
            work_store.create_proposal(
                f"Job loop on {instance_key}: {task} on {ticket} ended {found['status']} "
                f"{found['count']} times with no state change",
                note=f"frshty stopped {task} on {ticket} until the ticket changes: {reason}",
                instance_key=work_store.BOARD_INSTANCE_KEY,
                brief=f"The {task} job on ticket {ticket} of instance {instance_key} ended "
                      f"{found['status']} {found['count']} times in a row (jobs "
                      f"{found['first_job_id']}..{found['last_job_id']}) and left the ticket "
                      f"state the same each time. Last reason: {reason}. frshty stopped the "
                      f"next run of {task} on {ticket} until the ticket state changes. Find "
                      f"why the job repeats and fix the cause.",
                proposal_key=f"job-loop:{instance_key}:{task}:{ticket}")
        except work_store.ProposalKeyHeld:
            return
        except Exception as e:
            log.emit(LOOP_ITEM_FILE_ERROR,
                     f"{task} ticket={ticket}: could not file the loop item: "
                     f"{type(e).__name__}: {e}", meta={"ticket": ticket, "task": task})

    def _run_one(self, job: dict) -> None:
        import core.state as state
        import core.job_logs as job_logs
        instance_key = job["instance_key"]
        reg = self.registries.get(instance_key)
        if not reg:
            q.mark_done(job["id"], "failed", {"reason": f"unknown instance_key: {instance_key}"})
            return
        stop = blocked_attempts.job_blocked(instance_key, job["ticket_key"], job["task"])
        if stop:
            q.mark_done(job["id"], "skipped",
                        {"reason": f"blocked by a loop: {stop['blocker'][:200]}"})
            log.emit("job_blocked",
                     f"{job['task']} ticket={job['ticket_key']} job_id={job['id']} skipped: "
                     f"the same run looped with no ticket change: {stop['blocker'][:200]}",
                     meta={"ticket": job["ticket_key"], "task": job["task"], "category": "noise"})
            return
        with self._live_lock:
            self._live_jobs.add(job["id"])
        state_token = None
        log_tokens = None
        live_token = job_logs.use_live_job(instance_key, job["id"])
        chain_token = q.use_chain(job.get("root_job_id") or job["id"])
        state_dir = reg.config.get("_state_dir")
        if state_dir is not None:
            state_token = state.use(state_dir)
            log_tokens = log.use(state_dir, instance_key)
        try:
            ctx = registry.TaskContext(
                instance_key=instance_key,
                ticket_key=job["ticket_key"],
                task=job["task"],
                payload=job["payload"],
                job_id=job["id"],
                triggering_event_id=job["triggering_event_id"],
                config=reg.config,
                registry=reg,
                now=datetime.now(timezone.utc),
            )
            llm.reset_guard_blocked()
            result = registry.run_task(ctx, defer_success_status=True)
            if result.status == "failed" and llm.consume_guard_blocked():
                result = registry.TaskResult(
                    "skipped",
                    f"llm_guard_blocked: {result.reason}" if result.reason else "llm_guard_blocked",
                    artifacts=result.artifacts,
                    next_events=result.next_events,
                )
            response = {"reason": result.reason, "artifacts": result.artifacts}
            next_events = []
            for ev in result.next_events or []:
                if isinstance(ev, dict) and isinstance(ev.get("kind"), str):
                    next_events.append(ev)
                else:
                    log.emit("worker_next_event_error", f"malformed next event: {ev!r}")
            target = result.success_status
            try:
                transition_ticket_and_emit(
                    job["ticket_key"], instance_key,
                    target=target,
                    job_id=job["id"], job_status=result.status, job_response=response,
                    next_events=next_events,
                    advance=result.status == "ok" and job["task"] != "advance_ticket",
                    **registry.status_fields(target),
                )
            except state.TicketStateError as e:
                result = registry._release_gate_on_failure(ctx, registry.TaskResult(
                    "failed", f"transition to {target}: {e}",
                    artifacts=result.artifacts, next_events=result.next_events))
                response = {"reason": result.reason, "artifacts": result.artifacts}
                transition_ticket_and_emit(
                    job["ticket_key"], instance_key,
                    job_id=job["id"], job_status=result.status, job_response=response,
                    next_events=next_events, advance=False,
                )
            self._emit_job_finished(job, result)
            try:
                self._flag_loop(job, result)
            except Exception as e:
                log.emit(loops.LOOP_CHECK_ERROR, f"job_id={job['id']}: {type(e).__name__}: {e}")
        finally:
            log_path = job_logs.job_log_path(instance_key, job["id"])
            if log_path.exists() and log_path.stat().st_size == 0:
                log.emit("empty_job_log_detected", f"job_id={job['id']} - task may have crashed before writing output")
            if log_tokens is not None:
                log.reset(log_tokens)
            if state_token is not None:
                state.reset(state_token)
            job_logs.reset_live_job(live_token)
            q.reset_chain(chain_token)
            with self._live_lock:
                self._live_jobs.discard(job["id"])
