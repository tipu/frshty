import core.log as log
from core.tasks.registry import TaskContext, TaskResult, task
from core.tasks.preconditions import any_feature_enabled, feature_enabled
from services import live_check, memory_history, work_dream


@task("poll_own_prs", preconditions=[any_feature_enabled("review_prs", "tickets")], timeout=2400)
def poll_own_prs(ctx: TaskContext) -> TaskResult:
    from features import own_prs
    own_prs.check(ctx.config)
    return TaskResult("ok")


@task("fix_pr_comment", preconditions=[any_feature_enabled("review_prs", "tickets")], timeout=900)
def fix_pr_comment(ctx: TaskContext) -> TaskResult:
    from features import own_prs
    ok, reason = own_prs.fix_comment(ctx.config, ctx.payload)
    return TaskResult("ok") if ok else TaskResult("failed", reason)


@task("fix_pr_comments", preconditions=[any_feature_enabled("review_prs", "tickets")], timeout=1800)
def fix_pr_comments(ctx: TaskContext) -> TaskResult:
    from features import own_prs
    ok, reason = own_prs.fix_comments_batch(ctx.config, ctx.payload)
    return TaskResult("ok", reason or "") if ok else TaskResult("failed", reason)


@task("poll_reviewer",
      preconditions=[feature_enabled("review_prs"), feature_enabled("auto_review")],
      timeout=120)
def poll_reviewer(ctx: TaskContext) -> TaskResult:
    from features import reviewer
    reviewer.check(ctx.config)
    return TaskResult("ok")


@task("poll_peer_reviews", preconditions=[feature_enabled("review_prs")], timeout=60)
def poll_peer_reviews(ctx: TaskContext) -> TaskResult:
    from features import peer_reviews
    peer_reviews.refresh(ctx.config)
    return TaskResult("ok")


@task("poll_pr_autofix", preconditions=[feature_enabled("pr_autofix")], timeout=180)
def poll_pr_autofix(ctx: TaskContext) -> TaskResult:
    from features import pr_autofix
    pr_autofix.check(ctx.config)
    return TaskResult("ok")


@task("pr_autofix_run", preconditions=[feature_enabled("pr_autofix")], timeout=3300)
def pr_autofix_run(ctx: TaskContext) -> TaskResult:
    from features import pr_autofix
    ok, reason = pr_autofix.run(ctx.config, ctx.payload)
    return TaskResult("ok", reason or "") if ok else TaskResult("failed", reason)


@task("timesheet_check", preconditions=[feature_enabled("timesheet")], timeout=120)
def timesheet_check(ctx: TaskContext) -> TaskResult:
    from features import timesheet
    timesheet.check(ctx.config)
    return TaskResult("ok")


@task("poll_billing_invoices", preconditions=[feature_enabled("billing")], timeout=60)
def poll_billing_invoices(ctx: TaskContext) -> TaskResult:
    from features import billing_snapshot
    billing_snapshot.refresh(ctx.config)
    return TaskResult("ok")


@task("watchdog_scan", timeout=300)
def watchdog_scan(ctx: TaskContext) -> TaskResult:
    from manager import watchdog
    opened = watchdog.run(ctx.config, instance_key=ctx.instance_key)
    return TaskResult("ok", artifacts={"opened": opened})


@task("global_watch", timeout=420)
def global_watch(ctx: TaskContext) -> TaskResult:
    from services import global_watch as watch
    out = watch.run(ctx.config, job_id=ctx.job_id)
    return TaskResult("ok", artifacts=out)


@task("work_live_check", timeout=live_check.LIVE_CHECKS_PER_RUN * live_check.LIVE_CHECK_TIMEOUT_SECONDS + 60)
def work_live_check(ctx: TaskContext) -> TaskResult:
    if not live_check.enabled(ctx.config):
        return TaskResult("ok", artifacts={"skipped": "live_check disabled"})
    return TaskResult("ok", artifacts={"checks": live_check.run_due(ctx.config, now=ctx.now)})


@task("work_dream", timeout=work_dream.DREAM_TIMEOUT * work_dream.DREAM_ATTEMPTS + 300)
def work_dream_task(ctx: TaskContext) -> TaskResult:
    if not work_dream.enabled(ctx.config):
        return TaskResult("ok", artifacts={"skipped": "dream disabled"})
    return TaskResult("ok", artifacts=work_dream.run(ctx.config, now=ctx.now))


@task("memory_stale_check", timeout=120)
def memory_stale_check(ctx: TaskContext) -> TaskResult:
    if not memory_history.enabled(ctx.config):
        return TaskResult("ok", artifacts={"skipped": "memory_check disabled"})
    return TaskResult("ok", artifacts={"reports": memory_history.run(ctx.config)})


@task("scheduler_check", timeout=60)
def scheduler_check(ctx: TaskContext) -> TaskResult:
    from core import scheduler
    scheduler.check_due(ctx.config)
    return TaskResult("ok")


@task("dep_store_gc", timeout=600)
def dep_store_gc(ctx: TaskContext) -> TaskResult:
    from core import deps
    result = deps.gc_dep_stores(ctx.config)
    return TaskResult("ok", artifacts=result)


@task("pr_worktree_gc", timeout=1800)
def pr_worktree_gc(ctx: TaskContext) -> TaskResult:
    from features import pr_worktree_gc
    return TaskResult("ok", artifacts=pr_worktree_gc.sweep(ctx.config))


@task("review_worktree_gc", timeout=1800)
def review_worktree_gc(ctx: TaskContext) -> TaskResult:
    from features import review_worktree_gc
    return TaskResult("ok", artifacts=review_worktree_gc.sweep(ctx.config))


@task("tmp_gc", timeout=600)
def tmp_gc(ctx: TaskContext) -> TaskResult:
    from features import tmp_gc
    result = tmp_gc.sweep(ctx.config)
    if result.get("stopped"):
        return TaskResult("failed", f"cannot read {result['stopped']}", artifacts=result)
    return TaskResult("ok", artifacts=result)


@task("log_retention", timeout=1800)
def log_retention(ctx: TaskContext) -> TaskResult:
    return TaskResult("ok", artifacts=log.prune())
