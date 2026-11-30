import subprocess
import traceback
from datetime import datetime, timezone, timedelta
from pathlib import Path

import core.freshness as freshness
import core.log as log
import core.queue as q
import core.state as state
import core.comments as comments
from core.comments import (MAX_AUTOMATED_REVIEW_FIX_RUNS, automated_review_skip_reason,
                           automated_review_skips, is_automated_review, is_bot_report)
import core.git_util as git_util
import core.branch_sync as branch_sync
from core.claude_runner import (run_claude_code, run_haiku, run_balanced, parse_structured,
                                strict_object)
from core.commit_message import COMMIT_SUBJECT_RULE, branch_key, commit_subject, keyed
from core.config import base_branch_for, get_repos
from features.pr_ci import FILE_TOOLS_KEEP_GREEN_RULE, ci_summary
import features.ticket_pr as ticket_pr
from features.platforms import make_platform
from features.pr_worktree_gc import mark_used

RECLAIM_STALE_SECONDS = 1200
MAX_COMMENT_RETRIES = 3
NEW_COMMENT_BASELINE_HOURS = 24
COMMENT_DEBOUNCE_MINUTES = 30
INACTIVE_PR_DAYS = 30
MAX_CI_FIX_ATTEMPTS = 2
CI_FIX_SETTLE_SECONDS = 1200
TICKET_CI_SPENT = ("fix_failed", "haiku_empty", "haiku_parse_error", "worktree_missing")
CLASSIFY_FAILED = "classification failed"
NO_CHANGES = "no changes produced"
NO_CHANGE_REASON = "the fix run read the comment and changed nothing"
AUTOMATED_REVIEW_TRIAGE_RULE = (
    "A bot's review of the whole PR that lists any Critical, High or Medium issue as still "
    "open asks for concrete code changes, so choose actionable=true, even when the review "
    "opens with a progress checklist or a summary. A bot review that lists only Low issues, "
    "or no issues, or only reports progress, is actionable=false.")
AUTOMATED_REVIEW_FIX_RULE = (
    "When a review comment is a bot's review of the whole PR that rates its issues, fix every "
    "Critical, High and Medium issue it lists as still open. Leave its Low issues alone.")
TRIAGE_SCHEMA = strict_object({
    "results": {"type": "array", "items": strict_object({
        "id": {"type": "integer"},
        "actionable": {"type": "boolean"},
        "reason": {"type": "string"},
    })},
})


def _debounce_seconds(config) -> int:
    return int(config.get("pr", {}).get("comment_debounce_minutes", COMMENT_DEBOUNCE_MINUTES)) * 60


def _push_fix_deadline(config, seen) -> None:
    deadline = datetime.now(timezone.utc) + timedelta(seconds=_debounce_seconds(config))
    seen["fix_deadline"] = deadline.isoformat()

# _ensure_worktree resets the shared PR worktree to origin, so concurrent
# jobs on the same PR silently destroy each other's uncommitted work.
_worktree_lock = git_util.worktree_lock


def _ticket_owns(pr: dict) -> str:
    """Ticket key whose PR this is, or "".

    Read fresh per PR instead of once per poll: the ticket pipeline adopts a
    manually opened PR as soon as it sees it, and the poll then drives it with
    the ticket flag on."""
    for ticket_key, ts in state.load("tickets").items():
        for p in ts.get("prs", []):
            if p.get("repo") == pr["repo"] and p.get("id") == pr["id"]:
                return ticket_key
    return ""


def _ticket_pr_behind(ticket_key: str, pr: dict) -> bool:
    ts = state.load("tickets").get(ticket_key) or {}
    return any(p.get("repo") == pr["repo"] and p.get("id") == pr["id"] and p.get("merge_behind_base")
               for p in ts.get("prs", []))


def check(config: dict):
    instance_key = config["job"]["key"]
    platform = make_platform(config)
    my_prs = platform.list_my_open_prs()
    if not my_prs:
        return

    pr_state = state.load("own_prs")
    base_url = config["_base_url"]

    review_prs = bool(config.get("features", {}).get("review_prs"))
    active_keys: set[str] = set()
    heads_cache: dict = {}
    now = datetime.now(timezone.utc)
    for pr in my_prs:
        ticket_key = _ticket_owns(pr)
        if not ticket_key and not review_prs:
            continue
        pr_key = f"{pr['repo']}/{pr['id']}"
        active_keys.add(pr_key)
        seen = pr_state.get(pr_key, {})
        if ticket_key:
            seen["ticket_key"] = ticket_key
        else:
            seen.pop("ticket_key", None)

        _cache_pr_metadata(platform, pr, seen)
        if ticket_key or _recently_updated(pr, now):
            _check_comments(config, instance_key, platform, pr, base_url, seen=seen,
                            ticket_key=ticket_key or None)
            _check_base_fresh(config, platform, pr, seen, base_url, heads_cache=heads_cache,
                              ticket_key=ticket_key)
            _check_ci(config, platform, pr, seen, base_url, heads_cache=heads_cache,
                      budget_used=_ticket_ci_attempts(pr_state, pr_key, ticket_key),
                      ticket_key=ticket_key)
        if not ticket_key:
            _check_stale(pr, seen, base_url)

        pr_state[pr_key] = seen

    for stale_key in [k for k in pr_state if k not in active_keys]:
        del pr_state[stale_key]

    state.save("own_prs", pr_state)


def _ticket_ci_attempts(pr_state: dict, pr_key: str, ticket_key: str) -> int:
    """CI fix attempts the other PRs of the same ticket spent.

    A ticket has one CI fix budget for all of its PRs."""
    if not ticket_key:
        return 0
    return sum(v.get("ci_fix_attempts", 0) for k, v in pr_state.items()
               if k != pr_key and isinstance(v, dict) and v.get("ticket_key") == ticket_key)


def _recently_updated(pr: dict, now: datetime) -> bool:
    """False for an open PR nobody touched in INACTIVE_PR_DAYS.

    Such a PR still gets its digest metadata, but not the comment, CI and base
    sync work: on a slow remote that work cost every poll minutes for PRs
    untouched for months. A new comment or push moves updated_on and brings
    the PR back. A PR without a readable updated_on is treated as active, so a
    platform that does not report it loses nothing."""
    updated = pr.get("updated_on") or ""
    try:
        ts = datetime.fromisoformat(updated.replace("Z", "+00:00"))
    except ValueError:
        return True
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return now - ts <= timedelta(days=INACTIVE_PR_DAYS)


def _remote_heads(repo_path, heads_cache: dict | None) -> dict | None:
    """The poll's shared origin listing for repo_path, read once per poll.

    None (no cache) keeps the per-branch ls-remote for callers outside the
    poll."""
    if heads_cache is None or not repo_path:
        return None
    key = str(repo_path)
    if key not in heads_cache:
        heads_cache[key] = branch_sync.remote_heads(repo_path)
    return heads_cache[key]


def _cache_pr_metadata(platform, pr: dict, seen: dict) -> None:
    """Persist PR display + review state into the kv blob so the manager's
    stale_own_prs aggregator has data to query without a live platform call.
    """
    seen["title"] = pr.get("title", "") or seen.get("title", "")
    seen["url"] = pr.get("url", "") or seen.get("url", "")
    seen["author"] = pr.get("author", "") or seen.get("author", "")
    if pr.get("created_on"):
        seen["created_on"] = pr["created_on"]
    if pr.get("updated_on"):
        seen["updated_on"] = pr["updated_on"]
    try:
        info = platform.get_pr_info(pr["repo"], pr["id"]) or {}
    except Exception:
        info = {}
    approvers = info.get("approvers") or []
    seen["mergeable"] = info.get("mergeable", "UNKNOWN")
    seen["approvers"] = approvers
    seen["review_state"] = "approved" if approvers else "pending"
    try:
        seen["ci"] = ci_summary(platform.get_pr_checks(pr["repo"], pr["id"]))
    except Exception:
        seen["ci"] = "unknown"


def _self_id(config: dict, platform=None) -> str:
    """The account frshty posts as, in the id space the adapter reports.

    GitHub comments carry a login, Bitbucket comments carry an account id.
    Reading only the Bitbucket key leaves this empty on a GitHub instance, and
    the self-authored guard then matches nothing. github.user is unset on
    almost every instance, so the adapter resolves the login instead."""
    if (config.get("job") or {}).get("platform") == "github":
        from_config = (config.get("github") or {}).get("user", "")
        if from_config:
            return from_config
        return platform.self_id() if platform is not None else ""
    return (config.get("bitbucket") or {}).get("user_account_id", "")


def _thread_key(comment: dict, by_id: dict) -> str:
    if comment.get("thread_id"):
        return str(comment["thread_id"])
    cur = comment
    walked: set[str] = set()
    while True:
        cid = str(cur["id"])
        if cid in walked:
            return cid
        walked.add(cid)
        parent_id = cur.get("parent_id")
        parent = by_id.get(str(parent_id)) if parent_id is not None else None
        if parent is None:
            return cid
        cur = parent


def _reopen_answered_threads(platform_comments: list, settled_ids: set, self_id: str = "") -> list[str]:
    """Clear the resolved flag on threads a reviewer answered after they closed.

    Both adapters stamp the thread's resolution onto every comment in it, so a
    reply written after the thread was resolved arrives with resolved=True and
    every caller drops it — at intake, at reclaim, and at flush — without ever
    writing it to comment_state. The reviewer's follow-up is then lost for good.

    A resolved thread that mixes comments frshty owes an answer with comments
    it does not is one the reviewer reopened. A resolved thread that owes an
    answer on every comment was closed by a human who wants it left alone, so
    that one keeps its flag. Only a reviewer's comment can be owed an answer:
    our own reply never enters comment_state, so counting it would reopen its
    thread on every poll forever.

    Mutates the comments in place and returns the reopened thread keys."""
    by_id = {str(c["id"]): c for c in platform_comments}
    threads: dict[str, list[dict]] = {}
    for c in platform_comments:
        if c.get("resolved"):
            threads.setdefault(_thread_key(c, by_id), []).append(c)

    reopened = []
    for thread_key, thread in threads.items():
        ids = {str(c["id"]) for c in thread}
        owed = {
            str(c["id"]) for c in thread
            if str(c["id"]) not in settled_ids and c.get("author_id") != self_id
        }
        if not owed or not (ids - owed):
            continue
        for c in thread:
            c["resolved"] = False
        reopened.append(thread_key)
    return reopened


def _settle_revived_tombstones(instance_key, pr_key, detection, keep_ids) -> None:
    """A comment the platform still reports must not stay marked deleted.

    Detection hands such a row back as edited so the poll can answer it. One
    the poll will not answer — our own comment, or one in a thread a human
    resolved — still has to lose its tombstone. 'deleted' is a settled state
    no query reads again, so leaving it there keeps the comment invisible and
    keeps its thread from ever reopening when the reviewer replies to it."""
    for c in detection["edited"]:
        comment_id = str(c["id"])
        if c.get("revived_from_deleted") and comment_id not in keep_ids:
            comments.mark_comment_processed(instance_key, "pr", pr_key, comment_id)


def _check_comments(config, instance_key, platform, pr, base_url, seen=None, ticket_key=None):
    user_id = _self_id(config, platform)
    pr_key = f"{pr['repo']}/{pr['id']}"
    pr_ref = f"{pr['repo']}#{pr['id']}"
    if seen is None:
        seen = {}

    platform_comments = platform.get_pr_comments(pr["repo"], pr["id"])
    seen["comments_read_ok"] = platform_comments is not None
    if platform_comments is None:
        log.emit("pr_comments_read_failed",
                 f"{pr_ref}: could not read comments — reconcile skipped",
                 links={"pr": pr["url"], "detail": f"{base_url}/"},
                 meta={"repo": pr["repo"], "pr_id": pr["id"]})
        return
    if ticket_key and not seen.get("ledger_imported"):
        if not _import_ticket_ledger(config, instance_key, ticket_key, pr, pr_ref, base_url,
                                     platform_comments):
            seen["comments_read_ok"] = False
            return
        seen["ledger_imported"] = True
    first_sight = not comments.has_comment_state(instance_key, "pr", pr_key)
    present_ids = {str(c["id"]) for c in platform_comments}
    for thread_key in _reopen_answered_threads(
            platform_comments,
            comments.unowed_comment_ids(instance_key, "pr", pr_key, present_ids), user_id):
        log.emit("pr_thread_reopened",
                 f"{pr_ref}: reviewer replied after the thread was resolved",
                 links={"pr": pr["url"], "detail": f"{base_url}/"},
                 meta={"repo": pr["repo"], "pr_id": pr["id"], "thread_id": thread_key})
    by_id = {str(c["id"]): c for c in platform_comments}
    detection = comments.fetch_and_detect_comments(instance_key, platform, "pr", pr_key, platform_comments=platform_comments)
    all_to_process = [c for c in detection["new"] + detection["edited"]
                      if c.get("author_id") != user_id and not c.get("resolved")]
    answered_ids = comments.answered_comment_ids(instance_key, "pr", pr_key)
    all_to_process = _drop_bot_rewrites(instance_key, pr, pr_key, pr_ref, base_url,
                                        all_to_process, answered_ids)
    skips = _automated_review_skips(platform_comments, answered_ids)
    all_to_process = _drop_skipped_automated_reviews(instance_key, pr, pr_key, pr_ref, base_url,
                                                     all_to_process, skips)
    if first_sight:
        all_to_process = _baseline_existing_comments(instance_key, pr_key, all_to_process)
    # General GitHub review bodies were added to the adapter after inline
    # comment tracking had already been live. Baseline just the old bodies on
    # the first poll with the expanded source so rollout does not replay an
    # entire PR's review history. Recent bodies remain actionable, including
    # ones submitted before this version was deployed.
    for kind, flag in (("review_body", "review_bodies_baselined"),
                       ("issue_comment", "issue_comments_baselined")):
        if seen.get(flag) or not any(c.get("comment_kind") == kind for c in platform_comments):
            continue
        of_kind = [c for c in all_to_process if c.get("comment_kind") == kind]
        recent_of_kind = _baseline_existing_comments(instance_key, pr_key, of_kind)
        keep_ids = {str(c["id"]) for c in recent_of_kind}
        all_to_process = [
            c for c in all_to_process
            if c.get("comment_kind") != kind or str(c["id"]) in keep_ids
        ]
        seen[flag] = True

    all_to_process += _untriaged_comments(instance_key, pr_key, by_id, user_id,
                                          {str(c["id"]) for c in all_to_process}, skips)

    _settle_revived_tombstones(instance_key, pr_key, detection,
                               {str(c["id"]) for c in all_to_process})

    handled = set()
    if all_to_process:
        _process_detected_comments(config, instance_key, platform, pr, pr_ref, base_url, all_to_process, handled, seen, ticket_key)

    _reclaim_stuck_comments(instance_key, pr, pr_key, pr_ref, base_url, by_id, user_id, handled, seen, ticket_key,
                            skips)

    _settle_manual_comments(instance_key, pr_key, by_id)

    _flush_deferred_comments(config, instance_key, pr, pr_key, pr_ref, base_url, by_id, seen, ticket_key,
                             skips)


def _import_ticket_ledger(config, instance_key, ticket_key, pr, pr_ref, base_url,
                          platform_comments) -> bool:
    """Copy the ticket engine's pr_comments.json rows for this PR into
    comment_state before the first poll reads them. False holds the comment
    pass: a file that cannot be read may hold comments still owed."""
    ts = state.load_ticket(ticket_key) or {}
    written = ticket_pr.import_ledger(config, instance_key, ts, pr, platform_comments)
    if written is None:
        log.emit("ticket_pr_comments_history_unreadable",
                 f"{ticket_key} · {pr_ref}: pr_comments.json cannot be read; holding the comment pass",
                 links={"pr": pr["url"], "detail": f"{base_url}/tickets/{ticket_key}"},
                 meta={"ticket": ticket_key, "repo": pr["repo"], "pr_id": pr["id"]})
        return False
    if written:
        log.emit("ticket_pr_comments_imported",
                 f"{ticket_key} · {pr_ref}: copied {written} comment(s) from pr_comments.json into comment_state",
                 links={"pr": pr["url"], "detail": f"{base_url}/tickets/{ticket_key}"},
                 meta={"ticket": ticket_key, "repo": pr["repo"], "pr_id": pr["id"], "count": written})
    return True


def _untriaged_comments(instance_key, pr_key, by_id, user_id, queued_ids, skips):
    """Comments whose triage failed, sent back to triage.

    A failed triage leaves the row in 'new' with no error charged. The reclaim
    pass read every 'new' row as a failed fix and deferred it, so the fixer ran
    on a comment nobody had read as a change request: a question, an approval,
    a bot report. The fixer then changed nothing, or ran into the same provider
    outage on every poll."""
    out = []
    for row in comments.get_unprocessed_comments(instance_key, "pr", pr_key):
        comment_id = str(row["comment_id"])
        comment = by_id.get(comment_id)
        if (row.get("state") != "new" or row.get("last_error") != CLASSIFY_FAILED
                or comment is None or comment_id in queued_ids
                or comment.get("author_id") == user_id or comment.get("resolved")
                or automated_review_skip_reason(comment, _review_key, skips)):
            continue
        out.append(comment)
    return out


def _settle_unchanged(instance_key, pr_key, comment) -> None:
    """Settle a comment the fix run read and left without a change.

    The run finished and judged that nothing needed to change, so the next run
    reads the same comment and the same code and judges the same. Charging it
    as a failed attempt sent it back for three more runs. A bot is owed no
    reply, so its comment closes. A person's comment goes to the operator."""
    comment_id = str(comment["id"])
    if is_bot_report(comment):
        comments.mark_comment_seen(instance_key, "pr", pr_key, comment_id,
                                   comment.get("updated_at") or comment.get("created_at"))
    else:
        comments.mark_comment_manual(instance_key, "pr", pr_key, comment_id, NO_CHANGE_REASON)


def _drop_bot_rewrites(instance_key, pr, pr_key, pr_ref, base_url, candidates, answered_ids):
    """Settle a bot's rewrite of a comment frshty already answered with code.

    A CI reporter edits one comment in place on every run instead of posting a
    new one, so each rewrite reaches detection as an edit and re-enters the fix
    pipeline. Answering it pushes a commit, the push starts the next run, and
    the run rewrites the comment again: the loop feeds itself and lands commits
    the PR never asked for. Only a comment frshty has already written code for
    is dropped, so a bot comment that was baselined, or read as needing no
    change, is still triaged when the bot fills it in. A person's edit is
    always re-read."""
    keep, dropped = [], []
    for c in candidates:
        if c.get("author_is_bot") and str(c["id"]) in answered_ids:
            dropped.append(c)
            comments.mark_comment_seen(instance_key, "pr", pr_key, str(c["id"]),
                                       c.get("updated_at") or c.get("created_at"))
        else:
            keep.append(c)
    if dropped:
        log.emit("pr_comment_bot_rewrite_ignored",
                 f"{pr_ref}: ignored {len(dropped)} rewritten bot comment(s) already answered",
                 links={"pr": pr["url"], "detail": f"{base_url}/"},
                 meta={"repo": pr["repo"], "pr_id": pr["id"],
                       "comment_ids": [str(c["id"]) for c in dropped]})
    return keep


def _review_key(comment: dict) -> tuple:
    return (comment.get("comment_kind"), str(comment["id"]))


def _automated_review_skips(platform_comments, answered_ids) -> dict:
    fixed = {_review_key(c) for c in platform_comments
             if is_automated_review(c) and str(c["id"]) in answered_ids}
    return automated_review_skips(platform_comments, _review_key, fixed)


def _drop_skipped_automated_reviews(instance_key, pr, pr_key, pr_ref, base_url, candidates, skips):
    """Settle an automated review that a newer one supersedes, or that comes
    after the pull request spent its automated review fix runs. Fixing every
    re-review pushes a commit, and the push starts the next re-review."""
    keep, dropped = [], []
    for c in candidates:
        if automated_review_skip_reason(c, _review_key, skips):
            dropped.append(c)
            comments.mark_comment_seen(instance_key, "pr", pr_key, str(c["id"]),
                                       c.get("updated_at") or c.get("created_at"))
        else:
            keep.append(c)
    if dropped:
        log.emit("pr_automated_review_skipped",
                 f"{pr_ref}: not fixing {len(dropped)} automated review(s); a newer review "
                 f"supersedes them, they report that all checks passed, they report failed checks for the CI fix, or the PR had {MAX_AUTOMATED_REVIEW_FIX_RUNS} "
                 f"automated review fix runs",
                 links={"pr": pr["url"], "detail": f"{base_url}/"},
                 meta={"repo": pr["repo"], "pr_id": pr["id"],
                       "max_fix_runs": MAX_AUTOMATED_REVIEW_FIX_RUNS,
                       "comments": [{"comment_id": str(c["id"]),
                                     "reason": automated_review_skip_reason(
                                         c, _review_key, skips)}
                                    for c in dropped]})
    return keep


def _baseline_existing_comments(instance_key, pr_key, candidates):
    now = datetime.now(timezone.utc)
    window = NEW_COMMENT_BASELINE_HOURS * 3600
    recent = []
    for c in candidates:
        edited_at = c.get("updated_at") or c.get("created_at")
        if _is_stale(edited_at, now, window):
            comments.mark_comment_seen(instance_key, "pr", pr_key, str(c["id"]), edited_at)
        else:
            recent.append(c)
    return recent


def _process_detected_comments(config, instance_key, platform, pr, pr_ref, base_url, all_to_process, handled, seen, ticket_key=None):
    pr_key = f"{pr['repo']}/{pr['id']}"
    detected_meta = [
        {
            "comment_id": str(c["id"]),
            "author": c.get("author_id", ""),
            "loc": f"{c.get('path', '')}:{c.get('line', '')}".strip(":"),
            "snippet": c["body"][:120],
        }
        for c in all_to_process
    ]
    log.emit(
        "pr_comments_detected",
        f"{pr_ref}: {len(all_to_process)} new comment(s)",
        links={"pr": pr["url"], "detail": f"{base_url}/"},
        meta={"repo": pr["repo"], "pr_id": pr["id"], "count": len(all_to_process), "comments": detected_meta},
    )

    comment_list = "\n\n".join(
        f"[{i}] {c.get('path', '')}:{c.get('line', '')}\n"
        f"CODE:\n{(c.get('diff_hunk') or '(no hunk)')[:600]}\n"
        f"COMMENT: {c['body']}"
        for i, c in enumerate(all_to_process)
    )
    batch_prompt = (
        "Triage each PR review comment using the CODE it is anchored to. "
        "actionable=true when it requests a concrete code change — including terse directives "
        "grounded in the code, e.g. 'Move to global.', 'Sanitize this', 'Use X instead', "
        "'Add a test for Y', 'Rename to Z', 'This should be debug'. actionable=false ONLY for "
        "genuine open questions, opinions, or discussion with no concrete change to make. "
        "When a comment implies a specific change to the code shown, choose true. "
        f"{AUTOMATED_REVIEW_TRIAGE_RULE}\n\n"
        f"{comment_list}\n\n"
        'Reply with JSON: {"results": [{"id": 0, "actionable": true, "reason": "brief reason"}, ...]}'
    )
    parsed_batch = parse_structured(run_balanced(batch_prompt, timeout=120, schema=TRIAGE_SCHEMA),
                                    TRIAGE_SCHEMA, fn_name="own_pr_comment_triage")
    classifications = {item["id"]: item for item in parsed_batch["results"]} if parsed_batch else {}

    for i, comment in enumerate(all_to_process):
        comment_id = str(comment["id"])
        edited_at = comment.get("updated_at") or comment.get("created_at")
        handled.add(comment_id)

        classified = i in classifications
        cls = classifications.get(i, {})
        actionable = cls.get("actionable", False)
        reason = cls.get("reason", "")

        links = {
            "pr": pr["url"],
            "detail": f"{base_url}/",
        }
        meta = {"repo": pr["repo"], "pr_id": pr["id"], "comment_id": comment_id}

        comments.mark_comment_processing(instance_key, "pr", pr_key, comment_id, edited_at)
        comments.record_comment_detail(instance_key, "pr", pr_key, comment)

        log.emit("pr_comment_registered", f"{pr_ref}: Comment registered — {comment['body'][:80]}", links=links, meta=meta)

        if not classified:
            log.emit("pr_comment_classify_failed",
                     f"{pr_ref}: Could not classify (LLM empty/unparseable), will retry — {comment['body'][:80]}",
                     links=links, meta=meta)
            comments.mark_comment_retryable(instance_key, "pr", pr_key, comment_id, CLASSIFY_FAILED)
            continue

        if actionable:
            comments.mark_comment_deferred(instance_key, "pr", pr_key, comment_id, edited_at)
            _push_fix_deadline(config, seen)
            log.emit("pr_comment_deferred", f"{pr_ref}: Deferred for batch fix (window pushed to {seen['fix_deadline']}) — {comment['body'][:80]}", links=links, meta=meta)
        elif is_bot_report(comment):
            log.emit("pr_comment_bot_report_settled", f"{pr_ref}: Bot report, no change asked ({reason}) — {comment['body'][:80]}", links=links, meta=meta)
            comments.mark_comment_seen(instance_key, "pr", pr_key, comment_id, edited_at)
        elif ticket_key:
            _route_ticket_comment(config, instance_key, pr, pr_ref, comment, edited_at, reason,
                                  links, meta, seen, ticket_key)
        else:
            log.emit("pr_comment_flagged_manual", f"{pr_ref}: Ambiguous ({reason}) — {comment['body'][:80]}", links=links, meta=meta)
            comments.mark_comment_manual(instance_key, "pr", pr_key, comment_id,
                                         reason or "needs a human reply")


def _route_ticket_comment(config, instance_key, pr, pr_ref, comment, edited_at, reason,
                          links, meta, seen, ticket_key) -> None:
    """Settle a ticket PR comment that asks for no code change.

    A statement that asks for nothing closes. Anything else gets a drafted
    reply. A draft that promises a change shows the comment asked for one, so
    it goes to the fixer. Otherwise the comment waits for the operator with
    the draft beside it, and the evidence run on the draft is queued."""
    pr_key = f"{pr['repo']}/{pr['id']}"
    comment_id = str(comment["id"])
    meta = {**meta, "ticket": ticket_key}
    if ticket_pr.comment_needs_no_reply(comment["body"]):
        log.emit("ticket_pr_comment_no_reply_needed",
                 f"{ticket_key} · {pr_ref}: No reply needed — {comment['body'][:80]}",
                 links=links, meta=meta)
        comments.mark_comment_seen(instance_key, "pr", pr_key, comment_id, edited_at)
        return
    ts = state.load_ticket(ticket_key) or {}
    suggested = ticket_pr.draft_comment_reply(config, ts, comment, pr, _worktree_path(config, pr))
    comments.set_comment_reply(instance_key, "pr", pr_key, comment_id, suggested)
    if ticket_pr.reply_commits_to_change(suggested):
        comments.mark_comment_deferred(instance_key, "pr", pr_key, comment_id, edited_at)
        _push_fix_deadline(config, seen)
        log.emit("ticket_pr_comment_reclassified",
                 f"{ticket_key} · {pr_ref}: Draft reply commits to a code change, routing to fix — {comment['body'][:80]}",
                 links=links, meta={**meta, "draft_reply": suggested[:200]})
        return
    log.emit("ticket_pr_comment_needs_reply",
             f"{ticket_key} · {pr_ref}: Reply needed — {comment['body'][:80]}",
             links=links, meta=meta)
    comments.mark_comment_manual(instance_key, "pr", pr_key, comment_id,
                                 reason or ticket_pr.NEEDS_REPLY)
    comments.set_comment_defence(instance_key, "pr", pr_key, comment_id,
                                 ticket_pr.substantiate_reply(config, ticket_key, pr, comment_id,
                                                              suggested))


def _is_stale(ts, now, seconds) -> bool:
    if not ts:
        return True
    try:
        t = datetime.fromisoformat(ts)
    except ValueError:
        return True
    if t.tzinfo is None:
        t = t.replace(tzinfo=timezone.utc)
    return (now - t).total_seconds() > seconds


def _reclaim_stuck_comments(instance_key, pr, pr_key, pr_ref, base_url, by_id, user_id, handled, seen, ticket_key=None,
                            skips=None):
    now = datetime.now(timezone.utc)
    for row in comments.get_unprocessed_comments(instance_key, "pr", pr_key):
        comment_id = str(row["comment_id"])
        if comment_id in handled:
            continue
        comment = by_id.get(comment_id)
        if comment is None:
            comments.mark_comment_deleted(instance_key, "pr", pr_key, comment_id)
            continue
        if comment.get("author_id") == user_id:
            continue
        if comment.get("resolved"):
            comments.mark_comment_processed(instance_key, "pr", pr_key, comment_id)
            continue
        if skips and automated_review_skip_reason(comment, _review_key, skips):
            comments.mark_comment_seen(instance_key, "pr", pr_key, comment_id,
                                       comment.get("updated_at") or comment.get("created_at"))
            continue

        error_count = row.get("error_count") or 0
        if row.get("state") == "processing":
            if not _is_stale(row.get("last_checked_at"), now, RECLAIM_STALE_SECONDS):
                continue
            note = "orphaned mid-fix"
        elif error_count > MAX_COMMENT_RETRIES:
            announced = seen.setdefault("abandoned_comments", [])
            if comment_id not in announced:
                announced.append(comment_id)
                log.emit("pr_comment_abandoned",
                         f"{pr_ref}: Gave up after {error_count} failed attempt(s) — {comment['body'][:80]}",
                         links={"pr": pr["url"], "detail": f"{base_url}/"},
                         meta={"repo": pr["repo"], "pr_id": pr["id"], "comment_id": comment_id,
                               "error_count": error_count, "last_error": row.get("last_error")})
            continue
        else:
            note = f"retry {error_count}/{MAX_COMMENT_RETRIES}"

        links = {"pr": pr["url"], "detail": f"{base_url}/"}
        meta = {"repo": pr["repo"], "pr_id": pr["id"], "comment_id": comment_id, "reason": note}
        edited_at = comment.get("updated_at") or comment.get("created_at")
        comments.mark_comment_deferred(instance_key, "pr", pr_key, comment_id, edited_at)
        # Reclaimed comments already waited a full window; flush on the next pass
        # instead of restarting the debounce clock.
        seen.setdefault("fix_deadline", datetime.now(timezone.utc).isoformat())
        log.emit("pr_comment_reclaimed", f"{pr_ref}: Deferred for batch retry ({note}) — {comment['body'][:80]}", links=links, meta=meta)


def _settle_manual_comments(instance_key, pr_key, by_id):
    """Take a comment out of the operator's bucket once the platform settles it.

    The fixer never reads a manual row, so the reclaim pass cannot clear it.
    Without this the bucket keeps a comment the reviewer already resolved. A
    bot's report owes the operator nothing either, and rows written before
    triage settled bot reports would otherwise stay in the bucket."""
    for row in comments.get_manual_comments(instance_key, "pr", pr_key):
        comment_id = str(row["comment_id"])
        comment = by_id.get(comment_id)
        if comment is None:
            comments.mark_comment_deleted(instance_key, "pr", pr_key, comment_id)
        elif comment.get("resolved") or is_bot_report(comment):
            comments.mark_comment_processed(instance_key, "pr", pr_key, comment_id)


def _flush_deferred_comments(config, instance_key, pr, pr_key, pr_ref, base_url, by_id, seen, ticket_key=None,
                             skips=None):
    deferred = comments.get_deferred_comments(instance_key, "pr", pr_key)
    if not deferred:
        seen.pop("fix_deadline", None)
        return

    deadline = seen.get("fix_deadline")
    if deadline:
        try:
            if datetime.now(timezone.utc) < datetime.fromisoformat(deadline):
                return
        except ValueError:
            pass

    comment_ids = []
    for row in deferred:
        comment_id = str(row["comment_id"])
        comment = by_id.get(comment_id)
        if comment is None:
            comments.mark_comment_deleted(instance_key, "pr", pr_key, comment_id)
            continue
        if comment.get("resolved"):
            comments.mark_comment_processed(instance_key, "pr", pr_key, comment_id)
            continue
        edited_at = comment.get("updated_at") or comment.get("created_at")
        if skips and automated_review_skip_reason(comment, _review_key, skips):
            comments.mark_comment_seen(instance_key, "pr", pr_key, comment_id, edited_at)
            continue
        comments.mark_comment_processing(instance_key, "pr", pr_key, comment_id, edited_at)
        comment_ids.append(comment_id)

    seen.pop("fix_deadline", None)
    if not comment_ids:
        return

    q.enqueue_job(instance_key, "fix_pr_comments",
                  payload={"pr": pr, "comment_ids": comment_ids, "ticket_key": ticket_key or ""},
                  ticket_key=ticket_key)
    log.emit("pr_comments_batch_queued",
             f"{pr_ref}: Debounce window closed — queued one batch fix for {len(comment_ids)} comment(s)",
             links={"pr": pr["url"], "detail": f"{base_url}/"},
             meta={"repo": pr["repo"], "pr_id": pr["id"], "comment_ids": comment_ids})


DIRT_UNREADABLE = "could not read the worktree before the fix run"


def _pre_dirty(worktree) -> set | None:
    """The paths already dirty before a fix run, or None when git cannot say.

    Reading the failure as "nothing was dirty" would put every dirty path into
    the fix commit, which is what this snapshot exists to stop, so the caller
    refuses the fix instead. This runs before the agent does, so refusing costs
    nothing but one bounded retry."""
    try:
        return git_util.dirty_paths(worktree)
    except (git_util.GitCommandError, subprocess.SubprocessError, OSError, ValueError) as e:
        log.emit("pr_comment_dirt_unreadable",
                 f"{worktree}: {DIRT_UNREADABLE}: {e}",
                 meta={"worktree": str(worktree), "error": str(e)[:200]})
        return None


def _comment_fix_tools(worktree: Path) -> list[str]:
    scope = str(worktree.resolve())
    return [
        f"Read(/{scope}/**)",
        "Grep",
        "Glob",
        f"Edit(/{scope}/**)",
        f"Write(/{scope}/**)",
        f"MultiEdit(/{scope}/**)",
        f"NotebookEdit(/{scope}/**)",
    ]


def _commit_fix(worktree, message, context: str = "",
                head_before: str = "", pre_dirty=(), config: dict | None = None,
                ticket_key: str = "") -> tuple[bool, str]:
    """Commit what the fix run produced.

    `pre_dirty` is a `git_util.dirty_paths` snapshot taken before the run.
    `_ensure_worktree` resets the tracked files but never runs `git clean`, so
    an untracked file an earlier run left behind survives into this one, and
    `add -A` committed it as part of this fix and reported it as the fix. An
    empty snapshot means the worktree was clean, so everything dirty is this
    run's work; a caller that could not read the worktree refuses the fix
    rather than passing that."""
    try:
        git_util.stage_all(worktree, pre_dirty, check=True)
        staged = git_util.run_git(worktree, ["diff", "--cached", "--quiet"],
                                  allowed_codes=(0, 1), timeout=60).returncode != 0
    except (git_util.GitCommandError, subprocess.SubprocessError, OSError) as e:
        return False, f"could not stage the fix: {e}"[:200]
    if not staged:
        if git_util.agent_committed(worktree, head_before):
            return True, ""
        return False, NO_CHANGES
    if context:
        message = commit_subject(worktree, message, context)
    message = keyed(config, message, ticket_key)
    commit = git_util.commit_with_hooks(worktree, message=message, timeout=900,
                                        exclude=pre_dirty)
    if commit.returncode != 0:
        detail = (commit.stderr or commit.stdout or "").strip()[:200]
        return False, f"commit failed: {detail}"
    return True, ""


def fix_comment(config, payload) -> tuple[bool, str | None]:
    instance_key = config["job"]["key"]
    platform = make_platform(config)
    pr = payload["pr"]
    comment = payload["comment"]
    pr_key = f"{pr['repo']}/{pr['id']}"
    pr_ref = f"{pr['repo']}#{pr['id']}"
    comment_id = str(comment["id"])
    links = {"pr": pr["url"], "detail": f"{config['_base_url']}/"}
    meta = {"repo": pr["repo"], "pr_id": pr["id"], "comment_id": comment_id}

    try:
        with _worktree_lock(pr_key):
            worktree = _ensure_worktree(config, pr)
            if not worktree:
                log.emit("pr_comment_blocked", f"{pr_ref}: Could not create worktree — {comment['body'][:80]}", links=links, meta={**meta, "reason": "Could not create worktree"})
                comments.mark_comment_error(instance_key, "pr", pr_key, comment_id, "Could not create worktree")
                return False, "Could not create worktree"
            mark_used(worktree)

            context = (
                f"File: {comment.get('path', 'unknown')}\nLine: {comment.get('line', 'unknown')}\n\n"
                f"Review comment: {comment['body']}\n\nFix this review comment.\n\n"
                + FILE_TOOLS_KEEP_GREEN_RULE + "\n\n"
                + COMMIT_SUBJECT_RULE
            )
            head_before = git_util.head_sha(worktree)
            pre_dirty = _pre_dirty(worktree)
            if pre_dirty is None:
                log.emit("pr_comment_blocked", f"{pr_ref}: {DIRT_UNREADABLE} — {comment['body'][:80]}", links=links, meta={**meta, "reason": DIRT_UNREADABLE})
                comments.mark_comment_error(instance_key, "pr", pr_key, comment_id, DIRT_UNREADABLE)
                return False, DIRT_UNREADABLE
            result = run_claude_code(context, cwd=worktree, timeout=600,
                                     allowed_tools=_comment_fix_tools(worktree))
            if result is None:
                reason = "Claude did not run to completion"
                log.emit("pr_comment_provider_failed", f"{pr_ref}: {reason} — {comment['body'][:80]}", links=links, meta={**meta, "reason": reason})
                comments.mark_comment_deferred(instance_key, "pr", pr_key, comment_id,
                                               comment.get("updated_at") or comment.get("created_at"))
                return False, reason

            committed, commit_reason = _commit_fix(
                worktree, f"fix: address review comment on {comment.get('path', 'unknown')}",
                context=comment["body"], head_before=head_before, pre_dirty=pre_dirty,
                config=config, ticket_key=branch_key(pr["branch"]))
            if not committed and commit_reason == NO_CHANGES:
                log.emit("pr_comment_unchanged", f"{pr_ref}: {NO_CHANGE_REASON} — {comment['body'][:80]}", links=links, meta={**meta, "reason": commit_reason})
                _settle_unchanged(instance_key, pr_key, comment)
                return False, commit_reason
            if not committed:
                log.emit("pr_comment_blocked", f"{pr_ref}: {commit_reason} — {comment['body'][:80]}", links=links, meta={**meta, "reason": commit_reason})
                comments.mark_comment_error(instance_key, "pr", pr_key, comment_id, commit_reason)
                return False, commit_reason

            log.emit("pr_comment_code_written", f"{pr_ref}: Code written — {comment['body'][:80]}", links=links, meta=meta)
            push = platform.push_branch(worktree, pr["branch"])
            if isinstance(push, dict) and not push.get("ok", True):
                log.emit("pr_comment_blocked", f"{pr_ref}: Push failed — {comment['body'][:80]}", links=links, meta={**meta, "reason": "push failed"})
                comments.mark_comment_error(instance_key, "pr", pr_key, comment_id, "push failed")
                return False, "push failed"
            comments.record_comment_fix(instance_key, "pr", pr_key, comment_id)

        if comment.get("resolvable", True):
            resolution = platform.resolve_comment(pr["repo"], pr["id"], int(comment_id))
            if isinstance(resolution, dict) and resolution.get("status") != "resolved":
                detail = str(resolution.get("detail", ""))[:200]
                log.emit("pr_comment_blocked", f"{pr_ref}: Resolve failed — {comment['body'][:80]}", links=links, meta={**meta, "reason": "resolve failed", "detail": detail})
                comments.mark_comment_error(instance_key, "pr", pr_key, comment_id, "resolve failed")
                return False, "resolve failed"

        log.emit("pr_comment_addressed", f"{pr_ref}: Fixed & pushed — {comment['body'][:80]}", links=links, meta=meta)
        comments.mark_comment_processed(instance_key, "pr", pr_key, comment_id)
        return True, None
    except Exception as e:
        reason = f"{type(e).__name__}: {e}"
        log.emit("pr_comment_error",
                 f"{pr_ref}: Unexpected error fixing comment — {reason[:120]}",
                 links=links,
                 meta={**meta, "reason": reason[:200], "traceback": traceback.format_exc()[-1500:]})
        comments.mark_comment_error(instance_key, "pr", pr_key, comment_id, reason[:200])
        return False, reason


def fix_comments_batch(config, payload) -> tuple[bool, str | None]:
    instance_key = config["job"]["key"]
    platform = make_platform(config)
    pr = payload["pr"]
    comment_ids = [str(c) for c in payload["comment_ids"]]
    pr_key = f"{pr['repo']}/{pr['id']}"
    pr_ref = f"{pr['repo']}#{pr['id']}"
    links = {"pr": pr["url"], "detail": f"{config['_base_url']}/"}
    meta = {"repo": pr["repo"], "pr_id": pr["id"], "comment_ids": comment_ids}

    def _fail_all(ids, reason, event="pr_comment_blocked"):
        log.emit(event, f"{pr_ref}: {reason} — batch of {len(ids)} comment(s)", links=links, meta={**meta, "reason": reason})
        for cid in ids:
            comments.mark_comment_error(instance_key, "pr", pr_key, cid, reason)
        return False, reason

    def _defer_all(pending_comments, reason):
        """Park a batch the model never got to, without spending its budget.

        run_claude_code returns None for a guard block, a timeout, and a
        non-zero exit alike, so None says the run did not finish — it says
        nothing about the comment. Charging that to error_count exhausts
        MAX_COMMENT_RETRIES inside one outage and abandons the comment for
        good. Deferring puts it back in the debounce pool for the next poll."""
        ids = [str(c["id"]) for c in pending_comments]
        log.emit("pr_comment_provider_failed",
                 f"{pr_ref}: {reason} — batch of {len(ids)} comment(s) held for retry",
                 links=links, meta={**meta, "reason": reason})
        for c in pending_comments:
            comments.mark_comment_deferred(instance_key, "pr", pr_key, str(c["id"]),
                                           c.get("updated_at") or c.get("created_at"))
        return False, reason

    try:
        with _worktree_lock(pr_key):
            fetched = platform.get_pr_comments(pr["repo"], pr["id"])
            if fetched is None:
                log.emit("pr_comments_read_failed",
                         f"{pr_ref}: could not read comments — batch held for retry",
                         links=links, meta=meta)
                return False, "could not read comments"
            _reopen_answered_threads(
                fetched,
                comments.unowed_comment_ids(instance_key, "pr", pr_key,
                                            {str(c["id"]) for c in fetched}),
                _self_id(config, platform))
            by_id = {str(c["id"]): c for c in fetched}
            skips = _automated_review_skips(
                fetched, comments.answered_comment_ids(instance_key, "pr", pr_key))
            pending = []
            for cid in comment_ids:
                comment = by_id.get(cid)
                if comment is None:
                    comments.mark_comment_deleted(instance_key, "pr", pr_key, cid)
                elif comment.get("resolved"):
                    comments.mark_comment_processed(instance_key, "pr", pr_key, cid)
                elif automated_review_skip_reason(comment, _review_key, skips):
                    comments.mark_comment_seen(instance_key, "pr", pr_key, cid,
                                               comment.get("updated_at") or comment.get("created_at"))
                else:
                    pending.append(comment)
            if not pending:
                return True, "nothing left to fix"
            pending_ids = [str(c["id"]) for c in pending]

            worktree = _ensure_worktree(config, pr)
            if not worktree:
                return _fail_all(pending_ids, "Could not create worktree")
            mark_used(worktree)

            comment_list = "\n\n".join(
                f"[{i + 1}] File: {c.get('path', 'unknown')}\nLine: {c.get('line', 'unknown')}\nReview comment: {c['body']}"
                for i, c in enumerate(pending)
            )
            context = (
                f"The following {len(pending)} review comments were left on this PR. "
                f"Address ALL of them.\n\n{comment_list}\n\nFix every review comment above.\n\n"
                + AUTOMATED_REVIEW_FIX_RULE + "\n\n"
                + FILE_TOOLS_KEEP_GREEN_RULE + "\n\n"
                + COMMIT_SUBJECT_RULE
            )
            head_before = git_util.head_sha(worktree)
            pre_dirty = _pre_dirty(worktree)
            if pre_dirty is None:
                return _fail_all(pending_ids, DIRT_UNREADABLE)
            result = run_claude_code(context, cwd=worktree, timeout=900,
                                     allowed_tools=_comment_fix_tools(worktree))
            if result is None:
                return _defer_all(pending, "Claude did not run to completion")

            committed, commit_reason = _commit_fix(
                worktree, f"fix: address {len(pending)} review comments",
                context=comment_list, head_before=head_before, pre_dirty=pre_dirty,
                config=config, ticket_key=branch_key(pr["branch"]))
            if not committed and commit_reason == NO_CHANGES:
                log.emit("pr_comment_unchanged",
                         f"{pr_ref}: {NO_CHANGE_REASON} — batch of {len(pending)} comment(s)",
                         links=links, meta={**meta, "reason": commit_reason})
                for c in pending:
                    _settle_unchanged(instance_key, pr_key, c)
                return False, commit_reason
            if not committed:
                return _fail_all(pending_ids, commit_reason)

            log.emit("pr_comment_code_written", f"{pr_ref}: Code written for batch of {len(pending)} comment(s)", links=links, meta=meta)
            push = platform.push_branch(worktree, pr["branch"])
            if isinstance(push, dict) and not push.get("ok", True):
                return _fail_all(pending_ids, "push failed")
            for cid in pending_ids:
                comments.record_comment_fix(instance_key, "pr", pr_key, cid)
            _invalidate_ticket_claims(config, payload.get("ticket_key") or "",
                                      "ticket_pr_comment_fixed")

        unresolved = []
        pending_by_id = {str(c["id"]): c for c in pending}
        for cid in pending_ids:
            comment = pending_by_id[cid]
            if not comment.get("resolvable", True):
                comments.mark_comment_processed(instance_key, "pr", pr_key, cid)
                continue
            resolution = platform.resolve_comment(pr["repo"], pr["id"], int(cid))
            if isinstance(resolution, dict) and resolution.get("status") != "resolved":
                comments.mark_comment_error(instance_key, "pr", pr_key, cid, "resolve failed")
                unresolved.append(cid)
            else:
                comments.mark_comment_processed(instance_key, "pr", pr_key, cid)

        if unresolved:
            log.emit("pr_comment_blocked", f"{pr_ref}: Resolve failed for {len(unresolved)} of {len(pending_ids)} comment(s)",
                     links=links, meta={**meta, "reason": "resolve failed", "unresolved": unresolved})
            return False, "resolve failed"

        log.emit("pr_comment_addressed", f"{pr_ref}: Fixed & pushed batch of {len(pending_ids)} comment(s) in one commit", links=links, meta=meta)
        return True, None
    except Exception as e:
        reason = f"{type(e).__name__}: {e}"
        log.emit("pr_comment_error",
                 f"{pr_ref}: Unexpected error fixing comment batch — {reason[:120]}",
                 links=links,
                 meta={**meta, "reason": reason[:200], "traceback": traceback.format_exc()[-1500:]})
        for cid in comment_ids:
            comments.mark_comment_error(instance_key, "pr", pr_key, cid, reason[:200])
        return False, reason


def _invalidate_ticket_claims(config, ticket_key: str, reason: str) -> None:
    """A push to a ticket PR makes the ticket's proof and CI verdict stale."""
    if ticket_key and freshness.enabled(config):
        for claim in ("proof", "ci"):
            freshness.invalidate(ticket_key, claim, reason)


def _check_ci(config, platform, pr, seen, base_url, heads_cache=None, budget_used=0,
              ticket_key=""):
    from features.pr_ci import (triage_and_fix_pr, ci_summary, FAILED_STATES,
                                PENDING_STATES)

    base_merged = bool(seen.pop("base_merge_pending", False))
    checks = platform.get_pr_checks(pr["repo"], pr["id"])
    if checks is None:
        return
    # A check that has recovered is fresh information: forget the earlier
    # verdict that its failure came from outside this PR.
    unrelated = set(seen.get("ci_unrelated_checks") or [])
    concluded = FAILED_STATES + PENDING_STATES
    if unrelated:
        unrelated -= {c["name"] for c in checks
                      if c.get("state", "").upper() not in concluded}
        seen["ci_unrelated_checks"] = sorted(unrelated)
    summary = ci_summary(checks)
    if summary != "failing":
        # Nothing is failing right now, so the per-sha dedup is spent. The
        # attempt budget is only refunded once the PR is actually green:
        # every fix push leaves the checks queued for minutes, and refunding
        # on that window hands the fixer an unlimited budget against a check
        # that keeps failing.
        seen.pop("ci_fix_sha", None)
        seen.pop("ci_fix_at", None)
        seen.pop("ci_unrelated_sha", None)
        if summary == "passing":
            seen.pop("ci_fix_attempts", None)
            seen.pop("ci_cap_emitted", None)
        return
    failing = [c for c in checks if c.get("state", "").upper() in FAILED_STATES]

    lock = _worktree_lock(f"{pr['repo']}/{pr['id']}")
    if not lock.acquire(blocking=False):
        return
    try:
        worktree = _ensure_worktree(config, pr, heads_cache=heads_cache)
        if not worktree:
            return

        head = subprocess.run(["git", "rev-parse", "HEAD"],
                              cwd=str(worktree), capture_output=True, text=True, timeout=10).stdout.strip()
        # Don't re-triage the same commit we already acted on (either fixed or
        # classified as unrelated). New commits reset this.
        fixed_at = seen.get("ci_fix_at")
        if seen.get("ci_unrelated_sha") == head or (
                seen.get("ci_fix_sha") == head
                and not (fixed_at and _is_stale(fixed_at, datetime.now(timezone.utc),
                                                CI_FIX_SETTLE_SECONDS))):
            return

        # A head frshty produced by merging the base carries no new work from
        # the PR, so a verdict that a check fails for outside reasons still
        # holds. Without this the hourly base sync re-opened triage on the same
        # flaky check until one roll came back "caused by us" and the fixer
        # rewrote code the PR never touched. Any other new head is new code and
        # earns a fresh reading, so a check the PR really breaks is still fixed.
        if unrelated:
            if head != seen.get("ci_unrelated_head") and not base_merged:
                unrelated = set()
            seen["ci_unrelated_checks"] = sorted(unrelated)
            seen["ci_unrelated_head"] = head
        if {c["name"] for c in failing} <= unrelated:
            return

        attempts = seen.get("ci_fix_attempts", 0) + budget_used
        pr_ref = f"{pr['repo']}#{pr['id']}"
        pr_link = {"pr": pr["url"], "detail": f"{base_url}/"}
        meta = {"repo": pr["repo"], "pr_id": pr["id"],
                "failed_checks": [c["name"] for c in failing]}

        mark_used(worktree)
        outcome = triage_and_fix_pr(platform, pr["repo"], pr["id"], label=pr_ref,
                                      worktree=worktree,
                                      attempts=attempts,
                                      max_attempts=MAX_CI_FIX_ATTEMPTS)
        kind = outcome["result"]
        failed_names = outcome.get("failed_names", [])

        if attempts >= MAX_CI_FIX_ATTEMPTS:
            seen["ci_fix_sha"] = head
            seen.pop("ci_fix_at", None)

        if kind == "capped" or (ticket_key and attempts >= MAX_CI_FIX_ATTEMPTS
                                and kind in TICKET_CI_SPENT):
            if not seen.get("ci_cap_emitted"):
                log.emit("pr_checks_failed",
                         f"CI failed on {pr_ref} after {attempts} fix attempts: {', '.join(failed_names)}",
                         links=pr_link, meta=meta)
                seen["ci_cap_emitted"] = True
            return

        if kind == "unrelated":
            log.emit("pr_checks_unrelated",
                     f"CI failure on {pr_ref} not caused by our changes: {outcome.get('reason','')[:100]}",
                     links=pr_link,
                     meta={**meta, "reason": outcome.get("reason", "")})
            seen["ci_unrelated_sha"] = head
            seen["ci_unrelated_checks"] = sorted(unrelated | set(failed_names))
            seen["ci_unrelated_head"] = head
            return

        if kind == "fixed":
            platform.push_branch(worktree, pr["branch"])
            new_head = subprocess.run(["git", "rev-parse", "HEAD"],
                                        cwd=str(worktree), capture_output=True, text=True, timeout=10).stdout.strip()
            seen["ci_fix_sha"] = new_head
            seen["ci_fix_at"] = datetime.now(timezone.utc).isoformat()
            seen["ci_fix_attempts"] = outcome["attempts"] - budget_used
            seen.pop("ci_cap_emitted", None)
            log.emit("pr_ci_fix_sent",
                     f"{pr_ref}: Sent CI fix (attempt {outcome['attempts']}/{MAX_CI_FIX_ATTEMPTS}): {outcome.get('fix_hint','')[:80]}",
                     links=pr_link,
                     meta={**meta, "fix_hint": outcome.get("fix_hint", "")})
            return

        if ticket_key and kind in TICKET_CI_SPENT:
            seen["ci_fix_attempts"] = seen.get("ci_fix_attempts", 0) + 1
            log.emit("ticket_ci_fix_attempt_failed",
                     f"{ticket_key} · {pr_ref}: CI fix attempt produced no fix ({kind}, attempt "
                     f"{attempts + 1}/{MAX_CI_FIX_ATTEMPTS})",
                     links=pr_link, meta={**meta, "ticket": ticket_key, "kind": kind})
            return

        # haiku_empty, haiku_parse_error, fix_failed, no_failing, worktree_missing:
        # no action — we'll retry next cycle (possibly against a new sha).
    finally:
        lock.release()


def _repo_path_for(config, pr):
    for r in get_repos(config):
        if r["name"] == pr["repo"]:
            return r["path"]
    return None


def _check_base_fresh(config, platform, pr, seen, base_url, heads_cache=None, ticket_key=""):
    """Merge the base into the PR branch. The merge resolves conflicts too.

    It runs under [pr] auto_update_branch. A ticket PR that conflicts with
    its base, or whose last merge the platform refused because the branch
    is behind its base, gets the merge without that setting: the ticket
    cannot merge until the branch holds its base."""
    must_sync = bool(ticket_key) and (seen.get("mergeable") == "CONFLICTING"
                                      or _ticket_pr_behind(ticket_key, pr))
    if not config.get("pr", {}).get("auto_update_branch") and not must_sync:
        return
    base_branch = pr.get("base") or base_branch_for(config, pr["repo"])
    repo_path = _repo_path_for(config, pr)
    pr_ref = f"{pr['repo']}#{pr['id']}"
    links = {"pr": pr["url"], "detail": f"{base_url}/"}
    meta = {"repo": pr["repo"], "pr_id": pr["id"], "base": base_branch}

    lock = _worktree_lock(f"{pr['repo']}/{pr['id']}")
    if not lock.acquire(blocking=False):
        return
    try:
        outcome = branch_sync.sync_branch_with_base(
            platform, repo_path, base_branch, pr["branch"], seen,
            lambda: _ensure_worktree(config, pr, heads_cache=heads_cache),
            ticket_key=branch_key(pr["branch"]), resource=pr_ref,
            heads=_remote_heads(repo_path, heads_cache))
    finally:
        lock.release()
    result = outcome["result"]

    if result == "synced":
        seen.pop("ci_fix_sha", None)
        seen.pop("ci_fix_at", None)
        seen.pop("ci_unrelated_sha", None)
        seen["base_merge_pending"] = True
        log.emit("pr_base_synced", f"{pr_ref}: merged {base_branch} into PR branch",
                 links=links, meta=meta)
        _invalidate_ticket_claims(config, ticket_key, "ticket_base_synced")
    elif result == "dirty_worktree":
        log.emit("pr_base_sync_blocked",
                 f"{pr_ref}: cannot merge {base_branch}: {outcome.get('error', '')[:160]}",
                 links=links, meta={**meta, "error": outcome.get("error", "")})
    elif result in ("merge_failed", "no_worktree", "fetch_failed") and outcome.get("capped"):
        log.emit("pr_base_sync_failed",
                 f"{pr_ref}: could not merge {base_branch} after {outcome['attempts']} attempts: {outcome.get('error', '')[:100]}",
                 links=links, meta={**meta, "error": outcome.get("error", "")})
    elif result == "push_failed":
        log.emit("pr_base_sync_push_failed",
                 f"{pr_ref}: merged {base_branch} but push failed: {outcome.get('error', '')[:100]}",
                 links=links, meta={**meta, "error": outcome.get("error", "")})


def _check_stale(pr, seen, base_url):
    created = datetime.fromisoformat(pr["created_on"].replace("Z", "+00:00"))
    if datetime.now(timezone.utc) - created > timedelta(hours=24) and not seen.get("stale_notified"):
        log.emit("pr_stale_no_review", f"PR #{pr['id']} has had no review for 24h+",
            links={"pr": pr["url"]},
            meta={"repo": pr["repo"], "pr_id": pr["id"]})
        seen["stale_notified"] = True


def _worktree_path(config, pr) -> Path:
    """One worktree per repository and branch. A ticket opens the same branch
    name in each repository it touches, so the branch alone names two PRs."""
    return config["_state_dir"] / "pr_worktrees" / pr["repo"] / pr["branch"].replace("/", "-")


def _ensure_worktree(config, pr, heads_cache=None) -> Path | None:
    state_dir = config["_state_dir"]
    worktree_path = _worktree_path(config, pr)

    repos = get_repos(config)
    if not repos:
        return None

    matching = [r for r in repos if r["name"] == pr["repo"]]
    if not matching:
        return None
    repo_path = matching[0]["path"]

    if (worktree_path / ".git").is_file():
        if not worktree_path.resolve().is_relative_to(state_dir.resolve()):
            return None
        heads = _remote_heads(repo_path, heads_cache)
        if heads is None or git_util.remote_ref_sha(worktree_path, pr["branch"]) != heads.get(pr["branch"]):
            subprocess.run(["git", "fetch", "origin", pr["branch"]], cwd=str(worktree_path), capture_output=True, timeout=60)
        reset = subprocess.run(["git", "reset", "--hard", f"origin/{pr['branch']}"], cwd=str(worktree_path), capture_output=True, timeout=60)
        if reset.returncode != 0:
            log.emit("pr_worktree_reset_failed",
                     f"{pr['repo']}#{pr['id']}: could not reset the PR worktree to origin/{pr['branch']}",
                     meta={"repo": pr["repo"], "pr_id": pr["id"],
                           "error": (reset.stderr or b"").decode(errors="replace")[:300]})
            return None
        cleaned = git_util.run_git_status(worktree_path, ["clean", "-fd"])
        if cleaned.returncode != 0:
            log.emit("pr_worktree_reset_failed",
                     f"{pr['repo']}#{pr['id']}: could not remove untracked files from the PR worktree",
                     meta={"repo": pr["repo"], "pr_id": pr["id"],
                           "error": (cleaned.stderr or "")[:300]})
            return None
        return worktree_path

    return git_util.add_detached_worktree(repo_path, worktree_path, pr["branch"])
