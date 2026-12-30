import base64
import binascii
import contextlib
import glob
import json
import os
import re
import subprocess
import sys
import threading
import time
import traceback
from datetime import datetime, timedelta, timezone

import core.codex_session as codex_session
import core.config as core_config
import core.db as db
import core.llm as llm
import core.log as log
import core.loops as loops
import core.redact as redact
import core.tmux as tmux_target
from services import work_artifacts

STALE_AFTER_MINUTES = 30
STUCK_AFTER_MINUTES = 90
MISSED_DECISION_AFTER_MINUTES = 3
RUN_CHECK_IN_MINUTES = 73
RUN_BUDGET_MINUTES = 240
BOARD_INSTANCE_KEY = core_config.BOARD_INSTANCE_KEY
BG_WAIT_RECHECK_MINUTES = 30
BG_WAIT_REASON = "Waiting on a background task"
PROCESS_START_SLACK = timedelta(seconds=5)
CI_WAIT_RECHECK_HOURS = 6
CI_WAIT_RE = re.compile(
    r"\bwaiting on (?:PR |(?P<repo>[\w.-]+/[\w.-]+))#(?P<pr>\d+) checks\b", re.IGNORECASE)
PROPOSED_STATE = "proposed"
DECLINED_REASON = "Proposal declined"
GROUPS = ("proposed", "needs_ack", "needs_you", "agent_working", "waiting_external",
          "failed_stale", "canceled", "done")
CANCELED_STATE = "canceled"
CANCELED_REASON = "Canceled by the operator"
SUPERSEDED_REASON = "Proposal superseded by a newer debrief"
FINISHED_STATES = ("needs_ack", "done")
FINISHED_STATES_SQL = "('needs_ack', 'done')"
CLOSED_STATES = FINISHED_STATES + (CANCELED_STATE,)
_ACK_EVENT_KINDS_SQL = "('operator_done', 'operator_ack')"
_PROPOSAL_ACTIONS = ("decline", "critical_on", "critical_off")

launch_lock = threading.Lock()
_send_locks: dict[str, threading.Lock] = {}
_send_locks_guard = threading.Lock()

TMUX_SOCKET = os.path.expanduser("~/.frshty-tmux")
AGENTS = ("claude", "codex")
DONE_MARKER = "WORK_DONE"
REVIEW_OBJECTIVE_PREFIX = "Review pull request #"
ARTIFACT_MARKER = "ARTIFACT:"
PROGRESS_MARKER = "PROGRESS:"
LIVE_CHECK_MARKER = "LIVE_CHECK:"
_MARKER_LEAD = "*_`>-\u2022 \t"
_IMAGE_ID_RE = re.compile(r"^(\d+)-(\d+)$")
_IMAGE_MEDIA_RE = re.compile(r"^image/[a-z0-9.+-]+$")
_MAX_IMAGE_BASE64 = 64 * 1024 * 1024
_DELIVERY_TEMPLATE = (
    "Delivery is part of the objective, never other work. If the change is "
    "correct and its tests pass, {ship} A change you left {left} is not "
    "done. Scope discipline applies to new features and to code you were not "
    "asked to touch. It never applies to shipping the thing you just built. "
    "Do not end with an offer. If the next step is inside the objective, do "
    "it. If it is outside, file it as a follow-up and say you filed it. "
    "\"Say the word and I will\" is not a checkpoint. "
)
_SHIP_AND_MERGE = (
    "commit it, push it, open the pull request, merge it when it is "
    "mergeable, and run whatever this repository does to release it."
)
_SHIP_TO_REVIEW = (
    "commit it, push it and open the pull request. Stop at the pull request. "
    "A merge on {projects} needs an operator review, so make the pull request "
    "mergeable and hand it to the operator in your checkpoint: do not merge "
    "it, do not turn on the platform's auto-merge, and do not release it, "
    "however green and however mergeable it is. Merge it only when this task "
    "itself asked you to merge it."
)
DELIVERY_RULE = _DELIVERY_TEMPLATE.format(
    ship=_SHIP_AND_MERGE, left="uncommitted, unpushed or unreleased")
PROGRESS_RULE = (
    "Every time you finish a phase, and at least every ten minutes of tool "
    f"work, print one line starting {PROGRESS_MARKER} that names what you "
    "just established and what you are doing next. "
)
LIVE_CHECK_RULE = (
    "When your change is deployed, print one line starting "
    f"{LIVE_CHECK_MARKER} followed by one command that exits 0 when the "
    "deployed change still has its effect and non-zero when it does not. The "
    "board runs that command once, a day after you print it, in the shared "
    "checkout of the repository, without a shell and with a two-minute "
    "timeout, and reopens this task with its output when it fails. Make it "
    "read only: it must change no file, no branch and no live state. When the "
    "check needs a pipe or `&&`, write it as `bash -c '...'`. Skip the line "
    "when the task changed nothing that runs. "
)
RUN_BUDGET_RULE = (
    f"This run has a wall-clock budget of {RUN_BUDGET_MINUTES // 60} hours. "
    f"After {RUN_CHECK_IN_MINUTES} minutes the board asks you to check in. "
    "When the budget is spent the board stops continuing the run, so ship the "
    "part that works before then and file the rest as a follow-up. "
)
BOARD_PROMPT_MARKER = "[frshty board]"
CHECK_IN_PROMPT = (
    f"{BOARD_PROMPT_MARKER} Check-in: this run has used {RUN_CHECK_IN_MINUTES} minutes. Nine runs in "
    f"ten finish inside that time. The budget is {RUN_BUDGET_MINUTES // 60} "
    f"hours. Print one {PROGRESS_MARKER} line that names what is done, what "
    "remains, and how many more minutes you need. If the rest does not fit in "
    "the budget, cut scope: ship the part that works and file the rest as a "
    "follow-up. Then continue."
)
BG_WAIT_NUDGE_PROMPT = (
    BOARD_PROMPT_MARKER + " The board has waited {minutes} minutes for your background task to "
    "report, and no task notification arrived. Still pending: {tasks}. Check "
    "each one now. A wait loop that matches its own command line, or a task "
    "whose process is gone, never reports, so stop it and continue the task "
    "from what you have. If a task still does useful work, end your turn "
    "again and the board waits once more."
)
BUDGET_SPENT_PROMPT = (
    f"{BOARD_PROMPT_MARKER} The wall-clock budget of {RUN_BUDGET_MINUTES // 60} hours for this run "
    "is spent. Do not start new work. Commit and push the part that works if "
    "its tests pass, file the rest as a follow-up, state a one-line checkpoint "
    "that names what remains, and end your turn. The board does not continue "
    "this run again until the operator replies."
)


def confer_rule(config: dict | None) -> str:
    """The extra voices of a consensus, "" when the board config has none."""
    return "".join(
        "When the objective says to confer with the boys, or asks for a "
        f"multi-model consensus or an adversarial review, add {name} as one more "
        f"voice beside the others: run `{shell} \"<prompt>\" < /dev/null` with the same "
        "prompt the other voices get, and weigh its answer like theirs. "
        + ("opencode waits for its standard input to close, so keep the redirect. "
           if name == "deepseek" else "")
        for name, shell in llm.extra_reviewers(config).items()
    )


SECRET_RULE = (
    "Before you ask the operator for a password, a key or a token, run "
    "`python3 /app/scripts/secret.py` to list the secrets this instance holds, "
    "then `python3 /app/scripts/secret.py <name>` to print one. Ask only for a "
    "secret that is not listed there, or for a one-time code. When you ask for "
    "a password, a key or a token, set the question header to `Secret`: the "
    "board then shows a masked field and stores the answer as [redacted]. "
)
BLOCKED_SITE_RULE = (
    "When a website refuses your automated browser with a bot check, a CAPTCHA "
    "or an access error, do not try to defeat the check, and do not stop at "
    "that site. Get the same fact from another source: first the company that "
    "sells or publishes the thing itself, then other sites that list it. When "
    "the search needs a detail the objective does not give, such as a date, "
    "pick a reasonable value and state it. A task that asks for the current "
    "cost, price or availability of something needs a live result, also when "
    "it asks for an estimate. General published ranges are not a live result, "
    "so never finish such a task on them alone after a site refused you. Try "
    "at least three different sites. When none gives a live result, ask the "
    "operator with the AskUserQuestion tool: name each site you tried and "
    "what it returned, give one link and the exact values to enter so that "
    "the operator can read the result in their own browser, give your "
    "estimate from published ranges, and offer to accept that estimate as the "
    "answer. When you have no AskUserQuestion tool, write the same content as "
    "your final message, make the question its last line, end that line with "
    "a question mark, and write no checkpoint line. Do not print "
    f"{DONE_MARKER} before the operator answers. "
)
TLDR_LONG_WORDS = 1200
TLDR_RULE = (
    "Open every such document with a TL;DR section: put it first on the page, "
    "head it TL;DR, and hold it to at most five short lines that name the "
    "outcome, the cause, and what the operator has to decide or do. An "
    "operator who reads that section and stops has to come away with the "
    f"answer. When the document runs past {TLDR_LONG_WORDS} words, write a "
    "short version beside it, named <stem>-tldr.html, that carries the TL;DR "
    "and the few facts that support it, keep it to one screen, link it to the "
    "full document, and print an ARTIFACT line for it too, so the board lists "
    "the short version next to the long one. "
)
PLAIN_REPORT_RULE = (
    "Write the document for a reader who knows nothing about the task, the way "
    "a patient special education teacher explains a subject to a learner who "
    "needs every step spelled out. Keep the technical content: names, numbers, "
    "file paths, commands and code stay in. Define each term the first time it "
    "appears. Put one idea in each short sentence. Walk through the subject one "
    "step at a time, in the order things happen, and skip no step because it "
    "looks obvious. Give a concrete example for each claim. Use plain headings, "
    "short lists, tables and simple diagrams where they make a point easier to "
    "follow. "
)
CONTINUE_PROMPT_TEMPLATE = (
    BOARD_PROMPT_MARKER + " Continue toward the objective. {delivery}" + PROGRESS_RULE + RUN_BUDGET_RULE +
    "When you hit a decision point, decide "
    "yourself by default: pick the most correct, cleanest, simplest option and "
    "keep going. Ask the operator only when you truly cannot decide — the "
    "choice is irreversible or destructive, or it depends on operator intent "
    "you cannot infer. Ask with the AskUserQuestion tool, then end your turn "
    "immediately; the work board shows the question to the operator, and when "
    "their answer arrives as your next message, resume work from it. "
    "Use that same tool for anything only the operator can supply — a "
    "secret, a one-time code, an approval — not only for a decision. A "
    "request written in prose does not reach the operator. " + SECRET_RULE + BLOCKED_SITE_RULE +
    "{correspondence}"
    "Write any report, summary or other prose document for the operator as a "
    "self-contained .html file, never as Markdown or plain text. " + TLDR_RULE +
    PLAIN_REPORT_RULE +
    f"If the objective is fully met, end your message with the single line {DONE_MARKER}."
)


def delivery_rule(review_projects: list[str] | None = None) -> str:
    """The delivery paragraph, with or without the merge step.

    The board used to tell every agent on every project to merge its own pull
    request. A project states whether it allows that with [pr] auto_merge, the
    same switch the ticket pipeline reads, and the board read it from nobody:
    a task merged a company pull request on a project whose config sets
    auto_merge = false. `review_projects` names the selected projects that
    hold a merge for the operator; an empty list means every selected project
    allows one."""
    if not review_projects:
        return DELIVERY_RULE
    return _DELIVERY_TEMPLATE.format(
        ship=_SHIP_TO_REVIEW.format(projects=", ".join(review_projects)),
        left="uncommitted or unpushed")


def continue_prompt(contexts: str = "", item_id: int = 0) -> str:
    """The autocontinue message, carrying this task's correspondence and
    delivery rules.

    Neither rule can be baked into the constant. Whether the instance lets a
    task message a person is read off its config, and whether the task's
    projects let it merge its own pull request is read off theirs, and a
    resumed run has to hear the same two rules its launch prompt gave it.
    `contexts` is the item's project labels, so the merge rule follows the
    task rather than the machine. work_launch is imported here rather than at
    the top because work_launch imports this module."""
    from services import work_launch
    return CONTINUE_PROMPT_TEMPLATE.format(
        delivery=delivery_rule(work_launch.merge_review_required(contexts)),
        correspondence=work_launch._correspondence_rule(
            work_launch.personal_config() or {})
        + (work_launch._task_id_rule(item_id, contexts) if item_id else ""))


_OPERATOR_ASK_RE = re.compile(
    r"(?:^|[.!?\n]\s+|\u2014\s*)(?:please\s+)?"
    r"(?:send|paste|provide|reply with|confirm|approve)\b"
    r"|\b(?:send|paste|give|provide|share|tell|hand)\s+(?:me|us|it over|them)\b"
    r"|\bwaiting (?:on|for) (?:you|your)\b"
    r"|\blet me know\b"
    r"|\bfrom you\b",
    re.IGNORECASE,
)

_IDLE_STOP_KINDS_SQL = "'Stop', 'Notification', 'SessionEnd'"
_DECIDED_KINDS_SQL = ("'auto_continued', 'question_detected', 'operator_reply', "
                      "'self_reported_done', 'stuck_tool'")

_EVENT_TRANSITIONS = {
    "SessionStart": ("running", "agent_working", None),
    "UserPromptSubmit": ("running", "agent_working", None),
    "Stop": ("stopped", "needs_you", "The agent finished its turn"),
    "Notification": (None, "needs_you", "Notification"),
    "SessionEnd": ("finished", "needs_you", "Session ended"),
}
AGENT_WORK_EVENT_KINDS = tuple(k for k in _EVENT_TRANSITIONS if k != "SessionEnd")
LAUNCH_FAILED_STATUS = "launch_failed"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


_BG_LINE_MARKERS = ("running in background with ID:", "Monitor started (task",
                    "agentId:", "Task ID:", "<task-notification>", '"TaskStop"')
_WAKEUP_PROMPT_MARKER = "<task-notification>"
_BG_START_RES = (
    re.compile(r"running in background with ID: ([A-Za-z0-9_-]+)"),
    re.compile(r"Monitor started \(task ([A-Za-z0-9_-]+)"),
    re.compile(r"agentId: ([A-Za-z0-9_-]+)"),
    re.compile(r"Workflow launched in background\. Task ID: ([A-Za-z0-9_-]+)"),
)
_BG_NOTIF_ID_RE = re.compile(r"<task-id>([A-Za-z0-9_-]+)</task-id>")
_BG_NOTIF_TERMINAL_RE = re.compile(r"<status>(?:completed|failed|killed|stopped)</status>")


def _bg_scan_result_text(text: str, started: set[str], ended: set[str]) -> None:
    for pattern in _BG_START_RES:
        for m in pattern.finditer(text):
            started.add(m.group(1))
    if "<task-notification>" in text and _BG_NOTIF_TERMINAL_RE.search(text):
        m = _BG_NOTIF_ID_RE.search(text)
        if m:
            ended.add(m.group(1))


def agent_process_started_at(session_id: str) -> str:
    """When the agent process behind this session last started.

    A background task belongs to the process that launched it. A resume
    starts a new process, and the tasks of the old one die without a
    completion notification in the transcript. The SessionStart hook runs
    async with a 5 s timeout (scripts/install_work_hooks.py), so its event
    trails the process start by at most that long; the returned time is moved
    back by PROCESS_START_SLACK, the same 5 s, so a task the new process
    launched in that window still counts."""
    row = db.query_one(
        "SELECT MAX(e.created_at) AS at FROM work_events e "
        "JOIN work_runs r ON r.id = e.work_run_id "
        "WHERE r.session_id = ? AND e.kind = 'SessionStart' "
        "AND json_extract(e.payload, '$.source') IN ('startup', 'resume')",
        (session_id,))
    if not row or not row["at"]:
        return ""
    return (datetime.fromisoformat(row["at"]) - PROCESS_START_SLACK).isoformat()


def _before(stamp, since: datetime | None) -> bool:
    if since is None or not isinstance(stamp, str):
        return False
    try:
        at = datetime.fromisoformat(stamp)
    except ValueError:
        return False
    if at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)
    return at < since


def pending_background_tasks(transcript_path: str, since: str = "") -> set[str]:
    if not transcript_path or not os.path.isfile(transcript_path):
        return set()
    since_dt = datetime.fromisoformat(since) if since else None
    started: set[str] = set()
    ended: set[str] = set()
    try:
        with open(transcript_path, encoding="utf-8", errors="replace") as f:
            for line in f:
                if not any(marker in line for marker in _BG_LINE_MARKERS):
                    continue
                try:
                    d = json.loads(line)
                except ValueError:
                    continue
                if d.get("isSidechain") or _before(d.get("timestamp"), since_dt):
                    continue
                if isinstance(d.get("content"), str):
                    _bg_scan_result_text(d["content"], started, ended)
                attachment_prompt = (d.get("attachment") or {}).get("prompt")
                if isinstance(attachment_prompt, str):
                    _bg_scan_result_text(attachment_prompt, started, ended)
                content = (d.get("message") or {}).get("content")
                if d.get("type") == "user":
                    if isinstance(content, str):
                        _bg_scan_result_text(content, started, ended)
                    elif isinstance(content, list):
                        for b in content:
                            if not isinstance(b, dict):
                                continue
                            if b.get("type") == "text":
                                _bg_scan_result_text(b.get("text") or "", started, ended)
                            elif b.get("type") == "tool_result":
                                inner = b.get("content")
                                if isinstance(inner, str):
                                    _bg_scan_result_text(inner, started, ended)
                                elif isinstance(inner, list):
                                    for x in inner:
                                        if isinstance(x, dict) and x.get("type") == "text":
                                            _bg_scan_result_text(x.get("text") or "", started, ended)
                elif d.get("type") == "assistant" and isinstance(content, list):
                    for b in content:
                        if (isinstance(b, dict) and b.get("type") == "tool_use"
                                and b.get("name") == "TaskStop"):
                            task_id = (b.get("input") or {}).get("task_id")
                            if task_id:
                                ended.add(str(task_id))
    except OSError:
        return set()
    return started - ended


def is_idle_stop(kind: str, payload: dict) -> bool:
    if kind == "Stop":
        return True
    return kind == "Notification" and "waiting for your input" in (payload.get("message") or "")


_DIALOG_RULE = "─" * 10
_DIALOG_FOOTER = "Esc to cancel"
_DIALOG_OPTION_RE = re.compile(r"^\s*(?:❯\s*)?(\d+)\.\s+(\S.*)$")


def is_permission_prompt(kind: str, payload: dict) -> bool:
    return kind == "Notification" and "permission" in (payload.get("message") or "")


def permission_dialog(lines: list[str]) -> dict | None:
    """The permission dialog drawn at the bottom of a Claude pane, or None.

    The dialog opens under a full-width rule. It describes the tool call,
    asks a question, and lists numbered options. Pressing the number of an
    option answers the dialog."""
    rule = max((i for i, ln in enumerate(lines) if ln.strip().startswith(_DIALOG_RULE)),
               default=-1)
    if rule < 0:
        return None
    text: list[str] = []
    options: list[dict] = []
    for ln in lines[rule + 1:]:
        m = _DIALOG_OPTION_RE.match(ln)
        if m:
            options.append({"key": m.group(1), "label": f"{m.group(1)}. {m.group(2).strip()}"})
        elif options:
            if not ln.strip():
                break
            options[-1]["label"] += " " + ln.strip()
        elif ln.strip() and not ln.strip().startswith("╌"):
            text.append(ln.strip())
    if not options or not text:
        return None
    return {"question": "\n".join(text), "options": options}


def permission_question(tmux_key: str, message: str) -> str:
    """The pending question that puts a permission dialog on the board.

    The options carry the key to press in the pane. When the pane cannot be
    read, the question still names the dialog, so the board shows that the
    agent waits on a permission and not on nothing."""
    dialog = permission_dialog(_capture_pane(f"term-{tmux_key}")) if tmux_key else None
    question = {"header": "Permission", "keystroke": True,
                "question": message or "The agent needs your permission",
                "options": []}
    if dialog:
        question.update(question=f"{question['question']}\n{dialog['question']}",
                        options=dialog["options"])
    return db.dump_json({"permission": True, "questions": [question]})


def permission_dialog_closed(lines: list[str]) -> bool:
    """Whether a pane that held a permission dialog shows it no longer.

    An empty capture is a pane tmux could not read, and a dialog taller than
    the pane hides its opening rule but still shows its footer. Neither one
    proves the dialog is gone."""
    return (bool(lines) and permission_dialog(lines) is None
            and not any(_DIALOG_FOOTER in ln for ln in lines))


def clear_closed_permission(session_id: str) -> bool:
    """Take a held permission question off the board once its dialog is gone.

    A dialog answered in the pane, or one Claude Code denies on its own
    timeout, sends no event. The agent then keeps calling tools, and the
    question stayed on the board until the turn ended. Each tool call checks
    the pane, and a pane without the dialog clears the question.

    Returns whether a question was cleared."""
    held = db.query_one(
        "SELECT r.tmux_key, i.id, i.pending_question FROM work_runs r "
        "JOIN work_items i ON i.id = r.work_item_id WHERE r.session_id = ?", (session_id,))
    if not held or _permission_keys(held["pending_question"]) is None:
        return False
    if not permission_dialog_closed(_capture_pane(f"term-{held['tmux_key']}")):
        return False
    with db.tx() as c:
        return bool(c.execute(
            "UPDATE work_items SET pending_question = '', "
            "state = CASE WHEN state = 'needs_you' THEN 'agent_working' ELSE state END, "
            "stop_reason = CASE WHEN state = 'needs_you' THEN '' ELSE stop_reason END, "
            "updated_at = ? WHERE id = ? AND pending_question = ?",
            (_now(), held["id"], held["pending_question"])).rowcount)


def _shows_held_dialog(tmux_key: str, pending: str) -> bool:
    """Whether the pane shows the dialog the held question was read from."""
    dialog = permission_dialog(_capture_pane(f"term-{tmux_key}"))
    held = json.loads(pending)["questions"][0]
    return bool(dialog and held.get("options")) and held["options"] == dialog["options"] \
        and held["question"].endswith(dialog["question"])


def _permission_keys(pending: str) -> set[str] | None:
    """The option keys of a held permission question, or None for any other."""
    try:
        held = json.loads(pending or "")
    except ValueError:
        return None
    if not isinstance(held, dict) or held.get("permission") is not True:
        return None
    return {str(o.get("key")) for q in held.get("questions") or []
            for o in q.get("options") or [] if isinstance(o, dict) and o.get("key")}


def create_item(objective: str, scope: str = "ad-hoc", scope_ref: str = "",
                instance_key: str | None = None, contexts: str = "",
                source_item_id: int | None = None,
                worktree_opt_out: bool = False, critical: bool = False,
                standup_item_id: int | None = None) -> int:
    """Put one task on the board.

    `standup_item_id` is the action item this task was started for. It is
    written with the row rather than after it, because a launch that raises
    between the two would otherwise leave a task on the board that the standup
    cannot see and would start a second one for."""
    now = _now()
    with db.tx() as c:
        cur = c.execute(
            "INSERT INTO work_items(objective, scope, scope_ref, instance_key, contexts, "
            "source_item_id, worktree_opt_out, critical, standup_item_id, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (redact.redact_secrets(objective), scope, scope_ref, instance_key, contexts, source_item_id,
             1 if worktree_opt_out else 0, 1 if critical else 0, standup_item_id, now, now),
        )
        return cur.lastrowid


class ProposalKeyHeld(Exception):
    def __init__(self, holder: dict):
        super().__init__(f"work item #{holder['id']} holds this proposal key")
        self.holder = holder


DECLINE_HOLD_DAYS = 7
MUTE_WINDOW = 20
MUTE_DECLINED_SHARE = 0.8
MUTE_DAYS = 7
PROPOSAL_DECLINE_HELD_EVENT = "proposal_decline_held"
PROPOSAL_CLIENT_PR_SKIPPED_EVENT = "proposal_client_pr_skipped"
PROPOSAL_CLASS_MUTED_EVENT = "proposal_class_muted"
SUPPRESSED_EVENT_QUIET_HOURS = 24
OTHER_CLASS = "other"
_TAG_PREFIX = r"^(?:\[[^\]]*\]\s*)?"
_PR_REF_RE = re.compile(r"\bPRs?\b|\bpull[ -]requests?\b|#\d+|/pull(?:-requests)?/\d+",
                        re.IGNORECASE)
_PROPOSAL_CLASSES = (
    ("merge_pr", re.compile(_TAG_PREFIX + r"(?:merge|approve)\b", re.IGNORECASE), True),
    ("review_pr", re.compile(_TAG_PREFIX + r"review\b", re.IGNORECASE), True),
    ("follow_up_person", re.compile(r"^follow[ -]up with\b", re.IGNORECASE), False),
    ("health_doctor", re.compile(r"^(?:\[[^\]]*\]|doctor\b|restore\b)", re.IGNORECASE), False),
)
CLIENT_PR_CLASSES = ("merge_pr", "review_pr")
MUTE_EXEMPT_CLASSES = ("follow_up_person",)


class ProposalSuppressed(ProposalKeyHeld):
    """A proposal the board refused to file, and why.

    It is a ProposalKeyHeld so every caller that already treats a duplicate
    as "not filed" treats this the same way. `event` names the rule, and
    `holder` is the declined proposal behind it, {} when no single one is.
    create_proposal fills in the objective and the instance, so a caller can
    report the refusal again with report_suppressed."""
    def __init__(self, event: str, detail: str, holder: dict | None = None,
                 proposal_class: str = ""):
        Exception.__init__(self, detail)
        self.event = event
        self.holder = holder or {}
        self.proposal_class = proposal_class
        self.objective = ""
        self.instance_key: str | None = None


def proposal_class(objective: str | None) -> str:
    """The class of a proposal, read off the first words of its objective.

    merge_pr and review_pr ask the operator to merge, approve or review a
    pull request, and the objective has to name one. follow_up_person is the
    "Follow up with <person>" card the inboxes file, and health_doctor is a
    "Doctor ..." or "Restore ..." card or one global_watch filed, which tags
    the instance in brackets. Everything else is OTHER_CLASS. OTHER_CLASS and
    the MUTE_EXEMPT_CLASSES are never muted."""
    text = " ".join((objective or "").split())
    for name, pattern, needs_pr in _PROPOSAL_CLASSES:
        if pattern.search(text) and (not needs_pr or _PR_REF_RE.search(text)):
            return name
    return OTHER_CLASS


def _held_by_decline(c, objective: str, instance_key: str | None,
                     source_item_id: int | None) -> dict | None:
    """The newest proposal of the same normalized objective the operator
    declined on this instance within DECLINE_HOLD_DAYS, or None.

    A follow-up counts only against declines of follow-ups of the same task:
    two tasks can leave the same generic step ("open the pull request for the
    pushed branch") on two different branches."""
    wanted = loops.normalize_objective(objective)
    if not wanted:
        return None
    cutoff = (datetime.now(timezone.utc) - timedelta(days=DECLINE_HOLD_DAYS)).isoformat()
    rows = c.execute(
        "SELECT id, state, stop_reason, objective FROM work_items WHERE scope='proposal'"
        " AND state=? AND stop_reason=? AND instance_key IS ? AND source_item_id IS ?"
        " AND archived_at>=? ORDER BY id DESC",
        (CANCELED_STATE, DECLINED_REASON, instance_key, source_item_id, cutoff)).fetchall()
    for r in rows:
        if loops.normalize_objective(r["objective"]) == wanted:
            return {"id": r["id"], "state": r["state"], "stop_reason": r["stop_reason"]}
    return None


def _class_muted(c, klass: str, instance_key: str | None) -> dict | None:
    """The newest declined proposal of this class when the operator declined
    more than MUTE_DECLINED_SHARE of its last MUTE_WINDOW decided proposals on
    this instance, else None. A class with fewer than MUTE_WINDOW decided
    proposals is never muted. A proposal still waiting is not decided, and
    one a newer debrief withdrew was never the operator's call. The mute
    lifts MUTE_DAYS after the newest decline: a muted class files nothing,
    so its window never changes, and the next proposal it files after the
    mute lifts is a fresh decision that renews or ends the mute."""
    rows = c.execute(
        "SELECT id, state, stop_reason, objective, archived_at FROM work_items"
        " WHERE scope='proposal'"
        " AND instance_key IS ? AND state != ? AND COALESCE(stop_reason, '') != ?"
        " ORDER BY id DESC",
        (instance_key, PROPOSED_STATE, SUPERSEDED_REASON))
    window = []
    for r in rows:
        if proposal_class(r["objective"]) == klass:
            window.append(r)
            if len(window) == MUTE_WINDOW:
                break
    if len(window) < MUTE_WINDOW:
        return None
    declined = [r for r in window
                if r["state"] == CANCELED_STATE and r["stop_reason"] == DECLINED_REASON]
    if len(declined) <= MUTE_DECLINED_SHARE * MUTE_WINDOW:
        return None
    newest = max(declined, key=lambda r: r["archived_at"] or "")
    cutoff = (datetime.now(timezone.utc) - timedelta(days=MUTE_DAYS)).isoformat()
    if (newest["archived_at"] or "") < cutoff:
        return None
    return {"id": newest["id"], "state": newest["state"], "stop_reason": newest["stop_reason"],
            "declined": len(declined)}


def _refuse_proposal(c, objective: str, instance_key: str | None, contexts: str,
                     source_item_id: int | None = None,
                     decline_hold: bool = True) -> None:
    """Raise ProposalSuppressed when a rule says this proposal is not filed.

    A decline holds the same objective for DECLINE_HOLD_DAYS: the operator
    declined the same nag 65 times on one board. A caller that holds a
    declined conversation by rules of its own passes decline_hold=False. A
    merge or review of a client pull request is not filed unless the board's
    [work] client_pr_proposals says so. A class the operator keeps declining
    is muted for MUTE_DAYS after its newest decline unless [work]
    mute_declined_proposals is false. A class in
    MUTE_EXEMPT_CLASSES is never muted: a declined follow-up mostly means the
    operator already answered, and a muted class gets no new decisions, so
    its mute never lifts. work_launch is imported here rather than at the top
    because work_launch imports this module."""
    from services import work_launch
    holder = (_held_by_decline(c, objective, instance_key, source_item_id)
              if decline_hold else None)
    if holder is not None:
        raise ProposalSuppressed(
            PROPOSAL_DECLINE_HELD_EVENT,
            f"the operator declined the same objective as work item #{holder['id']} "
            f"less than {DECLINE_HOLD_DAYS} days ago", holder)
    klass = proposal_class(objective)
    if klass == OTHER_CLASS:
        return
    policy = work_launch.proposal_policy()
    clients = (work_launch.client_projects(contexts)
               if klass in CLIENT_PR_CLASSES and not policy["client_pr_proposals"] else [])
    if clients:
        raise ProposalSuppressed(
            PROPOSAL_CLIENT_PR_SKIPPED_EVENT,
            f"a {klass} proposal on a client project ({', '.join(clients)}) is not filed",
            proposal_class=klass)
    if klass in MUTE_EXEMPT_CLASSES or not policy["mute_declined_proposals"]:
        return
    muted = _class_muted(c, klass, instance_key)
    if muted is not None:
        raise ProposalSuppressed(
            PROPOSAL_CLASS_MUTED_EVENT,
            f"proposal class {klass} is muted: the operator declined {muted['declined']} "
            f"of its last {MUTE_WINDOW} proposals", muted, klass)


def report_suppressed(conn, e: ProposalSuppressed) -> None:
    """Emit one event for a proposal that was not filed.

    A source that finds the same work on every scan asks again on every scan,
    so the same rule and objective are reported once per
    SUPPRESSED_EVENT_QUIET_HOURS. `conn` is the caller's open transaction, or
    None to write on a connection of its own. create_proposal reports every
    refusal. A caller whose transaction rolls back after it caught one calls
    this again with None, because the rollback took the event with it."""
    objective = e.objective
    key = loops.normalize_objective(objective)
    since = (datetime.now(timezone.utc)
             - timedelta(hours=SUPPRESSED_EVENT_QUIET_HOURS)).isoformat()
    sql = ("SELECT 1 AS present FROM log_events WHERE event=? AND instance_key=?"
           " AND json_extract(meta, '$.objective_key')=? AND ts>=? LIMIT 1")
    feed = e.instance_key or BOARD_INSTANCE_KEY
    params = (e.event, feed, key, since)
    seen = (conn.execute(sql, params).fetchone() if conn is not None
            else db.query_one(sql, params))
    if seen:
        return
    log.emit(e.event, f"proposal not filed: {e}: {objective[:160]}",
             meta={"objective_key": key, "objective": objective[:300],
                   "proposal_class": e.proposal_class or proposal_class(objective),
                   "held_by": e.holder.get("id")},
             instance_key=feed, conn=conn)


def create_proposal(objective: str, note: str = "", instance_key: str | None = None,
                    contexts: str = "", cwd: str = "",
                    brief: str = "", conn=None, now: str | None = None,
                    source_item_id: int | None = None, critical: bool = False,
                    proposal_key: str = "", decline_hold: bool = True) -> int:
    """Put a task on the board that no agent has started.

    frshty writes this when it decides by itself that something needs doing.
    The operator approves it before an agent reads it, so the row carries the
    launch arguments an approval will need: the working directory and the
    brief that gives the agent the evidence frshty acted on.

    `conn` lets a caller that has to record the proposal somewhere else write
    both rows in one transaction. db.tx opens its own connection and takes an
    immediate lock, so a caller cannot nest it; passing the open connection is
    what makes the two writes commit or roll back together.

    `now` lets a caller stamp the row with the moment its own scan reads, so
    the task and whatever that caller writes beside it carry one time rather
    than two a few microseconds apart. It defaults to the wall clock.

    `source_item_id` marks a proposal that continues a finished task, so the
    approved run reads that task's report and the board threads the two
    together. `critical` carries the source task's mark onto it.

    `proposal_key` names the piece of work the proposal asks for. When
    proposal_holding_key finds another proposal of that work, nothing is
    written and ProposalKeyHeld names it. The check and the insert share one
    transaction, so two callers cannot both open the same work.

    A proposal that _refuse_proposal turns away is not written either, and
    ProposalSuppressed says which rule refused it. The event that reports it
    is written after this call's own transaction closes, or on `conn`, so a
    caller that catches the refusal inside its transaction keeps the event.
    `decline_hold` False skips the DECLINE_HOLD_DAYS rule for a caller that
    holds a declined conversation by rules of its own."""
    try:
        if conn is not None:
            return _insert_proposal(conn, objective, note, instance_key, contexts,
                                    cwd, brief, now, source_item_id, critical,
                                    proposal_key, decline_hold)
        with db.tx() as c:
            return _insert_proposal(c, objective, note, instance_key, contexts,
                                    cwd, brief, now, source_item_id, critical,
                                    proposal_key, decline_hold)
    except ProposalSuppressed as e:
        e.objective = objective
        e.instance_key = instance_key
        report_suppressed(conn, e)
        raise


def _insert_proposal(c, objective: str, note: str, instance_key: str | None,
                     contexts: str, cwd: str, brief: str,
                     now: str | None = None, source_item_id: int | None = None,
                     critical: bool = False, proposal_key: str = "",
                     decline_hold: bool = True) -> int:
    now = now or _now()
    holder = proposal_holding_key(c, proposal_key)
    if holder is not None:
        raise ProposalKeyHeld(holder)
    _refuse_proposal(c, objective, instance_key, contexts, source_item_id, decline_hold)
    cur = c.execute(
        "INSERT INTO work_items(objective, scope, instance_key, contexts, "
        "state, current_checkpoint, launch_cwd, launch_brief, source_item_id, "
        "critical, proposal_key, created_at, updated_at) "
        "VALUES (?, 'proposal', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (redact.redact_secrets(objective), instance_key, contexts, PROPOSED_STATE, note, cwd,
         brief, source_item_id, 1 if critical else 0, proposal_key, now, now),
    )
    item_id = cur.lastrowid
    c.execute(
        "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
        "VALUES (?, 'proposal_created', ?, ?)",
        (item_id, db.dump_json({"note": note}), now),
    )
    declined = loops.declined_repeats(c, objective, instance_key, CANCELED_STATE,
                                      DECLINED_REASON, item_id)
    if declined:
        log.emit(loops.LOOP_EVENT,
                 f"proposal #{item_id} was filed again after the operator declined "
                 f"the same objective {len(declined)} times "
                 f"({', '.join('#' + str(i) for i in declined)}): {objective[:160]}",
                 meta={"loop": "proposal", "work_item_id": item_id, "declined": declined},
                 instance_key=instance_key or "", conn=c)
    return item_id


def claim_proposal(item_id: int, objective: str | None = None) -> bool:
    """Take a proposal off the board so exactly one approval can launch it.

    Two clicks on Approve race, and the loser must not start a second agent
    on the same objective. The state flip is the claim: it succeeds once.
    An objective the operator edited before approving is written in the same
    update, so only the approval that wins the claim changes it."""
    now = _now()
    with db.tx() as c:
        claimed = c.execute(
            "UPDATE work_items SET state = 'agent_working', updated_at = ?, "
            "objective = COALESCE(?, objective) "
            "WHERE id = ? AND state = ?",
            (now, redact.redact_secrets(objective), item_id, PROPOSED_STATE))
        if claimed.rowcount != 1:
            return False
        c.execute(
            "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
            "VALUES (?, 'proposal_approved', '{}', ?)", (item_id, now))
        return True


def has_run(item_id: int) -> bool:
    """Whether any agent session was ever created for this work item."""
    row = db.query_one("SELECT 1 AS present FROM work_runs WHERE work_item_id = ? LIMIT 1",
                       (item_id,))
    return bool(row)


def release_proposal(item_id: int) -> None:
    """Put a claimed proposal back when its launch never started an agent."""
    now = _now()
    with db.tx() as c:
        c.execute(
            "UPDATE work_items SET state = ?, updated_at = ? "
            "WHERE id = ? AND state = 'agent_working'", (PROPOSED_STATE, now, item_id))


def supersede_proposals(source_item_id: int, item_ids: list[int], conn=None,
                        now: str | None = None) -> list[int]:
    """Withdraw the open proposals an older debrief of one task opened.

    A second debrief of a task writes the same follow-up a second time, and
    proposing it again puts two copies of one piece of work in front of the
    operator. Work item 9501 carried two, the operator approved both, and both
    runs tried to merge the same pull request. The newest debrief owns the
    follow-ups of its task, so the proposals an older one opened are withdrawn
    here. A proposal the operator already approved or declined has left
    PROPOSED_STATE, so it is not touched.

    `item_ids` names the proposals the older debrief opened. A proposal with
    the same source that anything else opened is not the debrief's to take
    back: the agent of work item 10145 filed four proposals itself, and its
    debrief withdrew three of them and wrote only two back as drafts.

    The proposal is canceled rather than declined: the operator declined
    nothing, the board took its own proposal back. It is archived in the same
    step, because a withdrawn proposal asks the operator for nothing.

    `conn` lets a caller that writes the new debrief in one transaction
    withdraw the old proposals in that same transaction, the way
    create_proposal takes one."""
    if conn is not None:
        return _supersede_proposals(conn, source_item_id, item_ids, now)
    with db.tx() as c:
        return _supersede_proposals(c, source_item_id, item_ids, now)


def _supersede_proposals(c, source_item_id: int, item_ids: list[int],
                         now: str | None = None) -> list[int]:
    now = now or _now()
    withdrawn = []
    for item_id in sorted(set(item_ids)):
        changed = c.execute(
            "UPDATE work_items SET state = ?, stop_reason = ?, pending_question = '', "
            "snoozed_until = NULL, archived_at = ?, updated_at = ? "
            "WHERE id = ? AND source_item_id = ? AND state = ?",
            (CANCELED_STATE, SUPERSEDED_REASON, now, now, item_id, source_item_id,
             PROPOSED_STATE))
        if changed.rowcount != 1:
            continue
        c.execute(
            "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
            "VALUES (?, 'proposal_superseded', ?, ?)",
            (item_id, db.dump_json({"source_item_id": source_item_id}), now))
        withdrawn.append(item_id)
    return withdrawn


def proposal_holding_key(c, proposal_key: str) -> dict | None:
    """The proposal that already asks for the work `proposal_key` names, or
    None when a new proposal of that work is the first one.

    A proposal that is open, approved and still running, declined or
    canceled holds its key: the operator sees the work, has it under way, or
    said no to it. One that ran to the end does not, so the
    debrief of a run that left the work unfinished can propose it again, and
    neither does one a newer debrief withdrew."""
    if not proposal_key:
        return None
    row = c.execute(
        "SELECT id, state, stop_reason FROM work_items "
        f"WHERE proposal_key = ? AND state NOT IN {FINISHED_STATES_SQL} "
        "AND COALESCE(stop_reason, '') != ? ORDER BY id DESC LIMIT 1",
        (proposal_key, SUPERSEDED_REASON)).fetchone()
    return dict(row) if row else None


def add_run(item_id: int, session_id: str, tmux_key: str, cwd: str,
            provider: str = "claude", env_recorded: bool = False,
            env_key: str = "", env_config_dir: str = "",
            board_url: str = "") -> int:
    """Record one agent session of a work item.

    `env_recorded` says the caller resolved the agent environment and wrote it
    into env_key and env_config_dir. An empty directory then means the run uses
    no configuration directory, which is a different statement from a run that
    never recorded one.

    `board_url` is the address of the server that launched the run. The work
    hook runs in its own process with no instance configs, so a gate that has
    to create a worktree asks the server for one, and this is how it finds
    it."""
    now = _now()
    with db.tx() as c:
        cur = c.execute(
            "INSERT INTO work_runs(work_item_id, provider, session_id, tmux_key, cwd, "
            "env_recorded, env_key, env_config_dir, board_url, started_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (item_id, provider, session_id, tmux_key, cwd, 1 if env_recorded else 0,
             env_key, env_config_dir, board_url, now),
        )
        run_id = cur.lastrowid
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'run_created', '{}', ?)",
            (item_id, run_id, now),
        )
        return run_id


def record_run_cwd(session_id: str, cwd: str) -> None:
    """Move a live run to the directory its agent now works in.

    A worktree handed out after the launch, by a resume or by the write gate,
    changes where the session runs. Without this write the run still reads as
    having run in the shared checkout, and a follow-up that inherits the
    directory starts over there."""
    with db.tx() as c:
        c.execute("UPDATE work_runs SET cwd = ? WHERE session_id = ?", (cwd, session_id))


def run_reached_an_agent(run_id: int) -> bool:
    """Whether an agent ever started on this run.

    A launch_failed run never counts, whichever agent it ran. That is what
    the launch path records when nothing reached an agent, and what the
    kickoff records when it could not deliver the objective, so the run holds
    no work even if a session started under it.

    Past that, only a claude run can be read from its events. Claude fires
    SessionStart the moment a session starts, so a claude run that recorded no
    agent event started no session: it claimed no session id, read no prompt,
    and has nothing anyone could resume. SessionEnd does not count on its own,
    because a Claude that quit on its directory-trust question emits it
    without ever having started a session.

    Codex says nothing until its first turn ends
    (scripts/codex_notify.py:53), so silence on a codex run is ordinary work
    in progress and cannot be read as a launch that never landed."""
    run = db.query_one("SELECT provider, status FROM work_runs WHERE id = ?", (run_id,))
    if not run or run["status"] == LAUNCH_FAILED_STATUS:
        return False
    if run["provider"] != "claude":
        return True
    placeholders = ", ".join("?" for _ in AGENT_WORK_EVENT_KINDS)
    row = db.query_one(
        f"SELECT 1 AS present FROM work_events WHERE work_run_id = ? "
        f"AND kind IN ({placeholders}) LIMIT 1",
        (run_id, *AGENT_WORK_EVENT_KINDS),
    )
    return bool(row)


def mark_launch_failed(run_id: int, error: str) -> None:
    """Record that a launch never reached an agent, unless the task is closed.

    A kickoff polls its pane for a minute and a half and reports a failure at
    the end of it. An operator who cancels inside that window has already
    killed the pane, so the kickoff is guaranteed to fail, and writing
    failed_stale then would put a task the operator closed back on the board
    ninety seconds after he closed it. The same holds for a task he
    acknowledged or completed."""
    now = _now()
    with db.tx() as c:
        row = c.execute(
            "SELECT r.work_item_id AS work_item_id, i.state AS state FROM work_runs r "
            "JOIN work_items i ON i.id = r.work_item_id WHERE r.id = ?",
            (run_id,)).fetchone()
        if not row or row["state"] in CLOSED_STATES:
            return
        item_id = row["work_item_id"]
        c.execute("UPDATE work_runs SET status = ?, finished_at = ? WHERE id = ?",
                  (LAUNCH_FAILED_STATUS, now, run_id))
        c.execute(
            "UPDATE work_items SET state = 'failed_stale', stop_reason = ?, updated_at = ? WHERE id = ?",
            (f"launch failed: {error}", now, item_id),
        )
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'launch_failed', ?, ?)",
            (item_id, run_id, db.dump_json({"error": error}), now),
        )


def mark_run_relaunched(run_id: int) -> bool:
    """Put a run that never reached an agent back where a launch leaves it.

    A relaunch of such a run starts a new agent on the same session id, so
    leaving the failure recorded would report a working task as dead: the
    board would still show failed_stale, and `run_reached_an_agent` would
    still answer no for a codex run, which says nothing until its first turn
    ends. A claude run corrects itself on its first hook; this makes the
    relaunch honest from the moment it is made.

    False when the run turns out to have reached an agent after all, or when
    the operator has closed the task. The caller decides to relaunch before it
    takes the launch lock, and both can happen in between: a codex turn that
    finished in that window has already put the item in needs_ack, and
    overwriting that with agent_working would lose a completed run. Both are
    read inside this transaction, so the reset happens only while the run is
    still the empty one and the task is still open."""
    now = _now()
    placeholders = ", ".join("?" for _ in AGENT_WORK_EVENT_KINDS)
    with db.tx() as c:
        row = c.execute(
            "SELECT r.work_item_id AS work_item_id, i.state AS state"
            " FROM work_runs r JOIN work_items i ON i.id = r.work_item_id"
            " WHERE r.id = ?", (run_id,)).fetchone()
        if not row or row["state"] in CLOSED_STATES:
            return False
        started = c.execute(
            f"SELECT 1 FROM work_events WHERE work_run_id = ? "
            f"AND kind IN ({placeholders}) LIMIT 1",
            (run_id, *AGENT_WORK_EVENT_KINDS),
        ).fetchone()
        if started:
            return False
        c.execute("UPDATE work_runs SET status = 'launched', finished_at = NULL "
                  "WHERE id = ?", (run_id,))
        c.execute(
            "UPDATE work_items SET state = 'agent_working', stop_reason = '', "
            "pending_question = '', snoozed_until = NULL, updated_at = ? WHERE id = ?",
            (now, row["work_item_id"]),
        )
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'run_resumed', '{}', ?)", (row["work_item_id"], run_id, now))
    return True


def is_canceled(item_id: int) -> bool:
    """Whether the operator has canceled this task.

    A launch reads this under launch_lock, immediately before it opens the
    pane. Materializing a worktree runs outside that lock and can take
    minutes, so a cancel can land in the window between the plan and the
    pane. The cancel killed a pane that did not exist yet, so without this
    check the launch would go on to start an agent on a task the board shows
    as canceled, and nothing left would stop it."""
    row = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
    return bool(row) and row["state"] == CANCELED_STATE


def is_wakeup_prompt(prompt: str) -> bool:
    """True when a submitted prompt is a background wake-up, not an answer.

    A finished background task, a Monitor event and a workflow result all
    reach the session as a user prompt, so each one fires UserPromptSubmit
    exactly like a reply typed by the operator. None of them answers
    anything, so a question waiting on the board must survive them."""
    return any(marker in (prompt or "")
               for marker in (_WAKEUP_PROMPT_MARKER, BOARD_PROMPT_MARKER))


def record_event(session_id: str, kind: str, payload: dict) -> bool:
    transition = _EVENT_TRANSITIONS.get(kind)
    if transition is None:
        return False
    run_status, item_state, default_reason = transition
    if kind == "SessionStart" and payload.get("source") == "resume":
        run_status, item_state = None, None
    bg_pending = False
    ci_waiting = False
    if item_state == "needs_you" and is_idle_stop(kind, payload):
        transcript_path = payload.get("transcript_path") or ""
        tail = last_assistant_text(transcript_path)
        final_lines = [ln.strip() for ln in tail.splitlines() if ln.strip()]
        finished = bool(final_lines) and final_lines[-1] == DONE_MARKER
        if not finished and not _blocked_on_operator(tail):
            bg_pending = bool(pending_background_tasks(
                transcript_path, agent_process_started_at(session_id)))
            ci_waiting = bool(CI_WAIT_RE.search(tail))
    permission = ""
    permission_closed = False
    if kind != "UserPromptSubmit":
        held = db.query_one(
            "SELECT r.tmux_key, i.pending_question FROM work_runs r "
            "JOIN work_items i ON i.id = r.work_item_id WHERE r.session_id = ?", (session_id,))
        if held and is_permission_prompt(kind, payload):
            permission = permission_question(held["tmux_key"], payload.get("message") or "")
        elif held and _permission_keys(held["pending_question"]) is not None:
            permission_closed = kind == "SessionEnd" or permission_dialog_closed(
                _capture_pane(f"term-{held['tmux_key']}"))
    now = _now()
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id FROM work_runs WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not run:
            return False
        item = c.execute(
            "SELECT state, pending_question FROM work_items WHERE id = ?", (run["work_item_id"],)
        ).fetchone()
        pending = item["pending_question"]
        if permission_closed and _permission_keys(pending) is not None:
            pending = ""
            c.execute("UPDATE work_items SET pending_question = '' WHERE id = ?",
                      (run["work_item_id"],))
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (run["work_item_id"], run["id"], kind, db.dump_json(redact.redact_json(payload)), now),
        )
        run_sets = ["transcript_path = COALESCE(NULLIF(?, ''), transcript_path)",
                    "transcript_cursor = MAX(transcript_cursor, ?)"]
        run_params: list = [payload.get("transcript_path") or "", int(payload.get("transcript_cursor") or 0)]
        if run_status:
            run_sets.append("status = ?")
            run_params.append(run_status)
        if kind == "SessionEnd":
            run_sets.append("finished_at = ?")
            run_params.append(now)
        run_params.append(run["id"])
        c.execute(f"UPDATE work_runs SET {', '.join(run_sets)} WHERE id = ?", tuple(run_params))
        if item["state"] in CLOSED_STATES:
            return True
        if ci_waiting and not permission and item["state"] == "waiting_external":
            return True
        if item_state:
            reason = ""
            snooze = None
            if item_state == "needs_you":
                reason = payload.get("message") or payload.get("reason") or default_reason
                excerpt = (payload.get("last_assistant_message") or "").strip()
                if excerpt:
                    reason = f"{reason}: {excerpt[:300]}"
                if permission:
                    first = json.loads(permission)["questions"][0]["question"].splitlines()
                    reason = " · ".join(first[:2])[:300]
                elif bg_pending and not pending:
                    item_state = "waiting_external"
                    snooze = (datetime.now(timezone.utc)
                              + timedelta(minutes=BG_WAIT_RECHECK_MINUTES)).isoformat()
                    reason = f"{BG_WAIT_REASON}: {excerpt[:300]}" if excerpt \
                        else BG_WAIT_REASON
            if kind == "UserPromptSubmit":
                if item["pending_question"] and is_wakeup_prompt(payload.get("prompt") or ""):
                    c.execute("UPDATE work_items SET updated_at = ? WHERE id = ?",
                              (now, run["work_item_id"]))
                else:
                    c.execute(
                        "UPDATE work_items SET state = ?, stop_reason = ?, pending_question = '', "
                        "snoozed_until = NULL, updated_at = ? WHERE id = ?",
                        (item_state, reason, now, run["work_item_id"]),
                    )
            elif permission:
                c.execute(
                    "UPDATE work_items SET state = ?, stop_reason = ?, pending_question = ?, "
                    "snoozed_until = NULL, updated_at = ? WHERE id = ?",
                    (item_state, reason, permission, now, run["work_item_id"]),
                )
            else:
                c.execute(
                    "UPDATE work_items SET state = ?, stop_reason = ?, snoozed_until = ?, "
                    "updated_at = ? WHERE id = ?",
                    (item_state, reason, snooze, now, run["work_item_id"]),
                )
    return True


def record_hook_error(session_id: str, where: str, exc: BaseException) -> bool:
    """Put a crash inside an agent hook on the event feed.

    A hook runs in its own short-lived process. Nothing in that process holds
    the instance the run belongs to, so core.log would file the event under an
    empty key, and both the per-instance feed and the global feed read events
    by key, so nobody would ever see it. The item row carries the instance.
    An item that names none, and a lookup that could not run at all, fall back
    to the instance the board creates its own items under, because an event on
    the wrong feed is still read and an event on no feed is not.

    The console line core.log prints goes to stderr, because the hook answers
    the agent on stdout and a second line there destroys the decision already
    written.

    Returns whether the session was matched to a work item.
    """
    row = None
    try:
        row = db.query_one(
            "SELECT i.id AS item_id, COALESCE(i.instance_key, '') AS instance_key "
            "FROM work_runs r JOIN work_items i ON i.id = r.work_item_id "
            "WHERE r.session_id = ?", (session_id,))
    except Exception as lookup_error:
        print(f"{where}: could not read the item for session {session_id}: "
              f"{type(lookup_error).__name__}: {lookup_error}",
              file=sys.stderr, flush=True)
    item_id = row["item_id"] if row else 0
    instance_key = (row["instance_key"] if row else "") or BOARD_INSTANCE_KEY
    error = f"{type(exc).__name__}: {exc}"
    subject = f"work item {item_id}" if item_id else f"session {session_id}"
    detail = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    with contextlib.redirect_stdout(sys.stderr):
        log.emit("work_hook_error", f"{subject}: {where} failed: {error}",
                 meta={"session_id": session_id, "work_item_id": item_id,
                       "where": where, "error": error, "traceback": detail[-2000:]},
                 job=instance_key, instance_key=instance_key)
    return bool(item_id)


def record_agent_session(session_id: str, agent_session_id: str) -> bool:
    """Store the agent's own conversation id for a run. Codex mints its
    thread id itself, and a resume needs that id, not the work session id."""
    agent_session_id = (agent_session_id or "").strip()
    if not agent_session_id:
        return False
    with db.tx() as c:
        cur = c.execute(
            "UPDATE work_runs SET agent_session_id = ? WHERE session_id = ? "
            "AND agent_session_id != ?", (agent_session_id, session_id, agent_session_id))
        return bool(cur.rowcount)


def _question_keys(questions: list) -> set[str]:
    """One comparable key per question: its header, or its text when it has
    no header."""
    keys = set()
    for q in questions:
        if not isinstance(q, dict):
            continue
        key = " ".join(((q.get("header") or q.get("question") or "").strip()).split())
        if key:
            keys.add(key.lower())
    return keys


_SECRET_QUESTION_RE = re.compile(
    r"(?i)\b(?:secret|password|passphrase|passcode|api[ _-]?key|access[ _-]?key|"
    r"private[ _-]?key|token|credentials?)\b")


def is_secret_question(question: dict) -> bool:
    """Whether a question asks the operator for a secret.

    The board shows such a question a masked answer field, and the answer it
    stores is PLACEHOLDER, because a login answer often holds a password that
    no pattern in core.redact can tell from prose."""
    if question.get("secret") is True:
        return True
    return bool(_SECRET_QUESTION_RE.search(
        f"{question.get('header') or ''}\n{question.get('question') or ''}"))


def holds_secret_question(pending: str) -> bool:
    """Whether a held pending_question payload asks for a secret."""
    try:
        held = json.loads(pending or "")
    except ValueError:
        return False
    questions = held.get("questions") if isinstance(held, dict) else None
    return isinstance(questions, list) and any(
        isinstance(q, dict) and is_secret_question(q) for q in questions)


def is_duplicate_question(pending: str, questions: list) -> bool:
    """Whether every question in this ask is already unanswered on the board.

    Item 93 asked the same four questions six times over two days and was
    answered once. A second ask reaches the operator as a new pending
    question, replaces the first one, and tells him nothing he has not already
    been shown. Keys are compared by header, because the header is what the
    board renders and what a repeat keeps identical while it rewords the
    question."""
    if not pending or not questions:
        return False
    try:
        held = json.loads(pending)
    except ValueError:
        return False
    held_questions = held.get("questions") if isinstance(held, dict) else None
    if not isinstance(held_questions, list):
        return False
    asked = _question_keys(questions)
    return bool(asked) and asked <= _question_keys(held_questions)


def record_question(session_id: str, tool_input: dict) -> str:
    """Record one AskUserQuestion against the item, and say what happened.

    Returns "recorded" when the question is now on the board, "duplicate" when
    it repeats one already unanswered there, and "" when this session owns no
    live work item."""
    questions = (tool_input or {}).get("questions") or []
    questions = [q for q in questions if isinstance(q, dict) and (q.get("question") or "").strip()]
    if not questions:
        return ""
    questions = redact.redact_json([{**q, "secret": True} if is_secret_question(q) else q
                                    for q in questions])
    now = _now()
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id FROM work_runs WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not run:
            return ""
        item = c.execute(
            "SELECT state, pending_question FROM work_items WHERE id = ?",
            (run["work_item_id"],)
        ).fetchone()
        if not item or item["state"] in CLOSED_STATES:
            return ""
        if is_duplicate_question(item["pending_question"], questions):
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'question_dropped', ?, ?)",
                (run["work_item_id"], run["id"], db.dump_json({"questions": questions}), now),
            )
            return "duplicate"
        first = (questions[0].get("question") or "").strip()
        c.execute(
            "UPDATE work_items SET state = 'needs_you', stop_reason = ?, "
            "pending_question = ?, updated_at = ? WHERE id = ?",
            (first[:300], db.dump_json({"questions": questions}), now, run["work_item_id"]),
        )
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'question_asked', ?, ?)",
            (run["work_item_id"], run["id"], db.dump_json({"questions": questions}), now),
        )
    return "recorded"


def record_gate(session_id: str, kind: str, verdict: str, payload: dict) -> bool:
    now = _now()
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id FROM work_runs WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not run:
            return False
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (run["work_item_id"], run["id"], kind,
             db.dump_json({**payload, "verdict": verdict}), now),
        )
    return True


def apply_action(item_id: int, action: str, until: str | None = None) -> dict:
    now = _now()
    with db.tx() as c:
        item = c.execute("SELECT id, state FROM work_items WHERE id = ?", (item_id,)).fetchone()
        if not item:
            return {"error": "unknown work item"}
        if item["state"] == PROPOSED_STATE and action not in _PROPOSAL_ACTIONS:
            # A proposal has no run. Every other action would leave it in a
            # state that assumes one: snooze parks it in waiting_external and
            # the board then shows it as needs_you with nothing to reply to,
            # and none of them can be undone back to proposed.
            return {"error": "a proposal can only be approved or declined"}
        if action == "done":
            c.execute("UPDATE work_items SET state = 'done', stop_reason = '', "
                      "pending_question = '', updated_at = ? WHERE id = ?",
                      (now, item_id))
        elif action == "snooze":
            if not until:
                return {"error": "snooze requires until"}
            try:
                stamp = datetime.fromisoformat(until).astimezone(timezone.utc).isoformat()
            except ValueError:
                return {"error": "snooze needs an ISO timestamp"}
            c.execute("UPDATE work_items SET board_snoozed_until = ? WHERE id = ?",
                      (stamp, item_id))
        elif action == "unsnooze":
            c.execute("UPDATE work_items SET board_snoozed_until = NULL WHERE id = ?",
                      (item_id,))
        elif action in ("autocontinue_on", "autocontinue_off"):
            c.execute("UPDATE work_items SET autocontinue = ?, updated_at = ? WHERE id = ?",
                      (1 if action == "autocontinue_on" else 0, now, item_id))
        elif action in ("critical_on", "critical_off"):
            c.execute("UPDATE work_items SET critical = ? WHERE id = ?",
                      (1 if action == "critical_on" else 0, item_id))
        elif action == "reopen":
            c.execute(
                "UPDATE work_items SET state = 'needs_you', snoozed_until = NULL, "
                "board_snoozed_until = NULL, archived_at = NULL, continues_used = 0, "
                "updated_at = ? WHERE id = ?",
                (now, item_id),
            )
        elif action == "ack":
            if item["state"] != "needs_ack":
                return {"error": "only an agent-reported task can be acknowledged"}
            c.execute("UPDATE work_items SET state = 'done', stop_reason = '', "
                      "pending_question = '', archived_at = ?, updated_at = ? WHERE id = ?",
                      (now, now, item_id))
            c.execute(
                "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
                "VALUES (?, 'operator_archive', '{}', ?)", (item_id, now))
        elif action == "decline":
            if item["state"] != PROPOSED_STATE:
                return {"error": "only a proposed task can be declined"}
            c.execute(
                "UPDATE work_items SET state = ?, archived_at = ?, "
                "stop_reason = ?, updated_at = ? WHERE id = ?",
                (CANCELED_STATE, now, DECLINED_REASON, now, item_id),
            )
        elif action == "cancel":
            if item["state"] in CLOSED_STATES:
                return {"error": "only an open task can be canceled"}
            c.execute(
                "UPDATE work_items SET state = ?, stop_reason = ?, pending_question = '', "
                "snoozed_until = NULL, archived_at = ?, updated_at = ? WHERE id = ?",
                (CANCELED_STATE, CANCELED_REASON, now, now, item_id),
            )
            c.execute(
                "UPDATE work_runs SET status = 'stopped', finished_at = ? "
                "WHERE work_item_id = ? AND finished_at IS NULL", (now, item_id))
        elif action == "archive":
            if item["state"] not in CLOSED_STATES:
                return {"error": "only a completed or canceled task can be archived"}
            if item["state"] == "needs_ack":
                c.execute("UPDATE work_items SET state = 'done', stop_reason = '', "
                          "pending_question = '', updated_at = ? WHERE id = ?",
                          (now, item_id))
                c.execute(
                    "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
                    "VALUES (?, 'operator_ack', '{}', ?)", (item_id, now))
            c.execute("UPDATE work_items SET archived_at = ? WHERE id = ?", (now, item_id))
        elif action == "unarchive":
            if item["state"] == CANCELED_STATE:
                return {"error": "a canceled task is reopened, not unarchived"}
            c.execute("UPDATE work_items SET archived_at = NULL WHERE id = ?", (item_id,))
        else:
            return {"error": f"unknown action: {action}"}
        c.execute(
            "INSERT INTO work_events(work_item_id, kind, payload, created_at) VALUES (?, ?, ?, ?)",
            (item_id, f"operator_{action}", db.dump_json({"until": until}), now),
        )
    if action in ("done", "cancel"):
        record_item_folder_artifacts(item_id)
    return {"id": item_id, "action": action}


def _tmux_bin() -> str:
    for candidate in ("/usr/bin/tmux", "/opt/homebrew/bin/tmux", os.path.expanduser("~/.local/bin/tmux")):
        if os.path.exists(candidate):
            return candidate
    return "tmux"


def _pane_lock(session: str) -> threading.Lock:
    with _send_locks_guard:
        return _send_locks.setdefault(session, threading.Lock())


def agent_running(tmux_key: str, agent: str = "claude") -> bool:
    session = f"term-{tmux_key}"
    tmux = _tmux_bin()
    panes = subprocess.run([tmux, "-S", TMUX_SOCKET, "list-panes", "-t",
                            tmux_target.pane(session), "-F", "#{pane_pid}"],
                           capture_output=True, text=True)
    if panes.returncode != 0 or not panes.stdout.strip():
        return False
    pane_pid = panes.stdout.strip().splitlines()[0]
    check = subprocess.run(["pgrep", "-P", pane_pid, "-f", agent if agent in AGENTS else "claude"],
                           capture_output=True, text=True)
    return bool(check.stdout.strip())


def pane_activity(tmux_key: str) -> str:
    """Last-output time of the pane as an ISO timestamp, or "" when the tmux
    session is gone. A codex rollout is written only between tool calls, so
    the pane is the freshness signal while one long command runs. The format
    is `window_activity`: tmux advances that one on pane output, while
    `session_activity` stays frozen at the time the session was created and
    reports every live pane as idle."""
    result = subprocess.run(
        [_tmux_bin(), "-S", TMUX_SOCKET, "display-message", "-p", "-t",
         tmux_target.pane(f"term-{tmux_key}"), "#{window_activity}"],
        capture_output=True, text=True)
    stamp = result.stdout.strip()
    if result.returncode != 0 or not stamp.isdigit():
        return ""
    return datetime.fromtimestamp(int(stamp), timezone.utc).isoformat()


def tmux_send(tmux_key: str, text: str, enter: bool = True) -> bool:
    session = f"term-{tmux_key}"
    tmux = _tmux_bin()
    with _pane_lock(session):
        alive = subprocess.run([tmux, "-S", TMUX_SOCKET, "has-session", "-t",
                                tmux_target.session(session)],
                               capture_output=True)
        if alive.returncode != 0:
            return False
        if not close_btw_panel(session):
            return False
        sent = subprocess.run([tmux, "-S", TMUX_SOCKET, "send-keys", "-t",
                               tmux_target.pane(session), "-l", "--", text],
                              capture_output=True)
        if sent.returncode != 0:
            return False
        if not enter:
            return True
        time.sleep(0.4)
        pressed = subprocess.run([tmux, "-S", TMUX_SOCKET, "send-keys", "-t",
                                  tmux_target.pane(session), "Enter"],
                                 capture_output=True)
        return pressed.returncode == 0


BTW_ANSWER_TIMEOUT = 120
_BTW_CLOSE_HINT = "Esc to close"
_BTW_DONE_HINT = "c to copy"
_BTW_SCROLL_LIMIT = 200
_BTW_SCROLL_SETTLES = 3
_BTW_SCROLL_SETTLE_SECONDS = 0.06


def _tmux_run(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run([_tmux_bin(), "-S", TMUX_SOCKET, *args],
                          capture_output=True, text=True)


def _capture_pane(session: str) -> list[str]:
    out = _tmux_run("capture-pane", "-t", tmux_target.pane(session), "-p")
    return out.stdout.splitlines() if out.returncode == 0 else []


def btw_overlay(lines: list[str]) -> dict | None:
    """The /btw panel drawn over the pane, or None when no panel is open.

    The panel lists the questions asked so far, then the selected answer, then
    a footer of key hints. The footer offers the copy hint only once the answer
    is complete, so it doubles as the done signal."""
    footer = None
    for i in range(len(lines) - 1, -1, -1):
        if _BTW_CLOSE_HINT in lines[i]:
            footer = i
            break
    if footer is None:
        return None
    start, asked = footer, ""
    for i in range(footer - 1, -1, -1):
        stripped = lines[i].lstrip()
        if stripped.startswith("/btw "):
            start, asked = i + 1, stripped[len("/btw "):].strip()
            break
    body = [ln.rstrip() for ln in lines[start:footer]]
    while body and not body[0]:
        body.pop(0)
    while body and not body[-1]:
        body.pop()
    return {"done": _BTW_DONE_HINT in lines[footer], "asked": asked, "body": body}


def close_btw_panel(session: str) -> bool:
    """Close an open /btw panel and report whether the pane takes keys again.

    The panel swallows every keystroke while it is open, so a reply or a
    continue prompt sent into the pane would be lost with nothing to show for
    it. A pane with no panel is already open for keys."""
    if not btw_overlay(_capture_pane(session)):
        return True
    _tmux_run("send-keys", "-t", tmux_target.pane(session), "Escape")
    time.sleep(0.4)
    return btw_overlay(_capture_pane(session)) is None


def _merge_window(body: list[str], window: list[str]) -> bool:
    """Append the part of a scrolled panel view that is not in body yet."""
    if not window:
        return False
    for k in range(min(len(body), len(window)), 0, -1):
        if body[-k:] == window[:k]:
            rest = window[k:]
            body.extend(rest)
            return bool(rest)
    body.extend(window)
    return True


def _btw_answer_text(body: list[str]) -> str:
    rows = list(body)
    while rows and not rows[0].strip():
        rows.pop(0)
    while rows and not rows[-1].strip():
        rows.pop()
    if not rows:
        return ""
    pad = min(len(r) - len(r.lstrip()) for r in rows if r.strip())
    return "\n".join(r[pad:] if r.strip() else "" for r in rows)


def ask_btw(tmux_key: str, question: str, timeout: float = BTW_ANSWER_TIMEOUT) -> dict:
    """Ask a /btw side question in the pane and read the answer back.

    /btw answers from a fork of the conversation, so the main turn keeps
    running and the question never enters it. The exchange is not written to
    the session transcript, so the answer is only readable from the pane
    panel. The panel swallows keystrokes while it is open, so a stale panel is
    closed first and ours is closed at the end. Answers taller than the pane
    are stitched from successive views, one Down key at a time."""
    session = f"term-{tmux_key}"
    question = " ".join(question.split())
    with _pane_lock(session):
        if _tmux_run("has-session", "-t", tmux_target.session(session)).returncode != 0:
            return {"error": "tmux session gone"}
        if not close_btw_panel(session):
            return {"error": "a /btw panel is stuck open in the terminal"}
        if _tmux_run("send-keys", "-t", tmux_target.pane(session), "-l", "--",
                     f"/btw {question}").returncode != 0:
            return {"error": "tmux send failed"}
        time.sleep(0.4)
        if _tmux_run("send-keys", "-t", tmux_target.pane(session), "Enter").returncode != 0:
            return {"error": "tmux send failed"}
        panel = None
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            time.sleep(0.5)
            found = btw_overlay(_capture_pane(session))
            if found and found["done"]:
                panel = found
                break
        if panel is None:
            close_btw_panel(session)
            return {"error": f"no /btw answer within {int(timeout)}s"}
        head = panel["asked"].rstrip("\u2026").rstrip()
        if not head or not question.startswith(head):
            close_btw_panel(session)
            return {"error": "the terminal shows an answer to a different /btw question"}
        body = panel["body"]
        for _ in range(_BTW_SCROLL_LIMIT):
            _tmux_run("send-keys", "-t", tmux_target.pane(session), "Down")
            grew = False
            for _ in range(_BTW_SCROLL_SETTLES):
                time.sleep(_BTW_SCROLL_SETTLE_SECONDS)
                scrolled = btw_overlay(_capture_pane(session))
                if not scrolled:
                    break
                if _merge_window(body, scrolled["body"]):
                    grew = True
                    break
            if not grew:
                break
        close_btw_panel(session)
    answer = _btw_answer_text(body)
    return {"answer": answer} if answer else {"error": "empty /btw answer"}


def last_assistant_text(transcript_path: str) -> str:
    if not transcript_path or not os.path.isfile(transcript_path):
        return ""
    if codex_session.is_rollout(transcript_path):
        return codex_session.last_assistant_text(transcript_path)
    try:
        with open(transcript_path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 131072))
            tail = f.read().decode("utf-8", errors="replace")
    except OSError:
        return ""
    text = ""
    for line in tail.splitlines():
        if '"type":"assistant"' not in line and '"type": "assistant"' not in line:
            continue
        try:
            d = json.loads(line)
        except ValueError:
            continue
        content = (d.get("message") or {}).get("content") or []
        parts = [b.get("text", "") for b in content
                 if isinstance(b, dict) and b.get("type") == "text"]
        if parts:
            text = "\n".join(parts)
    return text.strip()


def _assistant_texts(transcript_path: str) -> list[str]:
    if not transcript_path or not os.path.isfile(transcript_path):
        return []
    if codex_session.is_rollout(transcript_path):
        return codex_session.assistant_texts(transcript_path)
    try:
        with open(transcript_path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 262144))
            raw = f.read().decode("utf-8", errors="replace")
    except OSError:
        return []
    texts = []
    for line in raw.splitlines():
        if '"type":"assistant"' not in line and '"type": "assistant"' not in line:
            continue
        try:
            d = json.loads(line)
        except ValueError:
            continue
        content = (d.get("message") or {}).get("content") or []
        for b in content:
            if isinstance(b, dict) and b.get("type") == "text" and b.get("text"):
                texts.append(b["text"])
    return texts


def _after_marker(line: str, marker: str) -> str | None:
    """The text after a marker that starts the line, or None. A marker in the
    middle of a line is prose that quotes the launch rule, not a report."""
    stripped = line.strip().lstrip(_MARKER_LEAD)
    return stripped[len(marker):] if stripped.startswith(marker) else None


def record_artifacts(session_id: str, transcript_path: str,
                     texts: list[str] | None = None) -> int:
    found = []
    source = _assistant_texts(transcript_path) if texts is None else texts
    lines = [ln for t in source for ln in t.splitlines()]
    for line in lines:
        rest = _after_marker(line, ARTIFACT_MARKER)
        if rest is None:
            continue
        rest = rest.strip().replace("\u2014", " - ").replace("—", " - ")
        for sep in (" — ", " - ", " -- "):
            if sep in rest:
                path, note = rest.split(sep, 1)
                break
        else:
            path, note = rest, ""
        path = path.strip()
        if path.startswith("/") and len(path) < 500:
            found.append((path, note.strip()[:200]))
    now = _now()
    added = 0
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id FROM work_runs WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not run:
            return 0
        for path, note in found:
            if note and c.execute(
                "UPDATE work_artifacts SET note = ? WHERE work_item_id = ? AND path = ? "
                "AND note = ''", (note, run["work_item_id"], path)).rowcount:
                continue
            cur = c.execute(
                "INSERT OR IGNORE INTO work_artifacts(work_item_id, work_run_id, path, note, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (run["work_item_id"], run["id"], path, note, now),
            )
            added += cur.rowcount
        added += _record_folder_artifacts(c, run["work_item_id"], run["id"], now)
    return added


def _record_folder_artifacts(c, item_id: int, run_id: int, now: str) -> int:
    """Insert a row for every file in the item's folder that has none.

    The board lists only work_artifacts rows. 17 tasks wrote a report or a
    video into their folder and printed no ARTIFACT: line, so the board showed
    them with nothing. The idle stop that closes a task runs this, after every
    file of the task is written."""
    known = {r["path"] for r in c.execute(
        "SELECT path FROM work_artifacts WHERE work_item_id = ?", (item_id,))}
    added = 0
    for path in work_artifacts.item_files(item_id):
        if path in known:
            continue
        added += c.execute(
            "INSERT OR IGNORE INTO work_artifacts(work_item_id, work_run_id, path, note, created_at) "
            "VALUES (?, ?, ?, '', ?)", (item_id, run_id, path, now)).rowcount
    return added


def record_item_folder_artifacts(item_id: int) -> int:
    """Record the unlisted files of one item under its newest run.

    A cancel, an operator done, or a dead agent closes a task without the idle
    stop that runs `record_artifacts`, so those paths call this instead."""
    with db.tx() as c:
        run = c.execute("SELECT MAX(id) AS id FROM work_runs WHERE work_item_id = ?",
                        (item_id,)).fetchone()
        if not run or run["id"] is None:
            return 0
        return _record_folder_artifacts(c, item_id, run["id"], _now())


def backfill_folder_artifacts() -> list[dict]:
    """Record the unlisted files of every closed item that has a run.

    `record_artifacts` scans the folder only when a task closes, so an item
    that closed before the scan existed needs this once."""
    rows = db.query_all(
        "SELECT DISTINCT i.id FROM work_items i JOIN work_runs r ON r.work_item_id = i.id "
        "WHERE i.state IN (?, ?, ?, 'failed_stale') ORDER BY i.id", CLOSED_STATES)
    report = []
    for row in rows:
        added = record_item_folder_artifacts(row["id"])
        if added:
            report.append({"id": row["id"], "added": added})
    return report


def record_progress(session_id: str, transcript_path: str,
                    texts: list[str] | None = None) -> str:
    """Publish the newest PROGRESS: line of a run as the item's checkpoint.

    The board shows nothing between launch and finish, so the operator asks:
    26 of 75 side questions are status polls. The median run is 31 minutes and
    the 90th percentile is 16 hours, and the only progress signal until now was
    stop_reason, which is written when the agent stops. Returns the line it
    published, or "" when there is none or it is already the checkpoint."""
    source = _assistant_texts(transcript_path) if texts is None else texts
    newest = ""
    for text in source:
        for line in text.splitlines():
            rest = _after_marker(line, PROGRESS_MARKER)
            if rest is not None:
                newest = rest.strip()[:300]
    if not newest:
        return ""
    now = _now()
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id FROM work_runs WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not run:
            return ""
        item = c.execute("SELECT current_checkpoint, COALESCE(instance_key, '') AS instance_key "
                         "FROM work_items WHERE id = ?",
                         (run["work_item_id"],)).fetchone()
        if not item or item["current_checkpoint"] == newest:
            return ""
        last = c.execute(
            "SELECT payload FROM work_events WHERE work_item_id = ? AND kind = 'progress' "
            "ORDER BY id DESC LIMIT 1", (run["work_item_id"],),
        ).fetchone()
        if last and db.load_json(dict(last), "payload").get("text") == newest:
            return ""
        c.execute("UPDATE work_items SET current_checkpoint = ? WHERE id = ?",
                  (newest, run["work_item_id"]))
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'progress', ?, ?)",
            (run["work_item_id"], run["id"], db.dump_json({"text": newest}), now),
        )
        instance_key = item["instance_key"] or BOARD_INSTANCE_KEY
        with contextlib.redirect_stdout(sys.stderr):
            log.emit("work_progress", f"work item {run['work_item_id']}: {newest}",
                     meta={"work_item_id": run["work_item_id"], "session_id": session_id},
                     job=instance_key, instance_key=instance_key, conn=c)
    return newest


def record_live_check(session_id: str, transcript_path: str,
                      texts: list[str] | None = None) -> str:
    """Store the newest LIVE_CHECK: command of a run on its item.

    At least 25 frshty-board tasks reopened a fix that looked done and did
    not hold a day later. The agent names the command that proves its live
    effect, and `services.live_check` runs it once after a day. A new
    command clears the last result, so the next fix gets its own run.
    Returns the command it stored, or "" when there is none or it is
    already stored."""
    source = _assistant_texts(transcript_path) if texts is None else texts
    newest = ""
    for text in source:
        for line in text.splitlines():
            rest = _after_marker(line, LIVE_CHECK_MARKER)
            command = "" if rest is None else rest.strip().strip("`").strip()[:1000]
            if command and not command.startswith("<"):
                newest = command
    if not newest:
        return ""
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id FROM work_runs WHERE session_id = ?", (session_id,)
        ).fetchone()
        if not run:
            return ""
        item = c.execute("SELECT live_check FROM work_items WHERE id = ?",
                         (run["work_item_id"],)).fetchone()
        if not item or item["live_check"] == newest:
            return ""
        now = _now()
        c.execute("UPDATE work_items SET live_check = ?, live_check_set_at = ?, "
                  "live_check_ran_at = NULL, live_check_exit = NULL, "
                  "live_check_output = '' WHERE id = ?",
                  (newest, now, run["work_item_id"]))
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'live_check_recorded', ?, ?)",
            (run["work_item_id"], run["id"], db.dump_json({"command": newest}), now),
        )
    return newest


USAGE_FUNCTION = "work_task"
USAGE_WINDOW_DAYS = 7


def _usage_files(transcript_path: str) -> list[str]:
    """The transcript of a run and, for claude, the transcripts of the
    subagents it started, which claude keeps beside it."""
    if codex_session.is_rollout(transcript_path):
        return [transcript_path]
    stem = transcript_path[:-len(".jsonl")] if transcript_path.endswith(".jsonl") else transcript_path
    return [transcript_path] + sorted(glob.glob(os.path.join(stem, "subagents", "*.jsonl")))


def _claude_usage(files: list[str]) -> dict | None:
    """Token totals of claude transcripts. Claude writes one line per content
    block and repeats the usage of the message on each, so a message counts
    once by its id."""
    by_message: dict[str, tuple[str, dict]] = {}
    model = ""
    for index, path in enumerate(files):
        try:
            with open(path, "rb") as f:
                for raw in f:
                    if b'"usage"' not in raw:
                        continue
                    try:
                        record = json.loads(raw.decode("utf-8", errors="replace"))
                    except ValueError:
                        continue
                    message = record.get("message") if isinstance(record, dict) else None
                    if not isinstance(message, dict) or not isinstance(message.get("usage"), dict):
                        continue
                    if message.get("model") == "<synthetic>":
                        continue
                    key = str(message.get("id") or f"{index}:{len(by_message)}")
                    by_message[key] = (str(message.get("model") or ""), message["usage"])
                    if index == 0 and message.get("model"):
                        model = str(message["model"])
        except OSError:
            continue
    if not by_message:
        return None
    totals = {"model": model}
    for field in ("input_tokens", "output_tokens", "cache_creation_input_tokens",
                  "cache_read_input_tokens"):
        totals[field] = sum(int(u.get(field) or 0) for _, u in by_message.values())
    costs = [llm.message_cost(m, u) for m, u in by_message.values()]
    totals["cost_usd"] = None if None in costs else round(sum(costs), 6)
    return totals


def transcript_usage(transcript_path: str) -> dict | None:
    """Token totals and model of one run transcript, subagents included."""
    if codex_session.is_rollout(transcript_path):
        found = codex_session.usage(transcript_path)
        if found is not None:
            found["model"] = f"codex:{found['model']}" if found["model"] else "codex"
        return found
    return _claude_usage(_usage_files(transcript_path))


def _usage_status(run_status: str) -> str:
    if run_status in ("launched", "running"):
        return "running"
    if run_status == LAUNCH_FAILED_STATUS:
        return "error"
    return "success"


def sweep_usage() -> int:
    """Put the LLM usage of every recent task run on the invocation log that
    the /claude page of the board reads. A run is read again only when its transcript or
    its status changed since the last sweep."""
    since = (datetime.now(timezone.utc) - timedelta(days=USAGE_WINDOW_DAYS)).isoformat()
    rows = db.query_all(
        "SELECT r.id, r.work_item_id, r.provider, r.session_id, r.transcript_path, r.cwd, "
        "r.status, r.started_at, r.agent_session_id, i.objective, "
        "c.finished_at AS logged_at, c.status AS logged_status, c.cost_usd AS logged_cost "
        "FROM work_runs r JOIN work_items i ON i.id = r.work_item_id "
        "LEFT JOIN claude_invocations c ON c.id = 'work-run-' || r.id "
        "WHERE r.started_at >= ?", (since,))
    recorded = 0
    for row in rows:
        path = resolve_transcript_path(row)
        if not path or not os.path.isfile(path):
            continue
        mtimes = []
        for f in _usage_files(path):
            try:
                mtimes.append(os.path.getmtime(f))
            except OSError:
                continue
        if not mtimes:
            continue
        last = datetime.fromtimestamp(max(mtimes), timezone.utc)
        last_iso = last.isoformat()
        status = _usage_status(row["status"])
        if row["logged_at"] and row["logged_at"] >= last_iso and row["logged_status"] == status \
                and (row["logged_cost"] is not None or row["provider"] != "claude"):
            continue
        found = transcript_usage(path)
        if found is None:
            continue
        try:
            started = datetime.fromisoformat(row["started_at"])
            duration_ms = max(0, int((last - started).total_seconds() * 1000))
        except (TypeError, ValueError):
            duration_ms = None
        llm.record_session_usage(
            f"work-run-{row['id']}", instance_key=core_config.BOARD_INSTANCE_KEY,
            function_name=USAGE_FUNCTION, model=found["model"] or row["provider"],
            prompt=row["objective"] or "", job_key=f"work-{row['work_item_id']}",
            cwd=row["cwd"] or "", started_at=row["started_at"], finished_at=last_iso,
            duration_ms=duration_ms, status=status, usage=found)
        recorded += 1
    return recorded


def sweep_progress() -> list[dict]:
    """Refresh the checkpoint of every running item from its transcript."""
    rows = db.query_all(
        "SELECT i.id AS item_id, r.id, r.session_id, r.transcript_path, r.provider, "
        "r.cwd, r.started_at, r.agent_session_id FROM work_items i "
        "JOIN work_runs r ON r.id = (SELECT r2.id FROM work_runs r2 "
        "WHERE r2.work_item_id = i.id ORDER BY r2.id DESC LIMIT 1) "
        "WHERE i.state = 'agent_working'")
    moved = []
    for row in rows:
        line = record_progress(row["session_id"], resolve_transcript_path(row))
        if line:
            moved.append({"id": row["item_id"], "progress": line})
    return moved


def _salient_arg(name: str, inp: dict) -> str:
    if not isinstance(inp, dict):
        return ""
    for key in ("command", "file_path", "path", "description", "prompt", "url", "query"):
        v = inp.get(key)
        if v:
            return str(v).replace("\n", " ")[:120]
    return ""


def _tail_json_records(path: str, max_bytes: int):
    """Yield complete JSONL tail records and their byte offsets.

    The first line is allowed to exceed ``max_bytes`` because an inline image
    can make one otherwise-relevant user record several megabytes long.
    """
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            start = max(0, size - max_bytes)
            cursor = start
            while cursor > 0:
                chunk_start = max(0, cursor - 65536)
                f.seek(chunk_start)
                chunk = f.read(cursor - chunk_start)
                newline = chunk.rfind(b"\n")
                if newline >= 0:
                    start = chunk_start + newline + 1
                    break
                cursor = chunk_start
            else:
                start = 0
            f.seek(start)
            while True:
                offset = f.tell()
                line = f.readline()
                if not line:
                    break
                try:
                    yield json.loads(line.decode("utf-8", errors="replace")), offset
                except ValueError:
                    continue
    except OSError:
        return


def _claude_image_data(block: dict) -> tuple[str, str] | None:
    if not isinstance(block, dict) or block.get("type") != "image":
        return None
    source = block.get("source") or {}
    if isinstance(source, dict) and source.get("type") == "base64":
        media_type = str(source.get("media_type") or "").lower()
        data = source.get("data")
    else:
        file_data = block.get("file") or {}
        media_type = str(file_data.get("media_type") or "").lower()
        data = file_data.get("base64")
    if not _IMAGE_MEDIA_RE.fullmatch(media_type) or not isinstance(data, str) or not data:
        return None
    return data, media_type


def _claude_image_refs(content: list, offset: int) -> list[dict]:
    refs = []
    for block_index, block in enumerate(content):
        image = _claude_image_data(block)
        if image is not None:
            refs.append({"id": f"{offset}-{block_index}", "media_type": image[1]})
    return refs


def transcript_timeline(transcript_path: str, max_bytes: int = 4194304) -> list[dict]:
    if not transcript_path or not os.path.isfile(transcript_path):
        return []
    if codex_session.is_rollout(transcript_path):
        return codex_session.timeline(transcript_path, max_bytes)
    timeline: list[dict] = []
    for d, offset in _tail_json_records(transcript_path, max_bytes):
        t = d.get("type")
        msg = d.get("message") or {}
        if t == "user":
            if d.get("toolUseResult") is not None or d.get("isSidechain"):
                continue
            content = msg.get("content")
            if isinstance(content, str):
                text = content
                images = []
            elif isinstance(content, list):
                if any(isinstance(b, dict) and b.get("type") == "tool_result" for b in content):
                    continue
                text = " ".join(b.get("text", "") for b in content
                                if isinstance(b, dict) and b.get("type") == "text")
                images = _claude_image_refs(content, offset)
            else:
                continue
            if text.strip() or images:
                entry = {"kind": "prompt", "text": text.strip()[:500],
                         "at": d.get("timestamp", "")}
                if images:
                    entry["images"] = images
                timeline.append(entry)
        elif t == "assistant" and not d.get("isSidechain"):
            for b in msg.get("content") or []:
                if not isinstance(b, dict):
                    continue
                if b.get("type") == "tool_use":
                    timeline.append({"kind": "tool", "name": b.get("name", "?"),
                                     "arg": _salient_arg(b.get("name", ""), b.get("input")),
                                     "at": d.get("timestamp", "")})
                elif b.get("type") == "text" and b.get("text", "").strip():
                    timeline.append({"kind": "text", "text": b["text"].strip()[:2000],
                                     "at": d.get("timestamp", "")})
    return timeline


def transcript_image(transcript_path: str, image_id: str) -> tuple[bytes, str] | None:
    """Read one image referenced by :func:`transcript_timeline`."""
    if codex_session.is_rollout(transcript_path):
        return codex_session.embedded_image(transcript_path, image_id)
    match = _IMAGE_ID_RE.fullmatch(image_id or "")
    if not match or not transcript_path or not os.path.isfile(transcript_path):
        return None
    offset, block_index = (int(part) for part in match.groups())
    try:
        with open(transcript_path, "rb") as f:
            if offset < 0 or offset >= os.fstat(f.fileno()).st_size:
                return None
            f.seek(offset)
            record = json.loads(f.readline().decode("utf-8", errors="replace"))
    except (OSError, ValueError):
        return None
    if record.get("type") != "user" or record.get("toolUseResult") is not None \
            or record.get("isSidechain"):
        return None
    content = (record.get("message") or {}).get("content") or []
    if not isinstance(content, list) or block_index >= len(content):
        return None
    image = _claude_image_data(content[block_index])
    if image is None or len(image[0]) > _MAX_IMAGE_BASE64:
        return None
    try:
        return base64.b64decode(image[0], validate=True), image[1]
    except (ValueError, binascii.Error):
        return None


def resolve_transcript_path(run: dict) -> str:
    """The transcript file of a run, discovered when no hook has named it yet.

    A claude run gets its transcript path from its first hook event and a
    codex run gets it from its first notify call. A session still inside its
    first turn therefore has no path, so the item detail page shows an empty
    timeline for a run that is plainly working. An auxiliary Codex
    notification can also name a thread that has no rollout. Codex records
    the working directory and the start time in its real rollout, so a
    missing recorded thread falls back to those launch facts and the run
    keeps the corrected path and thread id once they are known."""
    path = (run.get("transcript_path") or "").strip()
    if path or run.get("provider") != "codex":
        return path
    agent_session_id = (run.get("agent_session_id") or "").strip()
    path = codex_session.rollout_path(agent_session_id) if agent_session_id else ""
    if not path:
        path = codex_session.find_rollout(run.get("cwd") or "",
                                          run.get("started_at") or "")
    if not path:
        return ""
    thread_id = codex_session.rollout_thread_id(path) or agent_session_id
    with db.tx() as c:
        claimed = c.execute(
            "UPDATE work_runs SET transcript_path = ?, agent_session_id = ? "
            "WHERE id = ? AND COALESCE(transcript_path, '') = '' "
            "AND NOT EXISTS (SELECT 1 FROM work_runs o WHERE o.transcript_path = ? "
            "AND o.id != work_runs.id)",
            (path, thread_id, run["id"], path),
        ).rowcount
    if not claimed:
        current = db.query_one("SELECT transcript_path FROM work_runs WHERE id = ?",
                               (run["id"],)) or {}
        run["transcript_path"] = (current.get("transcript_path") or "").strip()
        return run["transcript_path"]
    run["transcript_path"] = path
    run["agent_session_id"] = thread_id
    return path


def is_running(item_id: int) -> bool:
    """Whether this task still exists and is neither closed nor failed."""
    row = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
    return bool(row) and row["state"] not in CLOSED_STATES + ("failed_stale",)


def item_detail(item_id: int) -> dict:
    item = db.query_one("SELECT * FROM work_items WHERE id = ?", (item_id,))
    if not item:
        return {"error": "unknown work item"}
    if item["state"] == "waiting_external" and item["snoozed_until"] \
            and item["snoozed_until"] <= _now():
        item["state"] = "needs_you"
    runs = db.query_all("SELECT * FROM work_runs WHERE work_item_id = ? ORDER BY id", (item_id,))
    events = db.query_all(
        "SELECT id, work_run_id, kind, payload, created_at FROM work_events "
        "WHERE work_item_id = ? ORDER BY id", (item_id,))
    artifacts = db.query_all(
        "SELECT id, path, note, created_at FROM work_artifacts WHERE work_item_id = ? ORDER BY id",
        (item_id,))
    kinds = {e["kind"] for e in events}
    if item["state"] in FINISHED_STATES:
        item["done_source"] = "operator" if kinds & {"operator_done", "operator_ack"} else (
            "agent" if "self_reported_done" in kinds else "unknown")
    timeline = transcript_timeline(resolve_transcript_path(runs[-1])) if runs else []
    source_item = None
    if item["source_item_id"]:
        source_item = db.query_one(
            "SELECT id, objective, state FROM work_items WHERE id = ?",
            (item["source_item_id"],))
    followup_children = db.query_all(
        "SELECT id, objective, state FROM work_items WHERE source_item_id = ? ORDER BY id",
        (item_id,))
    return {"item": item, "runs": runs, "events": events, "artifacts": artifacts,
            "timeline": timeline, "source_item": source_item,
            "followup_children": followup_children}


def find_artifacts(query: str = "", limit: int = 20) -> list[dict]:
    like = f"%{query}%"
    return db.query_all(
        "SELECT a.id, a.path, a.note, a.created_at, a.work_item_id, i.objective "
        "FROM work_artifacts a LEFT JOIN work_items i ON i.id = a.work_item_id "
        "WHERE a.path LIKE ? OR a.note LIKE ? OR i.objective LIKE ? "
        "ORDER BY a.id DESC LIMIT ?",
        (like, like, like, limit),
    )


def _asks_operator(text: str) -> bool:
    """True when the agent's last message asks the operator to hand something over.

    A request for a secret, a one-time code or an approval is written as an
    order, not as a question: "Send another code when ready" carries no
    question mark. Without this the item was read as an unattended background
    wait, was snoozed for hours, and the agent sat at the prompt while the
    operator saw nothing to answer."""
    return bool(_OPERATOR_ASK_RE.search(text[-300:]))


_TRAILING_EMPHASIS = "*_`\"'’)]"
_OPTION_LINE_RE = re.compile(r"^\s*(?:[-*•+]|\(?\d+[.)])\s+")


def _ends_on_a_question(text: str) -> bool:
    """Whether the agent's last message ends by asking something.

    A question mark anywhere in the last 300 characters used to be enough, and
    it parked 24 items whose agent had asked the operator nothing: a rhetorical
    question, a heading, a shell snippet and an offer to do the next step all
    carry one somewhere, and none of them is a request the operator can answer.
    A message that ends on the question is a different thing, and it is the
    only question an agent with no AskUserQuestion tool can ask.

    The question does not have to be the very last line. An agent that asks
    writes the options under it, so the walk steps back over list items and
    over the lines they wrap onto, and over the emphasis a bold question ends
    in. It steps over nothing else: a markdown heading that asks something is
    neither a list item nor indented, and stopping there is what keeps
    "## What changed?" from parking the item again."""
    lines = [line for line in (text or "").splitlines() if line.strip()]
    for line in reversed(lines[-8:]):
        if line.strip().rstrip(_TRAILING_EMPHASIS).endswith("?"):
            return True
        if not _OPTION_LINE_RE.match(line) and not line[:1].isspace():
            return False
    return False


def _blocked_on_operator(text: str) -> bool:
    return _ends_on_a_question(text) or _asks_operator(text)


_CHECKPOINT_LINE_RE = re.compile(r"^checkpoint\s*[:\-\u2014]\s*(\S.*)$", re.IGNORECASE)
_OPEN_CHECKPOINT_RE = re.compile(
    r"\b(?:block\w*|wait\w*|pending|remain\w*|left|next|need\w*|until|once|"
    r"todo|you|your|paus\w*|stuck|fail\w*|unfinished|not|cannot|can't|still|"
    r"partial\w*|later|follow-?up|running|progress|ongoing|queued|retry\w*|again|"
    r"outstanding|incomplete|missing|open|await\w*|defer\w*|skip\w*|tbd|wip|"
    r"un(?:merged|deployed|pushed|committed|tested|released|verified|resolved))\b",
    re.IGNORECASE)


_NEGATED_RE = re.compile(r"\b(?:no|nothing|none|zero)(?:[ \t]+[\w-]+){1,2}", re.IGNORECASE)


def _closes_on_checkpoint(text: str) -> bool:
    """Whether the agent ended its turn on a checkpoint that reports the work closed.

    The launch prompt asks for a one-line checkpoint when the agent stops and
    for WORK_DONE when the objective is met. Agents often write the first and
    forget the second, and the operator then typed "echo WORK_DONE" to close a
    task whose work was already finished. Only a last line that starts with
    "Checkpoint:" counts. On the frshty board the two such lines found both
    reported a task that was waiting on the operator ("blocked on your
    login", "waiting for your build decision"), so a checkpoint that names
    anything open, blocked, waiting or addressed to the operator never closes
    the task, and neither does a message that ends on a question or asks the
    operator for something."""
    lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
    if not lines or _blocked_on_operator(text):
        return False
    m = _CHECKPOINT_LINE_RE.match(lines[-1].strip(_TRAILING_EMPHASIS + "> "))
    return bool(m) and not _OPEN_CHECKPOINT_RE.search(_NEGATED_RE.sub(" ", m.group(1)))


def _record_stop(c, run: dict, outcome: str, reason: str, now: str) -> None:
    """Write down why the board stopped pushing this item forward.

    maybe_autocontinue used to return "capped" and write nothing, so an item
    that stopped because its budget was spent looked the same on the board as
    one whose agent chose to stop."""
    c.execute(
        "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
        "VALUES (?, ?, 'autocontinue_stopped', ?, ?)",
        (run["work_item_id"], run["id"],
         db.dump_json({"outcome": outcome, "reason": reason}), now),
    )


def maybe_autocontinue(session_id: str, transcript_path: str, tail: str | None = None) -> str:
    """Decide what a finished agent turn means for the item: done, a question
    for the operator, or another turn.

    `tail` overrides the transcript read for an agent that hands its last
    message over directly: the codex notify program is given the message, so
    it does not have to wait for the rollout file to catch up."""
    tail = last_assistant_text(transcript_path) if tail is None else tail.strip()
    final_lines = [ln.strip() for ln in tail.splitlines() if ln.strip()]
    finished = bool(final_lines) and final_lines[-1] == DONE_MARKER
    by_checkpoint = not finished and _closes_on_checkpoint(tail)
    # Reading the transcript for background work happens before the
    # transaction, because it opens a file, and it is skipped for a turn that
    # is finished or is waiting on the operator, which are decided first.
    bg_pending = (not finished and not _blocked_on_operator(tail)
                  and bool(pending_background_tasks(
                      transcript_path, agent_process_started_at(session_id))))
    finished = finished or (by_checkpoint and not bg_pending)
    now = _now()
    with db.tx() as c:
        run = c.execute(
            "SELECT id, work_item_id, tmux_key, started_at FROM work_runs WHERE session_id = ?",
            (session_id,),
        ).fetchone()
        if not run:
            return "unknown_session"
        item = c.execute(
            "SELECT state, autocontinue, continues_used, continue_cap, pending_question, "
            "contexts, objective FROM work_items WHERE id = ?", (run["work_item_id"],),
        ).fetchone()
        if not item or item["state"] != "needs_you":
            return "not_applicable"
        contexts = item["contexts"] or ""
        excerpt = tail[:300]
        if item["pending_question"]:
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'question_detected', '{}', ?)",
                (run["work_item_id"], run["id"], now),
            )
            return "question"
        if finished:
            auto_ack = (item["objective"] or "").startswith(REVIEW_OBJECTIVE_PREFIX)
            c.execute(
                "UPDATE work_items SET state = ?, stop_reason = '', "
                "pending_question = '', current_checkpoint = ?, updated_at = ? WHERE id = ?",
                ("done" if auto_ack else "needs_ack", excerpt, now, run["work_item_id"]),
            )
            c.execute("UPDATE work_runs SET status = 'finished', finished_at = ? WHERE id = ?",
                      (now, run["id"]))
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'self_reported_done', ?, ?)",
                (run["work_item_id"], run["id"],
                 db.dump_json({"tail": excerpt, "marker": "checkpoint" if by_checkpoint
                               else DONE_MARKER}), now),
            )
            if not auto_ack:
                return "needs_ack"
            c.execute("UPDATE work_items SET archived_at = ? WHERE id = ?",
                      (now, run["work_item_id"]))
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'auto_ack', '{}', ?)",
                (run["work_item_id"], run["id"], now),
            )
            return "auto_acked"
        if excerpt:
            c.execute("UPDATE work_items SET stop_reason = ? WHERE id = ?",
                      (excerpt, run["work_item_id"]))
        if _blocked_on_operator(tail):
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'question_detected', '{}', ?)",
                (run["work_item_id"], run["id"], now),
            )
            return "question"
        ci_wait = CI_WAIT_RE.search(tail)
        if ci_wait:
            pr = int(ci_wait.group("pr"))
            repo = ci_wait.group("repo") or ""
            c.execute(
                "UPDATE work_items SET state = 'waiting_external', snoozed_until = ?, "
                "stop_reason = ?, updated_at = ? WHERE id = ?",
                ((datetime.now(timezone.utc)
                  + timedelta(hours=CI_WAIT_RECHECK_HOURS)).isoformat(),
                 f"Waiting on {repo or 'PR '}#{pr} checks", now, run["work_item_id"]),
            )
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'ci_wait', ?, ?)",
                (run["work_item_id"], run["id"],
                 db.dump_json({"pr": pr, "repo": repo} if repo else {"pr": pr}), now),
            )
            return "ci_wait"
        if bg_pending:
            # A turn that ends on a background task is not idle work the
            # board can push forward. Ten items reached the continuation cap
            # and eight of them spent every continuation inside four minutes,
            # each one telling the board again that it was waiting.
            c.execute(
                "UPDATE work_items SET state = 'waiting_external', snoozed_until = ?, "
                "stop_reason = ?, updated_at = ? WHERE id = ?",
                ((datetime.now(timezone.utc)
                  + timedelta(minutes=BG_WAIT_RECHECK_MINUTES)).isoformat(),
                 f"{BG_WAIT_REASON}: {excerpt}" if excerpt
                 else BG_WAIT_REASON, now, run["work_item_id"]),
            )
            _record_stop(c, run, "waiting_external", "a background task is still running", now)
            return "waiting_external"
        clock = _budget_clock(c, run)
        if _budget_event_since(c, run, "budget_spent", clock):
            _record_stop(c, run, "budget_spent",
                         f"the run passed its wall-clock budget of {RUN_BUDGET_MINUTES} "
                         "minutes; an operator reply or a reopen gives a new one", now)
            return "budget_spent"
        minutes = _budget_minutes(c, run, clock)
        over_budget = minutes >= RUN_BUDGET_MINUTES
        if not item["autocontinue"]:
            _record_stop(c, run, "disabled", "autocontinue is off for this item", now)
            return "disabled"
        if item["continues_used"] >= item["continue_cap"]:
            _record_stop(c, run, "capped",
                         f"the continuation budget of {item['continue_cap']} is spent; "
                         "an operator reply or a reopen gives a new one", now)
            return "capped"
        if over_budget:
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'budget_spent', ?, ?)",
                (run["work_item_id"], run["id"],
                 db.dump_json({"minutes": minutes}), now),
            )
    sent = tmux_send(run["tmux_key"], BUDGET_SPENT_PROMPT if over_budget
                     else continue_prompt(contexts, run["work_item_id"]))
    budget_stamp = now
    now = _now()
    with db.tx() as c:
        if over_budget and not sent:
            c.execute("DELETE FROM work_events WHERE work_run_id = ? AND kind = 'budget_spent' "
                      "AND created_at = ?", (run["id"], budget_stamp))
        current = c.execute("SELECT state FROM work_items WHERE id = ?",
                            (run["work_item_id"],)).fetchone()
        if not current or current["state"] != "needs_you":
            return "not_applicable"
        if not sent:
            c.execute("UPDATE work_items SET stop_reason = 'tmux session gone', "
                      "state = 'failed_stale', updated_at = ? WHERE id = ?",
                      (now, run["work_item_id"]))
            return "session_gone"
        c.execute(
            "UPDATE work_items SET state = 'agent_working', continues_used = continues_used + 1, "
            "updated_at = ? WHERE id = ?", (now, run["work_item_id"]),
        )
        c.execute("UPDATE work_runs SET status = 'running' WHERE id = ?", (run["id"],))
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'auto_continued', ?, ?)",
            (run["work_item_id"], run["id"], db.dump_json({"n": item["continues_used"] + 1}), now),
        )
    return "continued"


def reply(item_id: int, text: str, question: str | None = None) -> dict:
    """Send the operator's answer into the item's pane and put it back to work.

    The send is two subprocess calls outside any transaction, so the state is
    read again before it is written. A cancel that lands in that window has
    already killed the pane, and writing agent_working then would put a task
    the operator closed back on the board with a dead session behind it, where
    the next terminal connect would resume its agent."""
    now = _now()
    with db.tx() as c:
        item = c.execute("SELECT state, pending_question FROM work_items WHERE id = ?",
                         (item_id,)).fetchone()
        if not item:
            return {"error": "unknown work item"}
        if item["state"] in CLOSED_STATES:
            return {"error": "item is finished; reopen it before replying"}
        run = c.execute(
            "SELECT id, tmux_key, provider FROM work_runs WHERE work_item_id = ? "
            "ORDER BY id DESC LIMIT 1", (item_id,),
        ).fetchone()
        if not run:
            return {"error": "no run for this item"}
    if not agent_running(run["tmux_key"], run["provider"]):
        return {"error": f"no live {run['provider'].capitalize()} in the session; open the terminal",
                "agent_down": True}
    keys = _permission_keys(item["pending_question"])
    keystroke = text.isdigit() and (keys is not None
                                    or _permission_keys(question or "") is not None)
    if keystroke:
        changed = {"error": "the permission dialog changed; look at it again before you answer"}
        if (keys is None or question != item["pending_question"] or text not in keys
                or not _shows_held_dialog(run["tmux_key"], question)):
            return changed
        with db.tx() as c:
            if not c.execute("UPDATE work_items SET state = 'agent_working', "
                             "pending_question = '' WHERE id = ? AND pending_question = ?",
                             (item_id, question)).rowcount:
                return changed
        sent = tmux_send(run["tmux_key"], text, enter=False)
        if not sent:
            with db.tx() as c:
                c.execute("UPDATE work_items SET state = ?, pending_question = ? "
                          "WHERE id = ? AND pending_question = ''",
                          (item["state"], question, item_id))
    else:
        sent = tmux_send(run["tmux_key"], text)
    if not sent:
        return {"error": "tmux session gone"}
    stored = (redact.PLACEHOLDER if holds_secret_question(item["pending_question"])
              else redact.redact_secrets(text)[:500])
    with db.tx() as c:
        current = c.execute("SELECT state FROM work_items WHERE id = ?",
                            (item_id,)).fetchone()
        if not current or current["state"] in CLOSED_STATES:
            return {"error": "item is finished; reopen it before replying"}
        # An operator reply is new work for the item, so it gets a new
        # continuation budget. Without this an item that spent its budget
        # before the reply stops again on the first turn after it.
        c.execute(
            "UPDATE work_items SET state = 'agent_working', stop_reason = '', "
            "pending_question = '', snoozed_until = NULL, board_snoozed_until = NULL, "
            "continues_used = 0, "
            "updated_at = ? WHERE id = ?" + (" AND pending_question = ''" if keystroke else ""),
            (now, item_id),
        )
        c.execute("UPDATE work_runs SET status = 'running' WHERE id = ?", (run["id"],))
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'operator_reply', ?, ?)",
            (item_id, run["id"], db.dump_json({"text": stored}), now),
        )
    return {"id": item_id, "action": "reply"}


def side_question(item_id: int, text: str) -> dict:
    """Ask the item's live Claude a side question without touching its run."""
    question = " ".join((text or "").split())
    if not question:
        return {"error": "empty question"}
    item = db.query_one("SELECT id FROM work_items WHERE id = ?", (item_id,))
    if not item:
        return {"error": "unknown work item"}
    run = db.query_one(
        "SELECT id, tmux_key, provider FROM work_runs WHERE work_item_id = ? "
        "ORDER BY id DESC LIMIT 1", (item_id,))
    if not run:
        return {"error": "no run for this item"}
    if run["provider"] != "claude":
        return {"error": f"side questions need a claude session; this run is {run['provider']}"}
    if not agent_running(run["tmux_key"], run["provider"]):
        return {"error": "no live Claude in the session; open the terminal"}
    out = ask_btw(run["tmux_key"], question)
    if "error" in out:
        return out
    now = _now()
    with db.tx() as c:
        c.execute(
            "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'btw', ?, ?)",
            (item_id, run["id"],
             db.dump_json({"question": question, "answer": out["answer"][:8000]}), now),
        )
    return {"id": item_id, "question": question, "answer": out["answer"]}


def pending_tool_calls(transcript_path: str, since: int = 0) -> bool:
    """True when the transcript tail ends inside an unanswered tool call.

    A tool_use id with no matching tool_result means Claude is blocked in
    that call, not idle. The sweep must not synthesize a Stop for it. A
    codex rollout records a command only once it completes, so it can never
    show a call in flight and always answers False. Only the bytes from
    `since` on count: a resume writes no tool_result for the call the old
    process died in, so a call written before the resume is never in flight.
    """
    if not transcript_path or not os.path.isfile(transcript_path):
        return False
    if codex_session.is_rollout(transcript_path):
        return False
    try:
        with open(transcript_path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 262144, since))
            tail = f.read().decode("utf-8", errors="replace")
    except OSError:
        return False
    pending: set[str] = set()
    for line in tail.splitlines():
        try:
            d = json.loads(line)
        except ValueError:
            continue
        content = (d.get("message") or {}).get("content")
        if not isinstance(content, list):
            continue
        if d.get("type") == "assistant":
            for b in content:
                if isinstance(b, dict) and b.get("type") == "tool_use" and b.get("id"):
                    pending.add(str(b["id"]))
        elif d.get("type") == "user":
            for b in content:
                if isinstance(b, dict) and b.get("type") == "tool_result":
                    pending.discard(str(b.get("tool_use_id") or ""))
    return bool(pending)


def resume_cursor(run_id: int, transcript_path: str) -> int:
    """The transcript size the run's latest resume SessionStart recorded, or 0.

    A restart kills the agent mid tool call and resumes the session at a
    prompt. The transcript keeps that tool_use unanswered, so everything
    before this offset belongs to a process that is gone. An offset into a
    different transcript file says nothing about this one, so it counts as 0."""
    for ev in db.query_all(
            "SELECT payload FROM work_events WHERE work_run_id = ? "
            "AND kind = 'SessionStart' ORDER BY id DESC", (run_id,)):
        try:
            payload = json.loads(ev["payload"] or "{}")
        except ValueError:
            continue
        if payload.get("source") == "resume":
            if payload.get("transcript_path") != transcript_path:
                return 0
            try:
                return max(0, int(payload.get("transcript_cursor") or 0))
            except (TypeError, ValueError):
                return 0
    return 0


def retry_missed_autocontinues(cutoff: str) -> list[dict]:
    """Run the autocontinue decision for a needs_you item that never got one.

    The idle-stop hook is what decides whether to auto-continue. When that
    hook is dropped, the item flips to needs_you with no decision recorded,
    so it holds an unused continue budget and nothing moves it. This finds
    those items and runs the decision late. An item whose decision already
    ran carries an event newer than its last idle stop, so it is skipped.

    `cutoff` is how long a missed decision may sit before it is run late.
    The caller passes MISSED_DECISION_AFTER_MINUTES, not the staleness
    window: the hook writes the idle stop and the decision in one process,
    within a second of each other, so an item that carries the stop and no
    decision minutes later already lost the decision. Waiting the full
    staleness window instead parked an item for half an hour, and an item
    whose agent stopped inside that window was never picked up at all.
    """
    rows = db.query_all(
        "SELECT i.id AS item_id, r.id, r.session_id, r.tmux_key, r.transcript_path, "
        "r.provider, r.cwd, r.started_at, r.agent_session_id "
        "FROM work_items i JOIN work_runs r ON r.id = "
        "(SELECT r2.id FROM work_runs r2 WHERE r2.work_item_id = i.id ORDER BY r2.id DESC LIMIT 1) "
        "WHERE i.state = 'needs_you' AND i.autocontinue = 1 "
        "AND i.continues_used < i.continue_cap "
        "AND COALESCE(i.pending_question, '') = '' "
        "AND i.updated_at < ? "
        "AND (SELECT COALESCE(MAX(e.id), 0) FROM work_events e WHERE e.work_item_id = i.id "
        f"AND e.kind IN ({_IDLE_STOP_KINDS_SQL})) > "
        "(SELECT COALESCE(MAX(e.id), 0) FROM work_events e WHERE e.work_item_id = i.id "
        f"AND (e.kind IN ({_DECIDED_KINDS_SQL}) OR (e.kind = 'autocontinue_stopped' "
        "AND json_extract(e.payload, '$.outcome') = 'budget_spent' "
        "AND e.id > (SELECT COALESCE(MAX(b.id), 0) FROM work_events b "
        f"WHERE b.work_item_id = i.id AND b.kind IN {_BUDGET_RESET_KINDS_SQL}))))",
        (cutoff,),
    )
    actions: list[dict] = []
    for row in rows:
        if not agent_running(row["tmux_key"], row["provider"]):
            continue
        transcript_path = resolve_transcript_path(row)
        record_artifacts(row["session_id"], transcript_path)
        outcome = maybe_autocontinue(row["session_id"], transcript_path)
        actions.append({"id": row["item_id"], "action": f"autocontinue_retry:{outcome}"})
    return actions


def sweep_stale_items(now: datetime | None = None) -> list[dict]:
    """Reconcile agent_working items whose hook events have gone quiet.

    A single agent turn longer than STALE_AFTER_MINUTES fires no hooks, so
    updated_at goes stale while the transcript still grows and the board
    shows a live session as failed_stale. The sweep refreshes updated_at
    from the transcript mtime for a session that is still writing, holds a
    session blocked in a tool call until STUCK_AFTER_MINUTES and then hands
    it to the operator, synthesizes the missed Stop for a live-but-idle
    session so the question/done/autocontinue path runs, and marks the item
    failed_stale when the agent process is gone. A run that delivered not one
    agent event never reached an agent, so it is recorded as launch_failed
    rather than stopped, for the reason mark_launch_failed uses that status:
    nothing read that objective, the item covers no work, and
    manager/watchdog.py has to stay free to open the task again. A codex
    rollout is written only between tool calls, so pane activity counts as
    freshness too. A second pass runs the autocontinue decision for a
    needs_you item whose idle-stop hook was dropped before it made one; that
    pass runs on its own shorter window, because a dropped decision is not a
    stale agent and must not wait the staleness window out. A
    third pass fails an agent_working item that has no run at all: the launch
    path writes the item before the run, so a process that dies in that window
    leaves a row the join below can never reach.
    """
    now_dt = now or datetime.now(timezone.utc)
    cutoff = (now_dt - timedelta(minutes=STALE_AFTER_MINUTES)).isoformat()
    stuck_cutoff = (now_dt - timedelta(minutes=STUCK_AFTER_MINUTES)).isoformat()
    missed_cutoff = (now_dt - timedelta(minutes=MISSED_DECISION_AFTER_MINUTES)).isoformat()
    rows = db.query_all(
        "SELECT i.id AS item_id, r.id AS run_id, r.session_id, r.tmux_key, "
        "r.transcript_path, r.provider, r.cwd, r.started_at, r.agent_session_id "
        "FROM work_items i JOIN work_runs r ON r.id = "
        "(SELECT r2.id FROM work_runs r2 WHERE r2.work_item_id = i.id ORDER BY r2.id DESC LIMIT 1) "
        "WHERE i.state = 'agent_working' AND i.updated_at < ?",
        (cutoff,),
    )
    actions: list[dict] = []
    for row in rows:
        row["id"] = row["run_id"]
        transcript_path = resolve_transcript_path(row)
        mtime_iso = ""
        transcript_size = 0
        try:
            stat = os.stat(transcript_path)
            mtime_iso = datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()
            transcript_size = stat.st_size
        except OSError:
            pass
        if row["provider"] != "claude":
            mtime_iso = max(mtime_iso, pane_activity(row["tmux_key"]))
        if mtime_iso > cutoff:
            with db.tx() as c:
                c.execute(
                    "UPDATE work_items SET updated_at = ? WHERE id = ? "
                    "AND state = 'agent_working' AND updated_at < ?",
                    (mtime_iso, row["item_id"], mtime_iso),
                )
            actions.append({"id": row["item_id"], "action": "refreshed"})
            continue
        if not agent_running(row["tmux_key"], row["provider"]):
            started = run_reached_an_agent(row["run_id"])
            reason = ("Agent process gone without a Stop event" if started else
                      "The agent never started; the launch reached no session")
            flipped = 0
            with db.tx() as c:
                flipped = c.execute(
                    "UPDATE work_items SET state = 'failed_stale', "
                    "stop_reason = ?, updated_at = ? WHERE id = ? "
                    "AND state = 'agent_working'",
                    (reason, _now(), row["item_id"]),
                ).rowcount
                if flipped:
                    c.execute("UPDATE work_runs SET status = ? WHERE id = ?",
                              ("stopped" if started else LAUNCH_FAILED_STATUS,
                               row["run_id"]))
                    c.execute(
                        "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                        "VALUES (?, ?, 'stale_failed', '{}', ?)",
                        (row["item_id"], row["run_id"], _now()),
                    )
            if flipped:
                record_artifacts(row["session_id"], transcript_path)
                actions.append({"id": row["item_id"], "action": "failed"})
            continue
        if pending_tool_calls(transcript_path,
                              resume_cursor(row["run_id"], transcript_path)):
            if mtime_iso and mtime_iso > stuck_cutoff:
                with db.tx() as c:
                    c.execute(
                        "UPDATE work_items SET updated_at = ? WHERE id = ? "
                        "AND state = 'agent_working'", (_now(), row["item_id"]),
                    )
                actions.append({"id": row["item_id"], "action": "busy_tool"})
                continue
            reason = (f"A tool call has not returned for {STUCK_AFTER_MINUTES} minutes. "
                      "Open the terminal to see what it is waiting on.")
            flipped = 0
            with db.tx() as c:
                flipped = c.execute(
                    "UPDATE work_items SET state = 'needs_you', stop_reason = ?, "
                    "updated_at = ? WHERE id = ? AND state = 'agent_working'",
                    (reason, _now(), row["item_id"]),
                ).rowcount
                if flipped:
                    c.execute(
                        "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                        "VALUES (?, ?, 'stuck_tool', '{}', ?)",
                        (row["item_id"], row["run_id"], _now()),
                    )
            if flipped:
                actions.append({"id": row["item_id"], "action": "stuck_tool"})
            continue
        payload = {
            "transcript_path": transcript_path,
            "transcript_cursor": transcript_size,
            "reason": f"No hook events for {STALE_AFTER_MINUTES} minutes; Stop synthesized by the stale sweep",
            "last_assistant_message": last_assistant_text(transcript_path)[:300],
        }
        record_event(row["session_id"], "Stop", payload)
        record_artifacts(row["session_id"], transcript_path)
        record_progress(row["session_id"], transcript_path)
        outcome = maybe_autocontinue(row["session_id"], transcript_path)
        actions.append({"id": row["item_id"], "action": f"stop_synthesized:{outcome}"})
    actions.extend(fail_runless_items(cutoff))
    actions.extend(revive_resumed_runs())
    actions.extend(retry_missed_autocontinues(missed_cutoff))
    return actions


_BUDGET_RESET_KINDS_SQL = "('operator_reply', 'operator_reopen')"


def _budget_clock(c, run) -> str:
    """When the wall-clock budget of a run started counting.

    The budget counts from the start of the run. An operator reply or a reopen
    is new work, and the time the run sat waiting for it is not agent time, so
    either one starts the budget again, the way a reply resets the
    continuation budget."""
    row = c.execute(
        "SELECT MAX(created_at) AS at FROM work_events WHERE work_item_id = ? "
        f"AND kind IN {_BUDGET_RESET_KINDS_SQL} AND created_at > ?",
        (run["work_item_id"], run["started_at"])).fetchone()
    return max(run["started_at"], (row["at"] if row else None) or "")


def _budget_event_since(c, run, kind: str, since: str) -> bool:
    return c.execute(
        "SELECT 1 FROM work_events WHERE work_run_id = ? AND kind = ? AND created_at >= ?",
        (run["id"], kind, since)).fetchone() is not None


_BUDGET_OPEN_KINDS = ("SessionStart", "UserPromptSubmit", "auto_continued", "ci_wait_done",
                      "operator_reply", "operator_reopen", "run_resumed", "bg_wait_nudged")
_BUDGET_CLOSE_KINDS = ("Stop", "Notification", "SessionEnd")


def _budget_minutes(c, run, clock: str, now: datetime | None = None) -> int:
    """The minutes the agent spent in its turns since the budget clock started.

    A turn opens with SessionStart or UserPromptSubmit, or with an event the
    board writes when it sends the agent back to work. It closes with Stop,
    SessionEnd or the idle Notification, which Claude Code fires instead of
    Stop when a turn dies on an API error. A codex agent reports no prompt,
    and an answer typed in its terminal writes no event, so a Stop that
    arrives with no turn open counts the time since the last close. The time
    between a closed turn and the next one is a wait on CI, on a background
    task or on the operator, and no agent works in it. Work item 328 ended a
    turn on a background wait that never finished, sat 7.5 hours in
    waiting_external, and on resume the board counted 562 minutes and stopped
    a run whose turns had used 40. The clock itself opens a turn,
    because a run starts working and a reply starts a new turn."""
    now_dt = now or datetime.now(timezone.utc)
    kinds = _BUDGET_OPEN_KINDS + _BUDGET_CLOSE_KINDS
    rows = c.execute(
        "SELECT kind, payload, created_at FROM work_events WHERE work_run_id = ? "
        f"AND created_at > ? AND kind IN ({', '.join('?' * len(kinds))}) ORDER BY id",
        (run["id"], clock, *kinds)).fetchall()
    opened: datetime | None = datetime.fromisoformat(clock)
    closed = opened
    seconds = 0.0
    for row in rows:
        at = datetime.fromisoformat(row["created_at"])
        if row["kind"] == "Notification":
            try:
                payload = json.loads(row["payload"] or "{}")
            except ValueError:
                payload = {}
            if not is_idle_stop(row["kind"], payload):
                continue
        if row["kind"] in _BUDGET_CLOSE_KINDS:
            if opened is None and row["kind"] == "Stop":
                opened = closed
            if opened is not None:
                seconds += max(0.0, (at - opened).total_seconds())
            opened, closed = None, at
        elif opened is None:
            opened = at
    if opened is not None:
        seconds += max(0.0, (now_dt - opened).total_seconds())
    return int(seconds // 60)


def sweep_run_budgets(now: datetime | None = None) -> list[dict]:
    """Hold every working run to its wall-clock budget.

    A few long runs used most of the agent time: since 2026-09-17, 15 of 290
    runs ran past four hours and used 77 % of it, while the median run took
    ten minutes. At RUN_CHECK_IN_MINUTES, the p90 run length, the agent is
    asked to report what remains and to cut scope when the rest does not fit.
    At RUN_BUDGET_MINUTES it is told to ship what works and stop, and
    maybe_autocontinue stops continuing the run. Each message goes once per
    budget, and an operator reply or a reopen starts a new budget. The event
    is written after the send, so a send that fails is tried again on the
    next scan, and it carries the time of the check, so an operator reply
    that lands during the send still starts a clean budget. A turn that ends past the budget before this sweep reaches it
    gets the stop message from maybe_autocontinue instead."""
    now_dt = now or datetime.now(timezone.utc)
    rows = db.query_all(
        "SELECT i.id AS work_item_id, r.id, r.tmux_key, r.started_at "
        "FROM work_items i JOIN work_runs r ON r.id = "
        "(SELECT r2.id FROM work_runs r2 WHERE r2.work_item_id = i.id ORDER BY r2.id DESC LIMIT 1) "
        "WHERE i.state = 'agent_working'")
    actions: list[dict] = []
    for run in rows:
        stamp = _now()
        with db.tx() as c:
            current = c.execute("SELECT state FROM work_items WHERE id = ?",
                                (run["work_item_id"],)).fetchone()
            if not current or current["state"] != "agent_working":
                continue
            clock = _budget_clock(c, run)
            minutes = _budget_minutes(c, run, clock, now_dt)
            if minutes >= RUN_BUDGET_MINUTES:
                kind, prompt = "budget_spent", BUDGET_SPENT_PROMPT
            elif minutes >= RUN_CHECK_IN_MINUTES:
                kind, prompt = "budget_check_in", CHECK_IN_PROMPT
            else:
                continue
            if _budget_event_since(c, run, kind, clock):
                continue
        if not tmux_send(run["tmux_key"], prompt):
            log.emit("work_budget_send_failed",
                     f"work item {run['work_item_id']}: the {kind} message did not "
                     "reach the agent pane; the next scan tries again")
            continue
        with db.tx() as c:
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (run["work_item_id"], run["id"], kind,
                 db.dump_json({"minutes": minutes}), stamp))
        actions.append({"id": run["work_item_id"], "action": kind, "minutes": minutes})
    return actions


def sweep_background_waits(now: datetime | None = None) -> list[dict]:
    """Wake an agent whose wait on a background task outlived its snooze.

    A turn that ends on a background task parks the item in waiting_external
    until the task notification wakes the agent. A task that never reports
    held the item there for good: on 2026-10-31 a deepseek wait loop matched
    its own pgrep and kept work 328 idle for seven and a half hours, and the
    board showed the expired snooze to the operator as needs_you with nothing
    to answer. This asks the agent to check its pending tasks instead. A run
    past its wall-clock budget, or one whose agent process is gone, is left
    for the operator. The event is written after the send, so a send that
    fails is tried again on the next scan."""
    now_dt = now or datetime.now(timezone.utc)
    rows = db.query_all(
        "SELECT i.id AS work_item_id, i.updated_at, r.id, r.session_id, r.tmux_key, "
        "r.provider, r.started_at, r.transcript_path, r.cwd, r.agent_session_id "
        "FROM work_items i JOIN work_runs r ON r.id = "
        "(SELECT r2.id FROM work_runs r2 WHERE r2.work_item_id = i.id ORDER BY r2.id DESC LIMIT 1) "
        "WHERE i.state = 'waiting_external' AND i.snoozed_until IS NOT NULL "
        "AND i.snoozed_until <= ? AND i.stop_reason LIKE ?",
        (now_dt.isoformat(), BG_WAIT_REASON + "%"))
    actions: list[dict] = []
    for run in rows:
        with db.tx() as c:
            if _budget_minutes(c, run, _budget_clock(c, run), now_dt) >= RUN_BUDGET_MINUTES:
                continue
        if not agent_running(run["tmux_key"], run["provider"]):
            continue
        tasks = sorted(pending_background_tasks(
            resolve_transcript_path(run), agent_process_started_at(run["session_id"])))
        minutes = int((now_dt - datetime.fromisoformat(run["updated_at"])).total_seconds() // 60)
        current = db.query_one("SELECT state, snoozed_until FROM work_items WHERE id = ?",
                               (run["work_item_id"],))
        if not current or current["state"] != "waiting_external" \
                or not current["snoozed_until"] or current["snoozed_until"] > now_dt.isoformat():
            continue
        if not tmux_send(run["tmux_key"], BG_WAIT_NUDGE_PROMPT.format(
                minutes=minutes, tasks=", ".join(tasks) or "none found in the transcript")):
            log.emit("work_bg_wait_send_failed",
                     f"work item {run['work_item_id']}: the background-wait check did not "
                     "reach the agent pane; the next scan tries again")
            continue
        stamp = _now()
        with db.tx() as c:
            resumed = c.execute(
                "UPDATE work_items SET state = 'agent_working', snoozed_until = NULL, "
                "stop_reason = '', updated_at = ? WHERE id = ? AND state = 'waiting_external'",
                (stamp, run["work_item_id"])).rowcount
            if resumed:
                c.execute("UPDATE work_runs SET status = 'running' WHERE id = ?", (run["id"],))
            c.execute(
                "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                "VALUES (?, ?, 'bg_wait_nudged', ?, ?)",
                (run["work_item_id"], run["id"],
                 db.dump_json({"minutes": minutes, "tasks": tasks}), stamp))
        actions.append({"id": run["work_item_id"], "minutes": minutes, "tasks": tasks})
    return actions


def fail_runless_items(cutoff: str) -> list[dict]:
    """Fail an agent_working item that never got a run.

    launch() and launch_proposed() both write the work item, then the run. A
    kill between the two, or an artifact failure that raises there, leaves an
    item claiming an agent is working with nothing behind it. Every other
    sweep pass joins work_runs, so none of them can see it, and the operator
    is left with a task that never moves. Only rows older than the staleness
    cutoff are touched, so a launch still in progress is not caught."""
    rows = db.query_all(
        "SELECT id FROM work_items WHERE state = 'agent_working' AND updated_at < ?"
        " AND NOT EXISTS(SELECT 1 FROM work_runs r WHERE r.work_item_id = work_items.id)",
        (cutoff,))
    actions = []
    for row in rows:
        now = _now()
        with db.tx() as c:
            flipped = c.execute(
                "UPDATE work_items SET state = 'failed_stale', "
                "stop_reason = 'The launch never started a session', "
                "updated_at = ? WHERE id = ? AND state = 'agent_working'",
                (now, row["id"])).rowcount
            if flipped:
                c.execute(
                    "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
                    "VALUES (?, 'stale_failed', '{}', ?)", (row["id"], now))
        if flipped:
            actions.append({"id": row["id"], "action": "failed_without_run"})
    return actions


def revive_resumed_runs() -> list[dict]:
    """Return a failed_stale item to agent_working when its agent came back.

    The sweep marks an item failed_stale when the agent process is gone. The
    operator usually restarts the agent in the same pane — `codex resume`
    picks the same rollout back up — and from then on the board shows a dead
    item while the terminal works. A live agent in the pane plus a transcript
    written after the failure is proof this run resumed, so the item goes
    back to agent_working and the stale sweep owns it again."""
    rows = db.query_all(
        "SELECT i.id AS item_id, i.updated_at, r.id AS run_id, r.session_id, r.tmux_key, "
        "r.transcript_path, r.provider, r.cwd, r.started_at, r.agent_session_id "
        "FROM work_items i JOIN work_runs r ON r.id = "
        "(SELECT r2.id FROM work_runs r2 WHERE r2.work_item_id = i.id ORDER BY r2.id DESC LIMIT 1) "
        "WHERE i.state = 'failed_stale' AND r.status = 'stopped'"
    )
    actions: list[dict] = []
    for row in rows:
        row["id"] = row["run_id"]
        try:
            stat = os.stat(resolve_transcript_path(row))
        except OSError:
            continue
        mtime_iso = datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat()
        if mtime_iso <= row["updated_at"]:
            continue
        if not agent_running(row["tmux_key"], row["provider"]):
            continue
        revived = 0
        with db.tx() as c:
            revived = c.execute(
                "UPDATE work_items SET state = 'agent_working', stop_reason = '', "
                "updated_at = ? WHERE id = ? AND state = 'failed_stale'",
                (mtime_iso, row["item_id"]),
            ).rowcount
            if revived:
                c.execute("UPDATE work_runs SET status = 'running' WHERE id = ?",
                          (row["run_id"],))
                c.execute(
                    "INSERT INTO work_events(work_item_id, work_run_id, kind, payload, created_at) "
                    "VALUES (?, ?, 'run_resumed', '{}', ?)",
                    (row["item_id"], row["run_id"], _now()),
                )
        if revived:
            actions.append({"id": row["item_id"], "action": "revived"})
    return actions


def grouped_items(now: datetime | None = None, q: str = "",
                  projects: str = "", archived: bool = False) -> dict[str, list[dict]]:
    """Group the work items for one board view.

    A task frshty opened by itself lands in proposed. No agent has read it
    yet: the operator approves it to start one, or declines it, which files
    it in the archive without ever running.

    A declined proposal lands in canceled, not in done. Nothing was
    delivered: no agent ever read it, so filing it with the completed work
    made a task the operator turned down read as a task frshty finished.

    A task the agent reported done lands in needs_ack, not in done. The
    operator acknowledges it, which completes it and files it in the archive
    in one step. The operator clicked ack and then archive on the same task
    about 250 times in two months, and the second click carried no decision.
    Archive does the same on a needs_ack task. An unacknowledged task is never
    archived, so it never reaches the archive view.

    A task the operator canceled lands in its own canceled group, not in
    done. It was stopped, not finished, so mixing it into the completed work
    would overstate what the board delivered. A cancel archives the task in
    the same step, so the canceled group is empty on the board and the
    archive view holds it. A canceled task needs no second decision from the
    operator: the cancel already said the work must not continue. Unarchive
    is refused on it for the same reason, so the one way back is reopen,
    which makes the task live again rather than parking a stopped task on
    the board. A declined proposal and a withdrawn one are canceled for the
    same reason.

    A completed task stays in the done group until the operator archives it.
    Archiving is the only way it leaves, so the board and the archive split
    the completed tasks between them and none of them becomes unreachable.
    The archive view holds archived tasks only, so a running task never
    appears in it.

    A search reads the whole task history, so a search on the board also
    returns the archived tasks. Without them a completed task becomes
    unfindable the moment it is archived.

    A search leaves out a proposal that was declined or withdrawn before any
    agent read it, on the board and in the archive. No work was done on it, so
    it only buries the tasks that ran. The archive still lists it when no
    search text is set. A proposal the operator approved and then canceled is
    a task that was started, so a search returns it.

    `projects` filters on the projects a launch recorded in the item
    contexts. A task matches when it carries any one of them, so picking two
    projects widens the board rather than narrowing it to their overlap.

    Every row carries the newest PROGRESS line its agent printed. The line
    comes from the progress events, not from current_checkpoint, because a
    run that reports itself done overwrites current_checkpoint with the tail
    of its last message and would hide the progress line.

    A task the operator snoozed carries board_snoozed while its snooze runs.
    The snooze keeps the task in its own group: the board hides it until the
    snooze ends, and shows it in that group when the operator asks for the
    snoozed tasks."""
    now = now or datetime.now(timezone.utc)
    stale_cutoff = (now - timedelta(minutes=STALE_AFTER_MINUTES)).isoformat()
    now_iso = now.isoformat()
    q = (q or "").strip().lower()
    wanted_projects = {p.strip().lower() for p in (projects or "").split(",") if p.strip()}
    rows = db.query_all(
        "SELECT i.*, "
        "(SELECT session_id FROM work_runs r WHERE r.work_item_id = i.id ORDER BY r.id DESC LIMIT 1) AS last_session_id, "
        "(SELECT tmux_key FROM work_runs r WHERE r.work_item_id = i.id ORDER BY r.id DESC LIMIT 1) AS last_tmux_key, "
        "(SELECT provider FROM work_runs r WHERE r.work_item_id = i.id ORDER BY r.id DESC LIMIT 1) AS last_provider, "
        "(SELECT payload FROM work_events e WHERE e.work_item_id = i.id "
        "AND e.kind = 'progress' ORDER BY e.id DESC LIMIT 1) AS latest_progress_payload, "
        "(SELECT created_at FROM work_events e WHERE e.work_item_id = i.id "
        "AND e.kind IN ('operator_done', 'operator_ack', 'self_reported_done') "
        "ORDER BY e.id DESC LIMIT 1) AS completed_at, "
        f"EXISTS(SELECT 1 FROM work_events e WHERE e.work_item_id = i.id "
        f"AND e.kind IN {_ACK_EVENT_KINDS_SQL}) AS operator_confirmed "
        "FROM work_items i ORDER BY i.priority DESC, i.created_at DESC"
    )

    def keep_closed(row: dict) -> bool:
        if archived:
            return True
        return bool(q) or not row["archived_at"]

    groups: dict[str, list[dict]] = {g: [] for g in GROUPS}
    for row in rows:
        if q and q not in (row["objective"] or "").lower():
            continue
        if q and row["scope"] == "proposal" and row["state"] == CANCELED_STATE \
                and row["stop_reason"] != CANCELED_REASON:
            continue
        if wanted_projects and wanted_projects.isdisjoint(
                label.strip().lower() for label in (row["contexts"] or "").split(",")):
            continue
        if archived and not row["archived_at"]:
            continue
        row["latest_progress"] = db.load_json(row, "latest_progress_payload").get("text") or ""
        row.pop("latest_progress_payload", None)
        row["board_snoozed"] = row["state"] not in ("done", CANCELED_STATE) \
            and bool(row["board_snoozed_until"]) \
            and datetime.fromisoformat(row["board_snoozed_until"]) > now
        state = row["state"]
        if state == "needs_ack":
            groups["needs_ack"].append(row)
            continue
        if state == "done":
            if keep_closed(row):
                groups["done"].append(row)
            continue
        if state == CANCELED_STATE:
            if keep_closed(row):
                groups[CANCELED_STATE].append(row)
            continue
        if state == "waiting_external" and row["snoozed_until"] and row["snoozed_until"] <= now_iso:
            row["state"] = "needs_you"
            groups["needs_you"].append(row)
            continue
        if state == "agent_working" and row["updated_at"] < stale_cutoff:
            groups["failed_stale"].append(row)
            continue
        groups[state].append(row)
    # A debrief can update a completed item later, so use the actual
    # completion event rather than the board-wide priority/creation ordering.
    # Legacy done rows without an event fall back to their last update.
    groups["done"].sort(
        key=lambda row: (row["completed_at"] or row["updated_at"], row["id"]),
        reverse=True,
    )
    return groups


THREAD_TITLE_CHARS = 60
NON_PROJECT_CONTEXTS = ("slack_int",)


def _thread_components() -> list[list[dict]]:
    """Group work items into threads by their follow-up chain.

    A thread is a connected component of the source_item_id graph. No separate
    table is needed: a follow-up already records which item it continues, and a
    chain of continued work is exactly the effort a thread names."""
    rows = db.query_all(
        "SELECT id, objective, state, source_item_id, contexts, updated_at, created_at "
        "FROM work_items ORDER BY id")
    parent = {row["id"]: row["id"] for row in rows}

    def find(item_id: int) -> int:
        while parent[item_id] != item_id:
            parent[item_id] = parent[parent[item_id]]
            item_id = parent[item_id]
        return item_id

    for row in rows:
        source = row["source_item_id"]
        if source in parent:
            a, b = find(row["id"]), find(source)
            if a != b:
                parent[max(a, b)] = min(a, b)

    components: dict[int, list[dict]] = {}
    for row in rows:
        components.setdefault(find(row["id"]), []).append(row)
    return [members for members in components.values() if len(members) > 1]


def _thread_title(objective: str) -> str:
    text = " ".join((objective or "").split())
    if len(text) <= THREAD_TITLE_CHARS:
        return text
    cut = text[:THREAD_TITLE_CHARS].rsplit(" ", 1)[0] or text[:THREAD_TITLE_CHARS]
    return cut + "…"


def thread_projects(members: list[dict]) -> list[str]:
    """Name the projects a thread touches.

    A launch records the picked projects in the item contexts, so the contexts
    of the member tasks are the project context the list has to show. slack_int
    is a capability the launcher adds to the same field, not a project."""
    projects: list[str] = []
    for member in members:
        for label in (member["contexts"] or "").split(","):
            label = label.strip()
            if label and label not in NON_PROJECT_CONTEXTS and label not in projects:
                projects.append(label)
    return projects


def archive_completed() -> int:
    """Archive every completed task the board still shows, and count them.

    The board keeps a completed task until it is archived, so the first use of
    the archive faces a long list. One call clears that list, and Unarchive
    still brings any single task back. A task waiting to be acknowledged is
    not completed yet, so this call leaves it on the board."""
    now = _now()
    with db.tx() as c:
        return c.execute(
            "UPDATE work_items SET archived_at = ? WHERE state = 'done' AND archived_at IS NULL",
            (now,)).rowcount


AUTO_ARCHIVE_AFTER_HOURS = 24
_NOISY_EVENT_KINDS_SQL = "('question_asked', 'question_detected', 'stale_failed')"


def auto_archive_quiet_items(now: datetime | None = None) -> list[int]:
    """Complete and file a reported task that asked the operator nothing.

    460 operator clicks answered 455 tasks, and 177 tasks the agent reported
    done were never acknowledged at all: the acknowledgement carries no
    decision, so it is bookkeeping. A task qualifies when the agent reported
    it done, it asked no question, no gate denied it, and a day has passed
    since its newest report. The newest one is what counts: a task completed
    two days ago, reopened, and completed again a minute ago carries a result
    nobody has read, and the old report must not file it. A task that asked
    something,
    or that a gate stopped, keeps waiting for a real read. Reopen is the undo,
    and it already exists."""
    now = now or datetime.now(timezone.utc)
    cutoff = (now - timedelta(hours=AUTO_ARCHIVE_AFTER_HOURS)).isoformat()
    rows = db.query_all(
        "SELECT i.id FROM work_items i WHERE i.state = 'needs_ack' "
        "AND i.archived_at IS NULL "
        "AND (SELECT MAX(e.created_at) FROM work_events e "
        "WHERE e.work_item_id = i.id AND e.kind = 'self_reported_done') <= ? "
        f"AND NOT EXISTS(SELECT 1 FROM work_events e WHERE e.work_item_id = i.id "
        f"AND e.kind IN {_NOISY_EVENT_KINDS_SQL}) "
        "AND NOT EXISTS(SELECT 1 FROM work_events e WHERE e.work_item_id = i.id "
        "AND e.kind IN ('push_gate', 'commit_gate') "
        "AND json_extract(e.payload, '$.verdict') = 'fail')",
        (cutoff,))
    archived: list[int] = []
    stamp = _now()
    for row in rows:
        with db.tx() as c:
            moved = c.execute(
                "UPDATE work_items SET state = 'done', stop_reason = '', "
                "pending_question = '', archived_at = ?, updated_at = ? "
                "WHERE id = ? AND state = 'needs_ack' AND archived_at IS NULL",
                (stamp, stamp, row["id"])).rowcount
            if moved:
                c.execute(
                    "INSERT INTO work_events(work_item_id, kind, payload, created_at) "
                    "VALUES (?, 'auto_archived', ?, ?)",
                    (row["id"], db.dump_json({"after_hours": AUTO_ARCHIVE_AFTER_HOURS}),
                     stamp))
        if moved:
            archived.append(row["id"])
    return archived


def archive_thread(root_id: int) -> dict:
    """Archive every completed task in one thread, and count them.

    A finished thread leaves one completed task per member on the board, and
    the board keeps each one until it is archived. One call clears the whole
    thread, and Unarchive still brings any single task back. A task waiting to
    be acknowledged is not completed yet, so this call leaves it on the board.
    archive_completed follows the same rule."""
    members = next((m for m in _thread_components() if m[0]["id"] == root_id), None)
    if members is None:
        return {"error": f"unknown thread: {root_id}"}
    ids = [member["id"] for member in members]
    marks = ",".join("?" * len(ids))
    now = _now()
    with db.tx() as c:
        archived = c.execute(
            f"UPDATE work_items SET archived_at = ? WHERE id IN ({marks}) "
            "AND state = 'done' AND archived_at IS NULL", (now, *ids)).rowcount
    return {"root_id": root_id, "archived": archived}


def attention_count(now: datetime | None = None) -> int:
    """Count the tasks that wait on the operator: proposed, needs_ack, needs_you.

    grouped_items promotes a waiting_external item back to needs_you once its
    snooze expires, so the rail badge has to apply the same rule or it will
    disagree with the board it links to. A task the agent reported done also
    waits on the operator, so the badge counts it too, and so does a proposal
    frshty opened by itself: nothing happens on it until the operator approves
    it."""
    now = now or datetime.now(timezone.utc)
    row = db.query_one(
        "SELECT COUNT(*) AS n FROM work_items WHERE "
        "(state IN ('proposed', 'needs_ack', 'needs_you') "
        "OR (state = 'waiting_external' AND snoozed_until IS NOT NULL AND snoozed_until <= ?)) "
        "AND (board_snoozed_until IS NULL OR board_snoozed_until <= ?)",
        (now.isoformat(), now.isoformat()))
    return row["n"] if row else 0


def thread_map() -> dict[int, dict]:
    """Map every threaded item id to the thread it belongs to."""
    mapping: dict[int, dict] = {}
    for members in _thread_components():
        root = members[0]
        thread = {"root_id": root["id"], "title": _thread_title(root["objective"])}
        for member in members:
            mapping[member["id"]] = thread
    return mapping


def threads(now: datetime | None = None) -> list[dict]:
    now = now or datetime.now(timezone.utc)
    stale_cutoff = (now - timedelta(minutes=STALE_AFTER_MINUTES)).isoformat()
    artifact_counts = {
        row["work_item_id"]: row["n"] for row in db.query_all(
            "SELECT work_item_id, COUNT(*) AS n FROM work_artifacts GROUP BY work_item_id")}
    providers_by_item: dict[int, list[str]] = {}
    for row in db.query_all(
            "SELECT DISTINCT work_item_id, provider FROM work_runs ORDER BY provider"):
        providers_by_item.setdefault(row["work_item_id"], []).append(row["provider"])

    out = []
    for members in _thread_components():
        root = members[0]
        tasks = []
        providers: list[str] = []
        for member in members:
            state = member["state"]
            if state == "agent_working" and member["updated_at"] < stale_cutoff:
                state = "failed_stale"
            tasks.append({"id": member["id"], "objective": member["objective"],
                          "state": state, "updated_at": member["updated_at"]})
            for provider in providers_by_item.get(member["id"], []):
                if provider not in providers:
                    providers.append(provider)
        counts: dict[str, int] = {}
        for task in tasks:
            counts[task["state"]] = counts.get(task["state"], 0) + 1
        out.append({
            "root_id": root["id"],
            "title": _thread_title(root["objective"]),
            "objective": root["objective"],
            "tasks": tasks,
            "task_count": len(tasks),
            "counts": counts,
            "artifact_count": sum(artifact_counts.get(t["id"], 0) for t in tasks),
            "projects": thread_projects(members),
            "providers": providers,
            "updated_at": max(t["updated_at"] for t in tasks),
        })
    out.sort(key=lambda thread: (thread["updated_at"], thread["root_id"]), reverse=True)
    return out


def thread_detail(root_id: int, now: datetime | None = None) -> dict:
    """The roll-up one thread page needs: its member tasks oldest first, the
    artifacts they produced, and the newest finished task a new member can
    follow. A task waiting to be acknowledged is finished work, so a new
    member can follow it before the operator acknowledges it.

    A thread has no row of its own, so its title, objective and summary all
    come from its members. The summary is the newest member summary rather
    than a stored field, because that is the latest synthesized state."""
    now = now or datetime.now(timezone.utc)
    stale_cutoff = (now - timedelta(minutes=STALE_AFTER_MINUTES)).isoformat()
    now_iso = now.isoformat()
    members = next((m for m in _thread_components() if m[0]["id"] == root_id), None)
    if members is None:
        return {"error": f"unknown thread: {root_id}"}
    ids = [member["id"] for member in members]
    marks = ",".join("?" * len(ids))
    rows = db.query_all(
        "SELECT i.*, "
        "(SELECT tmux_key FROM work_runs r WHERE r.work_item_id = i.id ORDER BY r.id DESC LIMIT 1) AS last_tmux_key, "
        "(SELECT provider FROM work_runs r WHERE r.work_item_id = i.id ORDER BY r.id DESC LIMIT 1) AS last_provider, "
        f"EXISTS(SELECT 1 FROM work_events e WHERE e.work_item_id = i.id "
        f"AND e.kind IN {_ACK_EVENT_KINDS_SQL}) AS operator_confirmed "
        f"FROM work_items i WHERE i.id IN ({marks}) ORDER BY i.id", tuple(ids))
    artifacts = db.query_all(
        "SELECT id, work_item_id, path, note, created_at FROM work_artifacts "
        f"WHERE work_item_id IN ({marks}) ORDER BY work_item_id, id", tuple(ids))
    artifact_counts: dict[int, int] = {}
    for artifact in artifacts:
        artifact_counts[artifact["work_item_id"]] = artifact_counts.get(
            artifact["work_item_id"], 0) + 1

    tasks = []
    providers: list[str] = []
    for row in rows:
        state = row["state"]
        if state == "waiting_external" and row["snoozed_until"] and row["snoozed_until"] <= now_iso:
            state = "needs_you"
        elif state == "agent_working" and row["updated_at"] < stale_cutoff:
            state = "failed_stale"
        row["state"] = state
        row["artifact_count"] = artifact_counts.get(row["id"], 0)
        tasks.append(row)
        if row["last_provider"] and row["last_provider"] not in providers:
            providers.append(row["last_provider"])

    counts: dict[str, int] = {}
    for task in tasks:
        counts[task["state"]] = counts.get(task["state"], 0) + 1
    done_ids = [task["id"] for task in tasks if task["state"] == "done"]
    finished_ids = [task["id"] for task in tasks if task["state"] in FINISHED_STATES]
    summarised = [task for task in tasks if (task["summary"] or "").strip()]
    return {
        "root_id": root_id,
        "title": _thread_title(members[0]["objective"]),
        "objective": members[0]["objective"],
        "status": "complete" if len(done_ids) == len(tasks) else "active",
        "tasks": tasks,
        "task_count": len(tasks),
        "counts": counts,
        "done_count": len(done_ids),
        "needs_you": counts.get("needs_you", 0),
        "artifacts": artifacts,
        "artifact_count": len(artifacts),
        "providers": providers,
        "created_at": min(task["created_at"] for task in tasks),
        "updated_at": max(task["updated_at"] for task in tasks),
        "summary": (summarised[-1]["summary"] or "").strip() if summarised else "",
        "summary_from": summarised[-1]["id"] if summarised else None,
        "continue_from": finished_ids[-1] if finished_ids else None,
    }
