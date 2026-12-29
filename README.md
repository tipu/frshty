# frshty (فرشتہ)

**/fəˈrɪʃ.tə/** — a self-hosted workspace that runs coding agents and asks for you only when a decision is yours.

frshty has three main parts:

- **[Tasks](#tasks)** (`/tasks`): you write an outcome, an agent works on it, and the board shows what needs you.
- **[The ticket pipeline](#the-ticket-pipeline)** (`/tickets`): a ticket assigned to you in Jira or Linear becomes a planned, tested and reviewed pull request.
- **[Slack](#slack)** (`/slack`): messages for you are triaged, and a thread that asks you for work becomes a proposed task.

The parts connect. A Slack request opens a proposal on `/tasks`. A task that names a ticket key links to that ticket, and the ticket page lists its tasks.

```text
 Slack thread ──> proposal ──(you approve)──┐
                                            ├──> /tasks: agent run ──> your acknowledgement
 you write an outcome ──────────────────────┘

 Jira / Linear ──> /tickets: plan ─> review ─> test ─> prove ─> PR ─> merge ─> validate
```

This is not a product for sale. It is a single-operator tool, published so you can fork it and point it at your own work.

## Tasks

`/tasks` is one board over all your work, including projects that have no ticket system. A task is an outcome, not a terminal tab. The agent session under it can stop, resume or be replaced, and the task stays.

**Start one.** Describe the outcome you want, pick the projects it touches, and press Enter. You can paste images, choose Claude or Codex, and point the agent at the Slack archive. The agent runs in its own tmux session, which you can open at `/tasks/{id}/terminal`. When the task selects a project with one repository, frshty creates a git worktree and a branch for it.

**Read the board from the top.** The groups that wait on you come first:

| Group | Meaning |
|---|---|
| Needs you | The agent asked a question or needs input. Answer it on the card |
| Needs acknowledgement | The agent reported the task done. Read the result and acknowledge it |
| Proposed | frshty suggests this task. Nothing runs until you approve it |
| Failed or stale | The agent stopped, or sent no update for 30 minutes |
| Agent working | A run is in progress. The card shows its newest progress line |
| Waiting external | The task waits for something else, such as the checks of a pull request |
| Canceled, Done | Closed work, until you archive it |

**Let it run.** When an agent stops before the outcome is met, the board tells it to continue, up to 5 times. A run has a budget of 4 hours. Your reply resets both limits. An agent that waits for pull request checks is parked, then resumed with the result.

**Get the result.** The task page holds the summary, the events, and the artifacts the agent produced, such as reports, screenshots and videos. A finished task also gets a debrief with up to three follow-up drafts. A follow-up continues the work with the context of the first task, and `/threads` groups each chain of follow-ups.

**Keep it safe.** Gates check what an agent does:

- An edit or a commit in a project's shared checkout is refused, and the agent is sent to a worktree. You can opt a task out.
- A push runs lint and tests first, and a failure blocks it. Tests that already fail at the merge base do not block it.
- A pull request merge is refused unless the project sets `[pr] auto_merge = true` or you ask for the merge.
- `[features] correspondence = false` stops every task from sending a chat message, an email or a comment to a person.

## The ticket pipeline

Turn on `tickets`, and frshty scans Jira or Linear for tickets assigned to you. Each new ticket gets a branch, a worktree and a docs folder. A classifier then routes it: code goes through the pipeline, research produces a written answer, and an unclear ticket waits for you to classify it.

| Stage | What happens | What you can read |
|---|---|---|
| Approval (optional) | The ticket waits for you to approve or reject it | The ticket |
| Planning | Claude, Codex and `agy` each write a plan from the same prompt. Claude merges the plans and implements the result | `technical-plan.md`, `change-manifest.md` |
| Reviewing | The diff is reviewed. Findings are fixed and reviewed again until the verdict is PASS | `tri-review.md` |
| Testing | Tests are planned, written and run. A failing run is fixed and run again, up to 3 runs | `test-plan.md`, `test-runs.md` |
| Scope review (optional) | Up to four models vote: does every change belong to this ticket? A tie fails | `scope-review.md` |
| Proving | The agent proves the change works, as your `PROOF.md` describes | `proof.md` |
| PR ready | frshty opens the pull request, or waits for you to press Submit PR | The PR title and description |
| In review | frshty watches CI, fixes failures, syncs the base and handles comments | CI state and comments |
| Merged, validation | Acceptance criteria are replayed in a browser against your live URL, when you set one | The validation result |

**Every build stage leaves evidence.** A stage that does not produce its document fails. It does not report success.

**One ticket builds at a time.** One ticket per instance holds the repositories while it is planned, reviewed, tested and proved. The next ticket starts when it moves on. With `auto_merge = true`, the ticket holds them until its pull request merges.

**Comments are sorted.** On a ticket's pull request, frshty fixes the comments that ask for a code change in one batch. It drafts a reply to a comment that needs an answer, and the draft waits for you.

**It stops when it should.** Automatic fix loops have a fixed limit. A ticket that reaches one, or that fails in a way frshty cannot repair, stays in `tests_failed`, `pr_failed` or `blocked` until the problem clears or you act.

`/tickets` shows every ticket by stage. `/tickets/{key}` shows the documents, the timeline, the diff, the comments and an embedded terminal. From there you can add a note to plan again, restart a stage, redo the proof, open the PR, merge, or ignore the ticket.

Two files in the workspace root guide the pipeline. `TESTING.md` tells it how to test. `PROOF.md` tells it how to prove a change. Without `PROOF.md`, a ticket skips the proving stage.

```toml
[job]
ticket_system = "linear"     # or "jira"

[features]
tickets = true
scope_review = true          # optional

[pr]
auto_pr = true               # open the PR without asking
auto_merge = false           # true merges when CI passes and nothing holds the PR

[ticket_approval]
required = true              # optional: approve each ticket before it starts
```

## Slack

Turn on `slack`, and frshty reads a local capture of your workspace. It does three things.

**Triage.** `/slack` lists the recent messages that need you: mentions, direct messages and thread replies that ask for something. A model decides whether each mention needs a reply or a reaction, drops the ones that need neither, and suggests an answer. You edit the reply and send it. The page also shows a short digest of each channel.

**Proposed tasks.** frshty reads whole threads, not single messages, because a request seldom fits in one message. With `propose_tasks = true`:

1. A conversation in a channel you take part in goes quiet for 5 minutes.
2. A model reads it and decides whether somebody asks you for concrete work.
3. If so, a task opens in the Proposed group on `/tasks`, with the thread as evidence.
4. You approve it, edit the objective first, or decline it.

At most 3 proposals wait for you at once. A declined thread stays closed until somebody else writes in it again.

**A Slack client.** `/slack/app` is a Slack client in the browser, for each workspace the instance names. The server holds the Slack session, so the browser never sees a token.

The scan never sends a message. These two pages send one only when you do.

Slack needs [slack-proxy-tools](https://github.com/tipu/slack-proxy-tools) checked out and running, because it writes the capture frshty reads.

```toml
[features]
slack = true

[slack]
workspace = "myworkspace"        # must match the capture directory name
raw_path = "/path/to/slack_int/messages/myworkspace/messages.jsonl"
user_id = "UXXXXXXX"             # your Slack id
propose_tasks = true
```

When `filtered.jsonl`, the low noise log, exists beside `raw_path`, frshty reads that file instead. Set `user_id`: the filtered log does not say who you are, and without an id frshty sees no mention and no direct message. To read several workspaces, list each one under `[[slack.workspaces]]`. `config/example.toml` documents every limit.

## Quick start

Requires Python 3.12+, tmux and [uv](https://github.com/astral-sh/uv).

```
uv sync
cp config/example.toml config/local.toml    # edit with your values
FRSHTY_BOARD_INSTANCE=myproject uv run python frshty.py config/local.toml
```

Open `http://localhost:<port>/tasks`.

`FRSHTY_BOARD_INSTANCE` names the instance that owns the task board. Set it to the `[job] key` in your config. The default is `personal`. When no loaded instance has that key, `/tasks` opens but cannot start a task.

One process can serve several instances, each with its own config, credentials and features:

```
uv run python frshty.py --multi config/a.toml config/b.toml --port 7000
```

Instance discovery skips `test.toml`, every `*-test.toml` and every `*.example.toml` in `config/`. Name a scratch config `<name>-test.toml` to keep it out of the board.

Credentials come from environment variables named in your config (`BB_TOKEN`, `JIRA_TOKEN`, `LINEAR_TOKEN`, and so on). See `config/example.toml` for the full list. The model CLIs (Claude Code, Codex and `agy`) each manage their own login.

To run each instance in its own container, and to keep a host on the newest main, read [Containers and deployment](CONTAINERS.md).

## Setup details

**Timezone.** Set `FRSHTY_TIMEZONE` to any IANA zone. It controls what the server calls "today", when the timesheet fills, and when billing fires. Default is `UTC`. Web pages ignore it and render every timestamp in the viewer's own zone, so two people in two zones each read their own clock on the same page.

**Per-instance Claude account.** If a client uses a separate Claude Code account, point that instance at its own config directory. frshty calls the CLI directly, so a shell alias will not reach it.

```toml
[llm]
provider = "claude"

[llm.claude]
config_dir = "~/.myproject-claude"
args = ["--dangerously-skip-permissions"]
```

**Security.** Binds to `127.0.0.1`. Endpoints are unauthenticated. Do not expose it without putting your own auth in front.

## Also included

Each name under "Turn on with" is a flag under `[features]`, unless it is in brackets. A name in brackets is a config block of its own. A dash means the page is always there.

| Feature | Turn on with | Page |
|---|---|---|
| Review queue for other people's PRs, with drafted comments | `review_prs` (`auto_review = false` starts reviews only by hand) | `/reviews` |
| Review and fix cycle on every PR you open (GitHub only) | `pr_autofix` | |
| Test-backed proof before a reply claims something works | `defence` | |
| Slide walkthrough of a branch | `presentations` | Ticket and review pages |
| Tickets grouped into a release | `releases` | `/tickets` |
| Your day in priority order | `[manager]`, `[today_agent]` | `/today` |
| One card per PR that needs an action | — | `/wizard` |
| Pending PRs, CI waits and recurring jobs | — | `/scheduled` |
| Product requirements turned into tickets | `[prd]` | `/prd` |
| Advisory PM reviews of tickets | `[pm_agent]` | Ticket page |
| Proposed tasks from direct email and texts | `direct_inbox` | `/tasks` |
| Upwork inbox with drafted replies | `upwork` | `/upwork` |
| Timesheet proposals from ticket activity | `timesheet` | `/timesheet` |
| Invoices through bill.com | `billing` | `/billing` |
| Live event feed | — | `/feed` |
| Config editor | — | `/config` |

`/` opens the feed when `tickets` is on and `/tasks` when it is off.

## How it works

One FastAPI process serves every instance. Work is rows in a SQLite database at `~/.frshty/frshty.db`, claimed by a small worker pool.

- **Jobs queue.** A worker claims the oldest queued job, but refuses to claim one whose ticket already has a job running. One ticket's own stages stay in order.
- **Tasks.** Every unit of work declares preconditions and postconditions. Preconditions decide whether it should run. Postconditions assert the artifact on disk before it reports success, so a silent model failure fails the job instead of skipping a stage.
- **Events.** A dispatcher reads the event table and fans rows out to tasks. Dispatch is idempotent.
- **Scheduler.** A beat thread fires cron ticks and recurring rows. Turning a feature off deletes its recurring rows on the next start.
- **Models.** Claude, Codex, and `agy` are invoked headless as subprocesses. The ticket pipeline uses no tmux. Each task on `/tasks` runs its agent in a tmux session, and so does each terminal you open on a page.
- **Platforms.** GitHub and Bitbucket sit behind one interface, as do Jira and Linear. Choice is per instance.
- **Gates.** A ticket reaches done through a chain of gates. The write and commit gates keep an agent out of a shared checkout, the push gate lints and tests every repository a push targets, the proof gate decides whether a ticket enters proving, the scope review holds both the PR and the merge and corrects the branch it failed, and the sweep closes a ticket only when the ticket source says it is finished. `scripts/mutation_check.py` removes each gate from a throwaway copy of the tree and requires the named test to go red. `scripts/harness_check.sh` attacks that harness with a suite that cannot run, a patch that changes nothing, and a mutation no test kills, and requires it to refuse each one. Both run in CI.

```text
core/       orchestration primitives: queue, worker, tasks, events, scheduler, model runners
features/   domain logic: tickets, reviewer, own PRs, scope, defence, slack, timesheet, billing
manager/    daily digest and priority ranking
services/   work items, runs, debriefs, proposals
prd/        requirements intake and ticket generation
web/        pages and API
scripts/    work hooks and the gate mutation harness
templates/  static HTML, read fresh per request
config/     one TOML per instance
```

`supervisor.py` watches every running instance and restarts a dead one. `mcp_server.py` exposes the same inspection and control surface as MCP tools, so Claude Desktop can query tickets, reviews, and events across all instances.

## License

MIT
