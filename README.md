# frshty (فرشتہ)

**/fəˈrɪʃ.tə/** — a dashboard that runs your engineering day.

You assign yourself a ticket. frshty plans it, builds it, reviews its own work, opens the pull request, fixes the failing CI, answers the reviewer, logs the hours, and sends the invoice. You watch one page and step in when it asks for you.

Not a product for sale. A single-operator tool published so you can fork it and point it at your own work.

## Why it exists

A senior engineer spends most of the day on the same loop. Read the ticket. Plan it. Write it. Review it. Open a PR. Wait. Fix CI. Answer a comment. Log the time. Send the invoice. Every step is mechanical, but every step still needs a human to start it and to remember it.

frshty runs that loop. It keeps the state, starts each step, and asks for you only where judgment is required.

## A day with frshty

**8am.** The `/today` page lists the day in priority order. Tickets waiting to be classified. PR comments the agent could not fix on its own. Your own PRs that no one has reviewed in a day. PRs ready to merge. Hours you have not logged. Each row has one action.

**9am.** You approve a ticket. frshty creates a worktree, produces a plan and a change manifest, implements it, runs the tests, reviews its own diff with three reviewer personas, loops on the findings until they pass, and opens the PR.

**11am.** A teammate's PR lands in your review queue. frshty has already read the diff with three reviewer personas and drafted the comments. You edit them and submit, or you open the embedded terminal and argue with the model first.

**2pm.** CI goes red on your PR. frshty reads the failure, finds the cause, fixes it, and pushes. A reviewer leaves four comments. frshty sorts them into "fix this" and "reply to this", fixes the first group in one commit, and drafts replies for the second.

**7pm.** frshty proposes your timesheet from the tickets you actually touched. You edit and submit it to Jira.

**Friday 7pm.** It builds the invoice from approved hours, applies your rate and your flat fees, and pushes it to bill.com.

## What it does

**Ships tickets.** Discovery pulls your assigned tickets out of Jira or Linear. Each one moves through plan, build, test, prove, review, PR, merge, and post-merge validation. Every stage produces a document you can read: the technical plan, the change manifest, the review verdict, the proof that the fix works. A stage that produces no document fails and retries instead of silently claiming success.

**Reviews other people's PRs.** Three personas read the diff in parallel. Spec asks whether it delivers what the ticket asked for. Breakage asks what it will do to production. Maintainability asks whether you will regret it in three months. The findings are deduped and queued as comments you can edit, discuss one at a time in a terminal, or submit in bulk.

**Keeps your own PRs moving.** It watches CI, fixes red builds, syncs the branch with the base, classifies reviewer comments, fixes the actionable ones in a batch commit, drafts replies to the rest, and resolves the thread on the platform only after a commit actually landed.

**Checks the scope of a branch.** When a ticket is code complete, three independent models answer one question from one identical prompt: does every change on this branch belong to this ticket? A failing verdict holds the PR and the auto-merge until it is fixed. The vote is counted in code, not synthesized by a model.

**Proves a claim before you make it.** Before a drafted reply says "this is already handled", it names a test, runs that test with the branch's source and again with the source reversed, and keeps the claim only if the test passes one way and fails the other.

**Tells you what to work on.** A daily digest ranks everything that needs attention against a `PRIORITIES.md` you write yourself. The plan declares focus. The pipeline does the moving.

**Tracks work that is not a ticket.** The work board is a single global page over every project, including the ones frshty does not manage. Each item is an outcome with a definition of done, not a terminal tab. Sessions become replaceable runs underneath it. The board groups by needs you, agent working, waiting on someone else, failed or stale, and recently done.

**Explains a change.** Reviews and tickets get a generated slide walkthrough of the branch, rebuilt when the code moves.

**Triages Slack.** Mentions and direct messages arrive summarized on one page instead of in your notification tray.

**Opens the task a Slack thread asks for.** frshty indexes each instance's Slack capture by conversation, not by message, and reads the threads you are part of. A thread that asks for concrete work becomes a task on the board carrying the whole thread as evidence. It sits in a `proposed` group and starts nothing until you approve it.

**Logs time and bills for it.** Daily timesheet proposals from real ticket activity, recurring entries for standups, and weekly or monthly invoices pushed to bill.com.

**Runs every client at once.** One process serves several instances. Each client gets its own port, its own worktrees, its own credentials, and its own feature set. State is partitioned per instance, so nothing leaks between them.

## The screens

| Page | What it is for |
|---|---|
| `/today` | The day in priority order, one action per row |
| `/work` | Global outcome board across every project |
| `/feed` | Live event feed, attention items, status cards. `/` shows this page when `tickets` is on and opens `/tasks` when it is off |
| `/reviews` | PR review queue, verdicts, queued comments |
| `/reviews/{repo}/{pr}` | Diff, inline comments, per-comment discussion, slide walkthrough |
| `/tickets` | Board of every ticket stage |
| `/tickets/{key}` | Plan and review documents, job timeline, diff, embedded terminal |
| `/wizard` | One card per PR that needs an action: merge, reply, approve, or nudge a reviewer on Slack |
| `/scheduled` | Pending PR creations, CI waits, recurring schedule |
| `/prd` | Product requirements intake and generated tickets |
| `/slack` | Mentions and summaries |
| `/timesheet`, `/billing` | Calendars of hours and invoices |
| `/config` | In-browser editor for the instance config |

## Turn on only what you need

Every capability is a flag in the instance config. A flag that is off costs nothing. Timesheet and billing also drop out of the nav when they are off.

| Flag | Gives you |
|---|---|
| `tickets` | The ticket-to-PR pipeline |
| `review_prs` | Review queue for PRs where you are a reviewer |
| `auto_review` | On by default. Set it to false and a review only runs when you start one on `/reviews` |
| `scope_review` | Consensus scope gate before the PR opens. It takes the changes it names off the branch and proves the ticket again |
| `pr_autofix` | Automatic review and fix cycle on every new PR (GitHub only) |
| `defence` | Test-backed proof before a reply claims something works |
| `presentations` | Slide walkthroughs of a branch |
| `releases` | Group tickets into a release and inspect the whole release |
| `slack` | Mention triage, conversation index, and proposed tasks from Slack threads |
| `timesheet` | Daily hour proposals |
| `billing` | Invoices via bill.com |

Separate config blocks turn on the daily manager digest (`[manager]`), the today agent (`[today_agent]`), the advisory PM reviews (`[pm_agent]`), PRD intake (`[prd]`), post-merge browser validation (`[validation]`), and the human approval gate before any ticket starts (`[ticket_approval]`).

## Quick start

Requires Python 3.12+ and [uv](https://github.com/astral-sh/uv).

```
uv sync
cp config/example.toml config/local.toml    # edit with your values
python frshty.py config/local.toml          # one instance
python frshty.py --multi config/a.toml config/b.toml --port 7000   # several
```

Open `http://localhost:<port>`.

Instance discovery skips `test.toml`, every `*-test.toml` and every `*.example.toml` in `config/`. Name a scratch config `<name>-test.toml` to keep it out of the board.

Credentials come from environment variables named in your config (`BB_TOKEN`, `JIRA_TOKEN`, `LINEAR_TOKEN`, and so on). See `config/example.toml` for the full list. The model CLIs (Claude Code, Codex, and the third consensus voice `agy`) each manage their own auth. Log in once on the host, then mount those auth directories into the container.

Containers:

Every instance can run in a container of its own, built from one image.

```
scripts/instance.py build                     # one image for every instance
scripts/instance.py check config/frshty.toml  # prove key and git access, then exit
scripts/instance.py up config/frshty.toml     # run it; restarts with docker
scripts/instance.py logs config/frshty.toml
scripts/instance.py down config/frshty.toml
scripts/instance.py ensure                    # recreate every container that no longer exists
scripts/instance.py reload                    # restart frshty.py in every instance on new code
scripts/instance.py deploy                    # bring every instance to the committed HEAD
```

The image holds the tools: git, gh, docker, psql, uv, pipenv, node, pnpm, Playwright with Chromium, Xvfb, ffmpeg and the model CLIs. Each agent runs under `scripts/task_display.py`, which reserves a private display number and sets `DISPLAY` to it. Xvfb starts only when a process of the agent first connects to that display, for example a headed browser or an `ffmpeg -f x11grab` recorder, and stops when the agent exits. An agent that opens no window runs no Xvfb. The display number is one no other process on the host holds, so two agents never share a display. The code comes from the main checkout of this repository, mounted read-only at `/app`; the checkout's `config/` and `.env` stay hidden. `reload` sends SIGHUP to each instance container, which restarts frshty.py on the new code and keeps the tmux sessions of running agents. Before the restart, frshty.py stops claiming jobs and waits up to `DRAIN_SECONDS` in `core/drain.py` (600 seconds) for its live jobs to finish, so `reload` can take that long. The drain needs a container started by `up` after this change, because the container's supervisor process does not reload. `scripts/deploy_local.sh` merges main into the checkout and runs `deploy`. `deploy` rebuilds the image and replaces the containers when the Dockerfile, `scripts/container_boot.py` or `core/drain.py` changed, and frshty.py then resumes the open agent sessions. In every other case it reloads. A container of `scripts/server_host.sh` runs the code of its image, so `deploy` also rebuilds the image after each commit and copies the code into the running container. Run `up` again when a change to `scripts/instance.py` alters the container settings.

`scripts/auto_deploy.sh --loop` keeps a host on main without a manual step. It asks origin for main every 60 seconds and runs `deploy_local.sh` when main changed. Run it from the main checkout under systemd, launchd or a container with a restart policy, but not inside an instance container. A commit that fails to deploy is tried again after 10, 40 and 90 minutes, and then at least every 6 hours.

`.github/workflows/auto-merge.yml` merges a pull request into main when its tests pass. It takes only a pull request that the repository owner opened from a branch of the repository. When main moved after the tests ran, the workflow merges main into the branch and runs the tests again. A draft waits, and so does a pull request that changes a workflow file.

A container sees its own workspace at the host path the config names, the model CLI logins (`~/.claude`, `~/.codex`, `~/.gemini`, and a copy of `~/.claude.json` and `~/.gitconfig`), and one host directory of its own, `~/.frshty-containers/<key>/`. `state/` there is its frshty state, mounted at the same path and named by `FRSHTY_ROOT`, so every worktree it registers in a shared repository names a path the host can see. `ssh/` is mounted at `~/.ssh`; an `ssh/hosts.conf` there adds hosts such as a Mac or Windows box that a proof reaches over ssh. The host's `~/.ssh` and `~/.frshty` never enter a container. Every instance container gets the host's Docker socket for the `docker exec`, `docker logs` and `docker compose` steps of a proof. The socket gives root on the host.

On first boot the container generates an ed25519 key in `ssh/` and adds it to the account the instance works as: the GitHub account in `[github].account`, through a `GH_TOKEN` the launcher reads with `gh auth token --user`, or the Bitbucket user in `[bitbucket]`. A restart reuses the key and adds nothing. The GitHub token needs the `admin:public_key` scope and the Bitbucket API token needs `read:ssh-key:bitbucket` and `write:ssh-key:bitbucket`. Without them the container refuses to start and says which scope is missing.

The container uses the host network. An optional `[container]` block sets its port, worker and model limits, extra mounts, and extra files to copy into its home directory; `scripts/instance.py` documents each key. The work board of a container belongs to its own instance, through `FRSHTY_BOARD_INSTANCE`. The container reads its config from `~/.frshty-containers/<key>/config/<key>.toml`: `up` copies the config it is given there, and refuses when a different file is already there. List every container in `~/.frshty-containers/peers.toml` to see all of them on one board; each container skips its own entry.

The restart policy `unless-stopped` brings a container back after a crash or a reboot, but `docker rm` deletes the container, and nothing recreates it. `ensure` reads every `~/.frshty-containers/*/config/*.toml` and runs `up` for each config whose container does not exist. It leaves a container that exists in any state, running or exited, as it is. `down` writes the marker file `~/.frshty-containers/<key>/down`, and `up` removes it. `ensure` skips an instance that holds the marker, so an instance taken down on purpose stays down. For each container it recreates, `ensure` prints one line to the journal and writes one `container_recreated` event to the instance's feed, which the global feed shows. On a Linux host, a systemd user timer runs `ensure` every minute. The unit runs the checkout at `~/Documents/dev/frshty/frshty`; edit `scripts/systemd/frshty-ensure.service` first when the checkout lives elsewhere. Install it from the checkout:

```
mkdir -p ~/.config/systemd/user
cp scripts/systemd/frshty-ensure.service scripts/systemd/frshty-ensure.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now frshty-ensure.timer
loginctl enable-linger "$USER"                # run the timer without a login session
journalctl --user -u frshty-ensure.service    # one line per recreated container
```

`scripts/instance.py gateway-up --port 7130` starts one more container, the gateway. It runs no instance. It reads the instances from `~/.frshty-containers/peers.toml`, adds an instance dropdown to the top right of every page, and forwards each page, action and terminal to the container of the picked instance. The choice lives in a browser cookie. `reload` restarts the gateway when it exists; a host with one instance runs no gateway.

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

**Slack.** Requires [slack-proxy-tools](https://github.com/tipu/slack-proxy-tools) checked out and running. Point `[slack] messages_dir` at the directory it writes that instance's capture into and set `user_id` to your Slack id. frshty reads `filtered.jsonl` from that directory, the low noise log the capture distils from `messages.jsonl`, and falls back to the raw log when there is no filtered one. Set `user_id`: the filtered log drops the boot payloads frshty used to discover it from. Add `propose_tasks = true` to let frshty open tasks from what people ask you for in a thread.

**Security.** Binds to `127.0.0.1`. Endpoints are unauthenticated. Do not expose it without putting your own auth in front.

## How it works

One FastAPI process serves every instance. Work is rows in a SQLite database at `~/.frshty/frshty.db`, claimed by a small worker pool.

- **Jobs queue.** A worker claims the oldest queued job, but refuses to claim one whose ticket already has a job running. Different tickets advance in parallel; one ticket's own stages stay in order.
- **Tasks.** Every unit of work declares preconditions and postconditions. Preconditions decide whether it should run. Postconditions assert the artifact on disk before it reports success, so a silent model failure fails the job instead of skipping a stage.
- **Events.** A dispatcher reads the event table and fans rows out to tasks. Dispatch is idempotent.
- **Scheduler.** A beat thread fires cron ticks and recurring rows. Turning a feature off deletes its recurring rows on the next start.
- **Models.** Claude, Codex, and `agy` are invoked headless as subprocesses. No tmux in the pipeline. Tmux is used only for the terminal you drive yourself.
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
