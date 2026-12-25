# frshty Gherkin specification

This directory holds the behavior specification of frshty in Gherkin. Each `.feature` file describes one capability. Each scenario describes behavior that the code implements today. The description of each feature ends with a `Source:` line. That line names the files that implement the behavior. `tests/test_spec_features.py` checks the shape of every file and checks that every `Source:` path exists.

The scenarios were written from the code and checked against it by sampling. A sampled review found and corrected 27 scenarios that did not match the code. A later audit checked every scenario against its `Source:` files and corrected 29 more scenarios and one feature description. A second full check corrected 2 more scenarios. When a scenario and the code disagree, read the `Source:` files and correct the scenario.

## Core runtime and operations (`spec/core/`)

| File | Feature |
|---|---|
| [01-job-queue.feature](core/01-job-queue.feature) | Job queue and claim rules |
| [02-worker-pool.feature](core/02-worker-pool.feature) | Worker pool |
| [03-tasks-and-conditions.feature](core/03-tasks-and-conditions.feature) | Tasks with preconditions and postconditions |
| [04-events-and-dispatcher.feature](core/04-events-and-dispatcher.feature) | Events and the dispatcher |
| [05-scheduler-beat-and-cron.feature](core/05-scheduler-beat-and-cron.feature) | Scheduler, beat thread, cron ticker and quiet hours |
| [06-runtime-boot-and-drain.feature](core/06-runtime-boot-and-drain.feature) | Runtime boot, configuration and deploy drain |
| [07-container-lifecycle.feature](core/07-container-lifecycle.feature) | Instance container lifecycle and local deploy |
| [08-gateway.feature](core/08-gateway.feature) | Gateway in front of the instance containers |
| [09-git-gates.feature](core/09-git-gates.feature) | Git seam with write, commit, push and merge gates |
| [10-gate-mutation-harness.feature](core/10-gate-mutation-harness.feature) | Gate mutation harness |
| [11-terminal-vnc-and-security.feature](core/11-terminal-vnc-and-security.feature) | Terminal, VNC viewer and network security |
| [12-supervisor-mcp-and-log-retention.feature](core/12-supervisor-mcp-and-log-retention.feature) | Supervisor, MCP server and event log retention |

## Ticket-to-PR pipeline (`spec/tickets/`)

| File | Feature |
|---|---|
| [01-ticket-discovery.feature](tickets/01-ticket-discovery.feature) | Ticket discovery from Jira, Linear and the PRD |
| [02-ticket-approval.feature](tickets/02-ticket-approval.feature) | Ticket approval gate |
| [03-ticket-status-graph.feature](tickets/03-ticket-status-graph.feature) | Ticket statuses and legal transitions |
| [04-consensus-planning.feature](tickets/04-consensus-planning.feature) | Consensus planning and implementation |
| [05-review-test-prove.feature](tickets/05-review-test-prove.feature) | Review, test and prove stages |
| [06-scope-review-gate.feature](tickets/06-scope-review-gate.feature) | Consensus scope review gate |
| [07-defence.feature](tickets/07-defence.feature) | Defence of a drafted reply |
| [08-lsp-gate.feature](tickets/08-lsp-gate.feature) | LSP gate on definition greps |
| [09-ticket-pr-and-merge.feature](tickets/09-ticket-pr-and-merge.feature) | Ticket pull requests, review and merge |
| [10-post-merge-validation-and-sweep.feature](tickets/10-post-merge-validation-and-sweep.feature) | Post-merge validation, reopen and the sweep |
| [11-releases.feature](tickets/11-releases.feature) | Releases and whole-release inspection |
| [12-blocked-attempts-and-failure-streaks.feature](tickets/12-blocked-attempts-and-failure-streaks.feature) | Blocked attempts, loop blocks and failure streaks |
| [13-tickets-pages-and-api.feature](tickets/13-tickets-pages-and-api.feature) | The tickets pages and their API |
| [14-ticket-timeline-and-doctor.feature](tickets/14-ticket-timeline-and-doctor.feature) | Ticket timeline and ticket doctor |
| [15-prd-intake.feature](tickets/15-prd-intake.feature) | PRD intake |

## Reviews of other people's pull requests (`spec/reviews/`)

| File | Feature |
|---|---|
| [01-review-queue-and-auto-review.feature](reviews/01-review-queue-and-auto-review.feature) | Review queue and automatic review of peer pull requests |
| [02-reviewer-personas-and-providers.feature](reviews/02-reviewer-personas-and-providers.feature) | Reviewer personas and review providers |
| [03-finding-dedup-and-validation.feature](reviews/03-finding-dedup-and-validation.feature) | Dedup, validation and rewrite of review findings |
| [04-queued-comments.feature](reviews/04-queued-comments.feature) | Queued review comments |
| [05-manual-review-and-rerun.feature](reviews/05-manual-review-and-rerun.feature) | Manual review submit and re-review |
| [06-task-review.feature](reviews/06-task-review.feature) | Task review on the work board |
| [07-review-explain.feature](reviews/07-review-explain.feature) | Review explain, walkthrough and discussion |
| [08-review-store-and-worktrees.feature](reviews/08-review-store-and-worktrees.feature) | Review store, review worktrees and their cleanup |
| [09-platform-abstraction.feature](reviews/09-platform-abstraction.feature) | Platform abstraction for GitHub and Bitbucket |
| [10-presentations.feature](reviews/10-presentations.feature) | Slide walkthrough presentations |
| [11-reviews-pages.feature](reviews/11-reviews-pages.feature) | The /reviews list and the review detail page |
| [12-comment-state-and-review-loops.feature](reviews/12-comment-state-and-review-loops.feature) | Comment state, the automated re-review loop and dirty review resume |

## Own pull requests (`spec/own-prs/`)

| File | Feature |
|---|---|
| [01-own-pr-poll.feature](own-prs/01-own-pr-poll.feature) | Own pull request poll |
| [02-comment-triage.feature](own-prs/02-comment-triage.feature) | Reviewer comment triage on own pull requests |
| [03-batch-fix-and-resolve.feature](own-prs/03-batch-fix-and-resolve.feature) | Batch fix of reviewer comments |
| [04-ci-watch.feature](own-prs/04-ci-watch.feature) | CI watch and CI fix on own pull requests |
| [05-base-sync.feature](own-prs/05-base-sync.feature) | Keep a pull request branch current with its base |
| [06-commit-message.feature](own-prs/06-commit-message.feature) | Commit messages for automated fixes |
| [07-pr-autofix.feature](own-prs/07-pr-autofix.feature) | Automatic review and fix of new own pull requests |
| [08-merge-gates.feature](own-prs/08-merge-gates.feature) | Merge gates and CI freshness of ticket pull requests |
| [09-pr-steward.feature](own-prs/09-pr-steward.feature) | PR steward in shadow mode |
| [10-worktree-and-tmp-gc.feature](own-prs/10-worktree-and-tmp-gc.feature) | Garbage collection of PR worktrees and container /tmp |
| [11-wizard.feature](own-prs/11-wizard.feature) | The /wizard page |
| [12-scheduled.feature](own-prs/12-scheduled.feature) | Scheduled pull request creation and the /scheduled page |
| [13-autopilot.feature](own-prs/13-autopilot.feature) | Autopilot sweep |

## Work board (`spec/work/`)

| File | Feature |
|---|---|
| [01-board-groups-and-views.feature](work/01-board-groups-and-views.feature) | Work board groups and views |
| [02-operator-actions.feature](work/02-operator-actions.feature) | Operator actions on a work item |
| [03-agent-events-and-autocontinue.feature](work/03-agent-events-and-autocontinue.feature) | Agent events, autocontinue and the run sweeps |
| [04-proposals-and-threads.feature](work/04-proposals-and-threads.feature) | Proposals and threads |
| [05-task-launch.feature](work/05-task-launch.feature) | Launching, resuming and stopping an agent run on a task |
| [06-worktree-and-write-gates.feature](work/06-worktree-and-write-gates.feature) | Task worktrees and the write gate |
| [07-commit-push-merge-gates.feature](work/07-commit-push-merge-gates.feature) | Commit, push and merge gates on a work session |
| [08-ci-wait-and-live-check.feature](work/08-ci-wait-and-live-check.feature) | CI wait and live check |
| [09-debrief-dream-explain.feature](work/09-debrief-dream-explain.feature) | Debrief, follow-ups, memory review and explanations |
| [10-artifacts-tickets-peers.feature](work/10-artifacts-tickets-peers.feature) | Artifacts, ticket links and peer boards |
| [11-standup-and-pending-work.feature](work/11-standup-and-pending-work.feature) | Daily standup and pending work snapshot |
| [12-loopwatch-and-global-watch.feature](work/12-loopwatch-and-global-watch.feature) | Loop watch and global feed watch |
| [13-machine-health.feature](work/13-machine-health.feature) | Machine health of the work board |

## Slack, inbox, today, digest, timesheet and billing (`spec/operator/`)

| File | Feature |
|---|---|
| [01-slack-capture-and-triage.feature](operator/01-slack-capture-and-triage.feature) | Slack capture and mention triage |
| [02-slack-conversation-proposals.feature](operator/02-slack-conversation-proposals.feature) | Slack conversation index and task proposals |
| [03-slack-pages.feature](operator/03-slack-pages.feature) | The /slack triage page and the /slack/app client |
| [04-direct-inbox.feature](operator/04-direct-inbox.feature) | Direct inbox follow-ups from email and text messages |
| [05-correspondence-gate.feature](operator/05-correspondence-gate.feature) | Correspondence gate on outward messages |
| [06-upwork-inbox.feature](operator/06-upwork-inbox.feature) | Upwork inbox, reply drafts and replies |
| [07-today-page-and-agent.feature](operator/07-today-page-and-agent.feature) | The /today page and the today agent |
| [08-manager-digest-and-priorities.feature](operator/08-manager-digest-and-priorities.feature) | Manager daily digest ranked against PRIORITIES.md |
| [09-pm-agent.feature](operator/09-pm-agent.feature) | Advisory PM agent |
| [10-timesheet.feature](operator/10-timesheet.feature) | Timesheet proposals, recurring entries, autofill and Jira worklogs |
| [11-billing-and-invoices.feature](operator/11-billing-and-invoices.feature) | Billing, invoices and the bill.com push |
| [12-timezone-and-dashboard-pages.feature](operator/12-timezone-and-dashboard-pages.feature) | Timezone, the dashboard, the global feed and the config editor |
