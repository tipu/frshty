Feature: Proposals and threads
  frshty opens a proposal when it decides by itself that something needs doing.
  A proposal starts nothing until the operator approves it.
  Rules hold back a proposal that repeats a decline, asks to merge a client pull request, or belongs to a muted class.
  A Slack conversation that asks the operator for concrete work becomes a proposal.
  A thread is a chain of work items linked by the work item each one continues.
  Source: services/work_store.py, services/work_launch.py, features/slack_conversations.py, web/work.py, templates/work.html, migrations/021_work_followup_source.sql, migrations/052_work_proposal_key.sql, tests/features/test_work_proposals.py, tests/api/test_work_proposal_routes.py, tests/features/test_work_threads.py, tests/features/test_work_usage.py

  Background:
    Given the work board runs on the board instance

  Rule: A proposal waits for the operator

    Scenario: A new proposal lands in its own group with no run
      When frshty files a proposal "Bump the app-repo lockfile" with note "found by the dream pass"
      Then the work item has scope "proposal" and state "proposed"
      And the current checkpoint is "found by the dream pass"
      And the work item stores the launch working directory and the launch brief
      And the work item has an event "proposal_created"
      And the work item has no run
      And the attention count includes the work item

    Scenario: A proposal filed with a held proposal key is not written
      Given an open proposal with proposal key "dream:app-repo:lockfile"
      When frshty files a proposal with proposal key "dream:app-repo:lockfile"
      Then no work item is written
      And the refusal names the open proposal

    Scenario Outline: A proposal key is free again only in some states
      Given a work item with proposal key "k1" in state "<state>" and stop reason "<reason>"
      When frshty files a proposal with proposal key "k1"
      Then the proposal is <result>

      Examples:
        | state         | reason                                   | result  |
        | proposed      |                                          | refused |
        | agent_working |                                          | refused |
        | canceled      | Proposal declined                        | refused |
        | needs_ack     |                                          | written |
        | done          |                                          | written |
        | canceled      | Proposal superseded by a newer debrief   | written |

    Scenario: A proposal that repeats a declined one is reported in the loop log
      Given the operator declined the objective "Fix the flaky test" twice on this instance
      And the decline hold does not apply
      When frshty files the proposal "Fix the flaky test" again
      Then the proposal is written
      And the loop event names both declined work items

  Rule: The board refuses proposals by rule

    Scenario: A decline holds the same objective for 7 days
      Given the operator declined the proposal "Restart the worker" 3 days ago on this instance
      When frshty files the proposal "restart  the WORKER" on the same instance
      Then the proposal is not filed
      And the event "proposal_decline_held" is logged

    Scenario: A decline older than 7 days holds nothing
      Given the operator declined the proposal "Restart the worker" 8 days ago
      When frshty files the proposal "Restart the worker"
      Then the proposal is written

    Scenario: A follow-up is held only by a decline of the same source
      Given the operator declined the follow-up "Open the pull request" of work item 10
      When frshty files the follow-up "Open the pull request" of work item 11
      Then the proposal is written

    Scenario Outline: The proposal class is read off the objective
      When the board classifies the objective "<objective>"
      Then the class is "<class>"

      Examples:
        | objective                                   | class            |
        | Merge PR #42 on app-repo                    | merge_pr         |
        | [frshty] Approve pull request #7            | merge_pr         |
        | Review PR #9 from Ceark Traipeax            | review_pr        |
        | Review the onboarding doc                   | other            |
        | Follow up with Fiond Genund about the quote | follow_up_person |
        | Doctor the Limairkco instance               | health_doctor    |
        | Restore the Slack token                     | health_doctor    |
        | Write the release notes                     | other            |

    Scenario: A merge proposal on a client project is skipped by default
      Given the board config leaves [work] client_pr_proposals unset
      And the project "app-repo" is a client project
      When frshty files "Merge PR #42 on app-repo" with contexts "app-repo"
      Then the proposal is not filed
      And the event "proposal_client_pr_skipped" is logged

    Scenario: The board files client merge proposals when the config says so
      Given the board config sets [work] client_pr_proposals to true
      When frshty files "Merge PR #42 on app-repo" with contexts "app-repo"
      Then the proposal is written

    Scenario Outline: A class the operator keeps declining is muted for 7 days
      Given the last 20 decided "review_pr" proposals on this instance hold <declined> declines
      And the newest decline is <age> days old
      When frshty files "Review PR #50"
      Then the proposal is <result>

      Examples:
        | declined | age | result                                         |
        | 17       | 1   | not filed with the event "proposal_class_muted" |
        | 16       | 1   | written                                        |
        | 17       | 8   | written                                        |

    Scenario: A class with fewer than 20 decided proposals is never muted
      Given 19 decided "review_pr" proposals that were all declined yesterday
      When frshty files "Review PR #50"
      Then the proposal is written

    Scenario: A follow-up with a person is never muted
      Given the last 20 "follow_up_person" proposals were all declined yesterday
      When frshty files "Follow up with Stest Dremand"
      Then the proposal is written

    Scenario: The mute can be switched off
      Given the board config sets [work] mute_declined_proposals to false
      And the last 20 "review_pr" proposals were all declined yesterday
      When frshty files "Review PR #50"
      Then the proposal is written

    Scenario: The same refusal is logged once per 24 hours
      Given the event "proposal_decline_held" was logged for the objective 2 hours ago
      When frshty files the same proposal again
      Then no second event is logged

  Rule: Approve starts the agent and decline files the proposal

    Scenario: Approving starts a run on the stored objective
      Given a proposal with objective "Bump the lockfile"
      When the operator posts to "/api/work/items/{id}/approve"
      Then the work item state is "agent_working"
      And the work item has an event "proposal_approved"
      And the work item has a run

    Scenario Outline: The operator edits the objective before approval
      Given a proposal with objective "Bump the lockfile"
      When the operator approves with objective "<edited>"
      Then the launched objective is "<launched>"

      Examples:
        | edited                         | launched                       |
        | Bump the lockfile and run tests | Bump the lockfile and run tests |
        |                                | Bump the lockfile              |

    Scenario: A second approval finds nothing to approve
      Given a proposal that was approved
      When the operator posts to "/api/work/items/{id}/approve"
      Then the response status is 409
      And the error contains "is not awaiting approval"

    Scenario: Approving an ordinary task is refused
      Given a work item in state "needs_you"
      When the operator posts to "/api/work/items/{id}/approve"
      Then the response status is 409

    Scenario: A launch that never made a run puts the proposal back
      Given a proposal whose launch raises before a run exists
      When the operator approves it
      Then the work item state is "proposed"

    Scenario: A launch that fails after the agent started keeps the task
      Given a proposal whose launch raises after the run exists
      When the operator approves it
      Then the work item state is not "proposed"

    Scenario: A follow-up proposal runs on the agent of its source task
      Given a follow-up proposal whose source task ran on "codex"
      When the operator approves it with agent "claude"
      Then the run provider is "codex"

    Scenario: A follow-up proposal whose worktree was collected still launches
      Given a follow-up proposal whose launch directory no longer exists
      When the operator approves it
      Then the launch resolves a new working directory

    Scenario: A declined proposal never runs and never gets a debrief
      Given a proposal
      When the operator declines it
      Then the work item has no run
      And the work item never enters the debrief queue

  Rule: Another instance files proposals through the API

    Scenario: An instance proposes a change on a known project
      When an instance posts objective "Fix the build" and contexts "app-repo" to "/api/work/proposals"
      Then the response carries item_id
      And the proposal runs in the root of "app-repo"
      And the proposal belongs to the board instance

    Scenario Outline: A proposal request that cannot be filed is refused
      When an instance posts objective "<objective>" and contexts "<contexts>" to "/api/work/proposals"
      Then the response status is <status>
      And the error contains "<error>"

      Examples:
        | objective     | contexts   | status | error                       |
        |               | app-repo   | 400    | empty objective             |
        | Fix the build |            | 400    | unknown projects: none named |
        | Fix the build | nosuchrepo | 400    | unknown projects: nosuchrepo |

    Scenario: A proposal request whose key is held returns the holder
      Given an open proposal 12 with proposal key "k1"
      When an instance posts a proposal with proposal key "k1"
      Then the response status is 409
      And the response carries item_id 12

  Rule: A newer debrief withdraws the proposals of an older one

    Scenario: An open proposal of the older debrief is withdrawn
      Given an older debrief of work item 5 opened proposal 20
      When a newer debrief of work item 5 withdraws proposal 20
      Then the work item state is "canceled"
      And the stop reason is "Proposal superseded by a newer debrief"
      And the work item is archived
      And the work item has an event "proposal_superseded"

    Scenario: An approved or declined proposal is not withdrawn
      Given proposal 20 of work item 5 was approved
      When a newer debrief of work item 5 withdraws proposal 20
      Then proposal 20 does not change

  Rule: A Slack conversation that asks for work becomes a proposal

    Background:
      Given the instance config sets [slack] propose_tasks to true

    Scenario Outline: A conversation is a candidate only when it has settled and is still fresh
      Given a conversation in a channel the operator is in
      And its last message is <age> old
      When the Slack proposal scan runs
      Then the conversation is <result>

      Examples:
        | age        | result      |
        | 2 minutes  | not judged  |
        | 10 minutes | judged      |
        | 49 hours   | not judged  |

    Scenario: A conversation only the operator wrote in is not judged
      Given a settled conversation where only the operator wrote
      When the Slack proposal scan runs
      Then the judge does not read the conversation

    Scenario: A conversation is judged again only after it gains messages
      Given a conversation judged at its last message
      When the Slack proposal scan runs
      Then the judge does not read the conversation

    Scenario: A judgement with no verdict backs off for 60 minutes
      Given a conversation whose last judgement produced no verdict 30 minutes ago
      And the conversation is 2 hours old
      When the Slack proposal scan runs
      Then the judge does not read the conversation

    Scenario: The scan proposes only while fewer than 3 proposals wait
      Given the instance has 3 proposals in state "proposed"
      When the Slack proposal scan runs
      Then no conversation is judged

    Scenario: A scan judges at most 3 conversations
      Given 5 settled candidate conversations
      When the Slack proposal scan runs
      Then the judge reads at most 3 conversations

    Scenario: An actionable verdict opens a proposal with the thread as evidence
      Given the judge answers actionable true with objective "Move WB-412 to the next sprint"
      When the Slack proposal scan runs
      Then a proposal "Move WB-412 to the next sprint" is filed on the instance
      And the brief carries the conversation transcript
      And the conversation records the work item id

    Scenario: A conversation with a standing proposal is not judged again
      Given a conversation whose proposal is still open
      When the Slack proposal scan runs
      Then the judge does not read the conversation

    Scenario Outline: A reworded repeat of a declined proposal is not filed
      Given the operator declined the proposal "<declined>" from a conversation
      And somebody else asked again in that conversation
      When the judge proposes "<fresh>"
      Then the new proposal is <result>

      Examples:
        | declined                       | fresh                           | result     |
        | Move WB-412 to the next sprint | Move WB-412 into the next sprint | not filed |
        | Move WB-412 to the next sprint | Move WB-500 to the next sprint   | filed     |

  Rule: A thread groups a chain of follow-ups

    Scenario: A follow-up joins the thread of its source
      Given work item 1 with no source
      And work item 2 that continues work item 1
      And work item 3 that continues work item 2
      When the board lists the threads
      Then one thread has root_id 1 and the tasks 1, 2 and 3

    Scenario: A work item with no follow-up is not a thread
      Given work item 4 with no source and no follow-up
      When the board lists the threads
      Then no thread holds work item 4

    Scenario Outline: The thread title is cut at a word within 60 characters
      Given a thread whose root objective has <length> characters
      When the board lists the threads
      Then the title <shape>

      Examples:
        | length | shape                                 |
        | 40     | is the whole objective                |
        | 90     | ends with "…" and has at most 61 characters |

    Scenario: The thread projects leave out the slack label
      Given thread members with contexts "app-repo,slack_int" and "frshty"
      When the board lists the threads
      Then the thread projects are "app-repo" and "frshty"

    Scenario: The thread list is sorted by the newest update
      When the operator requests "GET /api/work/threads"
      Then the threads are sorted by updated_at, newest first
      And the response carries attention

    Scenario: A thread is complete when every member is done
      Given a thread whose members are all in state "done"
      When the operator requests "GET /api/work/threads/{root_id}"
      Then the status is "complete"

    Scenario: The thread summary is the newest member summary
      Given thread members 1 and 2 with summaries "first" and "second"
      When the operator requests "GET /api/work/threads/1"
      Then the summary is "second"
      And summary_from is 2

    Scenario: An unknown thread is a 404
      When the operator requests "GET /api/work/threads/9999"
      Then the response status is 404
      And the error is "unknown thread: 9999"

    Scenario: A new thread task continues the newest finished member
      Given a thread whose newest finished member is work item 3 in state "needs_ack"
      When the operator posts text "Write the docs" to "/api/work/threads/1/tasks"
      Then the board launches a follow-up of work item 3

    Scenario: A thread with no finished member refuses a new task
      Given a thread whose members are all in state "agent_working"
      When the operator posts text "Write the docs" to "/api/work/threads/1/tasks"
      Then the response status is 409
      And the error is "no completed task in this thread yet; a new task continues a completed one"

    Scenario: Archiving a thread files only its completed members
      Given a thread with members in states "done", "done" and "needs_ack"
      When the operator posts to "/api/work/threads/1/archive"
      Then the response is root_id 1 and archived 2
      And the "needs_ack" member stays on the board

  Rule: The usage of each run is written to the invocation log

    Scenario: A recent run is recorded once per change
      Given a run that started 2 days ago with a transcript
      When the usage sweep runs
      Then the invocation log holds "work-run-{run id}" with function "work_task" and job "work-{item id}"
      And a second sweep with no transcript change records nothing

    Scenario Outline: The usage status follows the run status
      Given a run in status "<run_status>"
      When the usage sweep runs
      Then the invocation status is "<status>"

      Examples:
        | run_status    | status  |
        | launched      | running |
        | running       | running |
        | launch_failed | error   |
        | finished      | success |
        | stopped       | success |

    Scenario: A run older than 7 days is not read
      Given a run that started 8 days ago
      When the usage sweep runs
      Then the run is not recorded
