Feature: Agent events, autocontinue and the run sweeps
  Agent hooks report each turn of a run to the board.
  The board moves the work item between states from those events.
  When the agent ends a turn, the board decides between done, a question for the operator, a wait, or another turn.
  Periodic sweeps repair work items whose hooks went quiet and hold every run to its budgets.
  Source: services/work_store.py, migrations/015_work_autonomy.sql, migrations/017_work_questions.sql, migrations/057_work_live_check.sql, tests/features/test_work_autonomy.py, tests/features/test_work_layer.py, tests/features/test_work_bg_wait.py, tests/features/test_work_continue.py

  Background:
    Given a work item with a run whose session id is "s-1"
    And the continuation cap is 5
    And the run budget is 240 minutes
    And the check-in time is 73 minutes

  Rule: Hook events move the work item

    Scenario Outline: A hook event sets the run status and the item state
      Given the work item is in state "agent_working"
      When the hook reports the event "<event>"
      Then the run status is "<run_status>"
      And the work item state is "<state>"

      Examples:
        | event            | run_status | state         |
        | SessionStart     | running    | agent_working |
        | UserPromptSubmit | running    | agent_working |
        | Stop             | stopped    | needs_you     |
        | SessionEnd       | finished   | needs_you     |

    Scenario: A Notification asks for the operator without a run status
      When the hook reports a "Notification" with message "Claude needs your permission"
      Then the work item state is "needs_you"
      And the stop reason starts with "Claude needs your permission"

    Scenario: A resumed session start changes nothing
      Given the work item is in state "needs_you"
      When the hook reports "SessionStart" with source "resume"
      Then the work item state is "needs_you"

    Scenario: An unknown hook event is ignored
      When the hook reports the event "PreCompact"
      Then no work event is written

    Scenario: An event for a closed work item is recorded but moves nothing
      Given the work item is in state "done"
      When the hook reports the event "Stop"
      Then the work item has an event "Stop"
      And the work item state is "done"

    Scenario: A stop reason carries the last assistant message
      When the hook reports "Stop" with last_assistant_message "Tests pass on app-repo"
      Then the stop reason is "The agent finished its turn: Tests pass on app-repo"

    Scenario: A UserPromptSubmit clears the question and the snooze
      Given the work item is in state "needs_you" with a pending question
      When the hook reports a "UserPromptSubmit" with prompt "go on"
      Then the work item state is "agent_working"
      And the pending question is empty
      And snoozed_until is empty

    Scenario: A background task notification does not clear a pending question
      Given the work item is in state "needs_you" with a pending question
      When the hook reports a "UserPromptSubmit" whose prompt contains "<task-notification>"
      Then the pending question stays
      And the work item state is "needs_you"

    Scenario: An idle stop with a running background task waits 30 minutes
      Given the transcript holds a background task that has not reported
      And the last assistant message neither ends on a question nor asks the operator
      When the hook reports the event "Stop"
      Then the work item state is "waiting_external"
      And the stop reason starts with "Waiting on a background task"
      And snoozed_until is 30 minutes from now

  Rule: An AskUserQuestion puts the question on the board

    Scenario: The agent asks the operator a question
      Given the work item is in state "agent_working"
      When the agent asks "Which region should I deploy to?"
      Then the work item state is "needs_you"
      And the stop reason is "Which region should I deploy to?"
      And the work item has an event "question_asked"

    Scenario: A repeated unanswered question is dropped
      Given the work item holds the pending question "Which region should I deploy to?"
      When the agent asks "Which region should I deploy to?" again
      Then the work item has an event "question_dropped"

    Scenario: A question with the header "Secret" is marked secret
      When the agent asks a question with the header "Secret"
      Then the stored question carries secret true

  Rule: The end of a turn decides done, question, wait or continue

    Scenario: WORK_DONE as the last line reports the task done
      Given the work item is in state "needs_you"
      And the last assistant message ends with the line "WORK_DONE"
      When the board decides the turn
      Then the outcome is "needs_ack"
      And the work item state is "needs_ack"
      And the current checkpoint is the first 300 characters of the message
      And the run status is "finished"
      And the work item has an event "self_reported_done" with marker "WORK_DONE"

    Scenario: A finished pull request review completes and files itself
      Given the work item objective starts with "Review pull request #"
      And the last assistant message ends with the line "WORK_DONE"
      When the board decides the turn
      Then the outcome is "auto_acked"
      And the work item state is "done"
      And the work item is archived
      And the work item has an event "auto_ack"

    Scenario Outline: A closing checkpoint reports the task done
      Given the work item is in state "needs_you" with autocontinue 1 and continues_used 0
      And the last line of the last assistant message is "<line>"
      When the board decides the turn
      Then the outcome is "<outcome>"

      Examples:
        | line                                    | outcome   |
        | Checkpoint: merged and deployed         | needs_ack |
        | Checkpoint: shipped, no open items      | needs_ack |
        | Checkpoint: blocked on your login       | continued |
        | Checkpoint: waiting for the build       | continued |
        | Checkpoint - tests remain to be written | continued |

    Scenario: A pending question wins over every other outcome
      Given the work item is in state "needs_you" with a pending question
      When the board decides the turn
      Then the outcome is "question"
      And the work item has an event "question_detected"

    Scenario Outline: A message that ends on a question or asks the operator waits for the operator
      Given the work item is in state "needs_you"
      And the last assistant message is "<message>"
      When the board decides the turn
      Then the outcome is "question"
      And the work item state is "needs_you"

      Examples:
        | message                                    |
        | Should I drop the old table?               |
        | Send another code when ready               |
        | Please confirm the target branch           |
        | I am waiting on your approval              |
        | Let me know which option fits              |

    Scenario: A markdown heading that asks something is not a question
      Given the work item is in state "needs_you"
      And the last assistant message is "## What changed?" followed by a line of prose
      When the board decides the turn
      Then the outcome is not "question"

    Scenario Outline: A turn that waits on pull request checks waits 6 hours
      Given the work item is in state "needs_you"
      And the last assistant message contains "<text>"
      When the board decides the turn
      Then the outcome is "ci_wait"
      And the work item state is "waiting_external"
      And the stop reason is "<reason>"
      And snoozed_until is 6 hours from now
      And the work item has an event "ci_wait"

      Examples:
        | text                                | reason                             |
        | waiting on PR #42 checks            | Waiting on PR #42 checks           |
        | waiting on Limairkco/app-repo#42 checks | Waiting on Limairkco/app-repo#42 checks |

    Scenario: A turn that ends on a background task waits instead of continuing
      Given the work item is in state "needs_you"
      And the transcript holds a background task that has not reported
      When the board decides the turn
      Then the outcome is "waiting_external"
      And snoozed_until is 30 minutes from now
      And the work item has an event "autocontinue_stopped" with reason "a background task is still running"

    Scenario: The board continues an idle turn
      Given the work item is in state "needs_you" with autocontinue 1 and continues_used 2
      And the run has used 10 minutes of its budget
      When the board decides the turn
      Then the continue prompt is typed into the pane
      And the continue prompt starts with "[frshty board] Continue toward the objective."
      And the outcome is "continued"
      And the work item state is "agent_working"
      And continues_used is 3
      And the work item has an event "auto_continued" with n 3

    Scenario Outline: The board stops continuing and says why
      Given the work item is in state "needs_you"
      And <condition>
      When the board decides the turn
      Then the outcome is "<outcome>"
      And the work item has an event "autocontinue_stopped" with outcome "<outcome>"

      Examples:
        | condition                                          | outcome      |
        | autocontinue is 0                                  | disabled     |
        | continues_used is 5                                | capped       |
        | a "budget_spent" event exists since the budget clock | budget_spent |

    Scenario: A turn past the budget gets the budget spent message once
      Given the work item is in state "needs_you" with autocontinue 1
      And the run has used 241 minutes of its budget
      When the board decides the turn
      Then the pane receives the budget spent message
      And the work item has an event "budget_spent"

    Scenario: A continue that finds no pane fails the work item
      Given the work item is in state "needs_you" with autocontinue 1
      And the tmux session is gone
      When the board decides the turn
      Then the outcome is "session_gone"
      And the work item state is "failed_stale"
      And the stop reason is "tmux session gone"

    Scenario Outline: The decision is skipped when it does not apply
      Given <condition>
      When the board decides the turn
      Then the outcome is "<outcome>"

      Examples:
        | condition                                   | outcome         |
        | no run has the session id                   | unknown_session |
        | the work item is in state "agent_working"   | not_applicable  |

  Rule: The run has a wall-clock budget

    Scenario Outline: The budget sweep sends one message per stage
      Given the work item is in state "agent_working"
      And the run has used <minutes> minutes of its budget
      When the budget sweep runs
      Then the pane receives <message>

      Examples:
        | minutes | message                   |
        | 72      | no message                |
        | 73      | the check-in message      |
        | 240     | the budget spent message  |

    Scenario: The check-in message is sent once per budget
      Given the run already has a "budget_check_in" event since the budget clock
      And the run has used 100 minutes of its budget
      When the budget sweep runs
      Then the pane receives no message

    Scenario: A failed send is tried again on the next sweep
      Given the run has used 80 minutes of its budget
      And the pane does not accept the message
      When the budget sweep runs
      Then no "budget_check_in" event is written
      And the event "work_budget_send_failed" is logged

    Scenario: An operator reply starts a new budget
      Given the run has used 250 minutes of its budget
      When the operator replies to the work item
      Then the budget clock starts at the reply

    Scenario: The time between turns is not counted
      Given a turn ran 20 minutes and ended with "Stop"
      And the work item then waited 7 hours
      And a second turn opened with "UserPromptSubmit" 20 minutes ago
      When the board counts the budget minutes
      Then the count is 40

  Rule: The stale sweep repairs work items whose hooks went quiet

    Scenario: A transcript that still grows refreshes the work item
      Given the work item is in state "agent_working" with no update for 31 minutes
      And the transcript was written 1 minute ago
      When the stale sweep runs
      Then the action is "refreshed"
      And updated_at is the transcript time

    Scenario: A codex run counts pane activity as freshness
      Given a codex run whose rollout file was written 40 minutes ago
      And its pane showed activity 1 minute ago
      When the stale sweep runs
      Then the action is "refreshed"

    Scenario Outline: A dead agent fails the work item
      Given the work item is in state "agent_working" with no update for 31 minutes
      And the agent process is gone
      And the run <reached> an agent event
      When the stale sweep runs
      Then the work item state is "failed_stale"
      And the stop reason is "<reason>"
      And the run status is "<status>"
      And the work item has an event "stale_failed"

      Examples:
        | reached     | reason                                                 | status        |
        | delivered   | Agent process gone without a Stop event                | stopped       |
        | never had   | The agent never started; the launch reached no session | launch_failed |

    Scenario: A tool call that hangs for 90 minutes asks for the operator
      Given the work item is in state "agent_working" with no update for 31 minutes
      And the agent is alive with a tool call that has not returned
      And the transcript was last written 91 minutes ago
      When the stale sweep runs
      Then the work item state is "needs_you"
      And the stop reason is "A tool call has not returned for 90 minutes. Open the terminal to see what it is waiting on."
      And the work item has an event "stuck_tool"

    Scenario: A tool call younger than 90 minutes keeps the work item busy
      Given the agent is alive with a tool call that has not returned
      And the transcript was last written 60 minutes ago
      When the stale sweep runs
      Then the action is "busy_tool"

    Scenario: A live but idle agent gets a synthesized Stop
      Given the work item is in state "agent_working" with no update for 31 minutes
      And the agent is alive with no open tool call
      When the stale sweep runs
      Then the board records a "Stop" with reason "No hook events for 30 minutes; Stop synthesized by the stale sweep"
      And the board decides the turn

    Scenario: A working item with no run fails
      Given a work item in state "agent_working" with no run and no update for 31 minutes
      When the stale sweep runs
      Then the work item state is "failed_stale"
      And the stop reason is "The launch never started a session"

    Scenario: An agent that came back revives the work item
      Given the work item is in state "failed_stale" with a run in status "stopped"
      And the agent runs in the pane again
      And the transcript was written after the failure
      When the stale sweep runs
      Then the work item state is "agent_working"
      And the work item has an event "run_resumed"

    Scenario: A dropped decision runs late after 3 minutes
      Given the work item is in state "needs_you" with autocontinue 1 and continues_used 0
      And its newest idle stop has no decision after it
      And the work item was updated 4 minutes ago
      And the agent is alive
      When the stale sweep runs
      Then the board decides the turn
      And the action starts with "autocontinue_retry:"

  Rule: A background wait that outlives its snooze wakes the agent

    Scenario: The board asks the agent to check its background tasks
      Given the work item is in state "waiting_external" with stop reason "Waiting on a background task"
      And its snooze ended
      And the agent is alive
      When the background wait sweep runs
      Then the pane receives the message that names the pending tasks
      And the work item state is "agent_working"
      And the work item has an event "bg_wait_nudged"

    Scenario Outline: A background wait is left for the operator
      Given the work item is in state "waiting_external" with stop reason "Waiting on a background task"
      And its snooze ended
      And <condition>
      When the background wait sweep runs
      Then the pane receives no message

      Examples:
        | condition                                   |
        | the run has used 240 minutes of its budget  |
        | the agent process is gone                   |

  Rule: Marker lines in the agent output are parsed

    Scenario Outline: A marker counts only at the start of a line
      Given the agent printed the line "<line>"
      When the board reads the markers
      Then the board records <result>

      Examples:
        | line                                                      | result                                     |
        | PROGRESS: tests pass, next the docs                       | progress "tests pass, next the docs"       |
        | - **PROGRESS: reading the code                            | progress "reading the code"                |
        | I will print a PROGRESS: line later                       | nothing                                    |
        | ARTIFACT: /tmp/report.html - the summary                  | artifact "/tmp/report.html" note "the summary" |
        | ARTIFACT: report.html                                     | nothing                                    |
        | LIVE_CHECK: `curl -fsS https://example.test/health`       | live check "curl -fsS https://example.test/health" |
        | LIVE_CHECK: <command>                                     | nothing                                    |

    Scenario: The newest progress line becomes the checkpoint once
      Given the agent printed "PROGRESS: step one" and then "PROGRESS: step two"
      When the board records the progress
      Then the current checkpoint is "step two"
      And the work item has one "progress" event with text "step two"
      And the event "work_progress" is logged

    Scenario: A new live check command clears the last result
      Given the work item has a live check with exit 1
      When the agent prints a different LIVE_CHECK command
      Then the live check is the new command
      And live_check_ran_at, live_check_exit and live_check_output are cleared
      And the work item has an event "live_check_recorded"

    Scenario: A file in the item folder becomes an artifact without a marker
      Given the item folder holds "report.html"
      And the agent printed no ARTIFACT line
      When the turn closes
      Then the work item has an artifact for "report.html" with an empty note
