Feature: Operator actions on a work item
  The operator changes a work item with one action at a time.
  The actions are done, snooze, unsnooze, autocontinue on and off, critical on and off, reopen, ack, decline, cancel, archive and unarchive.
  The operator also replies to the agent, asks a side question and archives completed work in bulk.
  Source: services/work_store.py, services/work_launch.py, web/work.py, templates/work.html, templates/work_detail.html, tests/features/test_work_layer.py, tests/features/test_work_detail_archive.py, tests/features/test_work_critical.py, tests/features/test_work_cancel.py, tests/features/test_work_proposals.py, tests/api/test_work_session_state.py

  Background:
    Given the work board runs on the board instance

  Rule: Every action goes through one endpoint and is recorded

    Scenario: An action writes an operator event
      Given a work item in state "needs_you"
      When the operator posts action "done" to "/api/work/items/{id}/action"
      Then the response is the id and the action "done"
      And the work item has an event "operator_done" with payload until null

    Scenario: An unknown action is refused
      Given a work item in state "needs_you"
      When the operator posts action "explode" to "/api/work/items/{id}/action"
      Then the response status is 400
      And the error is "unknown action: explode"

    Scenario: An action on an unknown work item is refused
      When the operator posts action "done" to "/api/work/items/9999/action"
      Then the response status is 400
      And the error is "unknown work item"

  Rule: Done closes a work item

    Scenario: The operator marks a work item done
      Given a work item in state "needs_you" with a pending question
      When the operator applies action "done"
      Then the work item state is "done"
      And the stop reason is empty
      And the pending question is empty
      And the files in the item folder are recorded as artifacts

  Rule: A board snooze needs a time

    Scenario: The operator snoozes a work item
      Given a work item in state "needs_you"
      When the operator applies action "snooze" until "2026-12-25T09:00:00+05:00"
      Then board_snoozed_until is "2026-12-25T04:00:00+00:00"

    Scenario Outline: A snooze without a valid time is refused
      Given a work item in state "needs_you"
      When the operator applies action "snooze" until "<until>"
      Then the error is "<error>"

      Examples:
        | until    | error                         |
        |          | snooze requires until         |
        | tomorrow | snooze needs an ISO timestamp |

    Scenario: The operator ends a snooze
      Given a work item with a board snooze
      When the operator applies action "unsnooze"
      Then board_snoozed_until is empty

  Rule: Autocontinue and the critical mark are switches

    Scenario Outline: The operator switches autocontinue
      Given a work item with autocontinue <before>
      When the operator applies action "<action>"
      Then the work item has autocontinue <after>

      Examples:
        | before | action           | after |
        | 1      | autocontinue_off | 0     |
        | 0      | autocontinue_on  | 1     |

    Scenario Outline: The operator switches the critical mark
      Given a work item with critical <before>
      When the operator applies action "<action>"
      Then the work item has critical <after>
      And updated_at does not change

      Examples:
        | before | action       | after |
        | 0      | critical_on  | 1     |
        | 1      | critical_off | 0     |

  Rule: A proposal accepts only decline and the critical mark

    Scenario Outline: A proposal refuses every other action
      Given a work item in state "proposed"
      When the operator applies action "<action>"
      Then the error is "a proposal can only be approved or declined"
      And the work item state is "proposed"

      Examples:
        | action           |
        | done             |
        | snooze           |
        | reopen           |
        | archive          |
        | autocontinue_off |

    Scenario: A proposal can be marked critical before approval
      Given a work item in state "proposed"
      When the operator applies action "critical_on"
      Then the work item has critical 1
      And the work item state is "proposed"

  Rule: Ack completes and files a task the agent reported done

    Scenario: The operator acknowledges a reported task
      Given a work item in state "needs_ack"
      When the operator applies action "ack"
      Then the work item state is "done"
      And the work item is archived
      And the work item has an event "operator_archive"
      And the work item has an event "operator_ack"

    Scenario: Ack is refused on a task the agent did not report done
      Given a work item in state "needs_you"
      When the operator applies action "ack"
      Then the error is "only an agent-reported task can be acknowledged"

  Rule: Decline files a proposal as canceled

    Scenario: The operator declines a proposal
      Given a work item in state "proposed"
      When the operator applies action "decline"
      Then the work item state is "canceled"
      And the stop reason is "Proposal declined"
      And the work item is archived
      And the work item has no run

    Scenario: Decline is refused on a work item that is not a proposal
      Given a work item in state "needs_you"
      When the operator applies action "decline"
      Then the error is "only a proposed task can be declined"

  Rule: Cancel stops an open work item and kills its session

    Scenario: The operator cancels a running work item
      Given a work item in state "agent_working" with a live run
      When the operator posts action "cancel" to "/api/work/items/{id}/action"
      Then the work item state is "canceled"
      And the stop reason is "Canceled by the operator"
      And the work item is archived
      And every unfinished run has status "stopped" and a finished_at time
      And the files in the item folder are recorded as artifacts

    Scenario Outline: Cancel is refused on a closed work item
      Given a work item in state "<state>"
      When the operator applies action "cancel"
      Then the error is "only an open task can be canceled"

      Examples:
        | state     |
        | needs_ack |
        | done      |
        | canceled  |

  Rule: Archive files a completed or canceled work item

    Scenario: Archive on a reported task completes it first
      Given a work item in state "needs_ack"
      When the operator applies action "archive"
      Then the work item state is "done"
      And the work item has an event "operator_ack"
      And the work item is archived

    Scenario Outline: Archive is refused on an open work item
      Given a work item in state "<state>"
      When the operator applies action "archive"
      Then the error is "only a completed or canceled task can be archived"

      Examples:
        | state            |
        | needs_you        |
        | agent_working    |
        | waiting_external |
        | failed_stale     |

    Scenario: Unarchive puts a completed work item back on the board
      Given an archived work item in state "done"
      When the operator applies action "unarchive"
      Then the work item is not archived
      And the board shows it in the "done" group

    Scenario: Unarchive is refused on a canceled work item
      Given an archived work item in state "canceled"
      When the operator applies action "unarchive"
      Then the error is "a canceled task is reopened, not unarchived"

    Scenario: The operator archives every completed work item at once
      Given 3 work items in state "done" that are not archived
      And 1 work item in state "needs_ack"
      When the operator posts to "/api/work/items/archive-completed"
      Then the response is archived 3
      And the "needs_ack" work item stays on the board

  Rule: Reopen makes a work item live again with a new budget

    Scenario: The operator reopens a canceled work item
      Given an archived work item in state "canceled" with continues_used 5 and a board snooze
      When the operator applies action "reopen"
      Then the work item state is "needs_you"
      And the work item is not archived
      And continues_used is 0
      And snoozed_until and board_snoozed_until are empty

  Rule: A quiet reported task is archived after a day

    Scenario: A reported task that asked nothing is filed after 24 hours
      Given a work item in state "needs_ack"
      And its newest "self_reported_done" event is 25 hours old
      And the work item has no "question_asked", "question_detected" or "stale_failed" event
      And no "push_gate" or "commit_gate" event has verdict "fail"
      When the auto archive runs
      Then the work item state is "done"
      And the work item is archived
      And the work item has an event "auto_archived" with after_hours 24

    Scenario Outline: A reported task that needs a real read is not filed
      Given a work item in state "needs_ack"
      And its newest "self_reported_done" event is <age> hours old
      And the work item has <extra>
      When the auto archive runs
      Then the work item state is "needs_ack"

      Examples:
        | age | extra                                      |
        | 23  | no other event                             |
        | 25  | an event "question_detected"               |
        | 25  | an event "stale_failed"                    |
        | 25  | an event "commit_gate" with verdict "fail" |
        | 25  | an event "push_gate" with verdict "fail"   |

  Rule: The operator replies to the agent through its pane

    Scenario: A reply sends the text and resets the budgets
      Given a work item in state "needs_you" with a live claude run
      And the work item has continues_used 5 and a board snooze
      When the operator posts text "Use the staging database" to "/api/work/items/{id}/reply"
      Then the text is typed into the tmux pane with Enter
      And the work item state is "agent_working"
      And continues_used is 0
      And the stop reason, pending question, snoozed_until and board_snoozed_until are empty
      And the run status is "running"
      And the work item has an event "operator_reply" with the text

    Scenario: An empty reply is refused
      When the operator posts text "  " to "/api/work/items/{id}/reply"
      Then the response status is 400
      And the error is "empty reply"

    Scenario Outline: A reply that cannot reach an agent is refused
      Given <setup>
      When the operator posts text "go on" to "/api/work/items/{id}/reply"
      Then the response status is 409
      And the error contains "<error>"

      Examples:
        | setup                                             | error                                           |
        | a work item in state "done"                       | item is finished; reopen it before replying     |
        | a work item in state "needs_you" with no run      | no run for this item                            |
        | a work item in a foreign pane with no live Claude | no live Claude in the session; open the terminal |

    Scenario: A reply to a dead agent in its own pane restarts the session first
      Given a work item in state "needs_you" whose run uses the pane "work-{id}"
      And the pane holds no live agent
      When the operator replies "go on"
      Then the board resumes the agent session
      And the board polls up to 20 times, 1.5 seconds apart, for a running agent
      And the board waits 4 seconds and then sends the reply

    Scenario: A reply whose session cannot be restarted is refused
      Given a work item in state "needs_you" whose run uses the pane "work-{id}"
      And the pane holds no live agent
      And the session cannot be resumed
      When the operator posts text "go on" to "/api/work/items/{id}/reply"
      Then the response status is 409
      And the error is "the agent session is gone and could not be restarted; open the terminal to see why"

    Scenario: A reply to a secret question is stored redacted
      Given a work item whose pending question has the header "Secret"
      When the operator replies "hunter2"
      Then the "operator_reply" event stores the text "[redacted]"

    Scenario: A digit answers a held permission dialog as one keystroke
      Given a work item whose pending question is a permission dialog with options 1, 2 and 3
      And the pane still shows that dialog
      When the operator replies "2" with that question
      Then the key "2" is sent to the pane without Enter
      And the pending question is cleared

    Scenario: A digit for a dialog that changed is refused
      Given a work item whose pending question is a permission dialog with options 1 and 2
      When the operator replies "2" with a different question text
      Then the error is "the permission dialog changed; look at it again before you answer"

  Rule: A side question goes to the live Claude without touching the run

    Scenario: The operator asks a side question
      Given a work item with a live claude run
      When the operator posts text "What file are you in?" to "/api/work/items/{id}/btw"
      Then the board asks the question through the btw overlay
      And the work item has an event "btw" with the question and the answer
      And the work item state does not change

    Scenario Outline: A side question that cannot be asked is refused
      Given <setup>
      When the operator posts text "<text>" to "/api/work/items/{id}/btw"
      Then the response status is 409
      And the error is "<error>"

      Examples:
        | setup                                  | text   | error                                                    |
        | a work item with a live claude run     |        | empty question                                           |
        | a work item with no run                | status | no run for this item                                     |
        | a work item with a codex run           | status | side questions need a claude session; this run is codex |
        | a work item whose Claude is not running | status | no live Claude in the session; open the terminal         |

  Rule: The detail call reports the whole work item

    Scenario: The detail call carries runs, events, artifacts and links
      Given a work item that continues work item 7
      When the operator requests "GET /api/work/items/{id}/detail"
      Then the response carries item, runs, events, artifacts, timeline, source_item and followup_children
      And the response carries followups, debrief_status, worktree, tickets, thread, attention and session

    Scenario Outline: A finished work item names who closed it
      Given a work item in state "<state>" with the event "<event>"
      When the operator requests the detail of the work item
      Then the item carries done_source "<source>"

      Examples:
        | state     | event              | source   |
        | done      | operator_done      | operator |
        | done      | operator_ack       | operator |
        | needs_ack | self_reported_done | agent    |
        | done      | SessionEnd         | unknown  |

    Scenario: The detail of an unknown work item is a 404
      When the operator requests "GET /api/work/items/9999/detail"
      Then the response status is 404
      And the error is "unknown work item"
