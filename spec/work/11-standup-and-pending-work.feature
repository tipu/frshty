Feature: Daily standup and pending work snapshot
  The standup holds one list of action items per local calendar day.
  frshty drafts the list from rows the board already holds, the operator opens the day,
  a nudge loop acts on idle items, and the close decides carry-over.
  The pending work snapshot splits an instance's unfinished work by who acts next.
  Source: services/standup.py, web/standup.py, services/pending_work.py, web/observability.py

  Background:
    Given the standup settings use the defaults
    And the default open_at is "09:00" and close_at is "18:30"
    And the default days are mon, tue, wed, thu, fri
    And the default nudge_after_hours is 3.0 and nudge_backoff is 2.0
    And the default max_nudges_per_day is 6 and quiet_hours is [19, 8]
    And the default carry_limit is 3 and tick_interval_minutes is 30

  Rule: A day is created as a draft only on an explicit draft request

    Scenario: Reading a day never creates it
      Given no standup row exists for today
      When the operator requests GET /api/standup
      Then the response has "exists" false
      And the response has "state" ""
      And no standup row exists for today

    Scenario: A draft request creates the day in state draft
      When the operator posts to /api/standup/draft
      Then a standup row exists for today with state "draft"

    Scenario: A second draft request does not rewrite the drafted items
      Given today's standup is drafted
      And the operator edited the text of a drafted item
      When the operator posts to /api/standup/draft again
      Then the edited item keeps its text

    Scenario: The day payload reports whether the standup is enabled
      Given the instance config sets standup enabled to true
      When the operator requests GET /api/standup
      Then the response has "enabled" true

  Rule: The draft lists carried lines, watchdog faults and board tasks, at most 12 items

    Scenario: Carried lines come first and keep their state
      Given yesterday's standup holds an item "Ship the export" in state "parked" with carry_count 1
      When today's standup is drafted
      Then the first item is "Ship the export"
      And the item has origin "carry" and state "parked"
      And the item has carry_count 2
      And the item has origin_ref "day <yesterday>"

    Scenario Outline: A finished line of the previous day is not carried
      Given yesterday's standup holds an item in state "<state>"
      When today's standup is drafted
      Then the item is not carried into today

      Examples:
        | state   |
        | done    |
        | dropped |

    Scenario: A watchdog fault becomes an Unblock line
      Given the watchdog holds an uncleared observation for ticket "DEV-12" in bucket "stuck_review" since "2026-12-20"
      When today's standup is drafted
      Then an item reads "Unblock DEV-12 — it has sat in stuck_review since 2026-12-20"
      And the item has origin "watchdog"

    Scenario Outline: A board task waiting on the operator becomes a line
      Given work item 42 with objective "Fix the login" is in state "<state>" and not archived
      When today's standup is drafted
      Then an item reads "<verb> task #42 — Fix the login"
      And the item has origin "<origin>" and origin_ref "work:42"

      Examples:
        | state     | verb        | origin   |
        | needs_you | Answer      | board    |
        | needs_ack | Acknowledge | board    |
        | proposed  | Decide on   | proposal |

    Scenario: The draft stops at 12 items and skips duplicate text
      Given 20 candidate lines exist and two of them share the same text
      When today's standup is drafted
      Then the day holds 12 items
      And no two items share the same text, compared without case

  Rule: Redraft replaces only the lines frshty wrote and nobody touched

    Scenario: Redraft keeps operator lines and lines with a task or event
      Given today's draft holds an operator item, a board item with a linked task, a board item with an event, and an untouched board item
      When the operator posts to /api/standup/redraft
      Then the operator item, the item with the linked task and the item with the event remain
      And the untouched board item is replaced by a new draft

    Scenario: Redraft of a closed day is refused
      Given today's standup is closed
      When the operator posts to /api/standup/redraft
      Then the response status is 409
      And the error is "this day is closed"

  Rule: Opening a day freezes the yesterday summary

    Scenario: Opening a draft day
      Given today's standup is in state "draft"
      And 2 tasks got a completion event since the start of the previous local day
      When the operator posts to /api/standup/open
      Then the day state is "open" and opened_at is set
      And the yesterday summary starts with "2 tasks completed — "

    Scenario: The yesterday summary lists ticket moves and waiting tasks
      Given ticket "DEV-7" moved to "merged" yesterday in a transition that was not rejected
      And 3 unarchived work items are in state needs_you or needs_ack
      When the day is opened
      Then the yesterday summary holds the line "DEV-7 reached merged"
      And the yesterday summary holds the line "3 tasks are still waiting on you"

    Scenario: Opening an open day changes nothing
      Given today's standup is open
      When the operator posts to /api/standup/open
      Then opened_at keeps its value

    Scenario: Opening a closed day is refused
      Given today's standup is closed
      When the operator posts to /api/standup/open
      Then the response status is 409

  Rule: Action items are edited only while the day is not closed

    Scenario: The operator adds an item
      When the operator posts text "Call Ceark Traipeax about the invoice" to /api/standup/items
      Then the day holds an item with origin "operator" at the next position

    Scenario: Item text is whitespace-collapsed and cut to 500 characters
      When the operator adds an item with 600 characters of text
      Then the stored text has 500 characters

    Scenario: Empty text is refused
      When the operator posts text "   " to /api/standup/items
      Then the response status is 409
      And the error is "empty action item"

    Scenario: Contexts are stored sorted and unique
      When the operator adds an item with contexts "beta, alpha,beta"
      Then the item contexts are "alpha,beta"

    Scenario: An edit after the close is refused
      Given today's standup is closed
      When the operator posts new text to /api/standup/items/<id>
      Then the response status is 409
      And the error is "this day is closed"

    Scenario Outline: The operator moves an item by hand
      When the operator posts state "<state>" to /api/standup/items/<id>/state
      Then the item state is "<state>"
      And the pending question and snooze of the item are cleared
      And an event "operator_<state>" is recorded on the item

      Examples:
        | state          |
        | open           |
        | awaiting_check |
        | done           |
        | parked         |
        | dropped        |

    Scenario: An unknown state is refused
      When the operator posts state "finished" to /api/standup/items/<id>/state
      Then the response status is 409
      And the error is "unknown action item state: finished"

    Scenario: Snooze needs an ISO timestamp
      When the operator posts until "tomorrow" to /api/standup/items/<id>/snooze
      Then the response status is 409
      And the error is "snooze needs an ISO timestamp"

    Scenario: Snooze holds the item and records an event
      When the operator posts until "2026-12-24T15:00:00+00:00" to /api/standup/items/<id>/snooze
      Then the item snoozed_until is "2026-12-24T15:00:00+00:00"
      And an event "snoozed" is recorded on the item

    Scenario: Reorder sets positions in the given order
      Given today's standup holds items A, B, C
      When the operator posts order [C, A, B] to /api/standup/reorder
      Then the items read C, A, B

    Scenario: Reorder without a day is refused
      Given no standup row exists for today
      When the operator posts to /api/standup/reorder
      Then the response status is 404
      And the error is "no standup for that day"

    Scenario: The event log of an item is readable
      Given an item has 3 recorded events
      When the operator requests GET /api/standup/items/<id>/events
      Then the response lists 3 events, newest first

  Rule: Compose sends a side question to a running task or launches a new task

    Scenario: A request goes to the running task as a side question
      Given an item has a linked task in state "agent_working" with a live Claude session
      When the operator posts text "Did the tests pass?" to /api/standup/items/<id>/compose
      Then the text goes to that task as a side question
      And an event "adhoc" is recorded on the item

    Scenario: A side question to a task with no live Claude session fails
      Given an item has a linked task in state "agent_working" that runs on Codex
      When the operator posts text "Did the tests pass?" to /api/standup/items/<id>/compose
      Then the response carries an error
      And no event "adhoc" is recorded on the item

    Scenario: A request with no running task launches a linked task
      Given an item has no linked task in state agent_working or needs_you
      When the operator posts text "Draft the release notes" to the compose route
      Then a task is launched with that objective and the item's contexts
      And the task carries the item as its standup item
      And an event "launched" is recorded on the item

    Scenario: A proposal is not a running task
      Given the only linked task of an item is in state "proposed"
      When the operator composes a request on the item
      Then a new task is launched

    Scenario: A failed launch is recorded and reported
      Given the launch returns an error
      When the operator composes a request on the item
      Then an event "launch_failed" is recorded on the item
      And the response carries "compose_error"

  Rule: The close asks about every open item and freezes the day

    Scenario: Closing asks carry, park or drop
      Given today's standup is open with an item in state "open" and carry_count 0
      When the operator posts to /api/standup/close
      Then the day state is "closed"
      And the item carries a question with options "carry", "park" and "drop"
      And the question prompt is "This is still open at the end of the day. What happens to it?"

    Scenario: An item carried up to the limit gets the stronger prompt
      Given an open item has carry_count 3
      When the day is closed
      Then the question prompt is "This has carried 3 days and is still open. Carrying it again is a decision, not a default."

    Scenario: Closing a day that does not exist
      Given no standup row exists for today
      When the operator posts to /api/standup/close
      Then the response status is 404

    Scenario Outline: An answer to the close question lands
      Given a closed day item carries the close question
      When the operator posts option "<option>" to /api/standup/items/<id>/answer
      Then the item state is "<state>"
      And the question is cleared
      And an event "answered" is recorded on the item

      Examples:
        | option | state   |
        | carry  | open    |
        | park   | parked  |
        | drop   | dropped |

    Scenario: An unknown option is refused
      Given an item carries a question
      When the operator answers with option "later"
      Then the response status is 409
      And the error is "unknown option: later"

    Scenario: An answer to an item with no question is refused
      When the operator answers an item that carries no question
      Then the error is "no question is waiting on this action item"

    Scenario: An answer to a question that changed is stale
      Given the question on the item changed while the answer was in flight
      And the answer is not the option "start"
      When the answer is applied
      Then the item is not changed
      And the response carries "answer_stale"

    Scenario: A stale "start" answer still launches the task
      Given the question on the item changed while the answer was in flight
      And the answer is the option "start"
      When the answer is applied
      Then a task is launched and the event "launched" is recorded
      And the response carries "answer_stale"

  Rule: catch_up opens and closes days whose beat did not fire

    Scenario: An earlier open day is closed first
      Given the standup of 2026-12-22 is still open
      When catch_up runs on 2026-12-24
      Then the standup of 2026-12-22 is closed

    Scenario: A working day after open_at is opened
      Given it is 10:00 local time on a Thursday
      And today has no standup
      When catch_up runs
      Then today's standup is drafted and opened

    Scenario: An open day past close_at is closed
      Given it is 19:00 local time and today's standup is open
      When catch_up runs
      Then today's standup is closed

    Scenario: A day outside the configured days is left alone
      Given it is a Saturday
      When catch_up runs
      Then no standup is opened

  Rule: The nudge loop fires at most one nudge per tick, on the top item that no gate holds

    Scenario: No open day
      Given today's standup is not open
      When the tick runs
      Then the result is skipped with "no open standup for today"

    Scenario: The tick is paced by tick_interval_minutes
      Given the last tick ran 10 minutes ago
      When the tick runs
      Then the result is skipped with "ticked too recently"

    Scenario: The daily budget stops the loop
      Given 6 nudged events exist today
      When the tick runs
      Then the result is skipped with "the daily budget of 6 nudges is spent"

    Scenario Outline: A gate holds an item and names its reason
      Given an open day item where <condition>
      When the gates run on the item
      Then the gate reason is "<reason>"

      Examples:
        | condition                                            | reason                                   |
        | the item state is parked                             | the item is parked                       |
        | the item was drafted from board task 42              | it is task #42 on the board              |
        | linked task 7 is waiting_external                    | task #7 is already waiting_external against it |
        | the item carries a pending question                  | a question is already waiting on it      |
        | the last activity was 1 hour ago                     | it has been idle less than 3.0h          |
        | the clock is 20:00 local time                        | it is inside quiet hours                 |

    Scenario: A fresh proposal blocks the item, an old one does not
      Given the only linked task of an item is a proposal created 1 hour ago
      Then the gates hold the item
      But when the proposal was created 7 hours ago the proposal does not hold the item

    Scenario: A task that already names the ticket covers the item
      Given an item text names ticket "DEV-12"
      And an open task outside the item's line already covers "DEV-12"
      When the gates run on the item
      Then the gate reason is "task #<id> already covers it"

    Scenario: The first nudge on an item proposes a task
      Given an idle open item has never had a proposal
      When the tick fires a nudge on it
      Then a proposal with the item text is put on the board, linked to the item
      And the proposal note starts with "Nothing has run against this action item since the standup opened."
      And the item nudge_count rises by 1
      And an event "nudged" with grade 1 is recorded

    Scenario: A later nudge asks a question
      Given a proposal for the item reached the board earlier
      When the tick fires a nudge on the item
      Then the item carries a question with options "start", "mine", "park" and "drop"
      And an event "nudged" with grade 2 is recorded

    Scenario: The question names a declined proposal
      Given the operator declined task 9 for the item
      When the item gets a grade 2 question
      Then the prompt is "You declined task #9 for this and nothing has happened since. What is the real state?"

    Scenario: Backoff grows with each nudge
      Given an item has nudge_count 2
      Then its backoff is 12.0 hours

    Scenario: Shadow mode writes the decision but shows nothing
      Given the standup setting shadow is true
      When the tick fires a nudge
      Then an event "nudged" with shadow true is recorded
      And no proposal and no question is written

    Scenario: A nudge that is refused spends nothing
      Given the day closed before the proposal was written
      When the tick fires a nudge
      Then the result carries the error "the day closed before the task was proposed"
      And no nudged event is recorded

  Rule: Answers to the idle question make real transitions

    Scenario: start launches a task with the item text
      Given an item carries the idle question
      When the operator answers "start"
      Then a task is launched with the item text as objective
      And the question is cleared

    Scenario: mine snoozes the item until the next close_at
      Given an item carries the idle question
      When the operator answers "mine"
      Then the item stays in state "open"
      And the item is snoozed until the next 18:30 local time
      And an event "snoozed" with by "mine" is recorded

  Rule: A finished linked task moves its item to awaiting_check

    Scenario: A finished task with no live sibling
      Given an open item has a linked task in state "needs_ack"
      And no linked task of the item is in state proposed, agent_working, needs_you or waiting_external
      When the completed task sweep runs
      Then the item state is "awaiting_check"
      And an event "awaiting_check" is recorded

    Scenario: A live sibling task keeps the item open
      Given an open item has one task in state "done" and one in state "agent_working"
      When the completed task sweep runs
      Then the item state stays "open"

  Rule: The pending work snapshot splits unfinished work by who acts next

    Scenario: Tickets are split by status
      Given instance "app-repo" has tickets in status "planning" and "in_review"
      When GET /api/work/pending runs on that instance
      Then "agent.tickets" counts "planning"
      And "person.tickets" counts "in_review"

    Scenario Outline: Closed tickets are left out
      Given instance "app-repo" has a ticket in status "<status>"
      When the snapshot is read
      Then the ticket is not counted

      Examples:
        | status  |
        | done    |
        | epic    |
        | ignored |

    Scenario: Work items in agent_working wait on the agent, others on a person
      Given instance "app-repo" has a work item in "agent_working" and one in "needs_you"
      When the snapshot is read
      Then "agent.work_items" counts "agent_working"
      And "person.work_items" counts "needs_you"

    Scenario: Closed work items and the asking job are left out
      Given a work item in state "done" and a running job 5
      When the snapshot is read with exclude_job_id 5
      Then neither is counted
      And only queued and running jobs appear under "agent.jobs"
