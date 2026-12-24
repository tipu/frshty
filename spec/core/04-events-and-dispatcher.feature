Feature: Events and the dispatcher
  A dispatcher thread reads undispatched rows from the events table.
  It fans each row out to tasks through registered routes and marks the row dispatched.
  Dispatch happens once per event row.
  Source: core/event_bus.py, core/tasks/routes.py, core/events.py, core/queue.py, tests/core/test_events.py

  Background:
    Given the dispatcher runs with the loaded instance registries

  Rule: The dispatcher drains events in id order

    Scenario: A drain reads up to 50 undispatched events
      Given 70 undispatched events
      When the dispatcher drains once
      Then it handles the 50 events with the lowest ids
      And it drains again without waiting

    Scenario: An empty table makes the dispatcher wait one poll interval
      Given no undispatched event
      When the dispatcher drains
      Then it waits 1 second before the next drain

    Scenario: A routed event queues jobs and is marked routed
      Given a "ticket_advance" event for instance "alpha" with payload ticket_key "ABC-123"
      When the dispatcher drains
      Then an "advance_ticket" job for ticket "ABC-123" on instance "alpha" is queued
      And the job records the event id as triggering_event_id
      And the job carries the root_job_id of the event
      And the event is marked dispatched with reason "routed"

    Scenario: An event no route matches is marked unrouted
      Given an event of kind "something_else"
      When the dispatcher drains
      Then no job is queued
      And the event is marked dispatched with reason "unrouted"

    Scenario: A payload that is not JSON is read as empty
      Given an event whose payload is not valid JSON
      When the dispatcher drains
      Then the routes see an empty payload

    Scenario: A failing matcher is skipped
      Given a route matcher that raises an exception
      When the dispatcher drains an event
      Then a "dispatcher_match_error" event is written
      And the other routes still see the event

    Scenario: A failing handler queues nothing but still marks the event
      Given a route handler that raises an exception
      When the dispatcher drains a matching event
      Then a "dispatcher_handler_error" event is written
      And the event is marked dispatched with reason "routed"

    Scenario: A crash in a drain does not stop the thread
      Given reading the events table raises an exception
      When the dispatcher loop runs
      Then a "dispatcher_error" event is written
      And the dispatcher waits one poll interval and tries again

  Rule: Routes map event kinds to tasks

    Scenario Outline: Single-task routes
      Given an event of kind "<kind>" for instance "alpha" with payload <payload>
      When the dispatcher drains
      Then a "<task>" job is queued with ticket "<ticket>" and payload <job_payload>

      Examples:
        | kind                | payload                                                    | task                | ticket  | job_payload             |
        | ticket_advance      | {"ticket_key": "ABC-123"}                                  | advance_ticket      | ABC-123 | {}                      |
        | ui_retry            | {"task": "scope_review", "ticket_key": "ABC-123", "payload": {"a": 1}} | scope_review | ABC-123 | {"a": 1}       |
        | ui_set_state        | {"target": "blocked", "ticket_key": "ABC-123"}             | set_state           | ABC-123 | {"target": "blocked"}   |
        | ui_notes            | {"note": "retry", "ticket_key": "ABC-123"}                 | apply_note_reset    | ABC-123 | {"note": "retry"}       |
        | pm_findings_written | {"ticket_key": "ABC-123"}                                  | address_pm_findings | ABC-123 | {}                      |

    Scenario: A slack_tick queues one conversation scan when slack is on
      Given instance "alpha" has feature "slack" on
      When a "slack_tick" event for instance "alpha" is dispatched
      Then exactly one "slack_conversation_scan" job is queued for instance "alpha"

    Scenario: A slack_tick for an instance without slack queues nothing
      Given instance "alpha" has feature "slack" off
      When a "slack_tick" event for instance "alpha" is dispatched
      Then no job is queued

  Rule: A cron tick fans out to the periodic tasks of each enabled feature

    Scenario: A cron tick with an instance key targets only that instance
      Given instances "alpha" and "beta" are loaded
      When a "cron_tick" event for instance "alpha" is dispatched
      Then every queued job belongs to instance "alpha"

    Scenario: A cron tick without an instance key targets every instance
      Given instances "alpha" and "beta" are loaded
      When a "cron_tick" event with no instance key is dispatched
      Then jobs are queued for both "alpha" and "beta"

    Scenario: Every instance always gets the housekeeping tasks
      Given instance "alpha" has every feature off
      When a "cron_tick" event for instance "alpha" is dispatched
      Then the queued tasks are exactly "scheduler_check", "dep_store_gc" and "tmp_gc"

    Scenario Outline: Feature flags add tasks to the fan-out
      Given instance "alpha" has only <flags> on
      When a "cron_tick" event for instance "alpha" is dispatched
      Then the queued tasks include <tasks>

      Examples:
        | flags                     | tasks                                                                                     |
        | tickets                   | scan_tickets, poll_own_prs, pr_worktree_gc, watchdog_scan                                 |
        | review_prs                | poll_own_prs, poll_peer_reviews, review_worktree_gc, pr_worktree_gc, watchdog_scan        |
        | review_prs and auto_review | poll_reviewer                                                                            |
        | pr_autofix                | poll_pr_autofix, pr_worktree_gc                                                           |
        | billing                   | poll_billing_invoices                                                                     |
        | slack                     | slack_scan, slack_conversation_scan                                                       |
        | upwork                    | upwork_scan                                                                               |
        | direct_inbox              | direct_inbox_scan                                                                         |
        | prd.enabled               | parse_prd                                                                                 |
        | standup.enabled           | standup_tick                                                                              |

    Scenario: review_prs without auto_review does not poll the reviewer
      Given instance "alpha" has "review_prs" on and "auto_review" off
      When a "cron_tick" event for instance "alpha" is dispatched
      Then no "poll_reviewer" job is queued

    Scenario: billing_check and timesheet_check are not in the cron fan-out
      Given instance "alpha" has "billing" and "timesheet" on
      When a "cron_tick" event for instance "alpha" is dispatched
      Then no "billing_check" or "timesheet_check" job is queued

    Scenario: A cron tick for an unknown instance queues nothing
      When a "cron_tick" event for instance "ghost" is dispatched
      Then no job is queued

  Rule: Config triggers run registered actions

    Scenario: A trigger whose on matches the event runs its action
      Given the action "schedule_pr" is registered
      And the config has a trigger on "ticket_ready" with action "schedule_pr"
      When event "ticket_ready" is dispatched through core.events
      Then the "schedule_pr" action runs with the payload, the trigger and the config

    Scenario: A trigger with an unregistered action does nothing
      Given the config has a trigger on "ticket_ready" with action "missing"
      When event "ticket_ready" is dispatched through core.events
      Then no action runs
