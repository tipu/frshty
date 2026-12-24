Feature: Scheduled pull request creation and the /scheduled page
  The schedule_pr action picks a time to open a ticket pull request, so the pull
  request lands at a plausible moment instead of the second the work finishes.
  The /scheduled page lists pending pull request creations, recurring tasks,
  timesheet rows that config derives, and tickets that wait for CI.
  Source: actions/schedule_pr.py, core/scheduler.py, web/scheduling.py, web/pages.py

  Rule: schedule_pr picks the run time from a delay or from the estimate

    Scenario: A delay window picks a time outside quiet hours
      Given the trigger sets delay_hours [2, 4]
      And the trigger sets no quiet_hours
      When schedule_pr runs for the ticket PROJ-1
      Then the run time is between 2 and 4 hours from now
      And a run time that falls from 23:00 to 07:00 local moves to 07:00 plus a random minute
      And a "create_pr" row is scheduled for PROJ-1 with the slug and the branch
      And the ticket state holds pr_scheduled_at as the run time

    Scenario: The delay uses the trigger time zone
      Given the trigger sets delay_hours [1, 1] and the timezone "Asia/Karachi"
      When schedule_pr runs for the ticket PROJ-1
      Then the quiet hours are read in "Asia/Karachi"

    Scenario: The estimate spreads the run time over working days
      Given the trigger sets no delay_hours
      And the payload has estimate_seconds 57600 and a discovered_at time
      When schedule_pr runs for the ticket PROJ-1
      Then the run time is 2 working days after discovered_at, moved by up to 3 hours of jitter
      And a run time before 09:00 moves to 09:00 plus a random minute
      And a run time at or after 17:00 moves to 16:00 plus a random minute
      And a run time on a Saturday or a Sunday moves to the next Monday

    Scenario: A small estimate counts as half a working day
      Given the payload has estimate_seconds 3600 and a discovered_at time
      When schedule_pr runs for the ticket PROJ-1
      Then the target is 4 clock hours after discovered_at before the jitter
      And the work-hours clamp then applies

    Scenario Outline: Missing estimation data skips the schedule
      Given the trigger sets no delay_hours
      And the payload <gap>
      When schedule_pr runs for the ticket PROJ-1
      Then the event "schedule_pr_skipped" is emitted
      And no row is scheduled

      Examples:
        | gap                          |
        | has no estimate_seconds      |
        | has estimate_seconds 0       |
        | has no discovered_at         |

  Rule: The /scheduled page lists every pending item by run time

    Scenario: The page is served
      When the operator opens "/scheduled"
      Then the page "scheduled.html" is returned

    Scenario Outline: The type of a scheduler row
      Given the scheduler holds a row <row>
      When the client calls GET "/api/scheduled"
      Then the item has the type "<type>" and the source "scheduler"
      And the item is mutable

      Examples:
        | row                                    | type         |
        | of kind "recurring"                    | recurring    |
        | with the action "create_pr"            | scheduled_pr |
        | with another one-shot action           | oneshot      |

    Scenario: Recurring timesheet entries appear as read-only rows
      Given timesheet.recurring has an entry for the ticket "OPS-1" on "mon" and "wed"
      When the client calls GET "/api/scheduled"
      Then the list holds a "recurring_virtual" row for each Monday and Wednesday of the next 7 days
      And each row fires at 19:00 local time
      And each row has the source "config", the task "log_worklog" and mutable false
      And a row whose time has passed is left out

    Scenario: Items sort by run time
      Given the scheduler holds rows at 10:00 and 08:00
      When the client calls GET "/api/scheduled"
      Then the 08:00 row comes first

    Scenario Outline: A ticket that waits for CI is listed
      Given the ticket PROJ-1 is <status>
      And its ci_passed is <ci_passed>
      And its ci_fix_attempts is <attempts>
      When the client calls GET "/api/scheduled"
      Then the list <outcome> a "ci_pending" row for PROJ-1

      Examples:
        | status     | ci_passed | attempts | outcome         |
        | in_review  | unset     | 0        | holds           |
        | in_review  | true      | 0        | does not hold   |
        | in_review  | unset     | 1        | does not hold   |
        | pr_ready   | unset     | 0        | does not hold   |

    Scenario: A ci_pending row carries the checks window and the pull requests
      Given the ticket PROJ-1 is in_review and waits for CI
      When the client calls GET "/api/scheduled"
      Then the ci_pending row holds checks_started_at, the branch and the pull requests

  Rule: The operator can move a scheduler row

    Scenario: A valid reschedule updates the row
      Given the scheduler holds the row "PROJ-1"
      When the client posts run_at "2026-12-28T10:00:00+05:00" to "/api/scheduled/PROJ-1/reschedule"
      Then the row run time is stored in UTC
      And the response status is "updated" with the UTC run time
      And the event "schedule_updated" is emitted

    Scenario Outline: A refused reschedule
      Given the scheduler holds the row "PROJ-1"
      When the client posts <body> to "/api/scheduled/<key>/reschedule"
      Then the response status is <status>

      Examples:
        | key                           | body                  | status |
        | config:timesheet:OPS-1:2026-12-28 | a valid run_at    | 405    |
        | PROJ-9                        | a valid run_at        | 404    |
        | PROJ-1                        | no run_at             | 400    |
        | PROJ-1                        | run_at "next tuesday" | 400    |
