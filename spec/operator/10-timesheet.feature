Feature: Timesheet proposals, recurring entries, autofill and Jira worklogs
  frshty builds a timesheet from real activity: Jira worklogs, git commits, pull request reviews and Claude sessions.
  The operator edits it on /timesheet and submits worklogs to Jira.
  Recurring entries log themselves. Autofill tops a weekday up to its target from the tickets the operator actually worked on.
  Source: features/timesheet.py, features/timesheet_select.py, web/timesheet.py, core/tasks/polls.py, core/runtime.py, core/scheduler.py, core/tz.py, tests/features/test_timesheet_select.py, tests/features/test_timesheet_autofill.py, tests/features/test_timesheet_backtest.py

  Background:
    Given an instance with features.timesheet enabled
    And [jira] base_url, user_env and token_env resolve to credentials

  Rule: The timesheet check runs every day at 19:00 local time

    Scenario: The schedule is seeded at 19:00 in FRSHTY_TIMEZONE
      Given FRSHTY_TIMEZONE is "America/Los_Angeles"
      And the local time is 2026-12-24 10:00
      When the recurring schedules are seeded
      Then "timesheet_check" is scheduled with cadence "daily_19pst" at 2026-12-24 19:00 local time

    Scenario: A seed after 19:00 schedules the next day
      Given the local time is 2026-12-24 20:30
      When the recurring schedules are seeded
      Then "timesheet_check" is scheduled at 2026-12-25 19:00 local time

    Scenario: A missed run does not catch up
      Given "timesheet_check" last ran at 2026-12-20 19:00 local time
      And the process was down until 2026-12-24 12:00
      When the beat advances the schedule
      Then the next run is 2026-12-24 19:00 local time

    Scenario: A disabled feature deletes the schedule
      Given features.timesheet is off
      When the recurring schedules are seeded
      Then no "timesheet_check" schedule exists for the instance

  Rule: Recurring entries log once per day

    Background:
      Given [[timesheet.recurring]] holds ticket "ABC-10", time "30m", days ["mon", "tue", "wed", "thu", "fri"] and label "Standup"

    Scenario: A recurring entry is logged on its day
      Given today is Thursday 2026-12-24 in FRSHTY_TIMEZONE
      And Jira holds no worklog of 0.5 hours on "ABC-10" for today
      When the timesheet_check task runs
      Then a worklog of 1800 seconds is posted to "ABC-10" started "2026-12-24T09:00:00.000+0000"
      And a "scheduled_worklog_queued" event says "Queued 30m on ABC-10"

    Scenario: A recurring entry already logged is not logged twice
      Given Jira holds a worklog of 0.5 hours on "ABC-10" started today
      When the timesheet_check task runs
      Then no worklog is posted to "ABC-10"

    Scenario: A day with no recurring entry does nothing
      Given today is Saturday 2026-12-26
      When the timesheet_check task runs
      Then no worklog is posted
      And autofill does not run

    Scenario: A failed recurring worklog is reported
      Given Jira answers 400 to the worklog post
      When the timesheet_check task runs
      Then a "scheduled_worklog_failed" event carries the Jira answer

    Scenario: The timesheet marks a recurring entry as logged
      Given Jira holds a worklog of 0.5 hours on "ABC-10" for 2026-12-24
      When the browser requests GET /api/timesheet?start=2026-12-24&end=2026-12-24
      Then recurring entry "ABC-10" on 2026-12-24 has logged true
      And dailySummaries for 2026-12-24 maps "ABC-10" to "Standup"

  Rule: Time strings are parsed strictly

    Scenario Outline: A time string becomes seconds
      When the operator logs time "<time>"
      Then the parsed duration is <result>

      Examples:
        | time    | result                                 |
        | 1h      | 3600 seconds                           |
        | 30m     | 1800 seconds                           |
        | 1h 30m  | 5400 seconds                           |
        | 1.5h    | 5400 seconds                           |
        | 0.5m    | refused as "invalid time format: 0.5m" |
        | abc     | refused as "invalid time format: abc"  |

  Rule: The operator submits worklogs to Jira

    Scenario Outline: The log route checks its fields
      When the browser posts <body> to /api/timesheet/log
      Then the response status is <status>

      Examples:
        | body                                                    | status |
        | ticket "ABC-123", date "2026-12-24" and time "2h"        | 200    |
        | ticket "ABC-123" and date "2026-12-24" with no time      | 400    |
        | ticket "ABC-123", date "2026-12-24" and time "soon"      | 400    |

    Scenario: Jira not configured refuses the worklog
      Given [jira] base_url is empty
      When the browser posts ticket "ABC-123", date "2026-12-24" and time "2h" to /api/timesheet/log
      Then the response status is 400
      And the error is "jira not configured"

    Scenario: A logged worklog drops the cached day and raises an event
      When the browser posts ticket "ABC-123", date "2026-12-24" and time "2h" to /api/timesheet/log
      Then the cached day 2026-12-24 is dropped
      And a "timesheet_logged" event says "Logged 2h on ABC-123 for 2026-12-24"

    Scenario: An existing worklog is updated
      When the browser sends PUT /api/timesheet/worklog with ticket "ABC-123", worklog_id "9001" and time "3h"
      Then Jira receives timeSpentSeconds 10800 for worklog "9001" of "ABC-123"
      And every cached day is dropped

    Scenario: An update with a missing field is refused
      When the browser sends PUT /api/timesheet/worklog with ticket "ABC-123" and time "3h"
      Then the response status is 400
      And the error is "ticket, worklog_id, and time required"

  Rule: The timesheet view is built from activity and cached

    Scenario: The default range is the last 30 days
      Given today is 2026-12-24 in FRSHTY_TIMEZONE
      When the browser requests GET /api/timesheet
      Then the range is 2026-11-24 to 2026-12-24

    Scenario: A day with 8 or more logged hours is cached
      Given Jira holds 8 hours of worklogs for 2026-12-22
      When the timesheet is built for 2026-12-22
      Then day 2026-12-22 is stored in "timesheet_cache.json"

    Scenario: A full range from the cache fetches no worklogs, commits or reviews
      Given every day of the range is cached
      When the timesheet is built for the range
      Then Jira worklogs, git commits and pull request reviews are not fetched
      But Claude sessions are still read

    Scenario: force=true clears the cache of the range
      Given every day of the range is cached
      When the browser requests GET /api/timesheet with force true
      Then every day of the range is fetched again

    Scenario: A ticket key is extracted from a branch or message
      Given a commit on branch "feature/abc-123-login-fix"
      When the timesheet groups activity
      Then the commit counts toward ticket "ABC-123"

  Rule: Autofill tops up today from the tickets in flight

    Background:
      Given [timesheet] auto_fill is true

    Scenario Outline: Autofill runs only inside its window
      Given [timesheet] fill_window is not set
      And today is a weekday
      And the local hour is <hour>
      When the timesheet_check task reaches autofill
      Then autofill <outcome>

      Examples:
        | hour | outcome         |
        | 17   | does not run    |
        | 18   | runs            |
        | 19   | runs            |
        | 20   | does not run    |

    Scenario: Autofill does not run on a weekend
      Given today is a Saturday
      When the timesheet_check task reaches autofill
      Then autofill does not run

    Scenario: Autofill runs once per day
      Given the "timesheet_fill" state marks today as filled
      When the timesheet_check task reaches autofill
      Then autofill does not run

    Scenario: A full day records itself and logs nothing
      Given [timesheet] fill_target is not set
      And 8 hours are logged today
      When autofill runs
      Then today is marked filled with no entries
      And no worklog is posted

    Scenario: Autofill fills the gap after recurring entries
      Given 5 hours are logged today
      And a recurring entry of 30m is pending today
      When autofill runs
      Then autofill allocates 2.5 hours

    Scenario: Autofill logs an in-flight ticket
      Given ticket "ABC-123" is assigned to the operator, in status "In Progress" and has commits today
      And 6 hours are logged today
      When autofill runs
      Then 2.0h is logged on "ABC-123"
      And an "auto_fill_logged" event names the ticket, the hours and the tier

    Scenario: Autofill skips a ticket assigned to somebody else
      Given the only active ticket is assigned to another account
      When autofill runs
      Then no worklog is posted
      And an "auto_fill_skipped" event says "No eligible tickets found for auto-fill (accepted the gap)"

    Scenario: The operator account id comes from bitbucket or jira
      Given [bitbucket] user_account_id is empty
      And [jira] user_account_id is "acc-1"
      When the timesheet is built
      Then userAccountId is "acc-1"

  Rule: The selector walks four tiers and respects estimate headroom

    Scenario Outline: A ticket is eligible in a tier
      Given a ticket in progress since <in_progress>
      And its last commit on <last_commit>
      And <headroom>
      And it has recent activity
      When the selector fills day 2026-12-22
      Then the first allocation tier is "<tier>"

      Examples:
        | in_progress | last_commit | headroom                    | tier           |
        | 2026-12-21  | 2026-12-23  | estimate headroom remains   | strict         |
        | 2026-12-21  | 2026-12-22  | estimate headroom remains   | same_day       |
        | 2026-12-22  | 2026-12-22  | estimate headroom remains   | in_flight      |

    Scenario Outline: A terminal ticket is never selected
      Given a ticket with status "<status>" and activity on the day
      When the selector fills the day
      Then the ticket gets no allocation

      Examples:
        | status    |
        | Done      |
        | Closed    |
        | Resolved  |
        | Merged    |
        | Cancelled |
        | Released  |
        | Won't Do  |

    Scenario: Nothing qualifies and the gap is accepted
      Given no ticket was in progress on the day
      When the selector fills the day
      Then there are no allocations

    Scenario: Hours spill to a second ticket when headroom runs out
      Given ticket "ABC-1" has estimate 10 hours, 8 hours logged and 3 commits on the day
      And ticket "ABC-2" has estimate 10 hours, 4 hours logged and 1 commit on the day
      And 8 hours remain on the day
      When the selector fills the day
      Then "ABC-1" gets 2.0 hours and "ABC-2" gets 6.0 hours

    Scenario: The selector never logs past the estimate
      Given the only eligible ticket has estimate 10 hours and 8 hours logged
      And 8 hours remain on the day
      When the selector fills the day
      Then the ticket gets 2.0 hours
      And the other 6 hours stay a gap

    Scenario: A ticket with its estimate used up gets nothing in any tier
      Given the only active ticket has estimate 10 hours and 10 hours logged
      When the selector fills the day
      Then there are no allocations

    Scenario: A ticket with no estimate is uncapped
      Given the only eligible ticket has no estimate
      And 8 hours remain on the day
      When the selector fills the day
      Then the ticket gets 8.0 hours

    Scenario: A day already at target gets nothing
      Given the day has 8 hours logged against a target of 8
      When the selector fills the day
      Then there are no allocations

    Scenario: A duplicate demand day is an error
      Given two demands for day 2026-12-22
      When the selector runs
      Then it raises "duplicate demand day: 2026-12-22"

    Scenario Outline: Selection settings come from [timesheet.selection]
      Given [timesheet.selection] <key> is not set
      When the selection config is read
      Then <key> is <value>

      Examples:
        | key             | value |
        | recency_days    | 7     |
        | max_chunk_hours | 8.0   |
        | w_review        | 4.0   |
        | w_commit        | 3.0   |
        | w_session       | 1.0   |
        | w_headroom      | 2.0   |
        | w_recency       | 2.0   |

  Rule: The backtest compares predicted tickets to logged tickets

    Scenario: The backtest reports agreement per weekday
      When the browser requests GET /api/timesheet/backtest?start=2026-12-14&end=2026-12-18
      Then the response holds weekdays 5, compared_days, matched_days, agreement and per_day

    Scenario Outline: A bad range is refused
      When the browser requests GET /api/timesheet/backtest?start=<start>&end=<end>
      Then the response status is 400
      And the error is "invalid date range"

      Examples:
        | start      | end        |
        | 2026-12-18 | 2026-12-14 |
        | yesterday  | 2026-12-14 |
