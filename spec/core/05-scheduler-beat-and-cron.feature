Feature: Scheduler, beat thread, cron ticker and quiet hours
  A cron ticker emits cron_tick events per instance on a cadence that slows at night.
  A beat thread fires recurring rows of the scheduler table every 60 seconds.
  A scheduler_check job fires legacy oneshot rows.
  Turning a feature off deletes its recurring row on the next start.
  Source: core/runtime.py, core/beat.py, core/scheduler.py, features/billing.py, features/autopilot.py, tests/core/test_cron_quiet_hours.py, tests/core/test_scheduler.py, tests/test_scheduler_beat.py, tests/core/test_slack_watch.py

  Rule: Quiet hours decide whether a clock hour is quiet

    Scenario Outline: A quiet window can wrap midnight
      Given the quiet hours are <window>
      When the local time is <time>
      Then the hour is <quiet>

      Examples:
        | window   | time  | quiet  |
        | [20, 7]  | 22:30 | quiet  |
        | [20, 7]  | 03:00 | quiet  |
        | [20, 7]  | 12:00 | active |
        | [20, 7]  | 20:00 | quiet  |
        | [20, 7]  | 07:00 | active |
        | [1, 5]   | 01:00 | quiet  |
        | [1, 5]   | 05:00 | active |
        | [3, 3]   | 12:00 | active |

    Scenario Outline: Quiet settings come from the job block
      Given the job block is <job>
      Then the quiet hours are <hours> and the quiet cadence is <cadence> seconds

      Examples:
        | job                          | hours   | cadence |
        | {}                           | (20, 7) | 1800    |
        | {"quiet_hours": []}          | none    | 1800    |
        | {"quiet_hours": [22, 6]}     | (22, 6) | 1800    |
        | {"quiet_cadence": 600}       | (20, 7) | 600     |

  Rule: The cron ticker emits one cron_tick per instance when its interval elapsed

    Scenario Outline: The interval depends on quiet hours
      Given instance "alpha" has job block <job>
      And the last cron_tick for "alpha" was <elapsed> seconds ago
      When the ticker wakes at local time <time>
      Then a cron_tick for "alpha" is <emitted>

      Examples:
        | job                                          | elapsed | time  | emitted     |
        | {"quiet_hours": [20, 7]}                     | 400     | 12:00 | emitted     |
        | {"quiet_hours": [20, 7]}                     | 100     | 12:00 | not emitted |
        | {"quiet_hours": [20, 7], "tick_interval": 30} | 31     | 12:00 | emitted     |
        | {"quiet_hours": [20, 7], "tick_interval": 30} | 20     | 12:00 | not emitted |
        | {"quiet_hours": [20, 7], "quiet_cadence": 1800} | 2000 | 23:00 | emitted     |
        | {"quiet_hours": [20, 7], "quiet_cadence": 1800} | 1000 | 23:00 | not emitted |
        | {"quiet_hours": []}                          | 400     | 23:00 | emitted     |
        | {"quiet_hours": []}                          | 100     | 23:00 | not emitted |

    Scenario: The cron_tick event carries the source "cron" and the UTC time
      When the ticker emits a cron_tick for "alpha"
      Then the event has source "cron", kind "cron_tick" and payload key "at"

    Scenario Outline: The ticker sleeps for the smallest interval, at least 15 seconds
      Given the loaded instances have tick intervals <intervals>
      And <slack> instance watches a filtered Slack capture
      Then the ticker sleeps <sleep> seconds between wakes

      Examples:
        | intervals | slack | sleep |
        | 360       | no    | 360   |
        | 360, 30   | no    | 30    |
        | 360, 1    | no    | 15    |
        | 360       | one   | 15    |

    Scenario: An error for one instance does not stop the ticker
      Given the config of instance "alpha" raises an error when read
      When the ticker wakes
      Then a "cron_emit_error" event is written
      And the other instances still get their cron_tick

  Rule: A growing Slack capture raises slack_tick outside quiet hours

    Scenario: A capture that grew raises a slack_tick and opens a settle window
      Given instance "alpha" has feature "slack" on and a filtered capture file
      And the capture size or modification time changed since the last wake
      When the ticker wakes in active hours
      Then a "slack_tick" event with source "slack_watch" is emitted for "alpha"
      And a settle deadline of now plus the settle seconds plus 5 seconds is kept

    Scenario: The end of a settle window raises another slack_tick
      Given a kept settle deadline has passed
      And the capture did not change
      When the ticker wakes in active hours
      Then a "slack_tick" event is emitted
      And the passed deadline is dropped

    Scenario: Each capture write keeps its own settle window
      Given a settle deadline is open for an earlier message
      When a new message changes the capture
      Then both deadlines are kept

    Scenario: A capture first seen after a restart counts as growth
      Given the ticker has no mark for the capture
      When the ticker wakes
      Then a "slack_tick" event is emitted

    Scenario: Quiet hours suppress slack_tick
      Given the local time is inside the quiet hours of "alpha"
      When the capture grows
      Then no "slack_tick" event is emitted

    Scenario: A raw capture is not watched
      Given the capture of "alpha" is the raw messages.jsonl and no filtered log exists
      Then the ticker raises no slack_tick for "alpha"

    Scenario: An unreadable capture marks as size 0 and time 0
      Given the capture file cannot be stat-ed
      Then its mark is (0, 0)

  Rule: The beat thread fires recurring rows in one transaction

    Scenario: A due recurring row queues its task and advances
      Given a recurring row "timesheet_check" for instance "alpha" whose run_at has passed
      When the beat fires
      Then a "timesheet_check" job is queued for instance "alpha" with the row payload
      And the row run_at moves to the next window
      And the row data records last_run_at as now
      And a "beat_fired" event names the instance, the task and the next run

    Scenario: The beat wakes every 60 seconds
      When the event system starts with default arguments
      Then the beat thread fires every 60 seconds

    Scenario Outline: Rows the beat does not fire
      Given a due scheduler row that <shape>
      When the beat fires
      Then no job is queued for that row

      Examples:
        | shape                         |
        | is a oneshot row              |
        | has data that is not JSON     |
        | has no task                   |
        | has an unparseable run_at     |

    Scenario: A beat error is reported and the thread goes on
      Given firing the recurring rows raises an exception
      When the beat wakes
      Then a "beat_error" event is written
      And the beat wakes again after its interval

  Rule: Cadences compute the next run from the scheduled time, with no catch-up

    Scenario Outline: Next run for a cadence
      Given a recurring row with cadence "<cadence>" scheduled at <prev>
      And now is <now>
      When the next run is computed
      Then the next run is <next>

      Examples:
        | cadence          | prev                 | now                  | next                                    |
        | every_15m        | 10:00                | 10:01                | 10:15                                   |
        | every_15m        | 10:00                | 11:07                | 11:15                                   |
        | every_0m         | 10:00                | 10:01                | 11:00                                   |
        | every_xm         | 10:00                | 10:01                | 11:00                                   |
        | daily_19pst      | day 1 at 19:00 local | day 1 at 19:01 local | day 2 at 19:00 local                    |
        | daily_19pst      | day 1 at 19:00 local | day 4 at 08:00 local | day 4 at 19:00 local                    |
        | daily_3_local    | day 1 at 03:00 local | day 1 at 03:05 local | day 2 at 03:00 local                    |
        | daily_24_local   | 10:00                | 10:01                | 11:00                                   |
        | unknown          | 10:00                | 10:01                | 11:00                                   |

    Scenario: A jittered cadence moves by at most the spread
      Given a recurring row with cadence "every_30m_jitter_5m"
      When the next run is computed at now
      Then the next run is between now plus 25 minutes and now plus 35 minutes

    Scenario: The jitter spread is capped below the interval
      Given a recurring row with cadence "every_10m_jitter_30m"
      Then the spread used is 9 minutes

    Scenario Outline: Billing cadences follow the billing fire time
      Given a recurring row with cadence "<cadence>"
      When the next run is computed
      Then the next run is <rule> at 19:00 in the local zone, after now

      Examples:
        | cadence | rule                                 |
        | weekly  | the next Friday                      |
        | monthly | the last day of the month            |

  Rule: Start-up seeds a recurring row for each enabled feature and deletes the others

    Scenario Outline: Seeded recurring rows
      Given instance "alpha" has <setting>
      When the event system starts
      Then the scheduler holds row "<key>" with cadence "<cadence>"

      Examples:
        | setting                                         | key                  | cadence                |
        | features.billing on with billing_freq "monthly" | billing_check        | monthly                |
        | features.billing on and no billing_freq         | billing_check        | weekly                 |
        | features.timesheet on                           | timesheet_check      | daily_19pst            |
        | prd.enabled on and pm_agent unset               | pm_post_shipping     | weekly                 |
        | manager.enabled on and no cadence               | manager_daily_digest | daily_9_local          |
        | global_watch.enabled on and no interval_minutes | global_watch         | every_15m              |
        | live_check enabled                              | work_live_check      | every_60m              |
        | memory check enabled                            | memory_stale_check   | every_1440m            |
        | dream enabled                                   | work_dream           | daily_4_local          |
        | today_agent.enabled on and no cadence           | today_agent_tick     | daily_8_local          |
        | any config                                      | log_retention        | daily_3_local          |
        | standup.enabled on with open_at "09:00"         | standup_open         | daily_9_local          |
        | standup.enabled on with close_at "18:30"        | standup_close        | daily_19_local         |

    Scenario Outline: A disabled feature loses its row on start-up
      Given the scheduler holds row "<key>" for instance "alpha"
      And <setting> is off for instance "alpha"
      When the event system starts
      Then the scheduler holds no row "<key>" for instance "alpha"

      Examples:
        | key                  | setting                |
        | billing_check        | features.billing       |
        | timesheet_check      | features.timesheet     |
        | pm_post_shipping     | prd.enabled            |
        | manager_daily_digest | manager.enabled        |
        | global_watch         | global_watch.enabled   |
        | today_agent_tick     | today_agent.enabled    |
        | autopilot_sweep      | autopilot              |
        | standup_open         | standup.enabled        |
        | standup_close        | standup.enabled        |

    Scenario: A standup close with minutes rounds up to the next hour
      Given standup close_at is "18:30"
      When the rows are seeded
      Then standup_close fires at 19:00 local

    Scenario: An invalid standup clock falls back to the default
      Given standup open_at is "25:99"
      When the rows are seeded
      Then standup_open fires at 09:00 local

    Scenario: An earlier existing global_watch run is kept
      Given the global_watch row runs in 5 minutes
      And interval_minutes is 15
      When the rows are seeded
      Then the global_watch row still runs in 5 minutes

    Scenario: A re-seed keeps last_run_at of a recurring row
      Given recurring row "timesheet_check" has last_run_at set
      When the row is upserted again
      Then last_run_at is unchanged

    Scenario: An autopilot row in the future is kept
      Given autopilot is enabled and its row runs later than now
      When the rows are seeded
      Then the autopilot_sweep row keeps its run time
      And its cadence is "every_<interval>m_jitter_<jitter>m"

    Scenario: A new autopilot row runs between 60 seconds and one interval from now
      Given autopilot is enabled and has no row
      When the rows are seeded
      Then the first autopilot_sweep run is between now plus 60 seconds and now plus the interval

  Rule: Oneshot rows fire from scheduler_check and are deleted

    Scenario: schedule writes a oneshot row and an event
      When a caller schedules action "create_pr" for key "ABC-123" at a future time
      Then the scheduler holds a oneshot row with action "create_pr" and run_at in UTC
      And a "scheduled" event shows the time in the local zone

    Scenario: A due oneshot row runs its action and is deleted
      Given a oneshot row "ABC-123" with action "create_pr" in the past
      When scheduler_check runs
      Then a "schedule_fired" event is written
      And the action runs
      And the row is deleted

    Scenario: A failing oneshot action is reported and the row is still deleted
      Given a due oneshot row whose action raises
      When scheduler_check runs
      Then a "schedule_exec_failed" event is written
      And the row is deleted

    Scenario: A future oneshot row stays
      Given a oneshot row with run_at in 2099
      When scheduler_check runs
      Then the action does not run and the row stays

    Scenario: scheduler_check ignores recurring rows
      Given a recurring row whose run_at has passed
      When scheduler_check runs
      Then the row is not executed and not deleted

    Scenario: A scheduled PR is held while the scope review has not passed
      Given ticket "ABC-123" has status "pr_ready" and pr_scheduled_at set
      And its consensus scope review state is neither "disabled" nor "pass"
      When the "create_pr" oneshot fires
      Then no PR is created
      And pr_scheduled_at is removed from the ticket
      And a "ticket_pr_creation_held" event is written

    Scenario: A scheduled PR for a ticket not in pr_ready does nothing
      Given ticket "ABC-123" has status "in_review"
      When the "create_pr" oneshot fires
      Then no PR is created

    Scenario: delete_instance drops every row of an instance
      Given instance "ghost" holds 3 scheduler rows
      When delete_instance runs for "ghost"
      Then it returns 3 and the rows are gone

  Rule: Delay and target times respect quiet hours and work hours

    Scenario Outline: A delayed time inside the quiet hours moves to the quiet end
      Given the quiet hours are [23, 7]
      And the delay lands at <landed> local
      When compute_delay_time runs
      Then the result is <result> local, where xx is a random minute

      Examples:
        | landed        | result         |
        | day 1 23:30   | day 2 07:xx    |
        | day 2 03:00   | day 2 07:xx    |
        | day 1 15:00   | day 1 15:00    |

    Scenario: compute_target_time lands inside work hours on a weekday
      Given an estimate of 28800 seconds and work hours [9, 17]
      When compute_target_time runs from a Friday
      Then the result is on a weekday between 09:00 and 16:59
