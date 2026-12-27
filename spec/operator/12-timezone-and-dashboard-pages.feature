Feature: Timezone, the dashboard, the global feed and the config editor
  Stored timestamps are always UTC. FRSHTY_TIMEZONE decides which calendar day is "today" and when local schedules fire.
  Pages render every timestamp in the zone of the reader through one time helper.
  The dashboard at /feed shows the live event feed of one instance. /global merges the feeds of every instance.
  /config edits the raw TOML file of the instance.
  Source: core/tz.py, core/runtime.py, core/scheduler.py, core/tasks/autonomy.py, features/timesheet.py, features/billing.py, manager/staleness.py, web/pages.py, web/observability.py, tests/test_tz.py, tests/test_client_timezone.py

  Rule: FRSHTY_TIMEZONE sets the local zone

    Scenario Outline: The zone is resolved from the environment
      Given FRSHTY_TIMEZONE is <value>
      When the app resolves its local zone
      Then the local zone is "<zone>"

      Examples:
        | value                   | zone                |
        | not set                 | UTC                 |
        | ""                      | UTC                 |
        | "America/Los_Angeles"   | America/Los_Angeles |
        | "Mars/Olympus_Mons"     | UTC                 |

    Scenario: Today follows the configured zone and not the system clock
      Given FRSHTY_TIMEZONE is "America/Los_Angeles"
      And the UTC time is 2026-12-25 03:00
      When the app asks for today
      Then today is 2026-12-24

    Scenario: The local time carries the configured zone
      Given FRSHTY_TIMEZONE is "Asia/Karachi"
      When the app asks for the local time
      Then the time carries the zone "Asia/Karachi"

  Rule: The root page depends on the tickets feature

    Scenario Outline: The root page
      Given the feature "tickets" is <tickets>
      When the operator opens "/"
      Then the browser shows <page>

      Examples:
        | tickets | page                    |
        | on      | the event feed          |
        | off     | "/tasks"                |

  Rule: Each feature reads its day from a stated clock

    Scenario Outline: The clock of each daily decision
      Given FRSHTY_TIMEZONE is "America/Los_Angeles"
      And the UTC time is 2026-12-25 03:00
      When <feature> decides its day
      Then it uses <day>

      Examples:
        | feature                                    | day                                   |
        | the timesheet check                        | 2026-12-24 from FRSHTY_TIMEZONE       |
        | the timesheet default range                | 2026-12-24 as its end                 |
        | the today agent plan date                  | 2026-12-25 from UTC                   |
        | the billing due window                     | 2026-12-24 19:00 local time            |
        | the bill.com reminder bucket               | the date of the host system clock     |
        | the timesheet_underfilled bucket           | the date of the host system clock     |

    Scenario Outline: Local schedules fire at a local hour
      Given FRSHTY_TIMEZONE is "America/Los_Angeles"
      And the feature for "<task>" is enabled
      When the recurring schedules are seeded
      Then "<task>" fires at <hour>:00 in America/Los_Angeles

      Examples:
        | task                 | hour |
        | timesheet_check      | 19   |
        | manager_daily_digest | 9    |
        | today_agent_tick     | 8    |
        | billing_check        | 19   |

  Rule: Pages render timestamps in the zone of the reader

    Scenario Outline: A page may not print a UTC clock
      Given a template or script under templates/ or static/
      When the page code contains <pattern>
      Then the client timezone test fails

      Examples:
        | pattern                                     |
        | toISOString().slice(                        |
        | a slice of an ISO string at index 11        |
        | a slice of an ISO string to 19 characters   |
        | a replace of "T" by a space                 |
        | a timeZone option with a fixed IANA zone    |

    Scenario: The billing grid keeps its calendar-day dates
      Given templates/billing.html formats dates in fmtDate
      When the client timezone test runs
      Then fmtDate is allowed to read UTC parts

    Scenario: Every page that loads the nav loads the time helper
      Given a template includes "frshty-nav.js"
      When the client timezone test runs
      Then the template must also include "frshty-time.js"

  Rule: Pages are served with an instance title

    Scenario Outline: The title names the instance and the page
      Given the instance job key is "alpha"
      And the template title is "<title>"
      When the browser requests the page
      Then the served title is "<served>"

      Examples:
        | title               | served            |
        | frshty              | Alpha - Dashboard |
        | Billing — frshty    | Alpha - Billing   |
        | Today               | Alpha - Today     |

    Scenario Outline: A route serves its template
      When the browser requests GET <path>
      Then the server returns the template "<template>"

      Examples:
        | path        | template        |
        | /           | index.html      |
        | /global     | global.html     |
        | /today      | today.html      |
        | /timesheet  | timesheet.html  |
        | /billing    | billing.html    |
        | /upwork     | upwork.html     |
        | /config     | config.html     |

  Rule: The dashboard reads the event feed and status

    Scenario: The event feed returns relative links
      Given the instance base URL is "http://alpha.localhost"
      And an event links "detail" to "http://alpha.localhost/billing"
      When the browser requests GET /api/events
      Then the event link "detail" is "/billing"

    Scenario: since_hours limits the feed
      When the browser requests GET /api/events?since_hours=2
      Then only events of the last 2 hours are returned

    Scenario Outline: Events are dismissed
      When the browser posts to <path> with <body>
      Then the response status is <status>

      Examples:
        | path                      | body                    | status |
        | /api/events/e1/dismiss    | no body                 | 200    |
        | /api/events/dismiss-batch | {"ids": ["e1", "e2"]}   | 200    |
        | /api/events/dismiss-batch | {"ids": "e1"}           | 400    |
        | /api/events/dismiss-all   | no body                 | 200    |

    Scenario: The status counts unread events by prefix
      Given unread events "slack_mention_detected", "slack_reply_sent" and "invoice_created"
      And an unread "cycle_start" event
      When the browser requests GET /api/status
      Then unread_total is 3
      And counts are slack 2 and invoice 1

    Scenario Outline: The status reports whether the Slack capture is alive
      Given the raw_path file was modified <age> seconds ago
      When the browser requests GET /api/status
      Then slack_alive is <alive>

      Examples:
        | age | alive |
        | 30  | true  |
        | 119 | true  |
        | 300 | false |

    Scenario: A manual poll emits a cron tick
      When the browser posts to /api/poll
      Then a "cron_tick" event with source "manual" is emitted for the instance
      And the response is status "triggered"

  Rule: /global merges the feeds of every instance

    Scenario: The global feed reads the last 8 hours by default
      When the browser requests GET /api/global/events
      Then events of every local instance from the last 8 hours are returned newest first
      And each event carries instance_key and a global_id made of the instance key, a colon and the event id

    Scenario: A remote instance error is reported per instance
      Given remote instance "beta" answers an error
      When the browser requests GET /api/global/events
      Then errors holds "beta"
      And the events of the other instances are still returned

    Scenario: Remote answers are cached for 3 seconds
      Given the global feed was fetched 1 second ago with the same parameters
      When the browser requests GET /api/global/events again
      Then the remote instances are not called

  Rule: /config edits the raw TOML file

    Scenario: The editor loads the config file
      Given the instance config file exists
      When the browser requests GET /api/config/raw
      Then the response holds the file content and its path

    Scenario: The editor saves the content as written
      When the browser posts {"content": "[job]\nkey = \"alpha\"\n"} to /api/config/raw
      Then the config file holds exactly that content
      And the response is ok true

    Scenario Outline: A missing config path is a 404
      Given the instance has no config path
      When the browser sends <method> /api/config/raw with <payload>
      Then the response status is 404
      And the error is "config not found"

      Examples:
        | method | payload           |
        | GET    | no body           |
        | POST   | the JSON object {} |

    Scenario: The summary route returns job, features and run commands
      When the browser requests GET /api/config
      Then the response holds job, features, workspace root and run_commands
