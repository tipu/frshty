Feature: Supervisor, MCP server and event log retention
  supervisor.py watches every discovered instance and restarts a dead one.
  mcp_server.py exposes inspection and control across instances as MCP tools.
  The event feed lives in log_events, and a daily job prunes it.
  Source: supervisor.py, mcp_server.py, core/discovery.py, core/log.py, core/loops.py, core/blocked.py, tests/core/test_supervisor_sqlite.py, tests/core/test_log_retention.py, tests/core/test_event_loop_block.py

  Rule: The supervisor polls every 120 seconds

    Background:
      Given the supervisor discovered instances "alpha" and "beta"

    Scenario: No discovered instance is a warning
      Given discovery finds no instance
      When the supervisor polls
      Then it logs "No instances discovered"

    Scenario: Healthy instances need nothing
      Given "/api/status" answers for every instance
      And no unread event name contains "error"
      When the supervisor polls
      Then it logs "All instances healthy"

    Scenario: An unresponsive instance is restarted
      Given "/api/status" of "alpha" answers with an error
      When the supervisor polls
      Then it kills the process on the port of "alpha" with "fuser -k <port>/tcp"
      And it starts "uv run python frshty.py <config path>" in a new session
      And it appends the output to "<FRSHTY_ROOT>/alpha_stdout.log"

    Scenario: An error event triggers a poll cycle
      Given an unread event of "beta" is named "scan_error"
      When the supervisor polls
      Then it posts "/api/poll" to "beta"

    Scenario Outline: The autofix budget per instance and problem
      Given problem "unresponsive" on "alpha" was auto-fixed <count> times, last <age> seconds ago
      When the supervisor sees the problem again
      Then it <action>

      Examples:
        | count | age  | action                                   |
        | 1     | 600  | auto-fixes it again                      |
        | 1     | 100  | escalates it instead                     |
        | 3     | 600  | escalates it instead                     |

    Scenario: An escalation runs Claude Code in the frshty checkout
      Given the autofix budget for a problem is spent
      And no escalation for it ran in the last 1800 seconds
      When the supervisor escalates
      Then Claude Code runs with a prompt that names the instance and the problem, with a 900 second timeout

    Scenario: An escalation on cooldown is skipped
      Given an escalation for the problem ran 600 seconds ago
      When the supervisor escalates
      Then it logs "escalation on cooldown"

    Scenario: Supervisor state lives in the database
      When the supervisor saves its state
      Then supervisor_actions and supervisor_escalations are rewritten in one transaction
      And the next start reads them back

    Scenario: The supervisor log rotates
      Then "<FRSHTY_ROOT>/supervisor.log" rotates at 5000000 bytes with 3 backups

  Rule: MCP tools fan out to the discovered instances

    Scenario Outline: Read tools call one instance or all
      When the MCP tool "<tool>" runs <scope>
      Then it calls "<method> <path>" on <targets>

      Examples:
        | tool          | scope                  | method | path                     | targets          |
        | get_tickets   | with no instance       | GET    | /api/tickets/list        | every instance   |
        | get_tickets   | with instance "alpha"  | GET    | /api/tickets/list        | "alpha" only     |
        | get_events    | with unread true       | GET    | /api/events?unread=true  | every instance   |
        | get_reviews   | with no instance       | GET    | /api/reviews             | every instance   |
        | get_scheduled | with no instance       | GET    | /api/scheduled           | every instance   |
        | get_raw_tickets | with no instance     | GET    | /api/raw/tickets         | every instance   |
        | get_raw_prs   | with no instance       | GET    | /api/raw/prs             | every instance   |
        | trigger_cycle | with no instance       | POST   | /api/poll                | every instance   |
        | list_instances | with no argument      | GET    | /api/status              | every instance   |

    Scenario Outline: Control tools act on one ticket
      When the MCP tool "<tool>" runs for instance "alpha" and ticket "ABC-123"
      Then it calls "<method> <path>" on "alpha"

      Examples:
        | tool                 | method | path                              |
        | get_ticket_detail    | GET    | /api/tickets/ABC-123/detail       |
        | restart_ticket       | POST   | /api/tickets/ABC-123/restart      |
        | change_ticket_status | POST   | /api/tickets/ABC-123/status       |

    Scenario: An unknown instance name is an error
      When the MCP tool "get_tickets" runs with instance "ghost"
      Then it returns {"error": "Instance 'ghost' not found"}

    Scenario: reconcile reports drift between frshty and the sources
      Given the ticket system lists "ABC-124" and frshty does not
      And frshty shows "ABC-123" in "in_review" while its PR is no longer open
      When the MCP tool "reconcile" runs
      Then it reports "ticket_missing_in_frshty" for "ABC-124"
      And it reports "pr_no_longer_open" for "ABC-123"

    Scenario: reconcile with no drift
      Given frshty and the sources agree
      When the MCP tool "reconcile" runs
      Then it returns {"status": "all_clean", "message": "No state drift detected"}

    Scenario: check_ui takes a 1920 by 1080 full-page screenshot
      When the MCP tool "check_ui" runs for instance "alpha" and page "/tickets"
      Then a screenshot of the base_url of "alpha" plus "/tickets" is written to a temporary file
      And the viewport is 1920 by 1080

    Scenario: Each tool call is recorded as usage
      When any MCP tool runs
      Then a usage row of kind "mcp" with the tool name is recorded

  Rule: The event feed writes and prunes log_events

    Scenario: An event is written to the feed and printed
      When "scan_tickets" emits event "scan_done" with summary "3 tickets"
      Then a log_events row holds the instance key, the job key, the event, the summary and a UTC ts
      And the line "[<job>] scan_done: 3 tickets" is printed

    Scenario: A failed write is printed and does not raise
      Given the database refuses the insert
      When an event is emitted
      Then "log_emit_failed" is printed to stderr

    Scenario: A failure event that repeats 20 times blocks its source
      Given event "ticket_merge_error" on ticket "ABC-123" was written 19 times with the same text
      When it is written a 20th time
      Then a "loop_detected" event is written in the same transaction
      And the source of the event on "ABC-123" waits 2 hours
      And one board proposal with key "event-loop:<instance>:ticket_merge_error:ABC-123" is filed

    Scenario Outline: Retry events are the ones that end in _failed or _error
      Then event "<event>" is <kind>

      Examples:
        | event              | kind              |
        | push_failed        | a retry event     |
        | ticket_merge_error | a retry event     |
        | loop_detected      | not a retry event |
        | loop_check_error   | not a retry event |
        | scan_done          | not a retry event |

    Scenario: log_retention runs daily at 03:00 local
      Then every instance has recurring row "log_retention" with cadence "daily_3_local"

    Scenario Outline: Retention windows
      Given <row>
      When log retention runs
      Then the row is <result>

      Examples:
        | row                                                            | result   |
        | a noise event 8 days old                                       | deleted  |
        | a noise event 6 days old                                       | kept     |
        | a non-noise event 61 days old                                  | deleted  |
        | a non-noise event 59 days old                                  | kept     |
        | a read state row whose event no longer exists                  | deleted  |
        | a model call row 31 days old with a prompt                     | kept with prompt and output blanked |
        | a model call row 29 days old with a prompt                     | kept unchanged |

    Scenario: Pruning runs in batches of 5000 rows
      Given 12000 expired events
      When log retention runs
      Then each delete transaction touches at most 5000 rows
      And the result reports the counts noise_deleted, expired_deleted, read_state_deleted and invocations_blanked

    Scenario: Dismiss all keeps the newest 50000 events
      Given the feed of "alpha" holds more than 50000 events
      When the operator dismisses all events
      Then every event is marked read
      And only the newest 50000 events of the feed remain
