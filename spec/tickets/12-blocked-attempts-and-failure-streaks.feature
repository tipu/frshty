Feature: Blocked attempts, loop blocks and failure streaks
  frshty keeps a durable record of an action that was tried and blocked, so the next tick does not run it again unchanged.
  A job block wakes when the ticket state changes or after 2 hours. A merge failure block wakes only after 2 hours.
  A job that fails the same way on every run is reported once, then once per hour.
  Source: core/blocked.py, core/loops.py, core/worker.py, features/tickets.py, web/tickets.py

  Rule: A loop block stops one task on one ticket

    Scenario: The loop detector blocks a repeating job
      Given the last 20 runs of start_planning on ABC-123 failed with the same normalized reason
      When the loop detector blocks the job
      Then blocked_attempts holds resource ABC-123, action "job:start_planning" and the ticket digest as wake
      And frshty does not queue start_planning for ABC-123

    Scenario: A changed ticket wakes the block
      Given start_planning is blocked for ABC-123
      And the ABC-123 state changes in a field other than a timestamp
      When frshty queues start_planning for ABC-123
      Then start_planning is queued

    Scenario: A timestamp change does not wake the block
      Given start_planning is blocked for ABC-123
      And only a field ending in "_at" changes on ABC-123
      When frshty queues start_planning for ABC-123
      Then no job is queued

    Scenario: The block lapses after 2 hours
      Given start_planning was blocked for ABC-123 more than 2 hours ago
      When frshty queues start_planning for ABC-123
      Then start_planning is queued

    Scenario: The same failure after a wake blocks again at once
      Given the start_planning block for ABC-123 woke
      When start_planning fails again with the same reason
      Then start_planning is blocked again without 20 more runs

    Scenario: A different outcome after a wake clears the block
      Given the start_planning block for ABC-123 woke
      When start_planning succeeds
      Then blocked_attempts holds no row for ABC-123 and "job:start_planning"

    Scenario: advance_ticket is never blocked
      Given advance_ticket looped 20 times on ABC-123
      When the loop detector blocks the job
      Then no block is written

    Scenario: An operator retry clears the block
      Given start_planning is blocked for ABC-123 and its last job failed
      When the operator posts {} to /api/tickets/ABC-123/retry-job
      Then the block of start_planning for ABC-123 is cleared
      And a ui_retry event is emitted for start_planning
      And the response is {"status": "enqueued", "task": "start_planning"}

    Scenario: A retry with no failed job is refused
      Given ABC-123 has no failed or skipped job
      When the operator posts {} to /api/tickets/ABC-123/retry-job
      Then the response status is 404
      And the error is "no failed job to retry"

  Rule: Failure reasons are normalized before they are compared

    Scenario Outline: Normalization strips the parts that change between runs
      Given the failure reason "<reason>"
      When frshty normalizes it
      Then the result is "<normalized>"

      Examples:
        | reason                                   | normalized                     |
        | push of 1a2b3c4d5e failed                | push of <hex> failed           |
        | attempt 3 of 5 failed                    | attempt N of N failed          |
        | two   spaces   here                      | two spaces here                |

    Scenario: A loop is reported once at the threshold
      Given 21 runs of one task on ABC-123 failed with the same reason
      When the loop detector checks the 21st run
      Then it reports no new loop

  Rule: A repeating merge failure is blocked by its event

    Scenario: The merge stops after the event loops
      Given "ticket_merge_error" repeated 20 times for ABC-123 with the same text
      When the merge runs for ABC-123
      Then frshty emits "ticket_merge_blocked"
      And the merge is not attempted

    Scenario: An event block wakes only after 2 hours
      Given the "ticket_merge_error" block for ABC-123 is 3 hours old
      When the merge runs for ABC-123
      Then the merge is attempted

    Scenario: Only listed events can be blocked
      Given "ticket_pr_error" repeated 20 times for ABC-123
      When the loop detector tries to block the event
      Then no block is written

    Scenario: A forced merge clears the event block
      Given the "ticket_merge_error" block for ABC-123 is active
      When the operator forces the merge of ABC-123
      Then the block is cleared
      And the merge is attempted

    Scenario: A successful merge clears the event block
      Given the "ticket_merge_error" block for ABC-123 is active
      When every PR of ABC-123 merges
      Then the block is cleared

  Rule: A database error never fails the caller

    Scenario: A failed write is reported and the caller goes on
      Given the blocked_attempts table cannot be written
      When frshty records a blocked try
      Then frshty emits "blocked_attempts_failed"
      And the record call returns 0

    Scenario: A failed read lets the job run
      Given the blocked_attempts table cannot be read
      When frshty checks whether start_planning is blocked for ABC-123
      Then the job is not blocked

  Rule: A repeating job failure is reported once per hour

    Scenario Outline: The streak report
      Given start_planning on ABC-123 failed with the same reason <count> times
      And <elapsed> passed since the last report
      When start_planning fails again
      Then the streak kind is "<kind>"

      Examples:
        | count | elapsed      | kind   |
        | 0     | no time      | first  |
        | 1     | 10 minutes   | repeat |
        | 5     | 3600 seconds | still  |

    Scenario: A success ends every streak of the job
      Given start_planning on ABC-123 has 2 open failure streaks
      When start_planning succeeds on ABC-123
      Then both streaks end and each reports its count
