Feature: Worker pool
  A pool of worker threads claims jobs, runs their tasks and commits the result.
  The ticket write, the job completion and the successor events commit in one transaction.
  The pool also recovers jobs that a restart left in "running" and stops jobs that loop.
  Source: core/worker.py, core/loops.py, core/blocked.py, tests/core/test_failure_streaks.py, tests/core/test_worker_orphan_recovery.py, tests/core/test_transition_ticket_and_emit.py, tests/test_worker_smoke.py

  Background:
    Given instance "alpha" is loaded in the worker pool

  Rule: The pool size comes from FRSHTY_WORKER_COUNT

    Scenario Outline: Worker count
      Given FRSHTY_WORKER_COUNT is "<env>"
      When the event system starts
      Then the pool runs <count> worker threads and one orphan poll thread

      Examples:
        | env   | count |
        | unset | 4     |
        | 3     | 3     |

    Scenario: An idle worker waits one poll interval
      Given no job is claimable
      When a worker finds no job
      Then it waits 1 second before it claims again

  Rule: A claimed job runs only when its instance is known and not blocked

    Scenario: A job for an unknown instance fails at once
      Given a queued job for instance "ghost" that no registry holds
      When a worker runs the job
      Then the job is marked "failed" with reason "unknown instance_key: ghost"

    Scenario: A job blocked by a loop is skipped
      Given task "scope_review" on ticket "ABC-123" is blocked by a loop
      When a worker runs a "scope_review" job for ticket "ABC-123"
      Then the job is marked "skipped" with a reason that starts "blocked by a loop:"
      And a "job_blocked" event with category "noise" is written

  Rule: A finished job commits its ticket transition, completion and events together

    Scenario: A successful job moves the ticket and queues ticket_advance
      Given a task whose success status is "reviewing"
      When a worker runs the task for ticket "ABC-123" and it returns "ok"
      Then in one transaction the ticket moves to "reviewing"
      And the job is finished with status "ok" and the ticket digest
      And a "ticket_advance" event for ticket "ABC-123" is inserted

    Scenario: advance_ticket does not queue another ticket_advance
      When a worker runs task "advance_ticket" and it returns "ok"
      Then no "ticket_advance" event is inserted

    Scenario: A failed job queues no ticket_advance
      When a worker runs a task that returns "failed"
      Then the job is finished with status "failed"
      And no "ticket_advance" event is inserted

    Scenario: A transition that violates the ticket graph fails the job
      Given a task whose success status is not a legal edge from the ticket status
      When a worker runs the task and it returns "ok"
      Then the job is finished with status "failed" and a reason that starts "transition to"
      And no "ticket_advance" event is inserted

    Scenario: A malformed next event is dropped and reported
      When a task returns a next event without a string "kind"
      Then a "worker_next_event_error" event is written
      And the well-formed next events are still inserted

    Scenario: A model guard block turns a failure into a skip
      When a task fails after the LLM guard blocked a model call
      Then the job is finished with status "skipped"
      And the reason starts with "llm_guard_blocked"

    Scenario: transition_ticket_and_emit refuses both target and mutate
      When a caller passes both target and mutate
      Then a ValueError "pass target or mutate, not both" is raised

  Rule: Repeated failures collapse into one event per streak

    Scenario: The first failure is reported in full
      When job "scope_review" on ticket "ABC-123" fails with reason "lint failed"
      Then a "job_finished" event is written with no noise category

    Scenario: A repeat inside the report interval is noise
      Given job "scope_review" on ticket "ABC-123" failed with reason "lint failed" 10 minutes ago
      When it fails again with the same normalized reason
      Then the "job_finished" event has category "noise" and the repeat count

    Scenario: A repeat after 3600 seconds is reported again
      Given job "scope_review" on ticket "ABC-123" failed 5 times and was last reported 3600 seconds ago
      When it fails again with the same normalized reason
      Then the "job_finished" summary ends with "still failing x6"

    Scenario: A success ends the streak and reports one recovery
      Given job "scope_review" on ticket "ABC-123" failed 3 times with reason "lint failed"
      When the same job ends "ok"
      Then a "job_recovered" event says "recovered after 3 failures"

    Scenario: A working instance writes one alive event per hour
      When jobs on instance "alpha" end "ok" many times within 3600 seconds
      Then exactly one "worker_alive" event with category "noise" is written

  Rule: A job that ends the same way 20 times with no ticket change is a loop

    Scenario: A loop blocks the next run and files one board item
      Given task "scope_review" on ticket "ABC-123" ended "failed" 20 times in a row with no ticket state change
      When the 20th job finishes
      Then a "loop_detected" event is written
      And the next "scope_review" run on ticket "ABC-123" waits for a ticket change or for 2 hours
      And one board proposal with key "job-loop:alpha:scope_review:ABC-123" is filed

    Scenario: A loop item that is already open is not filed twice
      Given the proposal key "job-loop:alpha:scope_review:ABC-123" is held by an open item
      When the same loop is detected again
      Then no second board item is filed

    Scenario: A run after the block wakes that fails the same way blocks again
      Given the block on "scope_review" for ticket "ABC-123" woke
      When the next run fails with the same reason
      Then a "job_blocked_again" event is written

    Scenario: Only the run that makes the streak exactly 20 long reports the loop
      Given task "scope_review" on ticket "ABC-123" already looped at 20 runs
      When a 21st run ends the same way
      Then no second "loop_detected" event is written

    Scenario: Successful runs loop only inside one job chain
      Given 20 successful "advance_ticket" runs on ticket "ABC-123" each started by a new cron chain
      When the 20th run finishes with the ticket state unchanged
      Then no loop is detected

    Scenario: advance_ticket is never blocked
      Then task "advance_ticket" is in the unblocked tasks

  Rule: Orphaned running jobs are finalized through their postconditions

    Scenario: The pool reconciles orphans at start and every 60 seconds
      When the pool starts
      Then it reconciles every job left in "running"
      And it finalizes a job whose process is dead or past its timeout
      And it leaves a job alone when its instance has no registry
      And the orphan poll repeats every 60 seconds for jobs no live worker holds

    Scenario: A live process inside its timeout is left alone
      Given an orphaned job whose pid file names a live process
      And the job age is below the task timeout
      When the orphan sweep runs
      Then the job stays "running"

    Scenario: A live process past its timeout is killed
      Given an orphaned job whose live process is older than the task timeout
      When the orphan sweep runs
      Then the process group gets SIGTERM
      And it gets SIGKILL when it still lives after 2 seconds
      And an "orphan_timeout_killed" event is written

    Scenario: A task without a declared timeout uses 1800 seconds for an orphan
      Given an orphaned job whose task is not registered
      Then its timeout reads as 1800 seconds

    Scenario Outline: An orphan that cannot prove completion fails
      Given an orphaned job of a task with <shape>
      When the orphan sweep finalizes it
      Then the job is marked "failed" with reason "<reason>"
      And an "<event>" event is written

      Examples:
        | shape                     | reason                                              | event                       |
        | no registered task        | orphaned: unknown task on restart                   | orphan_unknown_task         |
        | no postconditions         | orphaned: no postconditions to verify completion    | orphan_no_postconditions    |
        | a failing postcondition   | orphan postcondition: <the postcondition reason>    | orphan_postcondition_failed |
        | a raising postcondition   | orphan postcondition errored: <the exception>       | orphan_postcondition_error  |

    Scenario: A failed orphan drops the model session of its task
      Given ticket "ABC-123" holds an llm session for task "start_planning"
      When an orphaned "start_planning" job fails its postcondition
      Then the "start_planning" entry is removed from the ticket llm_sessions

    Scenario: A best-effort orphan is queued again
      When an orphaned "generate_flow_doc" job fails its postcondition
      Then a new "generate_flow_doc" job is queued
      And an "orphan_requeued" event names both job ids

    Scenario: An orphan whose postconditions pass is recovered
      Given an orphaned job whose postconditions all pass
      When the orphan sweep finalizes it
      Then the job is finished "ok" with reason "orphan recovered: postconditions met after restart"
      And the ticket moves to the task success status
      And an "orphan_recovered" event is written

  Rule: Stop and drain wait for live jobs

    Scenario: Stop joins each thread for up to 2 seconds
      When the pool stops
      Then each thread is joined for up to 2 seconds

    Scenario: Drain reports the jobs still running at the deadline
      Given jobs 41 and 42 are still running
      When the pool drains with a timeout
      Then no new job is claimed
      And the drain returns job ids 41 and 42 after the deadline

    Scenario: An empty job log is reported
      When a job finishes and its log file exists with size 0
      Then an "empty_job_log_detected" event is written
