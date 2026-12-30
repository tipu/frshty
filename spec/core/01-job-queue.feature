Feature: Job queue and claim rules
  Work is rows in the jobs table of one shared SQLite database.
  A worker claims the oldest queued job that does not conflict with a running job.
  Different tickets advance in parallel. The stages of one ticket stay in order.
  Source: core/queue.py, tests/core/test_queue_once.py, tests/core/test_queue_sweep.py

  Background:
    Given the shared database is initialized with the migrations

  Rule: Enqueue writes one queued job row

    Scenario: A plain enqueue inserts a queued job
      When a caller enqueues task "advance_ticket" for instance "alpha" and ticket "ABC-123"
      Then the jobs table holds a row with status "queued"
      And the row records the payload as JSON and an enqueued_at timestamp in UTC

    Scenario: A job enqueued while another job runs carries the root of that chain
      Given job 7 is running with chain root 7
      When the running job enqueues task "advance_ticket"
      Then the new job row has root_job_id 7

    Scenario: An explicit root overrides the running chain
      Given job 7 is running with chain root 7
      When a caller enqueues a job with root_job_id 3
      Then the new job row has root_job_id 3

  Rule: Enqueue with once queues at most one live job per instance, ticket and task

    Scenario Outline: Enqueue with once checks for a queued or running twin
      Given instance "alpha" has a job for ticket "ABC-123" and task "scope_review" with status "<status>"
      When a caller enqueues task "scope_review" for ticket "ABC-123" on instance "alpha" with once
      Then the enqueue returns <result>

      Examples:
        | status  | result          |
        | queued  | None            |
        | running | None            |
        | ok      | a new job id    |
        | failed  | a new job id    |

    Scenario: The once check and the insert share one transaction
      When two callers race to enqueue the same task for the same ticket with once
      Then exactly one job is queued

  Rule: A claim takes the oldest queued job that has no conflict

    Scenario: The oldest queued job is claimed first
      Given queued jobs 4 and 5 for different tickets
      When a worker claims the next job
      Then job 4 is claimed
      And job 4 has status "running" and a started_at timestamp

    Scenario: A ticket with a running job blocks its next job
      Given job 1 for ticket "ABC-123" on instance "alpha" is running
      And job 2 for ticket "ABC-123" on instance "alpha" is queued
      And job 3 for ticket "ABC-124" on instance "alpha" is queued
      When a worker claims the next job
      Then job 3 is claimed
      And job 2 stays queued

    Scenario: The same ticket key on another instance does not conflict
      Given job 1 for ticket "ABC-123" on instance "alpha" is running
      And job 2 for ticket "ABC-123" on instance "beta" is queued
      When a worker claims the next job
      Then job 2 is claimed

    Scenario: Ticketless jobs of the same task do not run twice at once
      Given a ticketless job of task "scan_tickets" on instance "alpha" is running
      And a ticketless job of task "scan_tickets" on instance "alpha" is queued
      And a ticketless job of task "poll_own_prs" on instance "alpha" is queued
      When a worker claims the next job
      Then the "poll_own_prs" job is claimed
      And the queued "scan_tickets" job stays queued

    Scenario: A ticketless running job does not block a ticket job
      Given a ticketless job of task "scan_tickets" on instance "alpha" is running
      And a job for ticket "ABC-123" on instance "alpha" is queued
      When a worker claims the next job
      Then the job for ticket "ABC-123" is claimed

    Scenario: No claimable job returns nothing
      Given every queued job conflicts with a running job
      When a worker claims the next job
      Then the claim returns None

    Scenario: A job another worker claimed first is not claimed twice
      Given two workers select the same queued job
      When both try to set it to "running"
      Then only one update changes a row
      And the other claim returns None

  Rule: Finishing a job records status, response and ticket digest

    Scenario: mark_done finishes a job in its own transaction
      When job 9 is marked done with status "failed" and response reason "boom"
      Then job 9 has status "failed", a finished_at timestamp and the response JSON

  Rule: A stale running job can be reset to queued

    Scenario Outline: sweep_stale compares started_at as a real timestamp
      Given a running job started <age> seconds ago
      When sweep_stale runs with max age 3600 seconds
      Then the job status is "<status>"

      Examples:
        | age  | status  |
        | 3700 | queued  |
        | 100  | running |

  Rule: Events wait in the events table until dispatched

    Scenario: An emitted event is undispatched until marked
      When an event of kind "cron_tick" is emitted for instance "alpha"
      Then the event appears in the undispatched events ordered by id
      When the event is marked dispatched with reason "routed"
      Then the event has a dispatched_at timestamp and dispatch_reason "routed"
