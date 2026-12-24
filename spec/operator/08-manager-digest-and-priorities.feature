Feature: Manager daily digest ranked against PRIORITIES.md
  The manager aggregates every attention bucket of an instance in code.
  A model then narrates the buckets as a markdown digest ordered by the PRIORITIES.md the operator writes.
  The model may reference only the entities in the candidate set.
  Source: manager/runner.py, manager/prompts.py, manager/staleness.py, core/tasks/manager.py, core/runtime.py, web/manager.py, tests/core/test_staleness_merge_ready.py, tests/core/test_staleness_blocked.py, tests/core/test_staleness_blocked_tickets.py

  Background:
    Given an instance with job key "alpha"

  Rule: The digest is scheduled once a day when the manager is enabled

    Scenario Outline: The cadence sets the hour of the digest
      Given [manager] enabled is true
      And [manager] cadence is <cadence>
      When the recurring schedules are seeded
      Then "manager_daily_digest" is scheduled at <hour>:00 local time

      Examples:
        | cadence          | hour |
        | not set          | 9    |
        | "daily_7_local"  | 7    |
        | "weekly"         | 9    |

    Scenario: A disabled manager has no schedule and skips its task
      Given [manager] enabled is not set
      When the recurring schedules are seeded
      Then no "manager_daily_digest" schedule exists for the instance
      And the manager_daily_digest task returns skipped "manager disabled"

  Rule: PRIORITIES.md is found in a fixed order

    Scenario Outline: The priorities file is resolved
      Given <setup>
      When the digest loads the priorities
      Then the priorities text comes from <source>

      Examples:
        | setup                                                                | source                                   |
        | [manager] priorities_file is "/notes/plan.md" and the file exists    | "/notes/plan.md"                         |
        | the workspace root holds "PRIORITIES.md"                             | the workspace root "PRIORITIES.md"       |
        | the workspace root holds only "priorities.md"                        | the workspace root "priorities.md"       |
        | only the first repo holds "PRIORITIES.md"                            | the first repo "PRIORITIES.md"           |
        | no priorities file exists                                            | the default order text                   |

    Scenario: The default order is used when no file exists
      Given no priorities file exists
      When the digest loads the priorities
      Then the text says "default order: stale own PRs, stale tickets, stuck in_review, regressions, pending approvals"
      And the priorities hash is empty

    Scenario: A configured file that is missing is reported
      Given [manager] priorities_file is "/notes/missing.md"
      And the file does not exist
      When the digest loads the priorities
      Then a "manager_priorities_missing" event is raised
      And the default order text is used

    Scenario: The policy is stale when the file changed since the last digest
      Given the last digest recorded the SHA-256 of PRIORITIES.md
      And the operator edits PRIORITIES.md
      When the browser requests GET /api/manager/status
      Then policy_stale is true
      And current_priorities_hash is the SHA-256 of the new text

  Rule: The candidate set is computed in code

    Scenario Outline: A bucket selects tickets by state
      Given ticket "ABC-123" of "alpha" with <ticket>
      When the buckets are aggregated
      Then "ABC-123" is in bucket "<bucket>"

      Examples:
        | ticket                                                        | bucket                  |
        | status "new" and work_type "unknown"                          | needs_classification    |
        | status "pr_ready" and no PRs                                  | ready_to_submit         |
        | status "new"                                                  | pickup_new              |
        | status "pending_approval"                                     | pickup_new              |
        | status "in_review" and ci_passed not 1                        | in_review_no_ci         |
        | status "pr_failed"                                            | pr_failed_tickets       |
        | status "blocked"                                              | blocked_tickets         |
        | status "planning" discovered 73 hours ago                     | stale_unattended        |
        | status "pending_approval" discovered 13 hours ago             | pending_approvals_stuck |

    Scenario Outline: The thresholds come from [manager.thresholds]
      Given [manager.thresholds] <key> is not set
      When the buckets are aggregated
      Then the <bucket> threshold is <value>

      Examples:
        | key                    | bucket                  | value     |
        | stale_pr_hours         | stale_own_prs           | 24 hours  |
        | stale_ticket_hours     | stale_unattended        | 72 hours  |
        | pending_approval_hours | pending_approvals_stuck | 12 hours  |
        | regression_days        | regressions_recent      | 7 days    |

    Scenario Outline: A ticket is merge ready only when every open PR is approved
      Given ticket "ABC-123" is "in_review" with ci_passed 1
      And its PRs are <prs>
      When the buckets are aggregated
      Then "ABC-123" <outcome> bucket "merge_ready"

      Examples:
        | prs                                                  | outcome    |
        | two open PRs, both approved                          | is in      |
        | two open PRs, one approved                           | is not in  |
        | one merged PR and one open approved PR               | is in      |
        | two merged PRs                                       | is not in  |

    Scenario: An obsolete ticket is in no bucket
      Given ticket "ABC-123" has obsolete_at set
      When the buckets are aggregated
      Then "ABC-123" is in no ticket bucket

    Scenario: Each bucket returns at most 50 entries
      Given 60 tickets in status "pr_failed"
      When the buckets are aggregated
      Then bucket "pr_failed_tickets" holds 50 entries

  Rule: The bill.com invoice reminder is a manual prompt

    Scenario Outline: The invoice reminder appears only for an uninvoiced last month
      Given features.billing is on and billcom_customer_id is set
      And [billing] billing_freq is "<freq>"
      And the invoices <invoices>
      When the buckets are aggregated in January 2027
      Then bucket "billcom_invoice_due" <outcome>

      Examples:
        | freq    | invoices                                    | outcome                                    |
        | monthly | hold none for 2026-12                       | holds one entry for month "2026-12"        |
        | monthly | hold one that starts in 2026-12             | is empty                                   |
        | weekly  | hold none for 2026-12                       | is empty                                   |

    Scenario: The reminder links to /billing and to the bill.com inbox
      Given the instance base URL is "http://alpha.localhost"
      And the reminder for month "2026-12" is due
      When the buckets are aggregated
      Then the entry has create_url "http://alpha.localhost/billing" and billcom_url "https://app.bill.com/neo/inbox"
      And the note says to verify SENT manually on bill.com

    Scenario: The reminder reads the cached remote snapshot first
      Given the "billing_invoices_remote" snapshot holds invoices
      When the buckets are aggregated without live
      Then bill.com is not called

  Rule: The timesheet reminder reads a key the timesheet does not return

    Scenario: The timesheet_underfilled bucket stays empty
      Given features.timesheet is on
      And yesterday was a weekday with 2 hours logged
      When the buckets are aggregated
      Then bucket "timesheet_underfilled" is empty

  Rule: The digest is narrated by a model or short-circuited

    Scenario: Empty buckets short-circuit to a fixed body
      Given every bucket is empty
      When the manager_daily_digest task runs
      Then a manager_digest row is stored with body "No flags today."
      And a "manager_digest_clean" event is raised
      And no model is called

    Scenario: A non-empty candidate set is narrated
      Given 2 tickets are in bucket "merge_ready"
      When the manager_daily_digest task runs
      Then the model prompt holds PRIORITIES.md truncated to 5000 characters
      And the model prompt holds the candidate set as JSON
      And the model is told to use the priority wording as each H2 heading
      And the model is told to put unrouted entities under a final "## Other" heading
      And a manager_digest row is stored with the priorities hash and the bucket counts
      And a "manager_digest" event lists the non-zero counts as "merge_ready=2"

    Scenario Outline: A large candidate set is truncated to fit the budget
      Given the candidate set as JSON with 20 entries per bucket is <size_20>
      And the candidate set as JSON with 8 entries per bucket is <size_8>
      When the digest builds the prompt
      Then each bucket is cut to <cut> entries

      Examples:
        | size_20                 | size_8                  | cut |
        | under 30000 characters  | under 30000 characters  | 20  |
        | over 30000 characters   | under 30000 characters  | 8   |
        | over 30000 characters   | over 30000 characters   | 3   |

    Scenario: An empty model answer stores nothing
      Given the model returns an empty answer
      When the manager_daily_digest task runs
      Then no manager_digest row is stored
      And a "manager_digest_failed" event is raised
      And the task returns skipped "haiku unavailable"

    Scenario: A crashed digest fails the task
      Given the aggregation raises an error
      When the manager_daily_digest task runs
      Then the task fails
      And a "manager_digest_error" event is raised

  Rule: The manager routes expose the latest digest

    Scenario: The latest digest is returned
      Given two digests exist for "alpha"
      When the browser requests GET /api/manager/latest
      Then the newest digest is returned with candidate_counts parsed from JSON

    Scenario: No digest returns empty
      Given no digest exists for "alpha"
      When the browser requests GET /api/manager/latest
      Then the response is {"empty": true}

    Scenario Outline: Run now builds a digest on demand
      Given the model <answer>
      When the browser posts to /api/manager/run-now
      Then the response status is <status>

      Examples:
        | answer                     | status |
        | returns a digest           | 200    |
        | returns an empty answer    | 503    |
