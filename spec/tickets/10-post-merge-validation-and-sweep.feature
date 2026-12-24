Feature: Post-merge validation, reopen and the sweep
  A merged ticket runs its acceptance criteria against the live app and ends done.
  A ticket that the source moves back to active work is re-queued from a clean plan.
  A ticket that leaves the ticket query is closed only when its source says it is finished.
  Source: features/ticket_states.py, features/tickets.py, features/validation.py, features/acceptance.py, core/tasks/tickets.py, web/tickets.py

  Rule: A merged ticket is validated once and ends done

    Scenario: The first pass records the external status at merge
      Given ABC-123 has status "merged" and no merged_external_status
      And the source status is "Code Review"
      When the merged handler runs
      Then ABC-123 has merged_external_status "Code Review"
      And no validation is queued yet

    Scenario: A merged ticket with an unchanged status is validated
      Given ABC-123 has status "merged" and merged_external_status "Code Review"
      And the source status is "Code Review"
      When the merged handler runs
      Then validate_merged_ticket is queued

    Scenario: Validation moves the ticket through validation to done
      Given ABC-123 has status "merged"
      When validate_merged_ticket runs and succeeds
      Then ABC-123 has status "validation" during the run
      And ABC-123 has status "done"

    Scenario: No live URL skips the browser run
      Given [validation].live_url is not set
      When validate_merged_ticket runs
      Then frshty emits "validation_skipped"
      And the job succeeds with skipped true

  Rule: The validator runs each criterion's steps in a fresh browser context

    Scenario Outline: The step grammar
      Given a criterion with the step "<step>"
      When the validator runs the step on a page where it <page>
      Then the criterion result is "<result>"

      Examples:
        | step                                | page                           | result |
        | navigate to /orders                 | loads                          | pass   |
        | click button 'Export'               | finds the button               | pass   |
        | click 'Orders'                      | finds the text                 | pass   |
        | fill '#name' with 'Ceark Traipeax'  | finds the field                | pass   |
        | assert URL contains /orders         | shows /settings                | fail   |
        | assert element '.export' exists     | has no such element            | fail   |
        | assert text 'Saved' visible         | does not show the text         | fail   |
        | wait 500                            | waits                          | pass   |
        | press the export key                | cannot parse the step          | error  |

    Scenario: A missing Playwright install is an error
      Given Playwright is not installed
      When the validator runs a criterion
      Then the criterion result is "error" with "playwright not installed"

    Scenario: A criterion without steps is not run
      Given ABC-123 has a criterion with no playwright steps
      When the validator runs for ABC-123
      Then no validation_run row is written for that criterion

    Scenario: A passing criterion joins the regression pool
      Given criterion "c1" of ABC-123 passes
      When the validator runs for ABC-123
      Then validation_run records "c1" with phase "primary" and result "pass"
      And regression_pool holds ABC-123 "c1" with its steps

    Scenario: The pool is replayed against every merge
      Given regression_pool holds criterion "c1" of ABC-100
      And that criterion fails during the validation of ABC-123
      When the validator runs for ABC-123
      Then validation_run records ABC-100 "c1" with phase "regression", result "regression" and triggered_by ABC-123

    Scenario: The pool skips the ticket's own entries during replay
      Given regression_pool holds criterion "c1" of ABC-123
      When the validator runs for ABC-123
      Then the replay does not include ABC-123 "c1"

    Scenario: An obsolete ticket leaves the pool
      Given regression_pool holds criteria of ABC-123
      When the operator posts to /api/tickets/ABC-123/obsolete
      Then the pool entries of ABC-123 have removed_at set
      And the response carries obsolete_at

    Scenario Outline: The validation badge
      Given the runs of ABC-123 are <runs>
      When frshty computes the validation badge
      Then the badge is "<badge>"

      Examples:
        | runs                                                   | badge      |
        | none                                                   | pending    |
        | the newest primary run passed and no regression failed | pass       |
        | the newest primary run failed                          | fail       |
        | the newest primary run passed and a regression failed  | regression |

    Scenario: The validation API returns the badge and the runs
      When the operator gets /api/tickets/ABC-123/validation
      Then the response has a badge and up to 50 runs

  Rule: A reopened ticket is re-queued from a clean plan

    Scenario: A merged ticket moved back to active work is re-ingested
      Given ABC-123 has status "merged" and merged_external_status "Code Review"
      And the source status is now "In Progress" which maps to no review state
      When the merged handler runs
      Then docs/ticket.md, technical-plan.md, change-manifest.md and tri-review.md are deleted
      And ABC-123 has status "new" with reopened_count 1
      And ABC-123 keeps last_merged_at, last_merged_comment_snapshot and last_merged_external_status
      And ABC-123 has no prs, pr_attempts or ci_fix_attempts fields
      And frshty emits "ticket_requeued"
      And start_planning is queued

    Scenario: A re-queue without a new upstream comment is flagged
      Given ABC-123 has a merge comment snapshot of 3 comments
      And the source still has 3 comments with no newer one
      When ABC-123 is re-ingested
      Then frshty emits "ticket_requeued_without_comment"

    Scenario: A new comment reopens a merged ticket in a review state
      Given ABC-123 has status "merged" and merged_external_status "Code Review"
      And the source status is now "QA Review" which maps to "in_review"
      And the source has a comment newer than the merge snapshot
      When the merged handler runs
      Then ABC-123 is re-ingested

    Scenario Outline: A done ticket reopens on the next scan
      Given ABC-123 has status "done" and merged_external_status "Done"
      And the source returns ABC-123 with status "<external>"
      And ABC-123 <history>
      When the ticket scan runs
      Then ABC-123 has status "<status>"

      Examples:
        | external    | history                         | status    |
        | Done        | has no new comments             | done      |
        | In Progress | has merged_at                   | new       |
        | In Progress | has PRs and no merged_at        | in_review |
        | In Progress | has a slug and no PRs           | pr_ready  |

    Scenario: A done research ticket stays done
      Given ABC-123 has status "done" and work_type "research"
      When the ticket scan runs
      Then ABC-123 keeps status "done"

    Scenario: The new-comment check runs once per upstream update
      Given ABC-123 has status "done" and done_reopen_checked_updated_at equal to the source updated_at
      When the ticket scan runs
      Then frshty does not fetch the comments of ABC-123

  Rule: The sweep closes a ticket only when its source says it is finished

    Background:
      Given ABC-123 has status "pr_ready"
      And the ticket query no longer returns ABC-123

    Scenario Outline: The upstream status decides
      Given the source reports ABC-123 with status "<upstream>"
      When the ticket scan runs
      Then ABC-123 has status "<status>"

      Examples:
        | upstream          | status   |
        | Done              | done     |
        | Closed            | done     |
        | Won't Do          | done     |
        | Duplicate         | done     |
        | Changes Requested | pr_ready |
        | Ready for Testing | pr_ready |

    Scenario: An unfinished ticket is reported once per upstream status
      Given the source reports ABC-123 with status "Changes Requested"
      When the ticket scan runs twice
      Then frshty emits "ticket_left_query_unfinished" once
      And ABC-123 has sweep_unresolved_status "Changes Requested"

    Scenario: An unreadable source leaves the ticket alone
      Given the source cannot return ABC-123
      When the ticket scan runs
      Then ABC-123 keeps status "pr_ready"
      And ABC-123 has sweep_unresolved_status "unknown"

    Scenario: The terminal names can be configured
      Given tickets.terminal_statuses is ["Shipped"]
      And the source reports ABC-123 with status "shipped"
      When the ticket scan runs
      Then ABC-123 has status "done"

    Scenario: A closed ticket records the upstream status and time
      Given the source reports ABC-123 with status "Done"
      When the ticket scan runs
      Then ABC-123 has external_status "Done" and done_at set

    Scenario: An open PR keeps the ticket out of the sweep
      Given ABC-123 tracks a PR that is OPEN
      When the ticket scan runs
      Then ABC-123 keeps status "pr_ready"

    Scenario: All tracked PRs merged moves the ticket to merged
      Given ABC-123 has status "in_review" and every tracked PR is MERGED
      And the source reports ABC-123 with status "Ready for Testing"
      When the ticket scan runs
      Then frshty emits "ticket_merged" with via "sweep"
      And ABC-123 has status "merged"
      And ABC-123 has external_status "Ready for Testing"
