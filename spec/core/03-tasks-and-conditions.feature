Feature: Tasks with preconditions and postconditions
  Every unit of work is a registered task.
  Preconditions decide whether a task runs.
  Postconditions prove the artifact exists before the task reports success.
  A silent model failure therefore fails the job instead of skipping a stage.
  Source: core/tasks/registry.py, core/tasks/preconditions.py, core/tasks/polls.py, core/ticket_status.py, tests/core/test_hard_block.py, tests/core/test_pipeline_task_bodies.py

  Background:
    Given instance "alpha" is loaded
    And ticket "ABC-123" exists in the ticket state of instance "alpha"

  Rule: A task is registered once with its conditions and hooks

    Scenario: A task without a timeout gets 60 seconds
      When a task "demo" is registered with no timeout
      Then the registry holds "demo" with timeout 60

    Scenario: A task named in the success graph may not declare its own edge
      Given task "start_planning" has an edge in SUCCESS_EDGES
      When it is registered with on_success_status "reviewing"
      Then registration raises a ValueError that names core.ticket_status.SUCCESS_EDGES

    Scenario: An unknown task fails
      When the worker runs task "no_such_task"
      Then the result is "failed" with reason "unknown task: no_such_task"

  Rule: A ticket that holds foreign pull requests is held

    Scenario: A ticket with an open PR that frshty did not open skips every task
      Given ticket "ABC-123" lists foreign PR "app-repo" number 42
      When any task runs for ticket "ABC-123"
      Then the result is "skipped" with reason "held: ticket has open PR(s) frshty did not open: app-repo#42"

  Rule: Preconditions gate the run

    Scenario: A false precondition skips the task
      Given task "poll_reviewer" requires features "review_prs" and "auto_review"
      And feature "auto_review" is false
      When the task runs
      Then the result is "skipped" with reason "precondition: features.auto_review=False"
      And the task body does not run

    Scenario: A raising precondition fails the task
      When a precondition raises RuntimeError "db gone"
      Then the result is "failed" with reason "precondition errored: RuntimeError: db gone"

    Scenario Outline: Built-in preconditions
      Given <setup>
      When precondition <check> runs
      Then it returns <ok> with reason "<reason>"

      Examples:
        | setup                                          | check                                     | ok    | reason                                       |
        | the ticket status is "planning"                | status_is("planning", "reviewing")        | true  | status=planning not in ('planning', 'reviewing') |
        | the ticket status is "done"                    | status_is("planning")                     | false | status=done not in ('planning',)             |
        | features.tickets is true                       | feature_enabled("tickets")                | true  | features.tickets=True                        |
        | no feature of review_prs and tickets is on     | any_feature_enabled("review_prs", "tickets") | false | none of features.review_prs, features.tickets is on |
        | plan.md is in the ticket directory             | file_exists("plan.md")                    | true  | plan.md exists                               |
        | plan.md is not in the ticket directory         | file_contains("plan.md", "VERDICT")       | false | plan.md missing                              |
        | the ticket flag "approved" is true             | has_flag("approved")                      | true  | flag approved=True                           |

    Scenario Outline: auto_pr reads the ticket first and the config second
      Given the ticket auto_pr is <ticket>
      And the config pr.auto_pr is <config>
      When precondition auto_pr_true runs
      Then it returns <ok>

      Examples:
        | ticket | config | ok    |
        | true   | false  | true  |
        | false  | true   | false |
        | unset  | true   | true  |
        | unset  | false  | false |

    Scenario: auto_pr fails for a missing ticket
      Given ticket "ZZZ-1" does not exist
      When precondition auto_pr_true runs for "ZZZ-1"
      Then it returns false with reason "ticket not found"

    Scenario: The per-repo gate skips a ticket while another ticket holds the repo
      Given ticket "ABC-124" of instance "alpha" holds the repo pipeline
      When precondition repo_gate_clear runs for ticket "ABC-123"
      Then it returns false with reason "repo busy with ABC-124"

  Rule: The task body, its entry status and its result

    Scenario: An entry status is applied before the body runs
      Given a task with on_entry_status "planning"
      When the task runs
      Then the ticket moves to "planning" before the body runs

    Scenario Outline: The body return value becomes a result
      When the task body returns <value>
      Then the result is "<status>"

      Examples:
        | value                    | status |
        | None                     | ok     |
        | TaskResult("partial")    | partial |
        | the dict {"n": 1}        | ok     |

    Scenario: A non-result return value is kept as an artifact
      When the task body returns the dict {"n": 1}
      Then the result artifacts hold "return" with that dict

    Scenario: A raising body fails with the exception and its traceback
      When the task body raises ValueError "bad"
      Then the result is "failed" with reason "ValueError: bad"
      And the artifacts hold a "traceback"

    Scenario: A scan that read only part of its source is partial
      When a scan task returns artifacts with "complete" false
      Then the result is "partial"

  Rule: Postconditions prove the output

    Scenario: A false postcondition fails an ok body
      Given a task with postcondition file_exists("plan.md")
      And the body returns "ok" without writing plan.md
      When the task runs
      Then the result is "failed" with reason "postcondition: plan.md missing"

    Scenario: A raising postcondition fails the task
      When a postcondition raises KeyError "x"
      Then the result is "failed" with a reason that starts "postcondition errored: KeyError"

    Scenario: The on_success hook runs after the postconditions pass
      Given a task with an on_success hook and a passing postcondition
      When the task runs and returns "ok"
      Then the on_success hook runs before the success status is read

    Scenario: The worker defers the success status to its own transaction
      Given a task whose success status is "reviewing"
      When the worker runs the task with defer_success_status
      Then the ticket is not moved by the task runner
      And result.success_status is "reviewing"

    Scenario: A ticketless task records no deferred success status
      When a ticketless task with a success status runs with defer_success_status
      Then result.success_status is None

  Rule: A failed pipeline task releases the per-repo gate

    Scenario: A failure in a gate-occupying status moves the ticket to blocked
      Given ticket "ABC-123" has status "planning"
      When task "start_planning" fails
      Then the ticket moves to "blocked" with reason "task start_planning failed; releasing repo gate"
      And the original failure result is returned unchanged

    Scenario Outline: Retry-loop tasks keep the ticket in its gate status
      Given ticket "ABC-123" has status "proving"
      When task "<task>" fails without a hard block
      Then the ticket stays in "proving"

      Examples:
        | task                |
        | fix_review_findings |
        | run_tests_and_fix   |
        | scope_review        |
        | fix_scope_findings  |

    Scenario: A hard block escapes the retry-loop exemption
      Given ticket "ABC-123" has status "proving"
      When task "scope_review" fails with hard_block true
      Then the ticket moves to "blocked"

    Scenario: An exception marked hard_block keeps the hard block
      When a retry-loop task raises an exception whose hard_block attribute is true
      Then the failed result has hard_block true

    Scenario: A best-effort task never blocks the ticket
      Given ticket "ABC-123" has status "reviewing"
      When task "generate_flow_doc" fails
      Then the ticket stays in "reviewing"

    Scenario: A failure outside a gate-occupying status changes nothing
      Given ticket "ABC-123" has status "done"
      When a task fails for ticket "ABC-123"
      Then the ticket stays in "done"

  Rule: Periodic tasks declare their feature gates and timeouts

    Scenario Outline: Poll task registration
      Then task "<task>" has timeout <timeout> and requires <gate>

      Examples:
        | task                  | timeout | gate                                  |
        | poll_own_prs          | 2400    | any of review_prs or tickets          |
        | fix_pr_comment        | 900     | any of review_prs or tickets          |
        | fix_pr_comments       | 1800    | any of review_prs or tickets          |
        | poll_reviewer         | 120     | review_prs and auto_review            |
        | poll_peer_reviews     | 60      | review_prs                            |
        | poll_pr_autofix       | 180     | pr_autofix                            |
        | pr_autofix_run        | 3300    | pr_autofix                            |
        | timesheet_check       | 120     | timesheet                             |
        | poll_billing_invoices | 60      | billing                               |
        | watchdog_scan         | 300     | nothing                               |
        | global_watch          | 420     | nothing                               |
        | scheduler_check       | 60      | nothing                               |
        | dep_store_gc          | 600     | nothing                               |
        | pr_worktree_gc        | 1800    | nothing                               |
        | review_worktree_gc    | 1800    | nothing                               |
        | tmp_gc                | 600     | nothing                               |
        | log_retention         | 1800    | nothing                               |
        | memory_stale_check    | 120     | nothing                               |

    Scenario: tmp_gc fails when it cannot read a directory
      When the tmp sweep reports that it stopped at "/tmp/x"
      Then task "tmp_gc" fails with reason "cannot read /tmp/x"

    Scenario Outline: A disabled service task ends ok with a skip note
      Given <service> is disabled in the config
      When task "<task>" runs
      Then the result is "ok" with artifact skipped "<note>"

      Examples:
        | service     | task               | note                   |
        | live_check  | work_live_check    | live_check disabled    |
        | dream       | work_dream         | dream disabled         |
        | memory      | memory_stale_check | memory_check disabled  |
