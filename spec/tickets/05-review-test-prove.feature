Feature: Review, test and prove stages
  After planning, a ticket goes through tri-review, testing and an optional proof.
  Each stage must leave its document in the ticket docs folder. A stage that leaves no document fails instead of moving the ticket.
  The status handler reads the documents on disk and queues the next task.
  Source: features/ticket_states.py, core/tasks/tickets.py, core/tasks/preconditions.py, core/tasks/registry.py, core/ticket_status.py, features/tickets.py

  Background:
    Given ABC-123 has a slug, a worktree for app-repo and docs/change-manifest.md

  Rule: The reviewing handler reads docs/tri-review.md

    Scenario Outline: The verdict in tri-review.md picks the next task
      Given ABC-123 has status "reviewing"
      And docs/tri-review.md <content>
      When the reviewing handler runs
      Then "<task>" is queued

      Examples:
        | content                     | task                |
        | holds "VERDICT: PASS"       | enter_testing       |
        | holds "VERDICT: FAIL"       | fix_review_findings |
        | holds no verdict line       | start_reviewing     |

    Scenario: The flow document is requested once
      Given ABC-123 has status "reviewing"
      And docs/tri-review.md and docs/FLOW.html do not exist
      When the reviewing handler runs
      Then generate_flow_doc is queued
      And ABC-123 has flow_doc_requested true
      And the next run of the handler queues start_reviewing

    Scenario: A failed flow document does not block the ticket
      Given ABC-123 has status "reviewing"
      When generate_flow_doc fails
      Then ABC-123 keeps status "reviewing"

  Rule: start_reviewing commits loose work and writes a verdict

    Scenario: Loose work is committed before the review
      Given the worktree holds uncommitted changes
      When start_reviewing runs
      Then the changes are committed with a subject that describes the diff
      And the subject falls back to "chore: commit ABC-123 work left uncommitted before review"
      And frshty emits "ticket_review_committed"

    Scenario: The review must end with a verdict
      Given the review agent writes docs/tri-review.md without a verdict
      When start_reviewing finishes
      Then the job fails with a postcondition on docs/tri-review.md

    Scenario: A review of two repos must name both
      Given the ticket branch has a diff in app-repo and in api-repo
      And docs/tri-review.md names app-repo only
      When start_reviewing finishes
      Then the job fails with "docs/tri-review.md does not cover api-repo"

    Scenario: start_reviewing needs a change manifest
      Given docs/change-manifest.md does not exist
      When start_reviewing runs
      Then the job is skipped with "docs/change-manifest.md missing"

  Rule: fix_review_findings commits the fix and then verifies it

    Scenario: The fix is verified by a fresh pass
      Given docs/tri-review.md holds "VERDICT: FAIL"
      When fix_review_findings runs
      Then the fix agent edits the workspace
      And the fix is committed before the verification
      And a verification agent rewrites the verdict in docs/tri-review.md

    Scenario: A fix without a passing verdict stays in review
      Given the verification writes "VERDICT: FAIL"
      When fix_review_findings finishes
      Then the job fails on its postcondition
      And ABC-123 keeps status "reviewing"

  Rule: enter_testing refuses uncommitted work

    Scenario: A clean worktree enters testing
      Given docs/tri-review.md holds "VERDICT: PASS"
      And the worktree has no uncommitted changes
      When enter_testing runs
      Then ABC-123 has status "testing"

    Scenario: A dirty worktree parks the ticket
      Given docs/tri-review.md holds "VERDICT: PASS"
      And app-repo holds uncommitted changes
      When enter_testing runs
      Then the job fails with "worktree has uncommitted changes in: app-repo"
      And ABC-123 has status "blocked"

    Scenario: The blocked handler sends the dirty work back through review
      Given ABC-123 is blocked by an enter_testing job that reported uncommitted changes
      And ABC-123 has dirty_review_attempts 0
      And no other ticket holds the repo gate
      When the blocked handler runs
      Then docs/tri-review.md is deleted
      And ABC-123 has status "reviewing"
      And ABC-123 has dirty_review_attempts 1
      And frshty emits "ticket_dirty_review_resumed"

    Scenario: The dirty review loop stops after 2 passes
      Given ABC-123 is blocked by an enter_testing job that reported uncommitted changes
      And ABC-123 has dirty_review_attempts 2
      When the blocked handler runs
      Then ABC-123 keeps status "blocked"

    Scenario: Any other block waits for the operator
      Given ABC-123 is blocked by a failed start_planning job
      When the blocked handler runs
      Then ABC-123 keeps status "blocked"

  Rule: The testing handler walks the test documents in order

    Scenario Outline: The first missing test document picks the task
      Given ABC-123 has status "testing"
      And the docs folder holds <present>
      When the testing handler runs
      Then "<task>" is queued

      Examples:
        | present                                          | task              |
        | no test documents                                | plan_tests        |
        | test-plan.md                                     | write_tests       |
        | test-plan.md and test-files-written.txt          | run_tests_and_fix |

    Scenario Outline: The verdict in test-runs.md picks the next step
      Given ABC-123 has status "testing" with all three test documents
      And docs/test-runs.md holds <verdict>
      And ABC-123 has test_fix_attempts <attempts>
      When the testing handler runs
      Then <outcome>

      Examples:
        | verdict         | attempts | outcome                                     |
        | "VERDICT: PASS" | 0        | enter_proving is queued                     |
        | "VERDICT: FAIL" | 1        | run_tests_and_fix is queued                 |
        | "VERDICT: FAIL" | 2        | run_tests_and_fix is queued                 |
        | "VERDICT: FAIL" | 3        | ABC-123 moves to "tests_failed"             |
        | no verdict line | 0        | run_tests_and_fix is queued                 |

    Scenario: The spent test budget is reported once
      Given ABC-123 moved to "tests_failed" after 3 attempts
      When the testing handler runs again
      Then frshty emitted "ticket_tests_failed" with "needs human review" exactly once

  Rule: TESTING.md guides the test plan but does not gate it

    Scenario Outline: The testing guide is used when it is substantive
      Given workspace.root/TESTING.md holds <size> characters after trimming
      When plan_tests builds its prompt
      Then the prompt <contains>

      Examples:
        | size | contains                                                  |
        | 200  | holds "PROJECT TESTING GUIDE (from workspace.root/TESTING.md)" |
        | 199  | holds "NO PROJECT TESTING GUIDE PROVIDED."                |
        | 0    | holds "NO PROJECT TESTING GUIDE PROVIDED."                |

    Scenario: plan_tests must write a test plan
      Given the plan_tests agent writes no docs/test-plan.md
      When plan_tests finishes
      Then the job fails with "postcondition: docs/test-plan.md missing"

    Scenario: write_tests must list the test files
      Given the write_tests agent writes no docs/test-files-written.txt
      When write_tests finishes
      Then the job fails with "postcondition: docs/test-files-written.txt missing"

    Scenario: write_tests commits the new tests
      When write_tests succeeds
      Then the workspace changes are committed with "test: scaffold tests for ABC-123"

  Rule: run_tests_and_fix runs each changed repo once per invocation

    Scenario Outline: A repo result counts toward the verdict
      Given app-repo gives the result "<result>"
      When run_tests_and_fix writes docs/test-runs.md
      Then the verdict is "<verdict>"

      Examples:
        | result    | verdict |
        | pass      | PASS    |
        | no_runner | PASS    |
        | skipped   | PASS    |
        | fail      | FAIL    |

    Scenario: A repo without changes against its base is skipped
      Given app-repo has no changes against origin/main
      When run_tests_and_fix runs
      Then app-repo is recorded as "skipped" with "out of scope for this ticket"

    Scenario: A repo in workspace.test_exclude is skipped
      Given workspace.test_exclude lists app-repo
      When run_tests_and_fix runs
      Then app-repo is recorded as "skipped"
      And frshty emits "test_runner_excluded"

    Scenario: Python tests without a local environment fail
      Given app-repo holds Python tests and none of .venv/bin/pytest, Pipfile, uv.lock or poetry.lock
      When run_tests_and_fix runs
      Then app-repo is recorded as "fail" with command "(no local venv)"
      And frshty emits "test_runner_no_local_venv"

    Scenario: The test runs document names the attempt and the verdict
      Given ABC-123 has test_fix_attempts 1
      When run_tests_and_fix runs
      Then docs/test-runs.md starts with "# Test runs — attempt 2"
      And docs/test-runs.md holds a "VERDICT:" line and one section per repo

    Scenario: A failing run within the budget dispatches a fix
      Given the tests fail
      And ABC-123 has test_fix_attempts 0
      When run_tests_and_fix runs
      Then ABC-123 has test_fix_attempts 1
      And a fix agent runs
      And the fix is committed with "fix: address failing tests for ABC-123 (attempt 1)"

    Scenario: The third failing run dispatches no fix
      Given the tests fail
      And ABC-123 has test_fix_attempts 2
      When run_tests_and_fix runs
      Then ABC-123 has test_fix_attempts 3
      And the job succeeds with cap_reached true
      And no fix agent runs

    Scenario: A fix that could not run gives the attempt back
      Given the tests fail
      And ABC-123 has test_fix_attempts 0
      And the fix agent returns nothing
      When run_tests_and_fix runs
      Then ABC-123 has test_fix_attempts 0
      And the job fails with "fix step: claude returned non-zero"
      And ABC-123 keeps status "testing"

    Scenario: A restart from tests_failed clears the budget
      Given ABC-123 has status "tests_failed" and test_fix_attempts 3
      When the operator posts to /api/tickets/ABC-123/restart
      Then ABC-123 has status "testing"
      And ABC-123 has no test_fix_attempts field

  Rule: PROOF.md decides whether the ticket is proved

    Scenario Outline: enter_proving routes on PROOF.md
      Given docs/test-runs.md holds "VERDICT: PASS"
      And workspace.root/PROOF.md <proof>
      When enter_proving runs
      Then ABC-123 moves to "<status>"

      Examples:
        | proof               | status   |
        | holds a guide       | proving  |
        | is empty            | pr_ready |
        | does not exist      | pr_ready |

    Scenario: The skip path fires the dev-complete event
      Given workspace.root/PROOF.md does not exist
      When enter_proving runs
      Then frshty emits "ticket_proof_skipped"
      And frshty emits "ticket_dev_complete"

    Scenario: enter_proving commits what the test run left
      Given the test run left uncommitted changes
      When enter_proving runs
      Then the changes are committed with "test: commit ABC-123 work left by the test run"

  Rule: The proving handler picks prove or mark_ready

    Scenario Outline: The proof on disk picks the task
      Given ABC-123 has status "proving" and the scope gate is clear
      And docs/proof.md <proof>
      When the proving handler runs
      Then "<task>" is queued

      Examples:
        | proof                                              | task       |
        | does not exist                                     | prove      |
        | exists and matches the branch fingerprint          | mark_ready |
        | exists and was written for an older branch diff    | prove      |

    Scenario: prove archives the previous proof
      Given docs/proof.md exists
      When prove runs
      Then the old proof is moved to docs/proof.prev.md
      And the prove agent writes a new docs/proof.md
      And ABC-123 records proof_fingerprint for the current branch diff

    Scenario: prove passes operator feedback once
      Given ABC-123 has proof_feedback "Show the export with an empty list"
      When prove succeeds
      Then the prompt carried the feedback
      And ABC-123 has no proof_feedback field

    Scenario: A vanished PROOF.md yields a not-applicable proof
      Given ABC-123 has status "proving"
      And workspace.root/PROOF.md no longer exists
      When prove runs
      Then docs/proof.md starts with "PROOF: NOT_APPLICABLE"
      And the job succeeds

    Scenario: mark_ready finalizes the worktree
      Given docs/proof.md exists
      When mark_ready runs
      Then leftover changes are committed with "chore: finalize ABC-123 worktree for PR"
      And frshty emits "ticket_dev_complete"
      And ABC-123 has status "pr_ready"

    Scenario: mark_ready refuses uncommitted source
      Given app-repo holds changes that cannot be committed
      When mark_ready runs
      Then the job fails with "worktree has uncommitted changes in: app-repo"
      And ABC-123 has status "blocked"

    Scenario: Redo proof sends the ticket back to proving
      Given ABC-123 has status "pr_ready" and docs/proof.md
      When the operator posts {"feedback": "Record the click"} to /api/tickets/ABC-123/redo-proof
      Then docs/proof.md is moved to docs/proof.prev.md
      And ABC-123 has proof_feedback "Record the click"
      And ABC-123 has status "proving"
      And the response is {"status": "redoing", "feedback": true}

  Rule: A failed stage releases the repo gate

    Scenario Outline: A hard failure in a gate status blocks the ticket
      Given ABC-123 has status "<status>"
      When "<task>" fails
      Then ABC-123 has status "<after>"

      Examples:
        | status    | task                | after     |
        | planning  | start_planning      | blocked   |
        | reviewing | start_reviewing     | blocked   |
        | testing   | plan_tests          | blocked   |
        | proving   | prove               | blocked   |
        | reviewing | fix_review_findings | reviewing |
        | testing   | run_tests_and_fix   | testing   |
        | proving   | scope_review        | proving   |
        | proving   | fix_scope_findings  | proving   |
        | reviewing | generate_flow_doc   | reviewing |

    Scenario: A hard block in a retry loop task still blocks
      Given ABC-123 has status "proving"
      When fix_scope_findings fails with hard_block true
      Then ABC-123 has status "blocked"

    Scenario: A failed precondition skips the job and keeps the status
      Given ABC-123 has status "testing"
      When enter_testing runs
      Then the job is skipped with "precondition: status=testing not in ('reviewing',)"
      And ABC-123 keeps status "testing"
