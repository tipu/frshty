Feature: CI watch and CI fix on own pull requests
  The poll watches the checks of each driven pull request. A failing check goes to
  a causality triage. A failure the pull request caused gets a fix run, at most 2
  fix attempts per pull request, and a ticket shares one budget across its pull
  requests. A fix must keep every passing check green.
  Source: features/own_prs.py, features/pr_ci.py, tests/features/test_own_prs.py, tests/features/test_pr_ci_cap.py, tests/features/test_keep_green_rule.py

  Background:
    Given an instance with the platform "github"
    And the operator has an open pull request app-repo#42 on the branch "PROJ-1-add-retry"
    And the poll drives app-repo#42

  Rule: The check states collapse into one CI summary

    Scenario Outline: The CI summary of a check list
      Given the checks of app-repo#42 are <checks>
      When frshty summarizes the checks
      Then the CI summary is "<summary>"

      Examples:
        | checks                                    | summary |
        | not readable                              | unknown |
        | an empty list                             | none    |
        | "build" SUCCESS and "lint" FAILURE        | failing |
        | "build" SUCCESS and "lint" CANCELLED      | failing |
        | "build" SUCCESS and "lint" TIMED_OUT      | failing |
        | "build" SUCCESS and "lint" STOPPED        | failing |
        | "build" SUCCESS and "lint" IN_PROGRESS    | pending |
        | "build" SUCCESS and "lint" QUEUED         | pending |
        | "build" SUCCESS and "lint" SKIPPED        | passing |
        | "build" NEUTRAL                           | passing |
        | "build" SUCCESS and "lint" ERROR          | unknown |
        | "build" ACTION_REQUIRED                   | unknown |

  Rule: Only a failing summary starts a triage

    Scenario: Pending checks clear the per-head memory but keep the budget
      Given the record for app-repo#42 holds ci_fix_attempts 1
      And the checks of app-repo#42 are pending
      When the poll watches CI
      Then the record drops ci_fix_sha, ci_fix_at and ci_unrelated_sha
      And the record keeps ci_fix_attempts 1

    Scenario: An empty check list does not refund the budget
      Given the record for app-repo#42 holds ci_fix_attempts 1
      And app-repo#42 reports no checks
      When the poll watches CI
      Then the record keeps ci_fix_attempts 1

    Scenario: A green pull request refunds the budget
      Given the record for app-repo#42 holds ci_fix_attempts 2 and ci_cap_emitted true
      And every check of app-repo#42 passes
      When the poll watches CI
      Then the record drops ci_fix_attempts and ci_cap_emitted

    Scenario: An unreadable check list does nothing
      Given the platform returns no check list for app-repo#42
      When the poll watches CI
      Then no triage runs

    Scenario: A busy worktree lock skips the CI step
      Given another job holds the worktree lock of app-repo#42
      And a check of app-repo#42 fails
      When the poll watches CI
      Then no triage runs on this poll

  Rule: The causality triage decides whether the pull request caused the failure

    Scenario: The triage reads the diff, the logs and the changed files
      Given the check "unit" of app-repo#42 fails
      When the triage runs
      Then the prompt names the failed checks and the fix attempt number
      And the prompt lists up to 200 changed files
      And the prompt holds the first 4000 characters of the diff
      And the prompt holds the first 4000 characters of the failure logs

    Scenario Outline: The triage outcome
      Given the check "unit" of app-repo#42 fails
      And <condition>
      When the triage runs
      Then the triage result is "<result>"

      Examples:
        | condition                                                  | result            |
        | no check is in a failed state                              | no_failing        |
        | the budget is not spent and the worktree is missing        | worktree_missing  |
        | the triage model returns nothing                           | haiku_empty       |
        | the triage model returns an answer outside the schema      | haiku_parse_error |
        | the triage model answers caused_by_us false                | unrelated         |
        | the budget is spent and the model answers caused_by_us true | capped           |
        | the fix run returns no result                              | fix_failed        |
        | the fix run finishes                                       | fixed             |

    Scenario: A spent budget still triages a red check
      Given app-repo#42 has spent 2 of 2 CI fix attempts
      And the triage model answers caused_by_us false
      When the triage runs
      Then the triage result is "unrelated"
      And no fix run starts

  Rule: A fix must keep the passing checks green

    Scenario: The fix prompt names every passing check
      Given the check "build" of app-repo#42 reports SUCCESS
      And the check "unit" of app-repo#42 fails
      And the check "e2e" of app-repo#42 is IN_PROGRESS
      When the triage builds the fix prompt
      Then the prompt names "build" as a check that passes now and must still pass
      And the prompt does not name "e2e" as passing
      And the prompt says a fix that trades one red check for another is not a fix

    Scenario: No keep-green clause when no other check passes
      Given every check of app-repo#42 is failing or running
      When the triage builds the fix prompt
      Then the prompt has no list of passing checks

    Scenario: The fix run reproduces the failure first
      When the triage builds the fix prompt
      Then the prompt asks the run to reproduce the failure locally before it changes code
      And the prompt asks the run not to push when it cannot get the check green
      And the fix run denies the tool "Bash(curl:*)"
      And the fix run timeout is 1800 seconds

  Rule: The poll records the outcome per head

    Scenario: A sent fix is pushed and counted
      Given the check "unit" of app-repo#42 fails
      And the triage result is "fixed" with attempt 1
      When the poll watches CI
      Then the poll pushes the branch
      And the record holds ci_fix_sha as the new head and ci_fix_at as now
      And the record holds ci_fix_attempts 1
      And the event "pr_ci_fix_sent" is emitted with "attempt 1/2"

    Scenario: The same head is not triaged again within 1200 seconds of a fix
      Given the record holds ci_fix_sha equal to the current head
      And ci_fix_at is 5 minutes ago
      When the poll watches CI
      Then no triage runs

    Scenario: The same head is triaged again after the settle time
      Given the record holds ci_fix_sha equal to the current head
      And ci_fix_at is 25 minutes ago
      And the check "unit" still fails
      When the poll watches CI
      Then the triage runs

    Scenario: A failed fix run does not push
      Given the triage result is "fix_failed"
      When the poll watches CI
      Then the poll does not push the branch

    Scenario: The cap is reported once
      Given app-repo#42 has spent 2 of 2 CI fix attempts
      And the triage result is "capped"
      When the poll watches CI on two polls
      Then the event "pr_checks_failed" is emitted once
      And the record holds ci_cap_emitted true
      And the record holds ci_fix_sha as the current head

    Scenario: A failed triage at the cap is not retried on the same head
      Given app-repo#42 has spent 2 of 2 CI fix attempts
      And the triage result is "haiku_empty"
      When the poll watches CI twice on the same head
      Then the triage runs once

  Rule: A check read as unrelated is not judged again until new code lands

    Scenario: An unrelated verdict is recorded
      Given the check "evals" of app-repo#42 fails
      And the triage result is "unrelated"
      When the poll watches CI
      Then the event "pr_checks_unrelated" is emitted
      And the record holds ci_unrelated_checks ["evals"]
      And the record holds ci_unrelated_sha and ci_unrelated_head as the current head

    Scenario: A check already read as unrelated is not judged again
      Given the record holds ci_unrelated_checks ["evals"]
      And only "evals" fails
      When the poll watches CI
      Then no triage runs

    Scenario: A head made by a base merge keeps the verdict
      Given the record holds ci_unrelated_checks ["evals"]
      And the poll merged the base into the branch on this poll
      And only "evals" fails on the new head
      When the poll watches CI
      Then no triage runs

    Scenario: Any other new head earns a fresh reading
      Given the record holds ci_unrelated_checks ["evals"]
      And a new commit with code lands on the branch
      And only "evals" fails on the new head
      When the poll watches CI
      Then the triage runs

    Scenario: A new failing check still reaches triage
      Given the record holds ci_unrelated_checks ["evals"]
      And the head is a base merge that frshty made after the unrelated verdict
      And "evals" and "unit" fail
      When the poll watches CI
      Then the triage runs

    Scenario: The head of the unrelated verdict is not triaged again
      Given the record holds ci_unrelated_sha equal to the current head
      And "evals" and "unit" fail
      When the poll watches CI
      Then the triage does not run

    Scenario: A recovered check is forgotten
      Given the record holds ci_unrelated_checks ["evals"]
      And "evals" now reports SUCCESS
      When the poll watches CI
      Then the record holds ci_unrelated_checks []

  Rule: A ticket has one CI fix budget for all its pull requests

    Scenario: Another pull request of the ticket spends the shared budget
      Given app-repo#42 and app-repo#43 belong to the ticket PROJ-1
      And app-repo#43 spent 2 CI fix attempts
      And the check "unit" of app-repo#42 fails
      When the poll watches CI on app-repo#42
      Then the triage runs with 2 attempts used of 2

    Scenario Outline: A ticket fix attempt that produced no fix spends budget
      Given app-repo#42 belongs to the ticket PROJ-1
      And app-repo#42 has spent 0 of 2 CI fix attempts
      And the triage result is "<result>"
      When the poll watches CI
      Then the record holds ci_fix_attempts 1
      And the event "ticket_ci_fix_attempt_failed" is emitted

      Examples:
        | result           |
        | fix_failed       |
        | haiku_empty      |
        | haiku_parse_error |
        | worktree_missing |

    Scenario: A spent ticket budget reports the cap on a failed attempt
      Given app-repo#42 belongs to the ticket PROJ-1
      And app-repo#42 has spent 2 of 2 CI fix attempts
      And the triage result is "haiku_empty"
      When the poll watches CI
      Then the event "pr_checks_failed" is emitted once

    Scenario: A failed attempt outside a ticket spends no budget
      Given app-repo#42 belongs to no ticket
      And the triage result is "haiku_empty"
      When the poll watches CI
      Then the record keeps its ci_fix_attempts
