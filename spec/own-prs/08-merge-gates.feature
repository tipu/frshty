Feature: Merge gates and CI freshness of ticket pull requests
  A ticket in in_review merges its pull requests only when CI is green on the
  current poll, the scope review allows it, no comment holds it, and the merge rule
  is on. Under pr.merge_when_all_approved every pull request of the ticket must be
  approved by an account other than its author. Before a ticket reaches pr_ready,
  mark_ready heals its worktree. A ledger records what each claim stood against.
  Source: features/ticket_states.py, features/tickets.py, features/platforms.py, core/tasks/tickets.py, core/freshness.py, tests/features/test_merge_approvals.py, tests/features/test_ci_passed_freshness.py, tests/features/test_checks_window.py, tests/features/test_mark_ready_selfheal.py, tests/core/test_freshness.py

  Background:
    Given the ticket PROJ-1 is in_review
    And the ticket PROJ-1 has the pull requests api#1 and web#2
    And the author of both pull requests is "stest-dremand"

  Rule: Under merge_when_all_approved one unapproved pull request holds every pull request

    Background:
      Given pr.merge_when_all_approved is true
      And the ticket has ci_passed true
      And the scope review is disabled

    Scenario: Every pull request approved by another account merges
      Given "ceark-traipeax" approved api#1 and web#2
      When the in_review handler runs
      Then the ticket merges
      And the ticket state has no merge_held_unapproved

    Scenario Outline: The merge waits for approvals
      Given <approvals>
      When the in_review handler runs
      Then the ticket does not merge

      Examples:
        | approvals                                                         |
        | "ceark-traipeax" approved api#1 and nobody approved web#2         |
        | "stest-dremand" approved api#1 and "ceark-traipeax" approved web#2 |
        | the author of api#1 is unknown and both have an approval          |
        | the platform returned no info for web#2                           |

    Scenario: The hold names the waiting pull requests and fires once per waiting set
      Given "ceark-traipeax" approved api#1 and nobody approved web#2
      When the in_review handler runs twice
      Then the ticket state holds merge_held_unapproved ["web#2"]
      And the event "ticket_merge_held_for_approval" is emitted once

    Scenario: auto_merge with the approval rule still waits for approvals
      Given pr.auto_merge is true
      And nobody approved api#1 or web#2
      When the in_review handler runs
      Then the ticket does not merge

  Rule: The merge rule decides whether frshty merges at all

    Scenario Outline: The merge rule
      Given pr.auto_merge is <auto_merge>
      And pr.merge_when_all_approved is <approval_rule>
      And the ticket has ci_passed true
      And the scope review is disabled
      And nobody approved api#1 or web#2
      When the in_review handler runs
      Then the ticket <outcome>

      Examples:
        | auto_merge | approval_rule | outcome          |
        | false      | false         | does not merge   |
        | true       | false         | merges           |
        | true       | true          | does not merge   |

  Rule: Approvals replace a failed scope review

    Background:
      Given pr.merge_when_all_approved is true
      And the ticket has ci_passed true

    Scenario: Every pull request approved overrides a scope fail
      Given the scope review state is "fail"
      And "ceark-traipeax" approved api#1 and web#2
      When the in_review handler runs
      Then the ticket merges
      And the event "ticket_scope_fail_overridden_by_approval" is emitted

    Scenario Outline: A scope state that still holds the merge
      Given the scope review state is "<scope>"
      And <condition>
      When the in_review handler runs
      Then the ticket does not merge

      Examples:
        | scope   | condition                                                     |
        | fail    | the scope correction is incomplete and both are approved      |
        | fail    | "ceark-traipeax" approved api#1 and nobody approved web#2     |
        | pending | both are approved                                             |

    Scenario: auto_merge alone keeps the scope fail hold
      Given pr.merge_when_all_approved is false
      And pr.auto_merge is true
      And the scope review state is "fail"
      When the in_review handler runs
      Then the ticket does not merge

  Rule: Held pull requests frshty did not open merge when all are approved and green

    Background:
      Given the ticket PROJ-1 is pr_ready
      And the ticket is held behind the foreign pull requests api#1 and web#2
      And pr.merge_when_all_approved is true

    Scenario: Every approved green foreign pull request merges and the ticket is merged
      Given "ceark-traipeax" approved api#1 and web#2
      And every check of both reports SUCCESS
      When frshty merges approved foreign pull requests
      Then both pull requests merge
      And the ticket status is "merged"
      And the ticket PRs are api#1 and web#2
      And the ticket state has no foreign_prs

    Scenario Outline: The hold stays
      Given "ceark-traipeax" approved api#1 and web#2
      And <condition>
      When frshty merges approved foreign pull requests
      Then no pull request merges
      And the ticket keeps its foreign_prs

      Examples:
        | condition                                       |
        | a check of web#2 reports FAILED                 |
        | a check of web#2 reports INPROGRESS             |
        | web#2 reports no checks                         |
        | the checks of web#2 cannot be read              |
        | web#2 is approved only by its author            |
        | the state of web#2 cannot be read               |
        | the state of web#2 is "WEIRD"                   |

    Scenario: A declined foreign pull request does not block the approved one
      Given "ceark-traipeax" approved api#1
      And api#1 is green
      And web#2 is DECLINED
      When frshty merges approved foreign pull requests
      Then only api#1 merges
      And the ticket status is "merged"
      And the ticket PRs are api#1

    Scenario: A merge error keeps the hold
      Given both are approved and green
      And the platform refuses the merge with "conflict"
      When frshty merges approved foreign pull requests
      Then the ticket status stays "pr_ready"
      And the ticket keeps its foreign_prs

    Scenario: A status that cannot reach merged keeps the hold for release
      Given the ticket PROJ-1 is planning
      And both are approved and green
      When frshty merges approved foreign pull requests
      Then both pull requests merge
      And the ticket status stays "planning"
      And the ticket keeps its foreign_prs

    Scenario: The rule off does nothing
      Given pr.merge_when_all_approved is false
      When frshty merges approved foreign pull requests
      Then no pull request merges

  Rule: ci_passed describes the current poll only

    Scenario Outline: The CI monitor clears a stale green flag
      Given the ticket has ci_passed true
      And <condition>
      When the CI monitor polls
      Then the ticket has no ci_passed

      Examples:
        | condition                                              |
        | a check rerun went IN_PROGRESS                         |
        | the checks read returns nothing                        |
        | the checks read raises an error                        |
        | the ticket has no pull request left                    |
        | a check is pending and the window is over 3600 seconds old |

    Scenario: A green run sets the flag again
      Given every check reports SUCCESS
      When the CI monitor polls
      Then the ticket has ci_passed true
      And the event "ticket_checks_passed" is emitted when the flag was not set before
      And the ticket drops checks_started_at, ci_fix_attempts and the timeout state

    Scenario: A stalled check run clears the flag and blocks the merge
      Given pr.auto_merge is true
      And the ticket has ci_passed true
      And the CI monitor reports the checks stalled
      When the in_review handler runs
      Then the ticket has no ci_passed
      And the ticket does not merge

    Scenario: A failed check run blocks the merge
      Given pr.auto_merge is true
      And the ticket has ci_passed true
      And the CI monitor reports a FAILED check
      When the in_review handler runs
      Then the ticket does not merge

    Scenario: No checks after 300 seconds count as no CI configured
      Given the pull request reports no checks
      And the checks window opened 6 minutes ago on the current head
      When the CI monitor polls
      Then the event "ticket_no_ci_configured" is emitted once
      And the pull request counts as passed

  Rule: The checks window measures one CI run on one head

    Scenario: A new head restarts the window
      Given the checks window opened in 2020 on the head "old"
      And the head of api#1 is now "new"
      And a check is IN_PROGRESS
      When the in_review handler runs
      Then no "ticket_checks_timeout" event is emitted
      And the checks window restarts
      And the timeout state is cleared

    Scenario: A new head with no checks yet is not passed as no CI
      Given the checks window opened in 2020 on the head "old"
      And the head of api#1 is now "new"
      And the pull request reports no checks
      When the in_review handler runs
      Then the ticket has no ci_passed

    Scenario: The same head keeps the window and times out
      Given the checks window opened in 2020 on the head "same"
      And the head of api#1 is still "same"
      And a check is IN_PROGRESS
      When the in_review handler runs
      Then the checks window keeps its start
      And the event "ticket_checks_timeout" is emitted with the strike count

    Scenario: An unread head keeps the window
      Given the checks window opened in 2020 on the head "same"
      And the head of api#1 cannot be read
      When the in_review handler runs
      Then the checks window keeps its start and its stored heads

    Scenario: An unread head does not hide a move on another pull request
      Given the stored heads are "old" for api#1 and "kept" for web#2
      And the head of api#1 is now "new"
      And the head of web#2 cannot be read
      When the in_review handler runs
      Then the stored heads are "new" for api#1 and "kept" for web#2
      And the checks window restarts

    Scenario: Five timeouts of the same run stall the polling
      Given the same pull request timed out 4 times at about the same elapsed minutes
      When the CI monitor times out once more
      Then the event "ticket_checks_stalled" is emitted
      And the CI monitor reports the checks stalled

    Scenario: Recovery from pr_failed to in_review ends the window
      Given the ticket is pr_failed with the reason "pr_rejected"
      And the ticket has a checks window and a timeout state
      And the pull request is OPEN again
      When frshty rechecks the failed ticket
      Then the ticket status is "in_review"
      And the ticket has no checks window and no timeout state

  Rule: mark_ready heals the worktree before the clean-worktree gate

    Scenario: Tool scratch does not block
      Given a ticket repository holds ".playwright-cli" and "test-results" scratch
      When mark_ready runs
      Then the scratch directories are removed
      And mark_ready succeeds
      And the ticket_dev_complete event fires

    Scenario: Scratch that gitignore hides is removed and node_modules stays
      Given ".gitignore" lists ".playwright-cli/", "test-results/" and "node_modules/"
      And all three directories hold files
      When mark_ready cleans the scratch
      Then ".playwright-cli" and "test-results" are removed
      And "node_modules" stays

    Scenario: Real leftover source is committed, not blocked
      Given a ticket repository holds the untracked file "leftover.py"
      When mark_ready runs
      Then a commit "chore: finalize PROJ-1 worktree for PR" lands
      And mark_ready succeeds

    Scenario Outline: Lockfile noise does not count as dirty
      Given the only change in a ticket repository is "<file>"
      When mark_ready reads the dirty repositories
      Then the repository is not dirty

      Examples:
        | file              |
        | Pipfile.lock      |
        | pnpm-lock.yaml    |
        | yarn.lock         |
        | package-lock.json |
        | uv.lock           |
        | poetry.lock       |

    Scenario: A failed status read counts as dirty
      Given git status fails in a ticket repository
      When mark_ready reads the dirty repositories
      Then the repository is dirty
      And the event "dirty_check_failed" is emitted

    Scenario: A finalize commit does not move the proof fingerprint
      Given the ticket has the proof fingerprint "r:proved"
      And the self-heal commits leftover code
      When mark_ready runs
      Then the proof fingerprint stays "r:proved"

    Scenario: A clean worktree records the current proof fingerprint
      Given the ticket has the proof fingerprint "r:stale"
      And the worktree is clean
      When mark_ready runs
      Then the proof fingerprint is the current scope fingerprint

  Rule: The freshness ledger records claims and what staled them

    Scenario: A claim is recorded once per subject
      Given the "ci" claim of PROJ-1 stands against "api/1@abc web/2@def"
      When the same claim is recorded against the same subject
      Then established_at does not change

    Scenario: A new subject re-establishes the claim
      Given the "ci" claim of PROJ-1 stands against "api/1@abc"
      When the claim is recorded against "api/1@xyz"
      Then the claim stands against "api/1@xyz" with a new established_at

    Scenario: The first event that stales a claim is kept
      Given the "proof" claim of PROJ-1 stands
      When the claim is invalidated by "ticket_pr_comment_fixed"
      And the claim is invalidated by "ticket_base_synced"
      Then the claim keeps invalidated_by "ticket_pr_comment_fixed"

    Scenario: A stale claim is established again on the same subject
      Given the "ci" claim of PROJ-1 was invalidated
      When the claim is recorded against the same subject
      Then the claim stands with no invalidation

    Scenario: A ledger write error never fails its caller
      Given the database write raises an error
      When a claim is recorded
      Then the event "freshness_ledger_failed" is emitted
      And no error reaches the caller

    Scenario: freshness.enabled defaults to true
      Given the config has no freshness section
      Then the ledger is written

    Scenario: The operator can turn the ledger off
      Given freshness.enabled is false
      When a pushed fix lands on a ticket pull request
      Then no claim is invalidated
