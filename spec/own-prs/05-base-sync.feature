Feature: Keep a pull request branch current with its base
  The poll merges the base branch into a pull request branch when the base moved
  ahead, then pushes. The merge also resolves conflicts. A sync that fails spends
  one of 2 attempts. A capped sync waits until its blocker can have cleared.
  Source: core/branch_sync.py, features/own_prs.py, core/ticket_status.py, tests/core/test_branch_sync.py, tests/features/test_own_prs.py, tests/features/test_pr_base_sync.py

  Background:
    Given the operator has an open pull request app-repo#42 on the branch "PROJ-1-add-retry"
    And the base branch of app-repo#42 is "main"

  Rule: The sync runs under auto_update_branch, and a ticket pull request that must merge gets it anyway

    Scenario Outline: The poll decides whether to sync
      Given pr.auto_update_branch is <flag>
      And app-repo#42 <ownership>
      When the poll checks the base of app-repo#42
      Then the base sync <runs>

      Examples:
        | flag  | ownership                                                     | runs          |
        | true  | belongs to no ticket                                          | runs          |
        | false | belongs to no ticket                                          | does not run  |
        | false | belongs to the ticket PROJ-1 and is mergeable "CONFLICTING"   | runs          |
        | false | belongs to the ticket PROJ-1 and is marked merge_behind_base  | runs          |
        | false | belongs to the ticket PROJ-1 and is neither conflicting nor behind | does not run |

    Scenario: The pull request base wins over the configured base
      Given the configured base branch of app-repo is "development"
      And app-repo#42 targets "main"
      When the poll checks the base of app-repo#42
      Then the sync merges "main"

    Scenario: A busy worktree lock skips the sync
      Given another job holds the worktree lock of app-repo#42
      When the poll checks the base of app-repo#42
      Then no sync runs on this poll

  Rule: The sync merges only when the base moved ahead

    Scenario Outline: The sync result for a reachable base
      Given the sync state <state>
      When the sync runs
      Then the result is "<result>"

      Examples:
        | state                                                     | result           |
        | names no base branch                                      | no_base          |
        | cannot read the base head from origin                     | ls_remote_failed |
        | holds base_synced for the current base head               | skip             |
        | finds origin/PROJ-1-add-retry 0 commits behind origin/main | uptodate        |
        | finds the branch behind and the merge and push succeed    | synced           |

    Scenario: A synced branch resets the CI memory and marks the base merge
      Given the branch is behind "main"
      When the sync merges and pushes
      Then the event "pr_base_synced" is emitted
      And the record drops ci_fix_sha, ci_fix_at and ci_unrelated_sha
      And the record holds base_merge_pending true
      And base_synced is true and base_sync_attempts is 0

    Scenario: A synced ticket branch stales the ticket claims
      Given app-repo#42 belongs to the ticket PROJ-1
      And the freshness ledger is enabled
      When the sync merges and pushes
      Then the "proof" and "ci" claims of PROJ-1 are invalidated by "ticket_base_synced"

    Scenario: A moved base clears base_synced but keeps the attempts
      Given base_synced is true for the base head "a1"
      And base_sync_attempts is 1
      When the base head moves to "b2"
      And the sync runs
      Then the sync reads the branch again

    Scenario: The shared listing avoids a fetch when the refs are current
      Given the worktree already holds the listed heads of "main" and the branch
      When the sync runs
      Then the sync does not fetch

    Scenario: A moved base is fetched
      Given the listed head of "main" differs from the worktree ref
      When the sync runs
      Then the sync runs "git fetch origin main PROJ-1-add-retry"

  Rule: Each failed sync spends one of 2 attempts

    Scenario Outline: A failure spends an attempt
      Given base_sync_attempts is <before>
      And <failure>
      When the sync runs
      Then the result is "<result>"
      And base_sync_attempts is <after>
      And capped is <capped>

      Examples:
        | before | failure                                | result       | after | capped |
        | 0      | the PR worktree cannot be created      | no_worktree  | 1     | false  |
        | 1      | the PR worktree cannot be created      | no_worktree  | 2     | true   |
        | 0      | the fetch fails                        | fetch_failed | 1     | false  |
        | 0      | the merge fails                        | merge_failed | 1     | false  |
        | 1      | the merge fails                        | merge_failed | 2     | true   |
        | 0      | the push fails                         | push_failed  | 1     | false  |

    Scenario: A capped merge failure emits one failure event
      Given the merge fails with base_sync_attempts at 1
      When the poll checks the base of app-repo#42
      Then the event "pr_base_sync_failed" is emitted with "after 2 attempts"

    Scenario: A push failure after a merge is reported
      Given the merge succeeds and the push fails
      When the poll checks the base of app-repo#42
      Then the event "pr_base_sync_push_failed" is emitted

    Scenario: A capped sync does not create a worktree
      Given base_sync_attempts is 2 after merge failures
      And the branch head has not moved
      When the sync runs
      Then the result is "capped"
      And no worktree is created

  Rule: A dirty worktree blocks the merge at once

    Scenario: Uncommitted files block the merge and cap the sync
      Given the PR worktree has an uncommitted change in "package.json"
      And the branch is behind "main"
      When the sync runs
      Then the result is "dirty_worktree"
      And the error starts with "worktree has uncommitted changes"
      And the error names "package.json"
      And base_sync_attempts is 2
      And no merge runs
      And the event "pr_base_sync_blocked" is emitted

    Scenario: An unreadable worktree state blocks the merge without a cap
      Given git status fails in the PR worktree
      When the sync runs
      Then the result is "dirty_worktree"
      And capped is false

  Rule: A capped sync retries when its blocker can have cleared

    Scenario Outline: The blocker decides when the sync tries again
      Given the sync is capped by <blocker>
      And <change>
      When the sync runs
      Then <outcome>

      Examples:
        | blocker                       | change                                     | outcome                                      |
        | a dirty worktree              | the worktree is clean now                  | the attempts reset and the merge runs        |
        | a dirty worktree              | the worktree is still dirty                | the result is "capped"                       |
        | a missing worktree            | the base head moved                        | the attempts reset and the sync tries again  |
        | a merge conflict              | the base head moved                        | the result is "capped"                       |
        | a merge conflict              | the branch head moved                      | the attempts reset and the sync tries again  |
        | a merge conflict              | 24 hours passed since the block            | the attempts reset and the sync tries again  |

  Rule: A push that the identity guard refused parks the sync

    Scenario: An identity refusal parks on the branch head
      Given the push is refused by the identity guard
      When the sync runs
      Then the result is "push_failed"
      And base_sync_parked holds the branch head and the base "main"

    Scenario: Another push failure does not park
      Given the push fails for another reason
      When the sync runs
      Then base_sync_parked is not set

    Scenario Outline: A parked sync wakes on a branch change only
      Given the sync is parked on the branch head "h1" and the base "main"
      And <change>
      When the sync runs
      Then the result is <result>

      Examples:
        | change                               | result                         |
        | the base head moved                  | "parked"                       |
        | the branch head moved to "h2"        | not "parked"                   |
        | the pull request now targets "release" | not "parked"                 |
