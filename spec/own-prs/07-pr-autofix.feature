Feature: Automatic review and fix of new own pull requests
  Under features.pr_autofix, every new pull request the instance account opens on
  GitHub gets one cycle. Claude and codex each review the full diff. The two
  reviews are consolidated to critical and high findings. One fix run resolves
  them on the pull request branch, and frshty commits and pushes. Pull requests by
  other authors and pull requests from forks are never touched.
  Source: features/pr_autofix.py, core/ticket_status.py, core/tasks/polls.py, core/tasks/routes.py, tests/features/test_pr_autofix.py, tests/features/test_keep_green_rule.py

  Background:
    Given the feature "pr_autofix" is on
    And the instance account is "stest-dremand"

  Rule: The autofix runs only on GitHub and only for a resolved own account

    Scenario: A non-GitHub instance does nothing
      Given the instance platform is "bitbucket"
      When the poll_pr_autofix task runs
      Then the event "pr_autofix_unsupported" is emitted
      And no state is read and no job is queued

    Scenario: An unresolved own account queues nothing
      Given the instance platform is "github"
      And the platform cannot name the account frshty pushes as
      When the poll_pr_autofix task runs
      Then the event "pr_autofix_error" is emitted
      And no job is queued

  Rule: The first poll baselines every open pull request

    Scenario: The first poll records and does not queue
      Given the instance platform is "github"
      And the pr_autofix state has no "_seeded" key
      And the operator has two open pull requests
      When the poll_pr_autofix task runs
      Then both pull requests are recorded with the status "baselined"
      And the "_seeded" key is set
      And the event "pr_autofix_seeded" is emitted
      And no job is queued

  Rule: A new own pull request gets one queued cycle

    Background:
      Given the instance platform is "github"
      And the pr_autofix state is seeded

    Scenario: A new own pull request is queued once
      Given a new open pull request app-repo#42 by "stest-dremand" not from a fork
      When the poll_pr_autofix task runs
      Then app-repo#42 is recorded with the status "queued" and 0 attempts
      And one "pr_autofix_run" job is queued
      And the event "pr_autofix_queued" is emitted

    Scenario Outline: A pull request that is not ours is recorded and never queued
      Given a new open pull request app-repo#42 <origin>
      When the poll_pr_autofix task runs
      Then app-repo#42 is recorded with the status "not_ours"
      And the event "pr_autofix_not_ours" is emitted
      And no job is queued

      Examples:
        | origin                                       |
        | by "ceark-traipeax"                          |
        | by "stest-dremand" from a fork               |
        | by "stest-dremand" without fork metadata     |

    Scenario: The author match ignores case
      Given a new open pull request app-repo#42 by "Stest-Dremand" not from a fork
      When the poll_pr_autofix task runs
      Then one "pr_autofix_run" job is queued

    Scenario Outline: An errored record is queued again until the budget of 3 is spent
      Given app-repo#42 is recorded with the status "error" and <attempts> attempts
      When the poll_pr_autofix task runs
      Then <outcome>

      Examples:
        | attempts | outcome                                                           |
        | 1        | one "pr_autofix_run" job is queued and "pr_autofix_requeued" is emitted |
        | 2        | one "pr_autofix_run" job is queued and "pr_autofix_requeued" is emitted |
        | 3        | no job is queued                                                  |

    Scenario: A foreign pull request in error is not queued again
      Given app-repo#42 by "ceark-traipeax" is recorded with the status "error"
      When the poll_pr_autofix task runs
      Then no job is queued

    Scenario: A closed pull request leaves the state
      Given app-repo#9 is recorded in the pr_autofix state
      And app-repo#9 is no longer open
      When the poll_pr_autofix task runs
      Then the record for app-repo#9 is deleted
      And the "_seeded" key stays

  Rule: The run checks ownership again before any work

    Scenario Outline: The run fails closed on a pull request that is not ours
      Given a "pr_autofix_run" job for app-repo#42 <origin>
      When the job runs
      Then app-repo#42 is recorded with the status "not_ours"
      And no worktree is created
      And no review runs
      And no push happens
      And the job succeeds

      Examples:
        | origin                                                     |
        | by "ceark-traipeax"                                        |
        | by "stest-dremand" from a fork                             |
        | by "stest-dremand" without fork metadata                   |
        | by "stest-dremand" while the own account cannot be named   |

  Rule: Two reviewers read the diff and the findings are consolidated

    Background:
      Given a "pr_autofix_run" job for an own pull request app-repo#42 on the branch "fix/thing"

    Scenario: Each run counts one attempt
      Given app-repo#42 is recorded with 1 attempt
      When the job runs
      Then app-repo#42 is recorded with the status "reviewing" and 2 attempts

    Scenario Outline: The run fails before review
      Given <condition>
      When the job runs
      Then the job fails with the reason "<reason>"
      And app-repo#42 is recorded with the status "error"
      And the event "pr_autofix_error" is emitted

      Examples:
        | condition                                         | reason                                      |
        | the platform returns an empty diff                | empty diff                                  |
        | the PR worktree cannot be created                 | could not create worktree                   |
        | neither claude nor codex returns a usable review  | both providers returned no usable review    |

    Scenario: Claude and codex review in parallel with read-only tools
      When the job runs
      Then claude reviews with read-only tools in the PR worktree within 900 seconds
      And codex reviews with reasoning effort "medium" within 1200 seconds
      And the review prompt asks for defects that must be fixed before merge

    Scenario: A diff over 400000 characters is truncated with a marker
      Given the diff has 500000 characters
      When the job builds the review prompt
      Then the prompt holds the first 400000 characters
      And the prompt says "[diff truncated at 400000 chars of 500000]"

    Scenario: One provider without a usable review is logged and skipped
      Given codex returns no usable review
      And claude returns one high finding
      When the job runs
      Then the event "pr_autofix_provider_empty" is emitted for "codex"
      And the consolidation uses the claude finding

    Scenario Outline: The consolidation keeps only critical and high findings
      Given claude reports <claude>
      And codex reports <codex>
      When the job consolidates the findings
      Then <outcome>

      Examples:
        | claude                       | codex                        | outcome                                                    |
        | one medium and one low       | one low                      | no finding remains and the merge model is not called       |
        | one high                     | one medium                   | the claude finding remains and the merge model is not called |
        | one high                     | one critical                 | the merge model merges the two findings                    |

    Scenario: A finding without a body is dropped
      Given claude reports a high finding with an empty body
      When the job normalizes the findings
      Then the finding is dropped

    Scenario: An unusable merge falls back to a mechanical dedupe
      Given claude and codex both report a high finding at "a.py" line 10
      And the merge model returns no usable answer
      When the job consolidates the findings
      Then one finding at "a.py" line 10 remains with the providers "claude" and "codex"
      And the event "pr_autofix_merge_fallback" is emitted

    Scenario: The reviews and findings are written to disk
      When the job consolidates the findings
      Then "reviews.json" and "findings.json" are written under "autofix/fix-thing" in the state directory

    Scenario: No critical or high finding leaves the branch untouched
      Given the consolidation keeps no finding
      When the job runs
      Then app-repo#42 is recorded with the status "clean"
      And the event "pr_autofix_clean" is emitted
      And no fix run starts

  Rule: One fix run resolves the findings and frshty pushes the result

    Background:
      Given a "pr_autofix_run" job for an own pull request app-repo#42 on the branch "fix/thing"
      And the consolidation keeps 2 findings

    Scenario: The fix run gets file tools and the keep-green rule
      When the job runs the fix
      Then the worktree is reset to "origin/fix/thing" and cleaned first
      And the run may read, edit and write files only under the autofix worktree
      And the run may use Grep and Glob
      And the prompt carries the keep-green rule and the commit subject rule
      And the run timeout is 1500 seconds

    Scenario: A fix is committed, pushed and recorded
      Given the fix run edits a file
      When the job runs
      Then one commit lands with a subject the model writes from the diff
      And the subject falls back to "fix: resolve 2 critical/high review finding(s)" when the model gives none
      And the branch is pushed
      And app-repo#42 is recorded with the status "fixed" and the fix commit
      And the event "pr_autofix_fixed" is emitted

    Scenario: A fix the run committed itself is pushed
      Given the fix run commits its own change
      When the job runs
      Then the branch is pushed

    Scenario Outline: The fix step fails
      Given <condition>
      When the job runs
      Then the job fails with a reason that starts with "<reason>"
      And app-repo#42 is recorded with the status "error"

      Examples:
        | condition                                       | reason                       |
        | the fix run returns no result                   | fix run failed               |
        | the fix run leaves the worktree untouched       | fix run produced no changes  |
        | a base merge moves HEAD during the run          | fix run produced no changes  |
        | the commit hook rejects the commit              | commit failed:               |
        | the push is refused                             | push failed:                 |

  Rule: A worktree is reused only inside its own repository

    Scenario: A leftover worktree of another repository is not reused
      Given an autofix worktree "fix-shared" exists for the repository "a"
      And a job runs for a pull request of the repository "b" on the branch "fix/shared"
      When the job prepares the worktree
      Then frshty reads the git common dir of the leftover worktree
      And no worktree is returned
      And the leftover worktree is not changed
