Feature: Batch fix of reviewer comments
  The fix_pr_comments job fixes every comment of one debounce window in one commit.
  It pushes the commit, and only after the push lands it resolves each thread on
  the platform. A run that changes nothing hands a person's comment to the operator.
  Source: features/own_prs.py, features/pr_ci.py, core/tasks/polls.py, tests/features/test_own_prs.py, tests/features/test_keep_green_rule.py, tests/features/test_pr_comment_fixer_waste.py, tests/features/test_automated_rereview_loop.py

  Background:
    Given an instance with the platform "github"
    And the operator has an open pull request app-repo#42 on the branch "PROJ-1-add-retry"
    And a "fix_pr_comments" job is queued for app-repo#42 with the comment ids 101 and 102

  Rule: The job reads the comments again before it fixes anything

    Scenario: A failed comment read holds the batch
      Given the platform returns no comment list for app-repo#42
      When the fix_pr_comments job runs
      Then the event "pr_comments_read_failed" is emitted
      And the job fails with the reason "could not read comments"
      And no comment row is marked deleted

    Scenario Outline: A comment the platform settled leaves the batch
      Given comment 101 <platform_state>
      And comment 102 is open
      When the fix_pr_comments job runs
      Then comment 101 moves to "<row_state>"
      And the fix run receives only comment 102

      Examples:
        | platform_state                                   | row_state |
        | is gone from the platform                        | deleted   |
        | is in a thread a reviewer resolved               | processed |
        | is a bot review that a newer bot review supersedes | processed |

    Scenario: A batch with nothing left to fix succeeds without a run
      Given every comment of the batch is resolved on the platform
      When the fix_pr_comments job runs
      Then the job succeeds with the note "nothing left to fix"
      And no fix run starts

  Rule: The fix run edits files and frshty commits once

    Scenario: The fix run gets file tools scoped to the PR worktree
      When the fix_pr_comments job runs the fix
      Then the run may use Read, Edit, Write, MultiEdit and NotebookEdit only under the PR worktree
      And the run may use Grep and Glob
      And the run timeout is 900 seconds
      And the prompt asks the run to address all comments of the batch

    Scenario: The fix prompt carries the keep-green rule
      When the fix_pr_comments job builds the fix prompt
      Then the prompt says frshty stages, commits and pushes the edits after the run stops
      And the prompt says a change that turns a passing check red is not a fix
      And the prompt carries the commit subject rule

    Scenario: The fix prompt carries the automated review rule
      When the fix_pr_comments job builds the fix prompt
      Then the prompt says to fix every Critical, High and Medium issue a bot review lists as open
      And the prompt says to leave its Low issues alone

    Scenario: One commit addresses the whole batch
      Given the fix run edits files for comments 101 and 102
      When the fix_pr_comments job commits
      Then one commit lands with a subject derived from the pending diff
      And the fallback subject is "fix: address 2 review comments"
      And the event "pr_comment_code_written" is emitted

    Scenario: A fix the run committed itself is accepted
      Given the fix run committed its own change
      And the worktree has nothing staged after the run
      When the fix_pr_comments job commits
      Then the job pushes the branch

    Scenario Outline: A head that moved for another reason is not a fix
      Given the worktree has nothing staged after the run
      And HEAD moved because <cause>
      When the fix_pr_comments job commits
      Then the commit step reports "no changes produced"

      Examples:
        | cause                                        |
        | a base merge landed during the run           |
        | another poller reset the worktree            |
        | the run reverted its own fix                 |

    Scenario: A file that was dirty before the run stays out of the fix commit
      Given an untracked file from an earlier run is in the PR worktree
      And the fix run writes a new file
      When the fix_pr_comments job commits
      Then the commit holds the new file
      And the commit does not hold the untracked file from the earlier run

    Scenario: An unreadable worktree refuses the fix
      Given git cannot list the dirty paths of the PR worktree
      When the fix_pr_comments job runs
      Then every comment of the batch gets the error "could not read the worktree before the fix run"
      And no fix run starts

  Rule: A run that did not finish does not spend the retry budget

    Scenario: The provider does not run to completion
      Given the fix run returns no result
      When the fix_pr_comments job runs
      Then every comment of the batch moves back to "deferred"
      And the error count of each comment does not change
      And the event "pr_comment_provider_failed" is emitted

  Rule: A run that changes nothing hands the comments over

    Scenario: The fix run changes nothing
      Given comment 101 is by a bot
      And comment 102 is by the reviewer "Stest Dremand"
      And the fix run finishes with no change
      When the fix_pr_comments job runs
      Then the event "pr_comment_unchanged" is emitted
      And comment 101 is marked seen
      And comment 102 moves to "manual" with the reason "the fix run read the comment and changed nothing"
      And no comment is resolved on the platform
      And the comments leave the retry pool

  Rule: Failures before the push charge every comment of the batch

    Scenario Outline: A failure marks every pending comment with an error
      Given <failure>
      When the fix_pr_comments job runs
      Then every pending comment gets the error "<error>"
      And no comment is resolved on the platform

      Examples:
        | failure                                 | error                     |
        | the PR worktree cannot be created       | Could not create worktree |
        | the push of the branch is refused       | push failed               |
        | the commit hook prints "hook rejected"  | commit failed: hook rejected |

    Scenario: An unexpected error marks every comment with the error
      Given the fix run raises an unexpected exception
      When the fix_pr_comments job runs
      Then every comment of the batch gets the exception text as its error
      And the event "pr_comment_error" is emitted

  Rule: A thread is resolved only after a commit landed and was pushed

    Scenario: A pushed fix resolves each thread
      Given the fix run edits files for comments 101 and 102
      And the push succeeds
      When the fix_pr_comments job runs
      Then a fix is recorded for comments 101 and 102
      And the platform resolves the threads of comments 101 and 102
      And comments 101 and 102 move to "processed"
      And the event "pr_comment_addressed" is emitted

    Scenario: A general review body is processed without a thread resolution
      Given comment 102 is a review body that the platform cannot resolve
      And the push succeeds
      When the fix_pr_comments job runs
      Then comment 102 moves to "processed"
      And the platform is not asked to resolve comment 102

    Scenario: A partial resolve failure fails the job
      Given the push succeeds
      And the platform refuses to resolve comment 102
      When the fix_pr_comments job runs
      Then comment 101 moves to "processed"
      And comment 102 gets the error "resolve failed"
      And the job fails with the reason "resolve failed"

    Scenario: A pushed fix on a ticket pull request stales the ticket claims
      Given the job carries the ticket key "PROJ-1"
      And the freshness ledger is enabled
      And the push succeeds
      When the fix_pr_comments job runs
      Then the "proof" claim of PROJ-1 is invalidated by "ticket_pr_comment_fixed"
      And the "ci" claim of PROJ-1 is invalidated by "ticket_pr_comment_fixed"

  Rule: The single comment fixer follows the same order

    Scenario: The single comment fixer writes code before it resolves
      Given a "fix_pr_comment" payload for comment 101
      And the fix run edits a file
      When the single comment fix runs
      Then the event "pr_comment_code_written" is emitted before "pr_comment_addressed"
      And the fallback subject is "fix: address review comment on <path>"
      And the run timeout is 600 seconds

    Scenario Outline: The single comment fixer does not resolve after a failure
      Given a "fix_pr_comment" payload for comment 101
      And <failure>
      When the single comment fix runs
      Then comment 101 <outcome>
      And the platform is not asked to resolve comment 101

      Examples:
        | failure                             | outcome                                    |
        | the push of the branch is refused   | gets the error "push failed"               |
        | the fix run returns no result       | moves back to "deferred"                   |
        | the fix run changes nothing         | moves to "manual"                          |

    Scenario: A resolve failure keeps the comment out of processed
      Given a "fix_pr_comment" payload for comment 101
      And the push succeeds
      And the platform refuses to resolve comment 101
      When the single comment fix runs
      Then comment 101 gets the error "resolve failed"

  Rule: Jobs on one pull request share one worktree lock

    Scenario: The own PR poll and the autofix share a lock
      When the own PR poll and the pr_autofix run both work on app-repo#42
      Then both take the same worktree lock for "app-repo/42"
