Feature: Comment state, the automated re-review loop and dirty review resume
  frshty records each platform comment of a pull request or a ticket in the table comment_state.
  The state tells frshty which comments it still owes an answer.
  Two bounded loops keep reviews from running forever: automated reviews on a pull request and the dirty review of a ticket.
  Source: core/comments.py, core/ticket_status.py, features/own_prs.py, tests/features/test_manual_comment_state.py, tests/features/test_automated_rereview_loop.py, tests/features/test_dirty_review_resume.py

  Background:
    Given the instance "inst" tracks comments of the resource "pr" with the id "app-repo/42"

  Rule: The platform list decides new, edited and deleted comments

    Scenario Outline: A platform comment is sorted against the stored state
      Given the stored row of comment 7 is <stored>
      And the platform reports comment 7 with the timestamp "<timestamp>"
      When frshty detects comment changes
      Then comment 7 is <result>

      Examples:
        | stored                                       | timestamp | result                               |
        | missing                                      | t1        | new                                  |
        | "processed" at t1                            | t1        | unchanged                            |
        | "processed" at t1                            | t2        | edited                               |
        | "processing" at t1                           | t1        | unchanged                            |
        | "deleted" at t1                              | t1        | edited and revived from deleted      |

    Scenario: A stored comment the platform no longer reports is deleted
      Given the stored rows hold comment 8
      And the platform does not report comment 8
      When frshty detects comment changes
      Then comment 8 is listed as deleted

    Scenario: An unknown resource type is refused
      When frshty detects comment changes for the resource type "issue"
      Then the error "Unknown resource_type: issue" is raised

  Rule: Each state change has one meaning

    Scenario Outline: A state call writes the state
      When frshty calls <call> for comment 7
      Then comment 7 has the state "<state>"
      And <effect>

      Examples:
        | call                    | state      | effect                                         |
        | mark_comment_processing | processing | the edit timestamp is stored                   |
        | mark_comment_deferred   | deferred   | the comment waits in the debounce pool         |
        | mark_comment_processed  | processed  | the error count resets to 0                    |
        | mark_comment_error      | new        | the error count grows by 1                     |
        | mark_comment_retryable  | new        | the error count is unchanged                   |
        | mark_comment_deleted    | deleted    | the processed time is stored                   |
        | mark_comment_seen       | processed  | the comment is baselined without any action    |

    Scenario: A failure the model caused does not spend the retry budget
      Given comment 7 has error count 2
      When the model times out and frshty marks comment 7 retryable
      Then comment 7 has the state "new"
      And comment 7 still has error count 2

  Rule: A comment handed to the operator stays open

    Scenario: A non-actionable comment is marked manual and not processed
      Given the classifier reads comment 7 as non-actionable
      When frshty marks comment 7 manual
      Then comment 7 has the state "manual"
      And comment 7 has no processed time

    Scenario: The fixer does not pick up a manual comment
      Given comment 7 has the state "manual"
      When frshty lists unprocessed comments
      Then comment 7 is not listed

    Scenario: A manual comment does not count as answered
      Given comment 7 has the state "manual" and fix count 0
      When frshty lists answered comment ids
      Then comment 7 is not listed

    Scenario: The owed comments selector returns a manual comment
      Then the owed states are "new", "processing", "deferred" and "manual"

    Scenario: A manual comment does not reopen a resolved thread
      Given comment 7 has the state "manual"
      And the reviewer resolved the thread of comment 7
      When frshty checks for answered threads to reopen
      Then the thread of comment 7 stays resolved

    Scenario: A comment with no state still reopens its resolved thread
      Given comment 7 has no stored row
      And the thread of comment 7 also holds a comment that is not owed
      And the reviewer resolved the thread of comment 7
      When frshty checks for answered threads to reopen
      Then the thread of comment 7 is reopened

    Scenario: A thread that holds only an unstored comment stays resolved
      Given comment 7 has no stored row
      And comment 7 is the only comment in its thread
      And the reviewer resolved the thread of comment 7
      When frshty checks for answered threads to reopen
      Then the thread of comment 7 stays resolved

    Scenario Outline: A manual comment clears
      Given comment 7 has the state "manual"
      When <event>
      Then comment 7 no longer owes an answer

      Examples:
        | event                                  |
        | the reviewer resolves the thread       |
        | the platform no longer reports it      |

    Scenario: A false tombstone is not settled
      Given comment 7 has the state "deleted"
      And the platform still reports comment 7
      When frshty lists settled comment ids with the present ids
      Then comment 7 is not listed

    Scenario: Answered means frshty pushed code for the comment
      Given comment 7 has fix count 1
      And comment 8 was only baselined
      When frshty lists answered comment ids
      Then the list holds comment 7 only

  Rule: Automated reviews on a pull request stop after a budget of 3 fix runs

    Scenario: Only the newest automated review per bot is current
      Given the bot "github-actions" posted automated reviews 10 and 11 as issue comments
      When frshty computes the automated review skips
      Then review 10 is skipped as "superseded"
      And review 11 is kept

    Scenario: The newest review is capped after 3 fix runs
      Given automated reviews 10, 11 and 12 each had a fix run
      And the bot posted automated review 13
      When frshty computes the automated review skips
      Then review 13 is skipped as "capped"
      And the event "pr_automated_review_skipped" is logged
      And every skipped review is baselined as processed

    Scenario Outline: A pipeline status report is skipped
      Given a bot account posted the Bitbucket pipeline report "<body>" with no file anchor
      When frshty computes the automated review skips
      Then the report is skipped as "<reason>"

      Examples:
        | body                                          | reason        |
        | ## All 6 checks passed — `abc1234`            | passed        |
        | ## 1 of 6 checks failed — `abc1234`           | checks_failed |

    Scenario: A person's comment with the id of a superseded review is kept
      Given the bot posted automated reviews 10 and 11
      And a person posted inline comment 10 on app.py line 3
      When frshty drops the skipped automated reviews
      Then the inline comment 10 is kept

    Scenario: A deferred review that is now superseded is not queued
      Given reviews 10 and 11 wait in the debounce pool
      When frshty flushes the deferred comments
      Then the fix job payload names comment 11 only
      And review 10 is baselined

    Scenario Outline: A comment counts as an automated review
      Given a comment by <author> with <shape>
      Then the comment <is> an automated review

      Examples:
        | author  | shape                              | is     |
        | a bot   | the comment_kind "issue_comment"   | is     |
        | a bot   | the comment_kind "review_body"     | is     |
        | a bot   | no file path                       | is     |
        | a bot   | a file path and no comment_kind    | is not |
        | a person| the comment_kind "issue_comment"   | is not |

  Rule: A ticket blocked by uncommitted work returns to review on its own

    Scenario: A parked ticket returns to review without the stale verdict
      Given ticket DEV-12 is blocked because the task "enter_testing" failed with "worktree has uncommitted changes"
      And docs/tri-review.md holds "VERDICT: PASS"
      When the ticket poll runs
      Then DEV-12 has the status "reviewing"
      And dirty_review_attempts is 1
      And docs/tri-review.md is removed

    Scenario: The review commits the leftover work first
      Given the ticket worktree holds the uncommitted file "left.spec.ts"
      When the task "start_reviewing" runs
      Then the review agent sees a clean worktree
      And "left.spec.ts" is committed

    Scenario: Scratch files are removed and not committed
      Given the ticket worktree holds "test-results/trace.zip"
      When the task "start_reviewing" runs
      Then "test-results" is removed and not committed

    Scenario Outline: The ticket stays blocked
      Given ticket DEV-12 is blocked after a dirty worktree
      And <condition>
      When the ticket poll runs
      Then DEV-12 has the status "blocked"

      Examples:
        | condition                                                     |
        | ticket DEV-7 holds the repository gate                        |
        | dirty_review_attempts is 2, the budget of the dirty review    |
        | the last failure is "repo: commit blocked" in start_reviewing |
        | the last failure of enter_testing is "OSError: disk full"     |
