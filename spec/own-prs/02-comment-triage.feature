Feature: Reviewer comment triage on own pull requests
  The poll reads the comments on each driven pull request. It sorts each new or
  edited reviewer comment into "fix" or "reply". A fix waits in a debounce window
  and joins one batch fix. A reply goes to the operator, with a drafted reply on a
  ticket pull request.
  Source: features/own_prs.py, core/comments.py, features/ticket_pr.py, tests/features/test_own_prs.py, tests/features/test_pr_comment_fixer_waste.py, tests/features/test_manual_comment_state.py

  Background:
    Given an instance with the platform "github"
    And the operator has an open pull request app-repo#42
    And the poll drives app-repo#42

  Rule: A failed comment read changes nothing

    Scenario: The platform cannot return the comments
      Given the platform returns no comment list for app-repo#42
      When the poll reads the comments
      Then the event "pr_comments_read_failed" is emitted
      And the record for app-repo#42 holds comments_read_ok false
      And no comment row changes state

  Rule: The first sight of a pull request baselines its old comments

    Scenario Outline: The 24 hour baseline on first sight
      Given frshty has no comment rows for app-repo#42
      And a reviewer comment was last edited <age> ago
      When the poll reads the comments
      Then the comment is <outcome>

      Examples:
        | age      | outcome                     |
        | 30 hours | marked seen without triage  |
        | 2 hours  | sent to triage              |

    Scenario Outline: A newly read comment kind baselines its own history once
      Given app-repo#42 already has comment rows
      And the record for app-repo#42 has no flag "<flag>"
      And a comment of kind "<kind>" was edited 30 hours ago
      And a comment of kind "<kind>" was edited 1 hour ago
      When the poll reads the comments
      Then the 30 hour old comment is marked seen
      And the 1 hour old comment is sent to triage
      And the record for app-repo#42 holds the flag "<flag>"

      Examples:
        | kind          | flag                      |
        | review_body   | review_bodies_baselined   |
        | issue_comment | issue_comments_baselined  |

  Rule: Only comments by other accounts on open threads go to triage

    Scenario Outline: The poll filters comments before triage
      Given a new comment <condition>
      When the poll reads the comments
      Then the comment is <outcome>

      Examples:
        | condition                                          | outcome                 |
        | by the account frshty posts as                     | not sent to triage      |
        | in a thread a reviewer resolved                    | not sent to triage      |
        | by a reviewer on an open thread                    | sent to triage          |

    Scenario Outline: The account frshty posts as
      Given the instance platform is "<platform>"
      And <setting>
      When the poll resolves its own account
      Then the own account is <account>

      Examples:
        | platform  | setting                                   | account                                 |
        | github    | github.user is "frshty-bot"               | "frshty-bot"                            |
        | github    | github.user is not set                    | the login the GitHub adapter reports    |
        | bitbucket | bitbucket.user_account_id is "acc-1"      | "acc-1"                                 |

  Rule: A reviewer reply in a resolved thread reopens the thread

    Scenario: A reply after a resolve reopens the whole thread
      Given a thread is resolved on the platform
      And frshty settled the first comment of the thread
      And the reviewer "Fiond Genund" wrote a new comment in the thread
      When the poll reads the comments
      Then every comment of the thread is read as unresolved
      And the event "pr_thread_reopened" is emitted
      And the new comment is sent to triage

    Scenario: A thread where every comment is still owed keeps its flag
      Given a thread is resolved on the platform
      And frshty settled no comment of the thread
      When the poll reads the comments
      Then the thread stays resolved

    Scenario: A thread where every comment is settled keeps its flag
      Given a thread is resolved on the platform
      And frshty settled every comment of the thread
      When the poll reads the comments
      Then the thread stays resolved

    Scenario: A reply by frshty itself does not reopen a thread
      Given a thread is resolved on the platform
      And frshty settled the reviewer comment of the thread
      And the only other comment in the thread is by the account frshty posts as
      When the poll reads the comments
      Then the thread stays resolved

    Scenario: A comment in the manual state does not reopen its thread
      Given a thread is resolved on the platform
      And the reviewer comment of the thread is in the manual state
      And the only other comment in the thread is by the account frshty posts as
      When the poll reads the comments
      Then the thread stays resolved

    Scenario: An unread reviewer comment beside a reply by frshty reopens the thread
      Given a thread is resolved on the platform
      And frshty has no comment row for the reviewer comment of the thread
      And the only other comment in the thread is by the account frshty posts as
      When the poll reads the comments
      Then every comment of the thread is read as unresolved

    Scenario: Threads group by parent when the adapter gives no thread id
      Given the comments carry parent ids and no thread id
      When the poll groups the comments into threads
      Then each comment joins the thread of its root comment
      And a parent cycle ends the walk without a hang

  Rule: One model call triages every candidate comment

    Background:
      Given the triage model reads each comment with the code it is anchored to

    Scenario: An actionable comment is deferred into the debounce window
      Given a reviewer comment says "Rename to fetch_all"
      And the triage marks it actionable
      When the poll triages the comments
      Then the comment row moves to "deferred"
      And the fix deadline is set to 30 minutes from now
      And the event "pr_comment_deferred" is emitted

    Scenario: The debounce window length comes from config
      Given the config sets pr.comment_debounce_minutes to 10
      And the triage marks a reviewer comment actionable
      When the poll triages the comments
      Then the fix deadline is set to 10 minutes from now

    Scenario: A new actionable comment pushes an open window
      Given the fix deadline of app-repo#42 is 5 minutes from now
      And the triage marks a new reviewer comment actionable
      When the poll triages the comments
      Then the fix deadline moves to 30 minutes from now

    Scenario: A bot report that asks for nothing is settled
      Given a bot comment reports a pipeline status
      And the triage marks it not actionable
      When the poll triages the comments
      Then the comment is marked seen
      And the event "pr_comment_bot_report_settled" is emitted

    Scenario: A pipeline report from a person account is settled like a bot report
      Given a comment by a person account reports that all checks passed
      And the triage marks it not actionable
      When the poll triages the comments
      Then the comment is marked seen

    Scenario: A question on a pull request outside a ticket goes to the operator
      Given app-repo#42 belongs to no ticket
      And a reviewer comment says "Why did we pick this approach?"
      And the triage marks it not actionable with the reason "open question"
      When the poll triages the comments
      Then the comment row moves to "manual" with the reason "open question"
      And the event "pr_comment_flagged_manual" is emitted

    Scenario: A failed triage keeps the comment for the next triage
      Given the triage model returns no usable answer
      When the poll triages the comments
      Then the comment row stays "new" with the last error "classification failed"
      And the event "pr_comment_classify_failed" is emitted
      And the next poll sends the comment to triage again
      And the fixer never receives the comment before a triage succeeds

    Scenario: A bot review with an open Medium issue is actionable
      Given a bot review of the whole pull request lists one open "Medium" issue
      When the poll triages the comments
      Then the triage prompt tells the model to choose actionable for open Critical, High or Medium issues

  Rule: On a ticket pull request a comment that asks for no code change gets a drafted reply

    Background:
      Given app-repo#42 belongs to the ticket PROJ-1
      And the triage marks a reviewer comment not actionable

    Scenario: A statement that needs no reply closes
      Given the comment says "Review done. Approved."
      And the no-reply check answers needs_reply false
      When the poll triages the comments
      Then the comment is marked seen
      And the event "ticket_pr_comment_no_reply_needed" is emitted

    Scenario: A missing no-reply answer counts as a reply needed
      Given the no-reply check returns no answer
      When the poll triages the comments
      Then frshty drafts a reply for the comment

    Scenario: A draft that promises a change routes the comment to the fixer
      Given the comment needs a reply
      And the drafted reply commits to a code change
      When the poll triages the comments
      Then the drafted reply is stored on the comment row
      And the comment row moves to "deferred"
      And the event "ticket_pr_comment_reclassified" is emitted

    Scenario: A draft that promises no change waits for the operator
      Given the comment needs a reply
      And the drafted reply commits to no code change
      When the poll triages the comments
      Then the drafted reply is stored on the comment row
      And the comment row moves to "manual"
      And the evidence run on the draft is stored as the comment defence
      And the event "ticket_pr_comment_needs_reply" is emitted

    Scenario: The ticket comment ledger is imported once before the first pass
      Given the record for app-repo#42 has no flag "ledger_imported"
      When the poll reads the comments
      Then each row of pr_comments.json for a comment of app-repo#42 the platform still reports is copied into comment_state
      And the record for app-repo#42 holds the flag "ledger_imported"

    Scenario: An unreadable ledger holds the comment pass
      Given pr_comments.json of PROJ-1 cannot be read
      When the poll reads the comments
      Then the event "ticket_pr_comments_history_unreadable" is emitted
      And the record for app-repo#42 holds comments_read_ok false
      And no comment is triaged

  Rule: The manual bucket empties when the platform settles a comment

    Scenario Outline: A manual comment leaves the bucket
      Given a comment row is in the manual state
      And the comment <platform_state>
      When the poll reads the comments
      Then the comment row moves to "<row_state>"

      Examples:
        | platform_state                    | row_state  |
        | is in a thread a reviewer resolved | processed  |
        | is a bot report                   | processed  |
        | is gone from the platform         | deleted    |

    Scenario: A manual comment is not terminal and is owed an answer
      Given a comment row is in the manual state
      Then the fixer does not pick the comment up
      And the comment does not count as answered
      And the owed comments selector returns the comment

  Rule: Bot rewrites and automated re-reviews do not feed a fix loop

    Scenario: A rewrite of a bot comment frshty already fixed is ignored
      Given a bot comment already had a fix pushed for it
      And the bot edits the comment in place
      When the poll reads the comments
      Then the comment is marked seen
      And the event "pr_comment_bot_rewrite_ignored" is emitted

    Scenario Outline: A bot or person comment edit after frshty acted
      Given a <author> comment <history>
      And the comment is edited
      When the poll reads the comments
      Then the comment is sent to triage

      Examples:
        | author | history                                  |
        | bot    | was never answered with code             |
        | bot    | was settled without a push               |
        | person | was already answered with code           |

    Scenario Outline: Automated reviews that frshty does not fix
      Given a bot posts a review of the whole pull request
      And the review <condition>
      When the poll reads the comments
      Then the review is marked seen
      And the event "pr_automated_review_skipped" is emitted with the reason "<reason>"

      Examples:
        | condition                                               | reason        |
        | is older than a newer review by the same bot and kind   | superseded    |
        | reports that every check passed                         | passed        |
        | reports that checks failed                              | checks_failed |
        | is new after 3 automated review fix runs on the PR      | capped        |

    Scenario: The newest review below the cap is still fixed
      Given a bot posted two reviews of the whole pull request
      And the pull request had 1 automated review fix run
      When the poll reads the comments
      Then the older review is skipped as superseded
      And the newer review is sent to triage

    Scenario: A person comment with the id of a superseded review is kept
      Given a person comment has the same id as a superseded bot review
      When the poll reads the comments
      Then the person comment is sent to triage

    Scenario: A bot comment anchored to a line is not an automated review
      Given a bot comment is anchored to a file and a line on GitHub
      When the poll reads the comments
      Then the comment is not treated as an automated review

  Rule: The reclaim pass retries stuck comments up to 3 times

    Scenario: A comment orphaned mid-fix is reclaimed after 1200 seconds
      Given a comment row is "processing" and was last checked 25 minutes ago
      When the poll reads the comments
      Then the comment row moves to "deferred"
      And the event "pr_comment_reclaimed" is emitted with the reason "orphaned mid-fix"

    Scenario: A fresh processing comment is left alone
      Given a comment row is "processing" and was last checked 5 minutes ago
      When the poll reads the comments
      Then the comment row stays "processing"

    Scenario Outline: The retry cap on failed fixes
      Given a comment row has the error count <errors>
      When the poll reads the comments
      Then <outcome>

      Examples:
        | errors | outcome                                                     |
        | 1      | the comment row moves to "deferred" with "retry 1/3"        |
        | 3      | the comment row moves to "deferred" with "retry 3/3"        |
        | 4      | the event "pr_comment_abandoned" is emitted once            |

    Scenario: A reclaimed comment flushes on the next pass
      Given no fix deadline is set for app-repo#42
      And the reclaim pass defers a comment
      Then the fix deadline is set to now

    Scenario Outline: The reclaim pass settles comments the platform settled
      Given a comment row is waiting for a fix
      And the comment <platform_state>
      When the poll reads the comments
      Then the comment row moves to "<row_state>"

      Examples:
        | platform_state                      | row_state |
        | is gone from the platform           | deleted   |
        | is in a thread a reviewer resolved  | processed |

  Rule: The debounce window closes into one batch fix job

    Scenario: An expired window queues one batch job
      Given two comment rows of app-repo#42 are "deferred"
      And the fix deadline of app-repo#42 has passed
      When the poll reads the comments
      Then both comment rows move to "processing"
      And one "fix_pr_comments" job is queued with both comment ids
      And the event "pr_comments_batch_queued" is emitted
      And the fix deadline is cleared

    Scenario: An open window queues nothing
      Given a comment row of app-repo#42 is "deferred"
      And the fix deadline of app-repo#42 is 10 minutes from now
      When the poll reads the comments
      Then no "fix_pr_comments" job is queued

    Scenario: The batch job carries the ticket key
      Given app-repo#42 belongs to the ticket PROJ-1
      And the debounce window of app-repo#42 has closed with one deferred comment
      When the poll reads the comments
      Then the "fix_pr_comments" job carries the ticket key "PROJ-1"

    Scenario: A deferred automated review that is now superseded is not queued
      Given a deferred bot review is superseded by a newer review
      And the debounce window of app-repo#42 has closed
      When the poll reads the comments
      Then the review is marked seen
      And the review is not in the batch job
