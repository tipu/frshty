Feature: Review queue and automatic review of peer pull requests
  frshty polls the pull requests that ask the operator for a review.
  It groups them by ticket, waits for a quiet period, and then reviews them.
  The auto_review flag decides whether frshty starts a review by itself.
  Source: core/tasks/routes.py, core/tasks/polls.py, core/config.py, features/reviewer.py, features/peer_reviews.py, manager/staleness.py, tests/features/test_reviewer.py

  Rule: The review_prs and auto_review flags choose the cron tasks

    Scenario Outline: The cron fan-out enqueues review tasks by flag
      Given an instance with review_prs set to <review_prs>
      And auto_review set to <auto_review>
      When the cron fan-out runs for the instance
      Then the task "poll_reviewer" is <reviewer>
      And the task "poll_peer_reviews" is <peer>
      And the task "review_worktree_gc" is <gc>

      Examples:
        | review_prs | auto_review | reviewer     | peer         | gc           |
        | true       | true        | enqueued     | enqueued     | enqueued     |
        | true       | false       | not enqueued | enqueued     | enqueued     |
        | false      | true        | not enqueued | not enqueued | not enqueued |

    Scenario: auto_review off keeps the rest of review_prs
      Given an instance with review_prs set to true
      And auto_review set to false
      When the cron fan-out runs for the instance
      Then the task "poll_own_prs" is enqueued
      And the operator can still start a review on the /reviews page

    Scenario: The poll_reviewer task checks the flag again
      Given an instance with review_prs set to true
      And auto_review set to false
      When the task "poll_reviewer" is asked to run
      Then a precondition of the task fails
      And no review starts

    Scenario: A config without the auto_review flag still reviews automatically
      Given an instance config file that sets review_prs to true
      And the config file does not name auto_review
      When frshty loads the config
      Then auto_review is true
      And the task "poll_reviewer" is enqueued

  Rule: The peer review cache serves the /today page

    Scenario: A refresh saves the pending review list
      Given the platform lists pull request 42 in app-repo as waiting for the operator
      When the task "poll_peer_reviews" runs
      Then the state key "peer_reviews" holds one item for app-repo pull request 42
      And the item title is cut to 140 characters
      And the state key records the refresh time

    Scenario: A platform crash keeps the previous cache
      Given the state key "peer_reviews" holds one item
      And the platform call list_pending_reviews_for_me raises an error
      When the task "poll_peer_reviews" runs
      Then the event "peer_reviews_refresh_failed" is logged
      And the state key "peer_reviews" still holds the one item
      And the task result is "ok" with no artifacts

    Scenario: A platform without list_pending_reviews_for_me saves an empty list
      Given the platform has no list_pending_reviews_for_me operation
      When the task "poll_peer_reviews" runs
      Then the state key "peer_reviews" holds no items

  Rule: A pull request is tracked when it needs a review

    Scenario Outline: The tracker decides whether a pull request needs a review
      Given the review state for app-repo pull request 42 is <stored>
      And the pull request head sha is "<head>"
      When the reviewer poll checks the pull request
      Then the pull request <result>

      Examples:
        | stored                                     | head | result                |
        | empty                                      | abc  | is tracked            |
        | reviewed with last head sha "abc"          | abc  | is not tracked        |
        | reviewed with last head sha "abc"          | def  | is tracked again      |
        | skipped as too_large with head sha "abc"   | abc  | is not tracked        |
        | skipped as too_large with head sha "abc"   | zzz  | is tracked again      |

    Scenario: A new commit on a reviewed pull request starts a re-review
      Given app-repo pull request 42 was reviewed at head sha "abc"
      And the pull request waits under "__no_ticket__"
      And a new commit moves the head sha to "def"
      When the quiet period passes
      Then the event "review_started" says "Re-reviewing PR #42 in app-repo"
      And the event meta carries re_review true

    Scenario Outline: A pull request is grouped under its ticket key
      Given app-repo pull request 42 has the branch "<branch>"
      And the ticket state <link>
      When the reviewer poll tracks the pull request
      Then the pull request waits under the ticket key "<ticket>"

      Examples:
        | branch                 | link                                     | ticket        |
        | feature/dev-12-login   | does not list the pull request           | DEV-12        |
        | cleanup                | lists the pull request under ABC-7       | ABC-7         |
        | cleanup                | does not list the pull request           | __no_ticket__ |

    Scenario: A withdrawn review request drops the pull request
      Given app-repo pull request 42 waits under ticket DEV-12
      And the platform no longer lists pull request 42 as waiting for the operator
      When the reviewer poll runs
      Then pull request 42 is removed from the pending reviews
      And the ticket DEV-12 is removed when it has no pull request left

  Rule: A ticket is reviewed after a quiet period of 900 seconds

    Scenario: A ticket waits until no new pull request arrived for 900 seconds
      Given ticket DEV-12 received its last pull request 600 seconds ago
      When the reviewer poll runs
      Then no review starts for DEV-12

    Scenario: A quiet ticket is reviewed and leaves the pending list
      Given ticket DEV-12 received its last pull request 900 seconds ago
      When the reviewer poll runs and the review succeeds
      Then the pull requests of DEV-12 are reviewed as one change
      And DEV-12 is removed from the pending reviews

    Scenario: A failed review waits one hour before the next try
      Given ticket DEV-12 is quiet
      When the review of pull request 42 fails
      Then the event "review_failed" is logged for app-repo#42
      And pull request 42 stays pending under DEV-12
      And DEV-12 is not retried for 3600 seconds

    Scenario: A new pull request clears the retry wait
      Given ticket DEV-12 waits for a retry
      When a new pull request of DEV-12 arrives
      Then the retry wait of DEV-12 is removed
      And the quiet period starts again

  Rule: The automatic review skips oversized changes

    Scenario: A ticket over the changed line cap is skipped
      Given reviewer.max_changed_lines is not set
      And the pull requests of ticket DEV-12 change 8001 lines together
      When the automatic review runs for DEV-12
      Then no model is called
      And the event "review_skipped_too_large" is logged
      And each pull request of DEV-12 is stored as skipped "too_large" with its head sha

    Scenario: Unrelated pull requests are measured one by one
      Given pull request 42 and pull request 43 wait under "__no_ticket__"
      And pull request 42 changes 9000 lines
      And pull request 43 changes 20 lines
      When the automatic review runs
      Then pull request 42 is skipped as too_large
      And pull request 43 is reviewed

    Scenario Outline: The cap value controls the skip
      Given reviewer.max_changed_lines is <cap>
      And a ticket changes 10000 lines
      When the automatic review runs
      Then the ticket is <outcome>

      Examples:
        | cap  | outcome  |
        | 0    | reviewed |
        | 5000 | skipped  |

    Scenario: A manual review ignores the cap
      Given a ticket changes 10000 lines
      When the operator starts the review by hand
      Then the ticket is reviewed

  Rule: A successful review updates the review state

    Scenario: A reviewed pull request records its head sha
      Given app-repo pull request 42 has head sha "abc"
      When its review succeeds with 3 issues
      Then the review state "app-repo/42" is reviewed with last head sha "abc"
      And the event "review_complete" is logged
      And the event "review_comments_queued" says "3 comments ready to submit"

    Scenario: A review with no issues queues no comments
      When the review of app-repo pull request 42 succeeds with 0 issues
      Then the event "review_comments_queued" is not logged
