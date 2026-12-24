Feature: Manual review submit and re-review
  The operator pastes a pull request URL on /reviews to start a review by hand.
  The operator can also redo a stored review from its page, or redo every review of a ticket.
  A manual review never stays stuck as reviewing.
  Source: web/reviews.py, templates/reviews.html, templates/review_detail.html, tests/api/test_manual_review_submit.py

  Rule: The submit route accepts GitHub and Bitbucket pull request URLs

    Scenario Outline: A valid URL starts a review
      When the client sends POST /api/reviews/submit with the url "<url>"
      Then the response status is "started"
      And the response repo is "<full_repo>" and pr_id is 42
      And the folder "reviews/app-repo/pending-42" holds a queued comment with status "pending"
      And the folder holds review.json with status "reviewing"
      And the review runs in a separate process

      Examples:
        | url                                                         | full_repo           |
        | https://github.com/limairkco/app-repo/pull/42               | limairkco/app-repo  |
        | https://bitbucket.org/limairkco/app-repo/pull-requests/42   | limairkco/app-repo  |

    Scenario Outline: An invalid URL is refused
      When the client sends POST /api/reviews/submit with the url "<url>"
      Then the response status is 400
      And the response error is "<error>"

      Examples:
        | url                                        | error                                                                                     |
        |                                            | url required                                                                              |
        | https://gitlab.com/limairkco/app-repo/-/42 | invalid PR url (expected github.com/.../pull/N or bitbucket.org/.../pull-requests/N)     |

  Rule: The review process reports its end and removes the placeholder

    Scenario: A Bitbucket review reaches the end
      Given the instance platform is "bitbucket"
      And the platform names the branch "feature" for pull request 42
      When the manual review process runs
      Then the event "review_started" says "Manual review: limairkco/app-repo PR #42"
      And the review runs with reuse_posted false
      And the event "review_complete" is logged
      And the review state "app-repo/42" is reviewed
      And the folder "pending-42" is removed

    Scenario: A pull request with no branch uses a fallback branch name
      Given the platform names no branch for pull request 42
      When the manual review process runs
      Then the review uses the branch "pr-42"

    Scenario Outline: A failed manual review logs an error and removes the placeholder
      Given <failure>
      When the manual review process runs
      Then the event "cycle_error" is logged with "<summary>"
      And the folder "pending-42" is removed

      Examples:
        | failure                                    | summary                  |
        | the review raises "RuntimeError: boom"     | RuntimeError: boom       |
        | the config fails to load                   | ValueError: bad config   |
        | the log setup raises an OS error           | OSError: no logs dir     |
        | the review returns no result               | Manual review failed     |

    Scenario: Bitbucket keeps no GitHub repository cache
      Given the instance platform is "bitbucket"
      And a queued comment names a github.com pull request URL
      When the repository cache is filled
      Then nothing is remembered and nothing crashes

    Scenario: GitHub remembers the full repository name
      Given the instance platform is "github"
      And a queued comment names "https://github.com/limairkco/app-repo/pull/42"
      When the repository cache is filled
      Then the platform maps "app-repo" to "limairkco/app-repo"

  Rule: The /reviews page shows the manual submit form

    Scenario: A started review clears the URL field
      Given the operator opens /reviews
      When the operator enters a pull request URL and clicks "review"
      Then the button reads "submitting..." while the request runs
      And the URL field is cleared when the response status is "started"

    Scenario: A refused URL shows the error on the button for 2 seconds
      When the submit route refuses the URL
      Then the button shows the error text
      And the button reads "review" again after 2 seconds

  Rule: The operator can redo one review

    Scenario: A re-review starts in the background
      Given a stored review of app-repo pull request 42 on the branch "feature/dev-12-login"
      When the client sends POST /api/reviews/app-repo/42/rerun
      Then the response status is "started" with the ticket "DEV-12"
      And the stored reviews of DEV-12 join the re-review
      And the files walkthrough_cache.json, presentation_cache.json, presentation_meta.json and file_summaries.json are deleted
      And the review runs with auto false

    Scenario: A branch with no ticket key reviews only the one pull request
      Given a stored review of app-repo pull request 42 on the branch "cleanup"
      When the client sends POST /api/reviews/app-repo/42/rerun
      Then the response ticket is "__no_ticket__"
      And the response pr_count is 1

    Scenario: A second re-review of the same pull request waits
      Given a re-review of app-repo pull request 42 is running
      When the client sends POST /api/reviews/app-repo/42/rerun
      Then the response status is "in_progress"

    Scenario: A re-review of an unknown review is not found
      When the client sends POST /api/reviews/app-repo/999/rerun
      Then the response status is 404
      And the response error is "review not found"

    Scenario: A crashed re-review logs an error and frees the pull request
      Given the re-review of app-repo pull request 42 raises an error
      When the background run ends
      Then the event "cycle_error" says "Manual re-review crashed for app-repo PR #42"
      And a new re-review of pull request 42 can start

    Scenario: The review page asks before a re-review and reloads at the end
      Given the operator opens /reviews/app-repo/42
      When the operator starts a re-review and confirms "Redo this review from scratch?"
      Then the page polls /api/reviews/app-repo/42/info every 8 seconds
      And the page reloads when "rerunning" is false

  Rule: The operator can redo every review of a ticket

    Scenario: A ticket re-review runs on its stored reviews
      Given stored reviews whose branch names DEV-12
      When the client sends POST /api/reviews/rerun-ticket/DEV-12
      Then the response status is "review_started"
      And the response pr_count is the number of stored reviews of DEV-12

    Scenario: A ticket with no stored review is not found
      When the client sends POST /api/reviews/rerun-ticket/DEV-99
      Then the response status is 404
      And the response error is "No pending reviews found for DEV-99"

    Scenario Outline: The branch must name the ticket key as a whole token
      Given a stored review on the branch "<branch>"
      When the stored reviews of "DEV-12" are listed
      Then the review is <listed>

      Examples:
        | branch              | listed     |
        | feature-dev-12-fix  | listed     |
        | dev-12              | listed     |
        | dev-123-fix         | not listed |
        | xdev-12-fix         | not listed |
