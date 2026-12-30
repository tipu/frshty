Feature: Slide walkthrough presentations
  A presentation walks a reviewer through a change slide by slide in execution order.
  frshty builds one deck per reviewed pull request and one deck per reviewed ticket.
  An automatic trigger rebuilds a deck only when the code moved.
  Source: features/presentation.py, web/reviews.py, web/pages.py, features/reviewer.py, tests/features/test_presentation.py, tests/api/test_review_ticket_presentation.py

  Rule: The presentations flag gates the automatic triggers

    Scenario Outline: The flag decides whether automatic builds run
      Given features.presentations is <flag>
      When a review of app-repo pull request 42 succeeds
      Then a presentation build is <outcome>

      Examples:
        | flag    | outcome     |
        | not set | not started |
        | true    | started     |

    Scenario: The manual routes work with the flag off
      Given features.presentations is not set
      When the client sends POST /api/reviews/app-repo/42/presentation/preprocess
      Then a presentation build can start

    Scenario: A trigger failure does not fail the review
      Given features.presentations is true
      And the presentation trigger raises an error
      When the review of app-repo pull request 42 succeeds
      Then the event "presentation_trigger_failed" is logged
      And the review is still recorded

  Rule: An automatic build compares the head sha with the deck meta

    Scenario Outline: The automatic trigger decides whether to build
      Given presentation_cache.json <cache>
      And presentation_meta.json <meta>
      When an automatic build is asked with head sha "abc"
      Then the result is "<result>"

      Examples:
        | cache          | meta                                   | result  |
        | does not exist | does not exist                         | started |
        | exists         | records sha "abc"                      | cached  |
        | exists         | records sha "old"                      | started |
        | exists         | does not exist                         | cached  |
        | does not exist | records status "failed" with sha "abc" | failed  |
        | does not exist | records status "failed" with sha "old" | started |

    Scenario: A deck that predates the meta file is adopted
      Given presentation_cache.json exists
      And presentation_meta.json does not exist
      When an automatic build is asked with head sha "abc"
      Then presentation_meta.json records status "ok" with sha "abc"
      And no build runs

    Scenario Outline: A manual build ignores the meta file
      Given presentation_cache.json <cache>
      And presentation_meta.json records status "failed"
      When a manual build is asked
      Then the result is "<result>"

      Examples:
        | cache          | result  |
        | exists         | cached  |
        | does not exist | started |

    Scenario: A second build of the same deck waits for the first
      Given a build of the deck for app-repo pull request 42 is running
      When another build is asked
      Then the result is "in_progress"

    Scenario: At most two builds run at the same time
      Given two builds are running
      When a third build starts
      Then the third build waits for a free slot

    Scenario: An empty build result is recorded as failed
      Given the presentation model returns nothing
      When the build ends
      Then presentation_cache.json is not written
      And presentation_meta.json records status "failed" with the sha

    Scenario: A crashed build is recorded as failed
      Given the build raises an error
      When the build ends
      Then the event "presentation_failed" is logged
      And presentation_meta.json records status "failed"

  Rule: A review deck is built from the staged diff and the ticket goal

    Scenario: The review deck reads the staged diff and the checkout
      Given diff.txt of the review folder holds the diff
      And the review worktree exists
      When the review deck is built
      Then the model gets the ticket goal and at most 60000 characters of the diff
      And the model may use Read, Glob and Grep in the worktree
      And the deck has a problem, an approach, ordered steps, a verdict and a visual

    Scenario: The review deck asks for between 4 and 10 steps in execution order
      When the review deck prompt is built
      Then it asks for steps ordered by execution flow
      And each step has a title, a file, code, a narrative, a check of "ok" or "concern" and a check note

    Scenario Outline: The ticket goal is resolved for a deck
      Given the branch is "feature/dev-12-login"
      And <source>
      When the ticket goal is resolved
      Then the goal comes from <origin>

      Examples:
        | source                                                     | origin                                 |
        | the ticket state of DEV-12 has a summary                   | the ticket state                       |
        | the ticket state has no DEV-12 but the ticket system has   | the ticket system, prefixed "DEV-12: " |
        | neither the ticket state nor the ticket system has DEV-12  | the pull request title and description |

    Scenario Outline: The review deck route reports its state
      Given <state>
      When the client sends GET /api/reviews/app-repo/42/presentation
      Then the response status is "<status>"

      Examples:
        | state                                             | status    |
        | no review exists                                  | not_found |
        | no deck exists and a build is running             | building  |
        | no deck exists and no build is running            | missing   |
        | the deck exists                                   | ok        |
        | the deck file is not valid JSON                   | missing   |

    Scenario Outline: The review preprocess route maps the build result
      Given the build result is "<result>"
      When the client sends POST /api/reviews/app-repo/42/presentation/preprocess
      Then the response is <response>

      Examples:
        | result      | response                                               |
        | unavailable | status 404 with the error "review not found"           |
        | cached      | status "ok" with cached true                           |
        | in_progress | status "in_progress" with cached false                 |
        | started     | status "ok" with cached false                          |

  Rule: A ticket deck covers every reviewed pull request of the ticket

    Scenario: The ticket deck lists the requirements across pull requests
      Given stored reviews of DEV-12 for app-repo pull request 42 and lib-repo pull request 7
      When the ticket deck is built
      Then each step names its pull request
      And each requirement has the status "met", "partial" or "not_met"

    Scenario: The ticket deck rebuilds when a review file changes
      Given the ticket deck of DEV-12 exists
      When review.json or diff.txt of a DEV-12 review changes
      And the client sends GET /api/review-tickets/DEV-12/presentation
      Then an automatic rebuild starts because the fingerprint moved

    Scenario Outline: An invalid ticket key has no deck
      When the client sends GET /api/review-tickets/<key>/presentation
      Then the response status is "not_found"

      Examples:
        | key      |
        | dev      |
        | 12-DEV   |

    Scenario: A ticket preprocess with no reviews is not found
      When the client sends POST /api/review-tickets/DEV-99/presentation/preprocess
      Then the response status is 404
      And the response error is "no reviews found for ticket"

    Scenario: No diff skips the model
      Given every pull request of the ticket has an empty diff
      When the ticket deck is built
      Then no model is called

  Rule: Ticket decks of in_review tickets follow the worktree head

    Scenario: The reconcile pass rebuilds a moved deck
      Given features.presentations is true
      And ticket DEV-12 has status "in_review" and one pull request
      And the combined head sha of its worktrees changed since the last build
      When the reconcile pass runs
      Then the ticket deck of DEV-12 is rebuilt

    Scenario Outline: The reconcile pass skips a ticket
      Given features.presentations is true
      And <condition>
      When the reconcile pass runs
      Then no ticket deck is built

      Examples:
        | condition                                     |
        | the ticket status is "testing"                |
        | the ticket has no pull request                |
        | no worktree of the ticket has a head sha      |

  Rule: The pages open the decks

    Scenario Outline: The deck pages are served
      When the operator opens "<path>"
      Then the page "<template>" is served

      Examples:
        | path                                | template                  |
        | /reviews/app-repo/42/presentation   | review_presentation.html  |
        | /review-tickets/DEV-12/presentation | ticket_presentation.html  |
