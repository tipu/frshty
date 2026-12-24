Feature: Review explain, walkthrough and discussion
  Every queued comment gets a plain explanation of whether it is a valid concern.
  Claude and Codex each answer, and a third run merges both answers into one summary.
  The operator can also open a walkthrough of one comment, read file summaries, or discuss a comment in a terminal.
  Source: features/reviewer.py, web/reviews.py, templates/review_detail.html, templates/review_walkthrough.html, templates/review_discuss.html, tests/features/test_review_explain.py

  Background:
    Given a stored review of app-repo pull request 42

  Rule: Each comment gets a Claude and a Codex explainer

    Scenario: The explainers fill every queue of the review
      Given queued_comments.json and queued_comments.codex.json hold the same comment
      When the review is explained
      Then the comment is asked once of Claude and once of Codex
      And both copies get the fields "explainer" and "explainer_codex"

    Scenario: An explainer answer has a verdict and a text
      When Claude explains a comment
      Then the answer has "valid" set to "yes", "no" or "partly"
      And the answer has a plain "text"

    Scenario Outline: The explainer runs in the checkout
      Given the review worktree <exists>
      When a comment is explained
      Then the model runs in <folder>
      And the prompt says "<where>"

      Examples:
        | exists         | folder            | where                                                         |
        | exists         | the worktree      | The pull request branch is checked out at                     |
        | does not exist | the review folder | There is no checkout of the branch, so judge it from the diff. |

    Scenario: An explained comment is never asked again
      Given a comment already has both explainers
      When the review is explained
      Then no explainer model is asked for the comment

    Scenario: Only the missing model is asked
      Given a comment has the field "explainer" and lacks "explainer_codex"
      When the review is explained
      Then only Codex is asked

    Scenario Outline: A failed answer leaves the field for the next run
      Given <failure>
      When a comment is explained
      Then the event "review_explain_failed" is logged
      And the field stays empty

      Examples:
        | failure                                        |
        | Claude returns no parsable answer              |
        | Claude returns an empty explanation            |
        | Codex exits with a non-zero code               |
        | the answer has the verdict "maybe"             |

    Scenario: A delete made while the models ran is kept
      Given the explainers are running
      When the operator deletes comment 0
      And the explainers write their answers
      Then comment 0 stays deleted
      And the write waits for the queue lock

  Rule: A summary merges both explainers

    Scenario: The summary is written when both explainers exist
      Given a comment has both explainers
      When the review is explained
      Then the comment gets the field "explainer_summary"
      And the summary has "valid", "summary", "plain", "code" and "models"

    Scenario: No summary while one explainer is missing
      Given a comment has only the Claude explainer
      And the Codex explainer returns no answer
      When the review is explained
      Then no summary is asked

    Scenario: The summary follows the missing explainer in the same run
      Given a comment has only the Claude explainer
      And the Codex explainer returns an answer
      When the review is explained
      Then the comment gets the Codex explainer
      And the same run asks for the summary

    Scenario: A summarized comment is never asked again
      Given a comment has both explainers and a summary
      When the review is explained
      Then no model is asked

    Scenario Outline: The summary code parts are read from the checkout
      Given the review worktree exists
      And the summary names the code part "<path>" from line <start> to line <end>
      When the summary is stored
      Then the code part is <outcome>

      Examples:
        | path            | start | end | outcome                                                    |
        | src/app.py      | 10    | 20  | read from lines 10 to 20 of the worktree file              |
        | src/app.py      | 10    | 80  | cut to lines 10 to 39 by the 30 line limit                 |
        | ../outside.py   | 1     | 5   | dropped because it is outside the checkout                 |
        | loop-link.py    | 1     | 5   | dropped because the path is a symlink loop                 |

    Scenario: Without a checkout the model copy is kept
      Given no review worktree exists
      When the summary is stored
      Then each code part keeps the code the model wrote, cut to 30 lines

    Scenario: At most three code parts are kept
      When the summary names five code parts
      Then the stored summary has at most 3 code parts

    Scenario: A summary without a plain breakdown is dropped
      Given the summary model returns an empty "plain" field
      When the summary is stored
      Then the event "review_explain_failed" is logged
      And no summary is written

  Rule: The walkthrough explains one comment with code snippets

    Scenario: The walkthrough of a comment is served
      Given the review has 3 comments with a body
      When the client sends GET /api/reviews/app-repo/42/walkthrough/1
      Then the response holds the comment, an explanation, snippets, the file, total 3 and idx 1

    Scenario: An index past the end is clamped
      Given the review has 3 comments with a body
      When the client sends GET /api/reviews/app-repo/42/walkthrough/9
      Then the response idx is 2

    Scenario Outline: The walkthrough route reports a missing review or comments
      Given <condition>
      When the client sends GET /api/reviews/app-repo/42/walkthrough/0
      Then the response status is 404
      And the response error is "<error>"

      Examples:
        | condition                          | error            |
        | no review exists                   | review not found |
        | the review has no comment body     | no comments      |

    Scenario: A comment with no checkout falls back to its body
      Given no review worktree exists
      When the walkthrough of a comment is built
      Then the explanation is the comment body and the snippets are empty

    Scenario Outline: The preprocess route builds the walkthrough cache once
      Given <state>
      When the client sends POST /api/reviews/app-repo/42/walkthrough/preprocess
      Then the response is status "<status>" with cached <cached>

      Examples:
        | state                                    | status      | cached |
        | walkthrough_cache.json exists            | ok          | true   |
        | a preprocess run is in flight            | in_progress | false  |
        | no cache exists and no run is in flight  | ok          | false  |

  Rule: File summaries describe how each file serves the ticket goal

    Scenario: File summaries are generated once and cached
      Given file_summaries.json does not exist
      When the client sends GET /api/reviews/app-repo/42/file-summaries
      Then one sentence per changed file is generated from the ticket goal and the diff
      And the result is cached in file_summaries.json

    Scenario: The diff is cut before the summary model reads it
      When the file summaries are built
      Then at most 40 files are listed
      And each file diff is cut to 2500 characters

    Scenario: An unknown review has no file summaries
      When the client sends GET /api/reviews/app-repo/999/file-summaries
      Then the response is an empty object

  Rule: Discuss opens a Claude terminal on one comment

    Scenario: A discussion session starts in the review worktree
      Given the review worktree exists
      When the client sends POST /api/reviews/app-repo/42/discuss with idx 0, file "src/app.py", line 10 and severity "blocking"
      Then the response session_id is "discuss-app-repo-42-0"
      And an earlier terminal with that session id is killed
      And a Claude terminal starts in the worktree with the comment in its system prompt

    Scenario: A general discussion asks about the whole pull request
      When the client sends POST /api/reviews/app-repo/42/discuss with idx "general"
      Then the system prompt says "Help the reviewer understand and discuss this PR."

    Scenario: A missing worktree is created before the discussion
      Given no review worktree exists
      And review.json names the source branch
      When a discussion starts
      Then frshty adds a worktree of the branch in the review folder
      And frshty falls back to a platform checkout at "pr-42/worktree" when the add fails
      And frshty uses the repository review folder when no checkout exists

    Scenario Outline: The discussion websocket refuses bad origins and disabled hosts
      Given the websocket /ws/discuss/discuss-app-repo-42-0 is opened <condition>
      Then the socket closes with code <code> and reason "<reason>"

      Examples:
        | condition                      | code | reason            |
        | from an opaque origin          | 1008 | opaque origin     |
        | on a disabled instance host    | 1011 | instance disabled |
