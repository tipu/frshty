Feature: Queued review comments
  Each finding of a review becomes a queued comment.
  The operator edits, moves, adds, deletes, simplifies and publishes queued comments on the review page.
  Every route except simplify takes a provider query value, and the default provider is "claude".
  Source: web/reviews.py, features/reviewer.py, services/review_store.py, templates/review_detail.html, tests/api/test_review_comment_index.py

  Background:
    Given a stored review of app-repo pull request 42 for the provider "claude"

  Rule: A review writes one queued comment for each issue

    Scenario: A queued comment carries the finding
      When the review is written with one issue at src/app.py line 10
      Then queued_comments.json holds one comment
      And the comment has pr_id 42, repo "app-repo", path "src/app.py" and line 10
      And the comment has status "pending"
      And the comment carries its severity, persona and found_by

    Scenario Outline: The queue file name follows the provider
      When the provider "<provider>" writes its review
      Then the queue file is "<file>"
      And the review file is "<review>"

      Examples:
        | provider | file                       | review            |
        | claude   | queued_comments.json       | review.json       |
        | codex    | queued_comments.codex.json | review.codex.json |
        | tasks    | queued_comments.tasks.json | review.tasks.json |

  Rule: The operator edits the queue through the API

    Scenario: The comment list is served
      When the client sends GET /api/reviews/app-repo/42/comments
      Then the response lists the queued comments of the provider "claude"

    Scenario: An unknown review serves an empty list
      When the client sends GET /api/reviews/app-repo/999/comments
      Then the response is an empty list

    Scenario: The operator edits a comment body
      When the client sends PUT /api/reviews/app-repo/42/comments/0 with the body "Can we check for None here?"
      Then comment 0 has the body "Can we check for None here?"
      And the event "review_ab_action" is logged with the action "edit"

    Scenario: The operator moves a comment to another line
      When the client sends PUT /api/reviews/app-repo/42/comments/0 with the line 25
      Then comment 0 sits on line 25

    Scenario: The operator adds a manual comment
      When the client sends POST /api/reviews/app-repo/42/comments/new with path "src/app.py" and line 12
      Then a comment is appended with persona "manual" and status "draft"
      And its severity defaults to "suggestion"
      And the response holds the index of the new comment

    Scenario: The operator deletes a comment
      When the client sends DELETE /api/reviews/app-repo/42/comments/0
      Then comment 0 is removed from the queue
      And the event "review_ab_action" is logged with the action "delete"

    Scenario Outline: An index outside the queue is refused
      Given the queue holds 2 comments
      When the client sends <method> /api/reviews/app-repo/42/comments/<idx>
      Then the response status is 400
      And the response error is "invalid index"
      And the queue is unchanged

      Examples:
        | method | idx |
        | PUT    | -1  |
        | DELETE | -1  |
        | DELETE | 2   |

    Scenario Outline: A route for an unknown review is not found
      When the client sends <method> <path> for pull request 999
      Then the response status is 404

      Examples:
        | method | path                                     |
        | PUT    | /api/reviews/app-repo/999/comments/0     |
        | DELETE | /api/reviews/app-repo/999/comments/0     |
        | POST   | /api/reviews/app-repo/999/comments/new   |
        | POST   | /api/reviews/app-repo/999/comments/0/submit |

    Scenario: Edits hold the queue lock
      Given a background run is writing explainers into the queue
      When the operator edits a comment
      Then the edit waits for the file lock on the review folder
      And neither write is lost

  Rule: Simplify rewrites a draft with the code around it

    Scenario: A draft is simplified with diff context
      Given diff.txt holds src/app.py around line 12
      When the client sends POST /api/reviews/app-repo/42/comments/0/simplify with a body, path "src/app.py" and line 12
      Then the response field "simplified" holds the rewritten body
      And the rewrite prompt includes up to 5 lines on each side of line 12

    Scenario: Simplify needs a body field
      When the client sends POST /api/reviews/app-repo/42/comments/0/simplify with the JSON object {}
      Then the response status is 400
      And the response error is "body required"

  Rule: Publish posts one comment to the platform

    Scenario: A new comment is posted on Bitbucket
      Given the instance platform is "bitbucket"
      And comment 0 has no remote_id
      When the client sends POST /api/reviews/app-repo/42/comments/0/submit
      And the platform answers "posted" with the id 555
      Then comment 0 has status "submitted" and remote_id 555
      And the event "review_comment_submitted" is logged
      And the event "review_ab_action" is logged with the action "submit"

    Scenario: A new comment posted on GitHub gets no remote_id
      Given the instance platform is "github"
      And comment 0 has no remote_id
      When the client sends POST /api/reviews/app-repo/42/comments/0/submit
      And gh exits with code 0
      Then comment 0 has status "submitted"
      And comment 0 has an empty remote_id

    Scenario: A published comment is edited on the platform
      Given comment 0 has remote_id 555
      When the client sends POST /api/reviews/app-repo/42/comments/0/submit
      And the platform answers "updated"
      Then comment 0 has status "submitted"
      And the event "review_comment_edited" is logged

    Scenario: A failed post keeps the comment unpublished
      Given comment 0 has no remote_id
      When the client sends POST /api/reviews/app-repo/42/comments/0/submit
      And the platform answers "error"
      Then comment 0 keeps its status
      And the response carries the platform error

    Scenario: A negative index posts nothing
      When the client sends POST /api/reviews/app-repo/42/comments/-1/submit
      Then the response status is 400
      And the platform receives no comment

    Scenario: An instance with the correspondence gate closed posts nothing
      Given the instance sets features.correspondence to false
      When the client publishes comment 0
      Then the platform call returns the status "error" with the correspondence deny reason
      And comment 0 keeps its status

  Rule: The review page drives the queue one comment at a time

    Scenario: Publish asks for confirmation, then saves the draft and submits it
      Given the operator opens /reviews/app-repo/42
      When the operator clicks "Publish" on comment 0
      Then the page asks "Publish comment on app.py:10?"
      And after the operator confirms the page saves the draft and then submits it

    Scenario: The page labels the comment state
      When the operator opens /reviews/app-repo/42
      Then a comment with status "submitted" or a remote_id shows "published" and an "Edit" button
      And a comment with status "draft" shows "draft"
      And a comment with persona "manual" shows the badge "you"
      And other comments show the persona badges S, B and M

    Scenario: Next jumps to the next unpublished comment
      Given comments 0 and 1 are submitted and comment 2 is pending
      When the operator clicks "next" on comment 0
      Then the page scrolls to comment 2

    Scenario: Clicking a diff line adds a comment there
      When the operator clicks line 30 of src/app.py in the diff
      Then a new comment with severity "suggestion" is created at src/app.py line 30

    Scenario: Delete asks for confirmation
      When the operator clicks "x" on comment 0
      Then the page asks "Delete this comment?"
