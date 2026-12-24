Feature: Task review on the work board
  Every review the /reviews pipeline starts also starts a /tasks board task that reviews the same diff.
  The task posts its findings back under the provider "tasks" with a one-time token.
  The review page toggles between the pipeline review and the task review.
  Source: features/reviewer.py, web/reviews.py, services/review_store.py, templates/review_detail.html, tests/features/test_task_review.py, tests/api/test_task_review_route.py

  Background:
    Given the pipeline reviews app-repo pull request 42
    And the diff is staged in diff.txt of the review folder

  Rule: Every pipeline review launches one task review

    Scenario: The launch writes a pending placeholder after the board has the task
      When the board starts the task as work item 17
      Then review.tasks.json holds status "reviewing", the item_id 17, a token and the sha256 of diff.txt
      And queued_comments.tasks.json holds an empty list
      And the event "review_task_launched" is logged

    Scenario: The pending task review is not reported as a verdict
      Given the task review is pending
      Then review.tasks.json has an empty verdict
      And review.json of the pipeline is untouched

    Scenario: The task runs where the review runs and makes no worktree
      When the task is launched
      Then its working folder is the review worktree, or the review folder when no worktree exists
      And the board makes no worktree for it

    Scenario Outline: A launch failure never fails the pipeline review
      Given the board <failure>
      When the task is launched
      Then the event "review_task_launch_failed" is logged
      And no placeholder is written
      And the pipeline review continues

      Examples:
        | failure                 |
        | refuses with an error   |
        | raises an exception     |

    Scenario: The launch runs even when no provider produced a review
      Given every persona fails
      When the pipeline review runs
      Then the task review is still launched

  Rule: A rerun of the same diff reuses the open task

    Scenario Outline: The launcher keeps or replaces the task
      Given a placeholder for work item 17 with status "<status>"
      And the placeholder diff sha <diff>
      And work item 17 is <running>
      And the launch has reuse_posted <reuse>
      When the task is launched again
      Then the launcher <outcome>

      Examples:
        | status    | diff                     | running     | reuse | outcome                                                  |
        | reviewing | matches the staged diff  | running     | true  | keeps work item 17 and logs "review_task_kept"           |
        | reviewing | matches the staged diff  | not running | true  | starts a new task                                        |
        | reviewing | differs from the diff    | running     | true  | starts a new task                                        |
        | done      | matches the staged diff  | not running | true  | keeps work item 17                                       |
        | done      | matches the staged diff  | not running | false | starts a new task                                        |
        | done      | differs from the diff    | not running | true  | starts a new task                                        |

    Scenario: Two reruns at the same time launch one task
      Given two reruns of pull request 42 launch the task review at the same time
      When both launches finish
      Then the board holds one task review for the diff

    Scenario: Another pull request with the same diff gets its own task
      Given app-repo pull request 43 has the same diff as pull request 42
      When the task is launched for pull request 43
      Then a new task starts for pull request 43

  Rule: The task objective carries the review rules

    Scenario: The objective names the work and the post it owes
      When the task objective is built
      Then it names the staged diff path
      And it asks for three independent reviewers that each answer all three questions with no lane split
      And it asks to drop findings below 70 confidence
      And it asks to demote a finding on code already on the base branch to "suggestion" with the prefix "Pre-existing (<commit>, <author>):"
      And it asks for one clearance line in the summary for each part cleared
      And it carries the proportion, severity, line number and body rules
      And it forbids changing any source file, a commit and a pull request
      And it gives a curl POST to /api/reviews/app-repo/42/task-review?token=<token>

    Scenario Outline: The objective names the checkout
      Given the review worktree <exists>
      When the task objective is built
      Then the objective says "<text>"

      Examples:
        | exists        | text                                                                      |
        | exists        | The branch is checked out read-only at                                    |
        | does not exist| There is no checkout of this branch, so review from the diff alone.       |

  Rule: The task review route stores findings once with the right token

    Scenario: A post with the right token stores the findings
      Given the task review is pending with the token "t1"
      When the client sends POST /api/reviews/app-repo/42/task-review?token=t1 with one blocking issue
      Then the response status is "stored" with the verdict "changes_requested" and 1 issue
      And review.tasks.json has status "done"
      And review.tasks.json keeps the diff_sha and the item_id of the placeholder
      And the token is not kept
      And each queued comment has found_by ["tasks"]
      And the event "review_task_complete" is logged
      And the explainers of the tasks queue run in the background

    Scenario Outline: The verdict is computed from the stored findings
      Given the task review is pending with the token "t1"
      When the task posts the issues <issues> with the claimed verdict "<claimed>"
      Then the stored verdict is "<verdict>"

      Examples:
        | issues                       | claimed           | verdict           |
        | none                         | changes_requested | approved          |
        | one suggestion               | changes_requested | approved          |
        | one blocking                 | approved          | changes_requested |

    Scenario: An unknown severity becomes a suggestion
      When the task posts an issue with severity "critical"
      Then the stored issue has severity "suggestion"

    Scenario: A finding with no body is dropped
      When the task posts an issue with an empty body
      Then the stored review has no issues

    Scenario Outline: A post that does not match the open task review is not found
      Given <condition>
      When the client sends POST /api/reviews/app-repo/42/task-review<query>
      Then the response status is 404
      And the response error is "no /tasks review is open for app-repo#42"
      And nothing is stored

      Examples:
        | condition                                          | query        |
        | the task review is pending with the token "t1"     |              |
        | the task review is pending with the token "t1"     | ?token=wrong |
        | the task review was already stored with "t1"       | ?token=t1    |
        | only the pipeline review exists                    | ?token=t1    |
        | no review exists for pull request 42               | ?token=t1    |

    Scenario: Issues that are not a list are refused
      When the client posts a review whose issues field is a string
      Then the response status is 400
      And the response error is "issues must be a list"

    Scenario: A rerun shuts out the task the previous run started
      Given the first run gave the token "t1"
      And a rerun on a new diff gave the token "t2"
      When the first task posts with the token "t1"
      Then the response status is 404

    Scenario: Two posts that arrive together are not both accepted
      Given the task review is pending with the token "t1"
      When two posts with the token "t1" arrive at the same time
      Then exactly one post is stored

    Scenario: The stored task review does not touch the pipeline review
      When the task review is stored
      Then review.json and queued_comments.json are unchanged
      And diff.txt is not written again

  Rule: The review page toggles between the pipeline and the task review

    Scenario Outline: The toggle selects the provider
      Given the operator opens /reviews/app-repo/42
      When the operator selects "<label>"
      Then the page loads the comments and info with provider "<provider>"
      And the URL query holds provider "<provider>"

      Examples:
        | label    | provider |
        | pipeline | claude   |
        | task     | tasks    |

    Scenario: The pipeline view does not show the task findings
      Given the task review is stored with one issue
      When the client sends GET /api/reviews/app-repo/42/comments
      Then the response does not hold the task issue
