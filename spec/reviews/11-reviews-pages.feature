Feature: The /reviews list and the review detail page
  The /reviews page lists every stored review of an open pull request, grouped by ticket.
  The /reviews/{repo}/{pr} page shows the diff, the inline comments, the explainers and the review info.
  Source: web/reviews.py, web/pages.py, templates/reviews.html, templates/review_detail.html

  Rule: The review list serves only open pull requests

    Scenario: The list holds one row for each stored review of an open pull request
      Given a stored review of app-repo pull request 42 with 3 comments, 2 of them pending
      And the platform reports pull request 42 as "OPEN"
      When the client sends GET /api/reviews
      Then the row for app-repo pull request 42 has total_comments 3 and pending 2
      And the row carries verdict, reviewed_at, pr_url, updated_on, author, title and reviewers

    Scenario Outline: A review of a closed pull request is removed
      Given a stored review of app-repo pull request 42
      And the platform reports pull request 42 as "<state>"
      When the client sends GET /api/reviews
      Then the row is not listed
      And the review folder is deleted
      And the event "review_removed" is logged

      Examples:
        | state      |
        | MERGED     |
        | DECLINED   |
        | CLOSED     |
        | SUPERSEDED |
        | DELETED    |

    Scenario: A review with an unknown state is hidden and kept
      Given the platform reports pull request 42 as "DRAFT"
      When the client sends GET /api/reviews
      Then the row is not listed
      And the review folder stays

    Scenario: A review without a pull request id is hidden
      Given a stored review whose queue and review.json carry no pr_id
      When the client sends GET /api/reviews
      Then the row is not listed

    Scenario: Two folders of one pull request show the newest review
      Given two review folders hold app-repo pull request 42
      When the client sends GET /api/reviews
      Then one row is listed with the later reviewed_at

    Scenario Outline: The row knows whether the operator wrote or approved the pull request
      Given the instance platform is "<platform>"
      And the operator id is "<me>"
      And the pull request author id is "<author>"
      And the approvers are <approvers>
      When the client sends GET /api/reviews
      Then is_mine is <mine> and approved_by_me is <approved>

      Examples:
        | platform  | me    | author | approvers  | mine  | approved |
        | github    | stest | stest  | none       | true  | false    |
        | github    | stest | fiond  | ["stest"]  | false | true     |
        | bitbucket | acc-1 | acc-2  | none       | false | false    |

  Rule: The /reviews page groups and labels the rows

    Background:
      Given the operator opens /reviews

    Scenario: Rows are grouped by the DEV ticket in the branch
      Given rows on the branches "dev-12-login" and "dev-12-api" and "cleanup"
      Then a group "DEV-12" holds the two dev-12 rows
      And the group shows a "present ticket" link to /review-tickets/DEV-12/presentation
      And the "cleanup" row sits under "Other"

    Scenario: The operator's own pull requests are hidden by default
      Given a row with is_mine true
      Then the row is not shown

    Scenario Outline: The verdict badge shows the review state
      Given a row with the branch "<branch>" and the verdict "<verdict>"
      Then the badge reads "<badge>"

      Examples:
        | branch       | verdict           | badge                  |
        | pending-42   |                   | reviewing              |
        | dev-12-login | changes_requested | llm: changes_requested |
        | dev-12-login | approved          | llm: approved          |
        | dev-12-login |                   | pending                |

    Scenario: A row updated after its review is stale
      Given a row with updated_on later than reviewed_at
      Then the row shows the badge "stale"

    Scenario: A row shows the platform comment count and author initials
      Given the platform has 2 comments on pull request 42 by "Ceark Traipeax"
      When the page loads the comment counts from /api/reviews/app-repo/42/bb-comments
      Then the row shows the count 2 and the initials "CT"

  Rule: The review info feeds the detail page header

    Scenario: The info route returns the review summary
      Given a stored review of app-repo pull request 42 on the branch "feature/dev-12-login"
      When the client sends GET /api/reviews/app-repo/42/info
      Then the response holds summary, verdict, branch, author, date, pr_url and pr_title
      And the response ticket_key is "DEV-12"
      And the response holds the pull request description from the platform
      And the response field "rerunning" is false

    Scenario: The ticket URL falls back to the ticket system
      Given the ticket state has no URL for DEV-12
      When the client sends GET /api/reviews/app-repo/42/info
      Then the ticket_url comes from the ticket system

    Scenario: A failed platform read keeps the stored info
      Given the platform info call raises an error
      When the client sends GET /api/reviews/app-repo/42/info
      Then the event "get_pr_info_failed" is logged
      And the response still holds the stored summary

    Scenario: An unknown review has no info
      When the client sends GET /api/reviews/app-repo/999/info
      Then the response is an empty object

    Scenario: The diff route reads the diff from the platform
      When the client sends GET /api/reviews/app-repo/42/diff
      Then the response field "diff" holds the platform diff, or an empty text

  Rule: The detail page loads its parts in parallel

    Scenario: The detail page loads comments, diff, info and config
      When the operator opens /reviews/app-repo/42
      Then the page loads the comments, the diff, the info and /api/config together
      And the page loads the file summaries after them

    Scenario: The detail page resumes polling a running re-review
      Given a re-review of app-repo pull request 42 is running
      When the operator opens /reviews/app-repo/42
      Then the page polls until the re-review ends

    Scenario Outline: The review pages are served
      When the operator opens "<path>"
      Then the page "<template>" is served

      Examples:
        | path                             | template               |
        | /reviews                         | reviews.html           |
        | /reviews/app-repo/42             | review_detail.html     |
        | /reviews/app-repo/42/discuss     | review_discuss.html    |
        | /reviews/app-repo/42/walkthrough/0 | review_walkthrough.html |
