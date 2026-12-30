Feature: Platform abstraction for GitHub and Bitbucket
  One platform object hides the differences between GitHub and Bitbucket.
  The config key job.platform chooses the platform.
  GitHub calls go through the gh command line. Bitbucket calls go to https://api.bitbucket.org/2.0.
  Source: features/platforms.py, core/correspondence.py, tests/features/test_platforms.py

  Rule: The config chooses the platform

    Scenario Outline: make_platform returns the platform of the job
      Given job.platform is "<platform>"
      When frshty makes the platform
      Then the result is <result>

      Examples:
        | platform  | result                                       |
        | github    | a GitHub platform                            |
        | bitbucket | a Bitbucket platform                         |
        | gitlab    | the error "unknown platform: gitlab"         |

  Rule: Each platform lists the pull requests that wait for the operator

    Scenario: GitHub lists review requests and assignments
      Given the instance platform is "github"
      When the platform lists pending reviews for the operator
      Then it searches open pull requests with "user-review-requested:@me" and "assignee:@me"
      And a pull request found by both searches appears once
      And a pull request the operator wrote is left out
      And each pull request gets its branch and head sha from one GraphQL query

    Scenario: Bitbucket lists pull requests that name the operator as reviewer
      Given the instance platform is "bitbucket"
      And bitbucket.user_account_id is "acc-1"
      When the platform lists pending reviews for the operator
      Then each repository is queried with state "OPEN" and reviewer account "acc-1"
      And a pull request the operator wrote is left out
      And a pull request the operator already approved is left out

    Scenario: Bitbucket without an account id lists nothing
      Given the instance platform is "bitbucket"
      And bitbucket.user_account_id is empty
      When the platform lists pending reviews for the operator
      Then the list is empty

    Scenario: A failed GitHub search does not stop the other search
      Given the review-request search exits with an error
      And the assignment search returns app-repo pull request 42
      When the platform lists pending reviews for the operator
      Then the event "github_pr_search_failed" is logged
      And the list holds app-repo pull request 42

    Scenario: Two failed GitHub searches return an empty list
      Given the review-request search and the assignment search exit with an error
      When the platform lists pending reviews for the operator
      Then the list is empty

  Rule: Each platform reads a pull request

    Scenario Outline: get_pr_info reports the state of a pull request
      Given the instance platform is "<platform>"
      And the platform answers <answer>
      When frshty reads the info of app-repo pull request 42
      Then the state is "<state>"

      Examples:
        | platform  | answer                 | state   |
        | bitbucket | HTTP 404               | DELETED |
        | bitbucket | HTTP 500               | OPEN    |
        | github    | a non-zero gh exit     | OPEN    |
        | github    | state "MERGED"         | MERGED  |

    Scenario: The Bitbucket info carries the title and description
      Given the instance platform is "bitbucket"
      When frshty reads the info of an open pull request
      Then the info holds the title and the description

    Scenario: The GitHub info carries no title or description
      Given the instance platform is "github"
      When frshty reads the info of an open pull request
      Then the info holds no title and no description

    Scenario: A Bitbucket pull request with conflicts is not mergeable
      Given the instance platform is "bitbucket"
      And the pull request has conflicts
      When frshty reads the info of the pull request
      Then mergeable is "CONFLICTING"

    Scenario Outline: get_pr_diff returns the diff or nothing
      Given the instance platform is "<platform>"
      And the diff request <result>
      When frshty reads the diff of app-repo pull request 42
      Then the diff is <diff>

      Examples:
        | platform  | result                  | diff        |
        | github    | succeeds                | the text    |
        | github    | exits with an error     | None        |
        | bitbucket | answers HTTP 200        | the text    |
        | bitbucket | answers HTTP 403        | None        |

    Scenario: GitHub comments join review threads, review bodies and plain comments
      Given the instance platform is "github"
      When frshty reads the comments of a pull request
      Then inline thread comments are resolvable and carry the thread id
      And review bodies have the comment_kind "review_body" and are not resolvable
      And plain pull request comments have the comment_kind "issue_comment" and are not resolvable
      And a comment by an author of type Bot or with a login ending in "[bot]" is marked as a bot

    Scenario: Bitbucket comments inherit the resolution of their thread root
      Given the instance platform is "bitbucket"
      And a reply sits under a resolved root comment
      When frshty reads the comments of the pull request
      Then the reply is marked resolved
      And a comment by an "app_user" is marked as a bot

    Scenario Outline: A failed comment read returns nothing instead of an empty list
      Given the instance platform is "<platform>"
      And the comment read fails
      When frshty reads the comments of a pull request
      Then the result is None

      Examples:
        | platform  |
        | github    |
        | bitbucket |

  Rule: Each platform writes review comments

    Scenario Outline: post_pr_comment chooses the comment type
      Given the instance platform is "github"
      When frshty posts a comment <shape>
      Then gh <call>

      Examples:
        | shape                              | call                                                            |
        | with a parent id                   | posts to repos/limairkco/app-repo/pulls/42/comments with in_reply_to        |
        | with a path and a line             | posts to repos/limairkco/app-repo/pulls/42/comments with the head commit id |
        | with no path                       | runs gh pr comment with the body                                |

    Scenario: Bitbucket posts an inline comment with the path and the line
      Given the instance platform is "bitbucket"
      When frshty posts a comment on src/app.py line 10
      Then the payload holds inline path "src/app.py" and to 10
      And the result is status "posted" with the new comment id

    Scenario Outline: The correspondence gate blocks every comment write
      Given the instance sets features.correspondence to false
      When frshty calls <operation>
      Then the result is status "error" with the correspondence deny reason
      And nothing reaches the platform

      Examples:
        | operation        |
        | post_pr_comment  |
        | edit_pr_comment  |

    Scenario: GitHub resolves a comment through its review thread
      Given the instance platform is "github"
      When frshty resolves comment 555
      Then frshty finds the thread that holds comment 555
      And frshty runs the resolveReviewThread mutation

    Scenario: GitHub cannot resolve a comment outside a review thread
      Given comment 555 is in no review thread
      When frshty resolves comment 555
      Then the result is status "error" with "no review thread for comment 555"

    Scenario: Bitbucket resolves the root of the thread
      Given the instance platform is "bitbucket"
      And comment 555 replies to comment 500
      When frshty resolves comment 555
      Then frshty resolves comment 500
      And an answer of HTTP 409 counts as resolved

  Rule: Each platform names and checks out a pull request

    Scenario Outline: pr_url builds the web address
      Given the instance platform is "<platform>"
      When frshty asks for the URL of app-repo pull request 42
      Then the URL is "<url>"

      Examples:
        | platform  | url                                                       |
        | github    | https://github.com/limairkco/app-repo/pull/42             |
        | bitbucket | https://bitbucket.org/limairkco/app-repo/pull-requests/42 |

    Scenario: GitHub resolves a short repository name with the remembered full name
      Given the platform remembered "app-repo" as "trihearkco/app-repo"
      When frshty reads app-repo pull request 42
      Then gh is called with the repository "trihearkco/app-repo"

    Scenario: GitHub falls back to the organization of the first repository
      Given github.repo is "limairkco/main-repo"
      And nothing is remembered for "app-repo"
      When frshty reads app-repo pull request 42
      Then gh is called with the repository "limairkco/app-repo"

    Scenario Outline: ensure_pr_worktree checks out the pull request
      Given the instance platform is "<platform>"
      And the target folder has no checkout
      When frshty ensures a worktree of pull request 42
      Then frshty <action>

      Examples:
        | platform  | action                                                                    |
        | github    | clones with depth 1 through gh and runs gh pr checkout 42                 |
        | bitbucket | clones with depth 1 and checks out the source branch of pull request 42  |

    Scenario Outline: branch_pr_state reports the pull requests of a branch
      Given the platform has <prs> for the branch "feature-x"
      When frshty asks for the pull request state of the branch
      Then the answer is "<answer>"

      Examples:
        | prs                       | answer |
        | an open pull request      | OPEN   |
        | only a merged pull request| CLOSED |
        | no pull request           | NONE   |
