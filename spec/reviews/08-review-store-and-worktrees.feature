Feature: Review store, review worktrees and their cleanup
  Each review lives in the folder reviews/<repo>/<branch slug> of the instance state.
  The folder holds the review files, the staged diff and a read-only worktree of the branch.
  A sweep removes the worktree of a pull request that is merged or closed and keeps the review files.
  Source: services/review_store.py, features/reviewer.py, features/review_worktree_gc.py, core/tasks/polls.py, tests/features/test_review_worktree_gc.py

  Rule: The store finds a review by repository, pull request and provider

    Scenario Outline: The review folder follows the branch
      Given app-repo pull request 42 has the branch "<branch>"
      When the review folder is chosen
      Then the folder is "reviews/app-repo/<folder>"

      Examples:
        | branch              | folder              |
        | feature/dev-12-login | feature-dev-12-login |
        |                     | pr-42               |

    Scenario: A review is found by the pr_id of its first queued comment
      Given the folder "reviews/app-repo/feature-dev-12-login" holds a queue whose first comment has pr_id 42
      When the store looks up app-repo pull request 42
      Then it returns the folder, the comments and no worktree

    Scenario: A review with an empty queue is found by review.json
      Given the queue of the folder is empty
      And review.json of the folder has pr_id 42
      When the store looks up app-repo pull request 42
      Then it returns the folder

    Scenario: The worktree is returned when it holds a .git entry
      Given the folder holds "worktree/.git"
      When the store looks up the review
      Then the worktree path is returned

    Scenario Outline: The store skips unreadable or missing files
      Given <condition>
      When the store looks up app-repo pull request 42
      Then that folder is skipped

      Examples:
        | condition                                        |
        | the folder has no queue file for the provider    |
        | the queue file is not valid JSON                 |
        | the first queued comment has another pr_id and review.json is not valid JSON |

    Scenario: A branch reused by a later pull request still finds the right review
      Given the folder of a branch holds files for pull request 42 and pull request 50
      When the store looks up pull request 50 by review.json
      Then it returns the same folder

  Rule: The review worktree is a read-only checkout of the branch

    Scenario: A new worktree is added and its dependencies installed
      Given no worktree exists for the branch "feature/dev-12-login"
      When the review starts
      Then a detached worktree of the branch is added at "reviews/app-repo/feature-dev-12-login/worktree"
      And the review_dep_commands of the repository run in it

    Scenario: An existing worktree is reset to the remote branch
      Given the worktree exists
      When the review starts
      Then frshty fetches the branch from origin
      And frshty resets the worktree hard to origin/<branch>
      And the review_dep_commands run again

    Scenario: An existing worktree outside the state folder is refused
      Given a worktree with a .git file exists at the review path
      And that path resolves outside the instance state folder
      When the review starts
      Then that worktree is not used

    Scenario: A repository the instance does not know gets no worktree
      Given the pull request repository is not in the instance repositories
      When the review starts
      Then no worktree is used
      And the personas review from the staged diff

  Rule: The sweep removes worktrees of closed pull requests

    Background:
      Given an instance with review_prs enabled
      And a review worktree locked by frshty at "reviews/app-repo/feature-x/worktree"

    Scenario: The worktree of a merged pull request is removed and its files stay
      Given the worktree was last used more than 86400 seconds ago
      And the review files name only pull request 42
      And the platform reports pull request 42 as "MERGED"
      When the sweep runs
      Then the worktree is removed with git worktree remove
      And review.json, queued_comments.json and diff.txt stay
      And the event "review_worktree_gc" is logged

    Scenario Outline: A closed state lets the sweep remove the worktree
      Given the worktree is idle
      And the platform reports pull request 42 as "<state>"
      When the sweep runs
      Then the worktree is <outcome>

      Examples:
        | state      | outcome |
        | MERGED     | removed |
        | CLOSED     | removed |
        | DECLINED   | removed |
        | SUPERSEDED | removed |
        | OPEN       | kept    |

    Scenario: A worktree stays while any pull request of the branch is open
      Given the review files name pull request 42 and pull request 50
      And pull request 42 is "MERGED" and pull request 50 is "OPEN"
      When the sweep runs
      Then the worktree is kept

    Scenario: A worktree whose review files name no pull request is removed
      Given the worktree is idle
      And no review file names a pull request
      When the sweep runs
      Then the worktree is removed

    Scenario Outline: A worktree used in the last day is skipped
      Given the newest change to the worktree <file> was <age> ago
      When the sweep runs
      Then the worktree is skipped

      Examples:
        | file  | age        |
        | index | one hour   |
        | HEAD  | ten hours  |

    Scenario Outline: The sweep keeps a worktree it cannot judge
      Given the worktree is idle
      And <condition>
      When the sweep runs
      Then the worktree is kept with the reason "<reason>"
      And the event "review_worktree_gc_kept" is logged

      Examples:
        | condition                                  | reason                          |
        | a review file cannot be read               | a review file cannot be read    |
        | git cannot name the admin directory        | admin directory not found       |
        | the PR state lookup raises "timeout"       | PR state lookup failed: timeout |

    Scenario: git worktree list fails for a repository
      Given git worktree list fails for the repository
      When the sweep runs
      Then the repository path is kept with the reason "git worktree list failed"

    Scenario: A worktree with local work is kept
      Given the worktree has a local change
      When the sweep runs
      Then the worktree is kept with the loss reason from git_util

    Scenario: A worktree outside the review folders is left alone
      Given a worktree of the repository sits outside "reviews/app-repo"
      When the sweep runs
      Then the worktree is not touched

    Scenario: A worktree not locked by frshty is left alone
      Given the worktree has no frshty lock reason
      When the sweep runs
      Then the worktree is not touched

  Rule: The sweep runs at most once an hour

    Scenario: A second sweep within 3600 seconds is throttled
      Given a sweep ran 10 minutes ago
      When the sweep runs without force
      Then the result is throttled true

    Scenario: A dry run removes nothing
      When the sweep runs as a dry run
      Then no worktree is removed
      And the result lists what a sweep would remove and keep
      And the throttle stamp is not touched

    Scenario: The only option limits the sweep
      Given a file lists one worktree path
      When the operator runs "python -m features.review_worktree_gc <config.toml> --only FILE"
      Then only the listed worktree is considered
