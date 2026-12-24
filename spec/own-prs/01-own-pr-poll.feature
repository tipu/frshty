Feature: Own pull request poll
  The poll_own_prs task reads the operator's open pull requests on every cron tick.
  It caches display data for each pull request, and it runs the comment, base sync
  and CI steps on each pull request that it drives.
  Source: features/own_prs.py, core/tasks/polls.py, core/tasks/routes.py, tests/features/test_own_prs.py

  Background:
    Given an instance with the platform "github"
    And the operator has an open pull request app-repo#42 on the branch "PROJ-1-add-retry"

  Rule: The poll drives ticket pull requests always and other pull requests only under review_prs

    Scenario Outline: The poll decides which pull requests it drives
      Given the feature "review_prs" is <review_prs>
      And app-repo#42 <ownership>
      When the poll_own_prs task runs
      Then app-repo#42 is <outcome>

      Examples:
        | review_prs | ownership                           | outcome                                    |
        | on         | belongs to the ticket PROJ-1        | driven with the ticket flag "PROJ-1"       |
        | off        | belongs to the ticket PROJ-1        | driven with the ticket flag "PROJ-1"       |
        | on         | belongs to no ticket                | driven without a ticket flag               |
        | off        | belongs to no ticket                | skipped and kept out of the own_prs state  |

    Scenario: The cron fan-out queues the poll
      Given the feature "tickets" or the feature "review_prs" is on
      When the cron event fires
      Then the poll_own_prs task is queued for the instance

    Scenario: Ticket ownership is read fresh for each pull request
      Given the ticket pipeline adopts app-repo#42 into the ticket PROJ-1 between two polls
      When the next poll runs
      Then the poll drives app-repo#42 with the ticket flag "PROJ-1"

    Scenario: A closed pull request leaves the own_prs state
      Given the own_prs state holds a record for app-repo#7
      And app-repo#7 is no longer in the list of open pull requests
      When the poll_own_prs task runs
      Then the record for app-repo#7 is deleted

  Rule: Each driven pull request caches its display data

    Scenario: The poll caches title, approvals and CI state
      Given app-repo#42 has the approver "Ceark Traipeax"
      And every check on app-repo#42 reports "SUCCESS"
      When the poll_own_prs task runs
      Then the record for app-repo#42 holds the title, the URL and the author
      And the record holds review_state "approved"
      And the record holds ci "passing"

    Scenario: A pull request without approvers is pending review
      Given app-repo#42 has no approvers
      When the poll_own_prs task runs
      Then the record for app-repo#42 holds review_state "pending"

    Scenario: A failed checks read is cached as unknown for a quiet pull request
      Given app-repo#42 has no ticket key and no recent update
      And the platform raises an error when it reads the checks of app-repo#42
      When the poll_own_prs task runs
      Then the record for app-repo#42 holds ci "unknown"

    Scenario: A failed checks read aborts the poll for an active pull request
      Given app-repo#42 has a ticket key
      And the platform raises an error every time it reads the checks of app-repo#42
      When the poll_own_prs task runs
      Then the poll stops with the error
      And the stored record for app-repo#42 keeps its earlier ci value

    Scenario: A failed pull request info read leaves mergeable unknown
      Given the platform raises an error when it reads the info of app-repo#42
      When the poll_own_prs task runs
      Then the record for app-repo#42 holds mergeable "UNKNOWN"
      And the record holds review_state "pending"

  Rule: A pull request nobody touched for 30 days gets only its display data

    Scenario Outline: The inactivity cutoff gates the expensive work
      Given app-repo#42 belongs to no ticket
      And the feature "review_prs" is on
      And app-repo#42 has updated_on <updated_on>
      When the poll_own_prs task runs
      Then the comment, base sync and CI steps <run>
      And the display data of app-repo#42 is cached

      Examples:
        | updated_on      | run          |
        | 2 days ago      | run          |
        | 31 days ago     | do not run   |
        | missing         | run          |
        | not a timestamp | run          |

    Scenario: A ticket pull request is always active
      Given app-repo#42 belongs to the ticket PROJ-1
      And app-repo#42 has updated_on 90 days ago
      When the poll_own_prs task runs
      Then the comment, base sync and CI steps run

  Rule: A pull request outside a ticket raises one stale notice after 24 hours

    Scenario: An old pull request raises the stale notice once
      Given app-repo#42 belongs to no ticket
      And app-repo#42 was created 25 hours ago
      When the poll_own_prs task runs twice
      Then the event "pr_stale_no_review" is emitted once
      And the record for app-repo#42 holds stale_notified true

    Scenario: A recent pull request raises no stale notice
      Given app-repo#42 belongs to no ticket
      And app-repo#42 was created 2 hours ago
      When the poll_own_prs task runs
      Then no "pr_stale_no_review" event is emitted

    Scenario: A ticket pull request never raises the stale notice
      Given app-repo#42 belongs to the ticket PROJ-1
      And app-repo#42 was created 3 days ago
      When the poll_own_prs task runs
      Then no "pr_stale_no_review" event is emitted

  Rule: The poll reads the remote branch heads once per repository

    Scenario: Several pull requests of one repository share one listing
      Given the operator has three open pull requests in app-repo
      When the poll_own_prs task runs
      Then the poll runs "git ls-remote --heads origin" once for app-repo

    Scenario: An unchanged branch is not fetched again
      Given the PR worktree of app-repo#42 already holds the remote head of its branch
      When the poll prepares the PR worktree
      Then the poll does not fetch the branch
      And the poll resets the worktree to "origin/PROJ-1-add-retry"
      And the poll runs "git clean -fd" in the worktree

    Scenario: A worktree reset that fails yields no worktree
      Given "git reset --hard" fails in the PR worktree of app-repo#42
      When the poll prepares the PR worktree
      Then the event "pr_worktree_reset_failed" is emitted
      And no step works in the worktree

    Scenario: The PR worktree path holds the repository and the branch
      When the poll prepares the PR worktree of app-repo#42
      Then the worktree path is "pr_worktrees/app-repo/PROJ-1-add-retry" under the state directory
