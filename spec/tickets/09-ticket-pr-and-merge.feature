Feature: Ticket pull requests, review and merge
  A pr_ready ticket opens one PR per repo that carries a diff, by hand or automatically.
  An in_review ticket is watched for merges, closed PRs, conflicts, CI failures and owed comments.
  The merge waits for green CI, a clear scope gate, every approval and every owed comment.
  Source: features/tickets.py, features/ticket_states.py, features/ticket_pr.py, actions/schedule_pr.py, core/tasks/tickets.py, web/tickets.py

  Background:
    Given ABC-123 has summary "Add export button", a slug and a branch in app-repo

  Rule: The PR is created from the branch diff

    Scenario: A repo with a diff gets a PR
      Given ABC-123 has status "pr_ready"
      And app-repo has a diff against origin/main
      When frshty creates the PRs for ABC-123
      Then the branch is pushed
      And a PR is opened in app-repo against main
      And frshty emits "ticket_pr_created"
      And ABC-123 tracks the PR with repo, id, url, branch and author
      And ABC-123 has status "in_review"

    Scenario: Generated per-repo prose wins over the default title
      Given ABC-123 has pr_descriptions for app-repo with title "Export the order list"
      When frshty creates the PRs for ABC-123
      Then the app-repo PR title is "Export the order list"

    Scenario: The default title and short body
      Given ABC-123 has no pr_descriptions
      And docs/change-manifest.md holds fewer than 200 characters
      When frshty creates the PRs for ABC-123
      Then the PR title is "ABC-123: Add export button"
      And the PR body is "Implemented ABC-123: Add export button"

    Scenario: No diff in any repo means nothing to ship
      Given no repo has a diff against its base
      When frshty creates the PRs for ABC-123
      Then frshty emits "ticket_no_changes"
      And ABC-123 has status "merged"

    Scenario: An unreadable diff is not "no changes"
      Given git cannot diff app-repo against origin/main
      And no other repo has a diff
      When frshty creates the PRs for ABC-123
      Then frshty emits "ticket_diff_check_failed" and "ticket_no_changes_undetermined"
      And ABC-123 keeps status "pr_ready"

    Scenario Outline: A failed PR creation counts attempts
      Given ABC-123 has pr_attempts <before>
      And the push of app-repo fails
      When frshty creates the PRs for ABC-123
      Then ABC-123 has pr_attempts <after>
      And ABC-123 has status "<status>"

      Examples:
        | before | after | status    |
        | 0      | 1     | pr_ready  |
        | 1      | 2     | pr_ready  |
        | 2      | 3     | pr_failed |

    Scenario: The third failed attempt records the reason
      Given ABC-123 failed to create PRs 3 times
      Then ABC-123 has pr_failed_reason "create_failed"

    Scenario: A create_pr job that raises parks the ticket
      Given the create_pr job raises an error
      When the job finishes
      Then ABC-123 has status "pr_failed"

  Rule: Automatic PR creation follows auto_pr

    Scenario Outline: The pr_ready handler opens the PR
      Given ABC-123 has status "pr_ready" and the scope gate is clear
      And pr.auto_pr is <auto_pr>
      And ABC-123 <scheduled>
      When the pr_ready handler runs
      Then <outcome>

      Examples:
        | auto_pr | scheduled                | outcome                 |
        | true    | has no pr_scheduled_at   | the PRs are opened      |
        | true    | has pr_scheduled_at set  | no PR is opened         |
        | false   | has no pr_scheduled_at   | no PR is opened         |

    Scenario: The pr_ready handler waits for the repo gate
      Given ABC-123 has status "pr_ready" and pr.auto_pr is true
      And ABC-124 holds the repo gate
      When the pr_ready handler runs
      Then no PR is opened

    Scenario: The PR descriptions are generated once at pr_ready
      Given ABC-123 has status "pr_ready" and docs/change-manifest.md
      And ABC-123 has no pr_descriptions_generated_at
      When the pr_ready handler runs
      Then generate_pr_descriptions is queued

    Scenario Outline: The ticket-level auto_pr overrides the config
      Given pr.auto_pr is <config>
      And ABC-123 has auto_pr <ticket>
      When create_pr checks its precondition
      Then the job is <outcome>

      Examples:
        | config | ticket  | outcome |
        | false  | true    | run     |
        | true   | false   | skipped |
        | true   | not set | run     |

    Scenario Outline: auto_pr is locked once the PR exists
      Given ABC-123 has status "<status>"
      When the operator sends PATCH {"auto_pr": true} to /api/tickets/ABC-123/auto-pr
      Then the response status is <code>

      Examples:
        | status    | code |
        | pr_ready  | 200  |
        | in_review | 400  |
        | merged    | 400  |
        | done      | 400  |

  Rule: schedule_pr delays the PR on ticket_dev_complete

    Scenario: A fixed delay respects quiet hours
      Given the trigger sets delay_hours [2, 6] and no quiet_hours
      When schedule_pr handles ticket_dev_complete for ABC-123
      Then create_pr is scheduled after a random delay between 2 and 6 hours with quiet hours 23 to 7
      And ABC-123 has pr_scheduled_at set to that time

    Scenario: The estimate sets the time when no delay is given
      Given the trigger sets no delay_hours
      And the payload has estimate_seconds 14400 and discovered_at
      When schedule_pr handles ticket_dev_complete for ABC-123
      Then create_pr is scheduled from the estimate with jitter 3 hours inside work hours 9 to 17

    Scenario: Missing estimate data skips the schedule
      Given the trigger sets no delay_hours
      And the payload has estimate_seconds 0
      When schedule_pr handles ticket_dev_complete for ABC-123
      Then frshty emits "schedule_pr_skipped"
      And nothing is scheduled

  Rule: The operator opens the PR from the ticket page

    Scenario: Submit PR opens one PR per listed repo
      Given ABC-123 has status "pr_ready" and the scope gate state is "pass"
      When the operator posts {"repos": [{"name": "app-repo", "title": "T", "description": "D"}]} to /api/tickets/ABC-123/submit-pr
      Then the response is {"status": "ok", "prs": [...]}
      And ABC-123 has status "in_review"

    Scenario Outline: Submit PR validates its input
      Given ABC-123 has status "<status>"
      When the operator posts <body> to /api/tickets/ABC-123/submit-pr
      Then the response status is 400
      And the error is "<error>"

      Examples:
        | status    | body                                   | error                                   |
        | pr_ready  | {"repos": []}                          | repos required                          |
        | pr_ready  | {"repos": [{"name": "app-repo"}]}      | each repo needs name, title, description |
        | in_review | a valid repo list                      | Ticket is in_review, not pr_ready       |

    Scenario: A repo with no meaningful change is refused
      Given ABC-123 has status "pr_ready"
      And app-repo has no meaningful change against origin/main
      When the operator submits a PR for app-repo
      Then the response status is 400
      And the error is "no meaningful changes in app-repo"

    Scenario: The PR info recounts the files against the worktree
      Given ABC-123 has cached pr_descriptions for app-repo
      And the app-repo branch has no commits against its base
      When the operator gets /api/tickets/ABC-123/pr-info
      Then the app-repo row has has_changes false
      And the app-repo row has stale_reason "branch has no commits against its base"
      And frshty emits "pr_info_stale_repo"

    Scenario: Regenerating PR prose needs pr_ready
      Given ABC-123 has status "in_review"
      When the operator posts to /api/tickets/ABC-123/pr-info/regenerate
      Then the response status is 400
      And the error is "Ticket is in_review, not pr_ready"

  Rule: The in_review handler tracks the PRs

    Scenario: All PRs merged moves the ticket to merged
      Given ABC-123 has status "in_review" and every PR is MERGED
      When the in_review handler runs
      Then frshty emits "ticket_merged"
      And ABC-123 has status "merged"
      And ABC-123 has merged_at and merged_comment_snapshot set

    Scenario Outline: A PR closed without merge parks the ticket
      Given ABC-123 has status "in_review" and a PR in state "<state>"
      When the in_review handler runs
      Then frshty emits "ticket_pr_closed_unmerged"
      And ABC-123 has status "pr_failed" with pr_failed_reason "pr_rejected"

      Examples:
        | state    |
        | CLOSED   |
        | DECLINED |
        | DELETED  |

    Scenario: A conflict after the base sync budget parks the ticket
      Given ABC-123 has status "in_review"
      And the app-repo PR is CONFLICTING
      And the own-PR engine spent 2 base sync attempts on it
      When the in_review handler runs
      Then frshty emits "ticket_conflict_failed"
      And ABC-123 has status "pr_failed" with pr_failed_reason "conflict_failed"

    Scenario: CI failing after the CI fix budget parks the ticket
      Given ABC-123 has status "in_review"
      And CI fails on the app-repo PR
      And the own-PR engine spent the CI fix budget on it
      When the in_review handler runs
      Then frshty emits "ticket_checks_failed"
      And ABC-123 records ci_fix_heads for each PR
      And ABC-123 has status "pr_failed" with pr_failed_reason "ci_failed"

    Scenario: A stalled CI run is polled again
      Given ABC-123 has status "in_review" and CI reports a stall
      When the in_review handler runs
      Then frshty emits "ticket_checks_stall_repolling"
      And ABC-123 has no checks_started_at and no ci_passed

    Scenario: A new head restarts the checks window
      Given ABC-123 has checks_heads for the app-repo PR at sha "aaa1111"
      And the app-repo PR head is now "bbb2222"
      When the in_review handler runs
      Then ABC-123 has checks_heads "bbb2222" for that PR
      And the old checks_started_at is cleared
      And the CI monitor of the same run sets checks_started_at to the current time

  Rule: The merge waits for every hold

    Scenario Outline: The automatic merge
      Given ABC-123 has status "in_review"
      And ci_passed is <ci>
      And pr.auto_merge is <auto_merge>
      And the scope gate state is "<scope>"
      When the in_review handler runs
      Then the merge <outcome>

      Examples:
        | ci    | auto_merge | scope    | outcome     |
        | true  | true       | pass     | runs        |
        | true  | true       | disabled | runs        |
        | false | true       | pass     | does not run |
        | true  | false      | pass     | does not run |
        | true  | true       | fail     | does not run |
        | true  | true       | pending  | does not run |

    Scenario Outline: Owed comments hold the merge
      Given the merge runs for ABC-123
      And <condition>
      Then frshty emits "ticket_merge_held_for_comments" with "<reason>"
      And no PR is merged

      Examples:
        | condition                                             | reason                          |
        | the own-PR engine has not read the PR comments yet    | comments not reconciled         |
        | the last comment read failed                          | comment read failed             |
        | 2 comment rows still owe work or a reply              | 2 comment(s) owed an answer     |
        | a reviewer wrote a new comment since the last poll    | 1 comment(s) owed an answer     |

    Scenario: merge_when_all_approved waits for every PR
      Given pr.merge_when_all_approved is true
      And ABC-123 has PRs in app-repo and api-repo
      And only the app-repo PR is approved by an account other than its author
      When the in_review handler runs
      Then frshty emits "ticket_merge_held_for_approval" with "api-repo"
      And no PR is merged

    Scenario: An approval by the author does not count
      Given the PR author approved their own PR
      When frshty checks the approval
      Then the PR counts as unapproved

    Scenario: A merge behind its base is flagged
      Given the platform refuses the merge with "branch is 3 commits behind"
      When the merge runs for ABC-123
      Then the PR has merge_behind_base true
      And frshty emits "ticket_merge_error"

    Scenario: A looping merge failure stops the merge for 2 hours
      Given the same "ticket_merge_error" repeated until the loop detector blocked it
      When the merge runs for ABC-123 within 2 hours
      Then frshty emits "ticket_merge_blocked"
      And no merge is attempted

  Rule: The operator can merge from the ticket page

    Scenario: A merge with owed comments needs force
      Given ABC-123 has status "in_review" with PRs
      And 1 comment is owed an answer
      When the operator posts {} to /api/tickets/ABC-123/merge
      Then the response status is 409
      And the body lists unresolved_comments

    Scenario: A forced merge records the override
      Given ABC-123 has status "in_review" with PRs
      And 1 comment is owed an answer
      When the operator posts {"force": true} to /api/tickets/ABC-123/merge
      Then frshty emits "ticket_merge_forced_with_comments_owed"
      And the PRs are merged

    Scenario Outline: The merge API needs an in_review ticket with PRs
      Given ABC-123 <condition>
      When the operator posts {} to /api/tickets/ABC-123/merge
      Then the response status is 400
      And the error is "<error>"

      Examples:
        | condition                        | error                           |
        | has status "pr_ready"            | ticket is pr_ready, not in_review |
        | has status "in_review" and no PRs | no PRs to merge                |

  Rule: A PR that frshty did not open holds the ticket

    Scenario: A foreign open PR for the ticket is held
      Given ABC-123 has status "reviewing"
      And an open PR "app-repo" 9 has "ABC-123" in its title and frshty did not open it
      When the ticket scan runs
      Then frshty emits "ticket_foreign_pr_held"
      And every task for ABC-123 is skipped with "held: ticket has open PR(s) frshty did not open: app-repo#9"

    Scenario: Closing the foreign PR releases the hold
      Given ABC-123 is held behind app-repo#9
      And app-repo#9 is now closed
      When the ticket scan runs
      Then frshty emits "ticket_foreign_pr_released"
      And ABC-123 has foreign_prs_released_at set

    Scenario: An approved, green foreign PR is merged
      Given pr.merge_when_all_approved is true
      And ABC-123 has status "pr_ready"
      And ABC-123 is held behind app-repo#9
      And app-repo#9 is approved by another account and its CI is passing
      When the ticket scan runs
      Then app-repo#9 is merged
      And ABC-123 has status "merged" with app-repo#9 as its PR

  Rule: A pr_failed ticket recovers when the PRs recover

    Scenario: A merged PR recovers the ticket to merged
      Given ABC-123 has status "pr_failed" and every PR is MERGED
      When the pr_failed handler runs
      Then frshty emits "ticket_pr_failed_recovered_merged"
      And ABC-123 has status "merged"

    Scenario: A reopened PR recovers the ticket to in_review
      Given ABC-123 has status "pr_failed" with pr_failed_reason "pr_rejected"
      And the PR is OPEN again
      When the pr_failed handler runs
      Then frshty emits "ticket_pr_failed_recovered_open"
      And ABC-123 has status "in_review" with conflict_resolution_attempts 0

    Scenario: A capped CI failure stays parked until the head moves
      Given ABC-123 has status "pr_failed" with pr_failed_reason "ci_failed"
      And the PR is OPEN with CI "failing" at the recorded head
      And the CI fix budget is spent
      When the pr_failed handler runs
      Then ABC-123 keeps status "pr_failed"

    Scenario: A restart of a pr_failed ticket
      Given ABC-123 has status "pr_failed" and tracks PRs
      When the operator posts to /api/tickets/ABC-123/restart
      Then ABC-123 has status "in_review"
      And ABC-123 has no pr_attempts, ci_fix_attempts or pr_failed_reason fields
