Feature: Ticket discovery from Jira, Linear and the PRD
  frshty polls the configured ticket system on every scan.
  Each ticket it returns gets a row in the tickets table, a slug, a branch, a worktree per repo and a docs folder.
  Container issues, already merged work and unclassified work take short paths instead of the pipeline.
  Source: features/ticket_systems.py, features/tickets.py, features/ticket_states.py, core/ticket_status.py

  Rule: The job config selects the ticket system

    Scenario Outline: The ticket system follows job.ticket_system
      Given the job config sets ticket_system to "<system>"
      When frshty builds the ticket system
      Then it uses <client>

      Examples:
        | system | client                    |
        | jira   | the Jira client           |
        | linear | the Linear client         |
        | prd    | the PRD ticket list       |
        | other  | no client and fetches nothing |

    Scenario: A scan with no assigned tickets changes nothing
      Given the ticket system returns an empty list
      When the ticket scan runs
      Then no ticket row is written
      And the sweep of unassigned tickets does not run

  Rule: Jira returns only tickets it can read for this user

    Scenario Outline: Jira returns no tickets without its settings
      Given the Jira config lacks <setting>
      When frshty fetches Jira tickets
      Then the result is an empty list

      Examples:
        | setting                     |
        | base_url                    |
        | the user from user_env      |
        | the token from token_env    |
        | both board_id and jql       |

    Scenario: A board query keeps only the configured assignee
      Given the Jira config sets board_id and user_account_id
      And the board holds ABC-123 assigned to that account and ABC-124 assigned to another account
      When frshty fetches Jira tickets
      Then the result holds ABC-123 only

    Scenario: A Jira ticket carries its links, parent, subtasks and estimate
      Given Jira returns ABC-123 with an issue link, a parent, a subtask and timeoriginalestimate 7200
      When frshty fetches Jira tickets
      Then ABC-123 lists the link under related with its relation name
      And ABC-123 carries the parent key and summary
      And ABC-123 lists the subtask
      And ABC-123 has estimate_seconds 7200
      And ABC-123 has the url "<base>/browse/ABC-123"

    Scenario: A Jira description in Atlassian document format becomes text
      Given a Jira description holds a paragraph, a bullet list and a code block
      When frshty converts the description
      Then each paragraph ends with a blank line
      And each bullet item starts with "- "
      And the code block is wrapped in a fenced block

    Scenario: A Jira answer that is not 200 yields no tickets
      Given the Jira search answers with status 500
      When frshty fetches Jira tickets
      Then the result is an empty list

  Rule: Linear returns the assignee's tickets in the configured states

    Scenario: Linear needs a token and an assignee email
      Given the Linear config has a token and no assignee_email
      When frshty fetches Linear tickets
      Then the result is an empty list

    Scenario: Linear uses the default state list
      Given the Linear config sets no states
      When frshty fetches Linear tickets
      Then the query asks for states "In Progress" and "Prioritized"
      And the query asks for the first 20 issues ordered by updatedAt

  Rule: The PRD ticket system lists local PRD tickets

    Scenario Outline: The PRD list skips finished PRD tickets
      Given a ticket with source "prd" and status "<status>"
      When frshty fetches PRD tickets
      Then the ticket is <listed>

      Examples:
        | status   | listed     |
        | new      | listed     |
        | planning | listed     |
        | done     | not listed |
        | obsolete | not listed |

  Rule: A new ticket gets a worktree and a docs folder

    Background:
      Given an instance with the repo app-repo
      And the ticket system returns ABC-123 with summary "Add export button"

    Scenario: First sighting sets up the ticket
      When the ticket scan runs
      Then frshty emits "ticket_found" for ABC-123
      And ABC-123 has a slug that starts with "ABC-123"
      And a worktree for app-repo exists on the ticket branch
      And docs/ticket.md holds the key, the summary, the status and the description
      And docs/comments.md and docs/referenced-tickets.md are written
      And frshty emits "ticket_worktree_created"
      And ABC-123 has discovered_at set

    Scenario: A branch prefix adds the work kind to the branch name
      Given workspace.branch_prefix is "team"
      When frshty names the branch for ABC-123
      Then the branch is "team/bugfix/<slug>" or "team/feature/<slug>"

    Scenario: A parent or project becomes docs/epic.md
      Given ABC-123 has a parent ABC-100
      When the ticket scan runs
      Then docs/epic.md starts with "# Parent: ABC-100"

    Scenario: No worktree can be created
      Given git cannot create a worktree in any repo
      When the ticket scan runs
      Then ABC-123 stays at "new"
      And ABC-123 has setup_failed_at set
      And frshty emits "ticket_worktree_error" with "staying at new"

    Scenario: An instance without repos only records tickets
      Given the instance config lists no repos
      When the ticket scan runs
      Then frshty emits "ticket_found" for ABC-123
      And ABC-123 has a slug and a branch
      And no worktree is created
      And no pipeline task is queued

    Scenario: A ticket with a running job is skipped this scan
      Given ABC-123 has a running job
      When the ticket scan runs
      Then ABC-123 is not dispatched

    Scenario: An ignored ticket is never dispatched
      Given ABC-123 has status "ignored"
      When the ticket scan runs
      Then ABC-123 keeps status "ignored"

  Rule: Container issues are tracked but never worked

    Scenario: A Jira epic is parked
      Given the ticket system returns ABC-100 with issue_type "Epic"
      When the ticket scan runs
      Then ABC-100 has status "epic"
      And frshty emits "epic_found" once
      And no planning task is queued for ABC-100

  Rule: Work that already merged skips setup

    Scenario: A merged PR found at first sighting moves the ticket to merged
      Given the platform finds a merged PR for ABC-123
      And no person moved ABC-123 to an active state after that merge
      When the ticket scan runs
      Then ABC-123 has status "merged"
      And ABC-123 tracks that PR
      And frshty emits "ticket_already_merged"

    Scenario: A human reopen after the merge makes the ticket fresh
      Given the platform finds a merged PR for ABC-123
      And Stest Dremand moved ABC-123 to "In Progress" after that merge
      When the ticket scan runs
      Then frshty emits "merged_pr_guard_skipped_reopen"
      And ABC-123 goes through setup

    Scenario Outline: A move into a post-PR state is not a reopen
      Given the platform finds a merged PR for ABC-123
      And a person moved ABC-123 to "<state>" after that merge
      When the ticket scan runs
      Then ABC-123 has status "merged"

      Examples:
        | state             |
        | QA                |
        | In Review         |
        | Ready for Release |
        | Done              |
        | Released          |

  Rule: Each ticket is classified once by work type

    Scenario Outline: The work type routes the ticket
      Given ABC-123 is set up and classified as "<work_type>"
      When the ticket scan runs
      Then <outcome>

      Examples:
        | work_type | outcome                                    |
        | code      | start_planning is queued                   |
        | research  | do_research is queued                      |
        | unknown   | no pipeline task is queued                 |

    Scenario: An unclear classifier answer is unknown
      Given the classifier answers "maybe"
      When frshty classifies ABC-123
      Then ABC-123 has work_type "unknown"
      And frshty emits "ticket_classified"

    Scenario: A PRD ticket is always code
      Given ABC-123 has source "prd"
      When frshty classifies ABC-123
      Then ABC-123 has work_type "code" without a model call

    Scenario: A research ticket writes docs/research.md and ends done
      Given ABC-123 has work_type "research" and status "new"
      When do_research runs
      Then ABC-123 has status "researching" during the run
      And docs/research.md is written
      And ABC-123 has status "done"

    Scenario: A research run that changes nothing fails
      Given docs/research.md exists
      When do_research runs and leaves docs/research.md unchanged
      Then the task fails with "research: docs/research.md unchanged by this run"

  Rule: The upstream status can place a ticket mid-pipeline

    Scenario: A status_map entry places a ticket without a slug
      Given the Jira status_map maps "Code Review" to "in_review"
      And ABC-123 has no slug and Jira status "Code Review"
      When the ticket scan runs
      Then ABC-123 has status "in_review"
      And ABC-123 tracks its open PRs

    Scenario: An invalid status_map value counts as unmapped
      Given the Jira status_map maps "Code Review" to "reviewed"
      When frshty resolves the status "Code Review"
      Then the status is unmapped
      And frshty emits "invalid_status_map_entry" once
