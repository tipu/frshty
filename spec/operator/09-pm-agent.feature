Feature: Advisory PM agent
  The PM agent reviews tickets and the product requirements document and records findings.
  It is advisory. Its findings never block the pipeline.
  Three checkpoints exist: pre_approval for one ticket, prd_update for one changed PRD section, and post_shipping for the whole PRD.
  Source: pm/runner.py, pm/prompts.py, pm/prd_prompts.py, core/tasks/pm.py, core/tasks/routes.py, core/runtime.py, features/ticket_states.py, prd/orchestrator.py, web/tickets.py

  Background:
    Given an instance with job key "alpha"

  Rule: The PM agent is on unless the operator turns it off

    Scenario Outline: A PM task with the agent off does nothing
      Given [pm_agent] enabled is false
      When the "<task>" task runs for ticket "ABC-123"
      Then the task returns skipped "pm disabled"

      Examples:
        | task                |
        | pm_pre_approval     |
        | pm_prd_update       |
        | pm_post_shipping    |
        | address_pm_findings |

    Scenario: The findings route is empty when the agent is off
      Given [pm_agent] enabled is false
      When the browser requests GET /api/tickets/ABC-123/pm-findings
      Then the response is {"reviews": []}

  Rule: A pending ticket gets one pre-approval review

    Scenario: A ticket that enters pending_approval enqueues the review
      Given ticket "ABC-123" has no pre_approval review
      When the dispatcher moves "ABC-123" to "pending_approval"
      Then a "pm_pre_approval" job is enqueued for "ABC-123"

    Scenario: A ticket that already has a review is not reviewed again
      Given ticket "ABC-123" has a pre_approval review
      When the dispatcher handles "ABC-123" in "pending_approval" again
      Then no "pm_pre_approval" job is enqueued

    Scenario: A failed review writes no row and is retried
      Given the model returns no valid review for "ABC-123"
      When the pm_pre_approval task runs
      Then no pm_review row is written
      And a "pm_review_failed" event is raised
      And the task returns skipped "pm review unavailable"

    Scenario Outline: The review compares the ticket to the active pool
      Given the model answers verdict "<verdict>" with <count> findings of category "<category>"
      When the pm_pre_approval task runs for "ABC-123"
      Then a pm_review row with checkpoint "pre_approval" and verdict "<verdict>" is written
      And a "pm_review_complete" event says "ABC-123 pre-approval: <verdict> (<count> findings)"

      Examples:
        | verdict | count | category         |
        | clean   | 0     | duplicate        |
        | flagged | 1     | duplicate        |
        | flagged | 2     | criteria_quality |
        | flagged | 1     | dependency_order |

    Scenario: The candidate pool leaves out done tickets and the ticket itself
      Given tickets "ABC-1" in "done", "ABC-2" in "in_review" and "ABC-123" in "pending_approval"
      When the pm_pre_approval task runs for "ABC-123"
      Then the prompt lists "ABC-2"
      And the prompt does not list "ABC-1" or "ABC-123"

    Scenario Outline: A review task needs a ticket
      Given <state>
      When the pm_pre_approval task runs
      Then the task fails with "<reason>"

      Examples:
        | state                         | reason            |
        | the job names no ticket       | ticket_key missing |
        | ticket "ABC-999" is not known | ticket not found   |

  Rule: Findings are written into the ticket worktree

    Scenario: A review with findings routes a write job
      Given the pre_approval review of "ABC-123" holds 2 findings
      When the pm_findings_written event is routed
      Then an "address_pm_findings" job is enqueued for "ABC-123"

    Scenario: The findings land in docs/pm-findings.md
      Given ticket "ABC-123" has a worktree
      And its latest pre_approval review holds 2 findings
      When the address_pm_findings task runs
      Then "docs/pm-findings.md" in the worktree starts with "# PM Pre-Approval Findings"
      And it holds "## Finding 1" and "## Finding 2" with severity and category
      And a "pm_findings_written_to_worktree" event is raised

    Scenario Outline: The findings writer skips what it cannot do
      Given <state>
      When the address_pm_findings task runs for "ABC-123"
      Then the task returns skipped "<reason>"

      Examples:
        | state                                       | reason                          |
        | the latest review holds no findings          | no findings                     |
        | the ticket has no worktree yet               | worktree not yet materialized   |

    Scenario: The ticket board shows the findings count
      Given the latest pre_approval review of "ABC-123" holds 3 findings
      When the browser requests the ticket list
      Then "ABC-123" carries pm_findings_count 3

  Rule: PRD changes and shipping are reviewed for cohesion

    Scenario: A changed PRD section is reviewed
      Given PRD section 4 changed
      And tickets "ABC-1" in "merged" and "ABC-2" in "planning" came from section 4
      When the pm_prd_update task runs for section 4
      Then the prompt lists "ABC-1" as shipped
      And the prompt does not list "ABC-2"
      And a pm_review row with checkpoint "prd_update" is written

    Scenario: A PRD update task needs a section id
      When the pm_prd_update task runs with no section_id
      Then the task fails with "section_id missing"

    Scenario Outline: Post-shipping review is scheduled when the PRD is enabled
      Given [prd] enabled is <prd>
      And [pm_agent] post_shipping_cadence is <cadence>
      When the recurring schedules are seeded
      Then <schedule>

      Examples:
        | prd   | cadence   | schedule                                                   |
        | true  | not set   | "pm_post_shipping" runs one week after seeding             |
        | true  | "daily"   | "pm_post_shipping" runs one day after seeding              |
        | false | not set   | no "pm_post_shipping" schedule exists for the instance     |

    Scenario: Post-shipping review needs a PRD and sections
      Given the instance has no PRD
      When the pm_post_shipping task runs
      Then the task returns skipped "no PRD or no shipped tickets"

    Scenario: Post-shipping review reads the shipped PRD tickets
      Given the PRD has 2 live sections
      And PRD ticket "ABC-5" is "validation"
      When the pm_post_shipping task runs
      Then a pm_review row with checkpoint "post_shipping" is written
      And a "pm_post_shipping_complete" event is raised
