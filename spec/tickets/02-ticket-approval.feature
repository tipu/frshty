Feature: Ticket approval gate
  The [ticket_approval] section can hold a new ticket in pending_approval until the operator acts.
  An approved ticket returns to new and enters the pipeline. A rejected ticket ends done.
  Source: features/ticket_states.py, features/tickets.py, core/ticket_status.py, web/tickets.py

  Rule: The config decides which sources need approval

    Scenario Outline: Approval is required per source
      Given ticket_approval.required is <required>
      And ticket_approval.sources is <sources>
      And the ticket source is "<source>"
      When frshty decides whether approval is required
      Then approval is <result>

      Examples:
        | required | sources         | source | result       |
        | false    | not set         | jira   | not required |
        | true     | not set         | jira   | required     |
        | true     | not set         | linear | required     |
        | true     | ["prd"]         | jira   | not required |
        | true     | ["prd"]         | prd    | required     |

    Scenario: The source defaults to manual
      Given the job config sets no ticket_system
      When frshty records the source of a new ticket
      Then the source is "manual"

  Rule: A ticket that needs approval waits in pending_approval

    Background:
      Given ticket_approval.required is true
      And the ticket system returns ABC-123

    Scenario: A new ticket lands in pending_approval
      When the ticket scan runs
      Then ABC-123 has status "pending_approval"
      And ABC-123 has approval_status "pending"
      And ABC-123 keeps the summary and the description
      And frshty emits "ticket_pending_approval"

    Scenario: The PM pre-approval review runs once
      Given pm_agent is enabled
      And no pre_approval PM review exists for ABC-123
      When the ticket scan runs twice
      Then pm_pre_approval is queued for ABC-123
      And no second pm_pre_approval runs after a review row exists

    Scenario: A pending ticket is not dispatched
      Given ABC-123 has status "pending_approval"
      When the ticket scan runs
      Then no pipeline task is queued for ABC-123

    Scenario Outline: A decided ticket does not return to pending_approval
      Given ABC-123 has approval_status "<decision>"
      When frshty reads the approval edge
      Then the edge is empty

      Examples:
        | decision |
        | approved |
        | rejected |

  Rule: The operator approves or rejects through the API

    Scenario: Approve moves the ticket to new
      Given ABC-123 has status "pending_approval" and source "jira"
      When the operator posts to /api/tickets/ABC-123/approve
      Then the response is {"status": "new", "approval_status": "approved", "setup_enqueued": false}
      And ABC-123 has status "new"
      And frshty emits "ticket_approved"

    Scenario: Approving a PRD ticket queues its setup
      Given ABC-123 has status "pending_approval" and source "prd"
      When the operator posts to /api/tickets/ABC-123/approve
      Then setup_prd_ticket is queued for ABC-123
      And the response has setup_enqueued true

    Scenario: Reject closes the ticket
      Given ABC-123 has status "pending_approval"
      When the operator posts to /api/tickets/ABC-123/reject
      Then the response is {"status": "done", "approval_status": "rejected"}
      And ABC-123 has obsolete_at and done_at set
      And frshty emits "ticket_rejected"

    Scenario Outline: Approve and reject need pending_approval
      Given ABC-123 has status "planning"
      When the operator posts to /api/tickets/ABC-123/<action>
      Then the response status is 400
      And the error is "cannot <action> from status planning"

      Examples:
        | action  |
        | approve |
        | reject  |

    Scenario: An unknown ticket is not found
      When the operator posts to /api/tickets/ABC-999/approve
      Then the response status is 404

  Rule: An approved PRD ticket is materialized once

    Scenario: setup_prd_ticket builds the worktree and queues planning
      Given ABC-123 has source "prd", approval_status "approved" and no slug
      And no other ticket holds the repo gate
      When setup_prd_ticket runs
      Then ABC-123 has a slug and a branch
      And docs/ticket.md exists
      And address_pm_findings and start_planning are queued

    Scenario Outline: setup_prd_ticket skips when it has nothing to do
      Given ABC-123 <condition>
      When setup_prd_ticket runs
      Then the job is skipped with "<reason>"

      Examples:
        | condition                         | reason                      |
        | has source "jira"                 | not a PRD-source ticket     |
        | has approval_status "pending"     | ticket not approved         |
        | already has a slug                | ticket already materialized |
