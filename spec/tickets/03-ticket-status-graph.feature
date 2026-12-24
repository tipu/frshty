Feature: Ticket statuses and legal transitions
  Every ticket status change goes through one transition table.
  An illegal move is refused and recorded. Every applied move is recorded in ticket_transitions.
  Source: core/ticket_status.py, core/state.py, features/tickets.py, features/ticket_states.py

  Rule: The transition table names every legal edge

    Scenario Outline: A legal move is applied
      Given a ticket with status "<from>"
      When frshty moves the ticket to "<to>"
      Then the ticket has status "<to>"

      Examples:
        | from             | to          |
        | pending_approval | new         |
        | new              | planning    |
        | new              | researching |
        | new              | epic        |
        | planning         | reviewing   |
        | reviewing        | testing     |
        | reviewing        | planning    |
        | testing          | proving     |
        | testing          | tests_failed|
        | tests_failed     | testing     |
        | proving          | pr_ready    |
        | pr_ready         | in_review   |
        | pr_ready         | pr_failed   |
        | in_review        | merged      |
        | in_review        | pr_failed   |
        | merged           | validation  |
        | merged           | new         |
        | validation       | done        |
        | pr_failed        | in_review   |
        | done             | new         |
        | ignored          | new         |

    Scenario Outline: An illegal move is refused
      Given a ticket with status "<from>"
      When frshty moves the ticket to "<to>"
      Then the move fails with "Illegal transition: <from> -> <to>"
      And ticket_transitions records the attempt with rejected 1

      Examples:
        | from      | to        |
        | new       | testing   |
        | planning  | pr_ready  |
        | in_review | new       |
        | epic      | planning  |
        | ignored   | planning  |
        | merged    | in_review |

    Scenario Outline: Every status may move to done
      Given a ticket with status "<from>"
      When frshty moves the ticket to "done"
      Then the ticket has status "done"

      Examples:
        | from      |
        | epic      |
        | planning  |
        | in_review |
        | blocked   |

    Scenario: A move to the same status is a no-op
      Given a ticket with status "testing"
      When frshty moves the ticket to "testing"
      Then no row is added to ticket_transitions

  Rule: A blocked ticket resumes only where it was parked

    Scenario: Blocking records the stage it came from
      Given a ticket with status "testing"
      When frshty moves the ticket to "blocked"
      Then the ticket has blocked_from "testing"

    Scenario Outline: The exits from blocked depend on the parked stage
      Given a ticket with status "blocked" and blocked_from "<parked>"
      When <actor> moves the ticket to "<to>"
      Then the move is <result>

      Examples:
        | parked    | actor        | to        | result  |
        | testing   | frshty       | testing   | applied |
        | testing   | frshty       | new       | applied |
        | testing   | frshty       | reviewing | refused |
        | testing   | frshty       | pr_ready  | refused |
        | testing   | the operator | pr_ready  | applied |
        | proving   | the operator | pr_ready  | applied |
        | planning  | the operator | pr_ready  | refused |

    Scenario: A blocked ticket without a recorded stage reads its last transition
      Given a ticket with status "blocked" and no blocked_from field
      And ticket_transitions records a move from "proving" to "blocked"
      When frshty moves the ticket to "proving"
      Then the ticket has status "proving"

    Scenario: A blocked ticket with no history may only go to new
      Given a ticket with status "blocked" and no recorded stage at all
      When frshty moves the ticket to "testing"
      Then the move fails with "blocked from nowhere recorded"

    Scenario: Leaving blocked clears blocked_from
      Given a ticket with status "blocked" and blocked_from "reviewing"
      When frshty moves the ticket to "reviewing"
      Then the ticket has no blocked_from field

  Rule: Ticket rows keep their invariants

    Scenario: A merged ticket needs merged_external_status
      Given a ticket with status "in_review" and no merged_external_status
      When a write sets the status to "merged" without merged_external_status
      Then the write fails with "status=merged requires merged_external_status"

    Scenario: A status outside the scheduled-PR owners drops pr_scheduled_at
      Given a ticket with pr_scheduled_at set
      When a write sets the status to "in_review"
      Then the stored ticket has no pr_scheduled_at

    Scenario: A transition records the changed co-fields
      Given a ticket with status "in_review" and ci_fix_attempts 2
      When frshty moves the ticket to "pr_failed" with ci_fix_attempts 0
      Then the ticket_transitions row has co_field_diff ci_fix_attempts from 2 to 0

  Rule: A task success takes one edge from the success table

    Scenario Outline: The success edge of a task
      Given a ticket in a state where "<task>" may run
      When "<task>" succeeds with <artifacts>
      Then the ticket moves to "<target>"

      Examples:
        | task                   | artifacts            | target    |
        | start_planning         | no artifacts         | reviewing |
        | enter_testing          | no artifacts         | testing   |
        | enter_proving          | has_proof_md true    | proving   |
        | enter_proving          | has_proof_md false   | pr_ready  |
        | mark_ready             | no artifacts         | pr_ready  |
        | do_research            | no artifacts         | done      |
        | validate_merged_ticket | no artifacts         | done      |

    Scenario Outline: The scope fix edge reads the status at success
      Given a ticket with status "<status>"
      When "fix_scope_findings" succeeds
      Then the ticket <outcome>

      Examples:
        | status    | outcome                  |
        | pr_ready  | moves to "proving"       |
        | proving   | stays at "proving"       |
        | in_review | stays at "in_review"     |

  Rule: A scan never overwrites a move made by another actor

    Scenario: A stale scan snapshot is dropped
      Given the scan loaded ABC-123 at status "new"
      And a worker moved ABC-123 to "planning" during the scan
      When the scan writes its snapshot with status "new"
      Then ABC-123 keeps status "planning"
      And frshty emits "ticket_scan_write_dropped"

    Scenario: A snapshot that follows the stored status is written
      Given the scan loaded ABC-123 at status "pr_ready"
      And a handler saved ABC-123 at status "in_review" during the scan
      When the scan writes its snapshot with status "merged"
      Then ABC-123 has status "merged"

  Rule: Bounded loops stop at their budget

    Scenario Outline: A cycle budget
      Given the cycle "<cycle>"
      Then its budget is <budget> passes
      And its exit status is "<exit>"

      Examples:
        | cycle                | budget | exit         |
        | scope_fix            | 2      | none         |
        | base_sync            | 2      | none         |
        | pr_autofix           | 3      | none         |
        | automated_review_fix | 3      | none         |
        | test_fix             | 3      | tests_failed |
        | dirty_review         | 2      | none         |

    Scenario: A converged loop stops before its budget
      Given the cycle "test_fix" has spent 1 pass
      When the loop reports converged
      Then the exit reason is "converged"
