Feature: Consensus planning and implementation
  start_planning moves a ticket into planning under the repo gate.
  Three planners write a plan from one identical prompt. One synthesis writes docs/technical-plan.md and implements it.
  A change manifest grounded in the real diff ends the stage.
  Source: core/consensus_plan.py, core/tasks/tickets.py, features/tickets.py, features/acceptance.py, features/ticket_states.py

  Background:
    Given ABC-123 has status "new" and a worktree for app-repo

  Rule: Only one ticket per instance holds the repo gate

    Scenario Outline: The gate statuses depend on auto_merge
      Given pr.auto_merge is <auto_merge>
      And ABC-124 has status "<status>"
      When start_planning runs for ABC-123
      Then the job is <outcome>

      Examples:
        | auto_merge | status    | outcome                             |
        | false      | planning  | skipped with "repo busy with ABC-124" |
        | false      | proving   | skipped with "repo busy with ABC-124" |
        | false      | in_review | run                                 |
        | true       | in_review | skipped with "repo busy with ABC-124" |
        | true       | pr_ready  | skipped with "repo busy with ABC-124" |

    Scenario: The ticket that entered the gate first holds it
      Given ABC-124 entered "planning" before ABC-125 entered "reviewing"
      When frshty asks who holds the repo gate
      Then ABC-124 holds the gate
      And the gate is clear for ABC-124 only

    Scenario: Two tickets that entered together are ordered by key
      Given ABC-124 and ABC-125 entered the gate statuses at the same time
      When frshty asks who holds the repo gate
      Then ABC-124 holds the gate

    Scenario Outline: A ticket that cannot drain never holds the gate
      Given ABC-124 has status "planning" and <condition>
      When start_planning runs for ABC-123
      Then the job runs

      Examples:
        | condition                                   |
        | an open PR that frshty did not open         |
        | issue_type "Epic"                           |

  Rule: A stage is queued only when it may run

    Scenario: A dependency on an unfinished ticket holds planning
      Given ABC-123 has blocked_by ["ABC-100"] ranked 1 hour ago
      And ABC-100 has status "testing"
      When frshty queues start_planning for ABC-123
      Then no job is queued

    Scenario: A stale dependency is cleared after 24 hours
      Given ABC-123 has blocked_by ["ABC-100"] ranked 25 hours ago
      When frshty queues start_planning for ABC-123
      Then ABC-123 has an empty blocked_by
      And frshty emits "blocked_by_auto_cleared"
      And start_planning is queued

    Scenario: The LLM budget guard holds every model-backed stage
      Given the LLM budget guard is on
      When frshty queues start_planning for ABC-123
      Then no job is queued

    Scenario: Five failures in two hours stop the stage
      Given start_planning failed 5 times in a row for ABC-123 within 2 hours
      When frshty queues start_planning for ABC-123
      Then no job is queued

    Scenario: An old failure does not count
      Given start_planning failed 5 times for ABC-123 more than 2 hours ago
      When frshty queues start_planning for ABC-123
      Then start_planning is queued

  Rule: Planning enriches acceptance criteria before the plan

    Scenario: A free-text description becomes structured criteria
      Given ABC-123 has a description and no acceptance_criteria_json
      When start_planning runs
      Then ABC-123 has acceptance_criteria_json with criteria and the source text
      And frshty emits "ticket_acceptance_enriched"

    Scenario Outline: Enrichment is skipped
      Given ABC-123 <condition>
      When start_planning runs
      Then acceptance_criteria_json is unchanged

      Examples:
        | condition                              |
        | has source "prd"                       |
        | already has structured criteria        |
        | has an empty description               |

  Rule: Planning needs a planner quorum

    Scenario Outline: The fan-out result decides the plan
      Given the planners claude, codex and agy run the plan prompt
      And the valid plans come from <valid>
      When the consensus plan runs
      Then <outcome>

      Examples:
        | valid               | outcome                                                         |
        | claude, codex, agy  | synthesis runs on 3 plans                                        |
        | codex, agy          | synthesis runs on 2 plans                                        |
        | claude              | frshty emits "ctp_quorum_degraded" and synthesis runs on 1 plan  |
        | codex               | the plan fails with "consensus quorum not met and claude plan invalid" |
        | nobody              | the plan fails with "consensus quorum not met and claude plan invalid" |

    Scenario: A ticket without a worktree cannot be planned
      Given ABC-123 has no worktree in any repo
      When the consensus plan runs
      Then the plan fails with "no repo worktrees found to plan against"

    Scenario: A short technical plan fails the synthesis
      Given the synthesis writes docs/technical-plan.md with fewer than 400 characters
      When the consensus plan runs
      Then the plan fails with "synthesis/implementation did not produce docs/technical-plan.md"

    Scenario: An implementation without a diff fails
      Given the synthesis changes no file in any worktree
      When the consensus plan runs
      Then the plan fails with "implementation produced no diff in any repo"

  Rule: The change manifest is required, the explainer is not

    Scenario: The manifest step retries once
      Given the first manifest step writes no docs/change-manifest.md
      And the second manifest step writes it
      When the consensus plan runs
      Then frshty emits "ctp_manifest_retry"
      And the plan succeeds

    Scenario: A missing manifest fails the plan
      Given both manifest steps write no docs/change-manifest.md
      When the consensus plan runs
      Then the plan fails with "manifest step did not produce docs/change-manifest.md"

    Scenario: A missing explainer does not fail the plan
      Given the explainer step writes no docs/change-explainer.html
      When the consensus plan runs
      Then frshty emits "ctp_explainer_missing"
      And the plan succeeds

    Scenario: A successful plan moves the ticket to reviewing
      Given the consensus plan succeeds
      When start_planning finishes
      Then docs/change-manifest.md exists
      And ABC-123 has status "reviewing"

    Scenario: The postcondition holds the stage to the manifest
      Given start_planning returns ok without docs/change-manifest.md
      When the task framework checks the postconditions
      Then the job fails with "postcondition: docs/change-manifest.md missing"
      And ABC-123 moves to "blocked"

  Rule: Existing plan documents shorten the stage

    Scenario: An existing technical plan skips the consensus plan
      Given docs/technical-plan.md exists
      When start_planning runs
      Then frshty emits "ticket_planning_skipped_ctp"

    Scenario: A missing manifest is rebuilt from the plan
      Given docs/technical-plan.md exists and docs/change-manifest.md is missing
      When start_planning runs
      Then frshty emits "ticket_planning_recovery"
      And an agent writes docs/change-manifest.md from the plan

  Rule: Planning starts from the current base

    Scenario: The worktree takes the latest base before planning
      Given origin/main moved since the worktree was created
      And the worktree holds 2 commits of its own
      When start_planning runs
      Then frshty merges main into the worktree
      And frshty emits "ticket_worktree_rebased" with 2 commits kept

    Scenario: A failed base merge keeps the worktree commits
      Given the merge of main into the worktree conflicts
      When start_planning runs
      Then frshty emits "ticket_worktree_rebase_failed"
      And the worktree commits stay intact
