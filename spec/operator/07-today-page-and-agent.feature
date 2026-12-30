Feature: The /today page and the today agent
  /today lists the day in priority order with one action per row.
  The rows come from the attention buckets of manager.staleness.
  The today agent declares the focus of the day as up to 3 goals. The pipeline does the moving.
  Blocked jobs that need an answer wait on /today until the operator answers them.
  Source: web/today.py, core/tasks/autonomy.py, manager/planner.py, manager/staleness.py, core/runtime.py, web/pages.py, tests/api/test_today_routes.py, tests/features/test_today_agent.py

  Background:
    Given an instance with job key "alpha"

  Rule: The today agent is scheduled once a day

    Scenario Outline: The cadence sets the hour of the tick
      Given [today_agent] enabled is true
      And [today_agent] cadence is <cadence>
      When the recurring schedules are seeded
      Then "today_agent_tick" is scheduled at <hour>:00 local time

      Examples:
        | cadence           | hour |
        | not set           | 8    |
        | "daily_6_local"   | 6    |
        | "daily_x_local"   | 8    |

    Scenario: A disabled today agent has no schedule
      Given [today_agent] enabled is not set
      When the recurring schedules are seeded
      Then no "today_agent_tick" schedule exists for the instance

    Scenario: A disabled today agent tick does nothing
      Given [today_agent] enabled is not set
      When the today_agent_tick task runs
      Then the result status is "ok"
      And the result artifact "skipped" is "today_agent disabled"

  Rule: The tick builds one plan per UTC day and prunes reached goals

    Scenario: A missing plan is built
      Given the "today_agent" state holds no plan
      When the today_agent_tick task runs
      Then a plan is built for the current UTC date
      And a "today_plan_built" event lists each goal as its ticket key, an arrow and its target state, such as "ABC-123→merged"

    Scenario: A plan from an older date is rebuilt and the skip list is cleared
      Given the plan date is yesterday in UTC
      And the skip list holds "ABC-123"
      When the today_agent_tick task runs
      Then a new plan is built
      And the skip list is empty

    Scenario: A paused agent does not rebuild an old plan
      Given the plan date is yesterday in UTC
      And the agent is paused
      When the today_agent_tick task runs
      Then the old plan is kept

    Scenario Outline: A goal leaves the active list when its ticket arrives
      Given a goal for "ABC-123" with target state "<target>"
      And ticket "ABC-123" has status "<status>"
      When the today_agent_tick task runs
      Then the goal is <where>

      Examples:
        | target    | status     | where     |
        | in_review | in_review  | completed |
        | pr_ready  | merged     | completed |
        | pr_ready  | validation | completed |
        | pr_ready  | done       | completed |
        | merged    | in_review  | active    |

    Scenario: A planner crash fails the tick
      Given the planner raises an error
      When the today_agent_tick task runs
      Then the task fails with a reason that starts with "planner:"
      And a "today_planner_error" event is raised

  Rule: The planner ranks buckets in a fixed order and picks 3 goals

    Scenario: The bucket order decides the ranking
      Given the buckets hold "ABC-1" in pickup_new and "ABC-2" in merge_ready
      When the plan is built without the model
      Then "ABC-2" ranks before "ABC-1"

    Scenario Outline: Each bucket maps to a target state
      Given ticket "ABC-123" is in bucket "<bucket>"
      When the plan is built without the model
      Then the goal for "ABC-123" has target state "<target>"

      Examples:
        | bucket                  | target    |
        | merge_ready             | merged    |
        | ready_to_submit         | in_review |
        | pr_comments_needs_reply | merged    |
        | pr_failed_tickets       | merged    |
        | in_review_no_ci         | merged    |
        | pending_approvals_stuck | new       |
        | stale_own_prs           | merged    |
        | regressions_recent      | merged    |
        | stale_unattended        | in_review |
        | pickup_new              | pr_ready  |

    Scenario: A ticket touched in the last day goes first inside its bucket
      Given bucket pickup_new holds "ABC-1" then "ABC-2"
      And ticket "ABC-2" had activity 3 hours ago
      When the plan is built without the model
      Then "ABC-2" ranks before "ABC-1"
      And the goal for "ABC-2" has continuity true

    Scenario: A ticket in two buckets is kept once in the higher bucket
      Given "ABC-1" is in merge_ready and in pickup_new
      When the plan is built
      Then "ABC-1" appears once with source bucket "merge_ready"

    Scenario: The model picks up to 3 goals from the top 12
      Given 15 ranked candidates
      When the plan is built with the model
      Then the model sees the first 12 candidates and PRIORITIES.md
      And the plan holds at most 3 goals

    Scenario: A model answer that names no known ticket falls back to the ranking
      Given the model answers goals for "XYZ-999" only
      When the plan is built with the model
      Then the plan holds the first 3 ranked candidates

  Rule: The operator steers the plan

    Scenario Outline: A steer action
      When the browser posts action "<action>" to /api/today/steer
      Then <result>

      Examples:
        | action  | result                                              |
        | pause   | the agent is paused                                 |
        | resume  | the agent is not paused                             |
        | replan  | a new plan is built and the agent is not paused     |
        | dance   | the response status is 400 with "unknown action: dance" |

    Scenario: Skip needs a ticket key
      When the browser posts action "skip" with no ticket_key to /api/today/steer
      Then the response status is 400

    Scenario: A skipped ticket leaves the plan view
      Given the plan holds goals for "ABC-1" and "ABC-2"
      When the browser posts action "skip" with ticket_key "ABC-1" and reason "waiting on design" to /api/today/steer
      And the browser requests GET /api/today/plan
      Then the goals hold only "ABC-2"
      And skipped_keys holds "ABC-1"

    Scenario: A goal reads as completed when its ticket is at the target state
      Given the plan holds a goal for "ABC-1" with target state "in_review"
      And ticket "ABC-1" has status "in_review"
      When the browser requests GET /api/today/plan
      Then the goal has current_state "in_review" and completed true

  Rule: A blocked job waits for the answer of the operator

    Scenario: Blocked jobs are listed as questions
      Given a job of "alpha" in status "blocked" with reason "Which repo?" and kind "ambiguity_blocking"
      When the browser requests GET /api/today/questions
      Then the question holds the job id, the task, "Which repo?", kind "ambiguity_blocking" and expected_input "text"

    Scenario Outline: The answer route checks the job
      Given <state>
      When the browser posts <body> to /api/today/answer
      Then the response status is <status>

      Examples:
        | state                          | body                         | status |
        | job 7 is blocked               | no job_id                    | 400    |
        | no job 99 exists               | job_id 99                    | 404    |
        | job 7 is running               | job_id 7                     | 409    |

    Scenario: An answer re-enqueues the task with the answer
      Given job 7 is blocked with a deferred payload
      When the browser posts job_id 7 and answer "use the api repo" to /api/today/answer
      Then job 7 has status "answered" and its response records the answer as "<redacted>"
      And a new job of the same task is queued with "_resume_from_job" 7 and "_answer" "use the api repo"
      And a "today_answered" event is raised

  Rule: The loops route returns every bucket and the snoozes

    Scenario: The loops route returns buckets, counts and snoozes
      When the browser requests GET /api/today/loops
      Then the response holds loops, counts, snoozed, policy_stale and manager_latest

    Scenario: live=1 bypasses the caches
      When the browser requests GET /api/today/loops?live=1
      Then the merge_ready, peer_pr_reviews and billcom_invoice_due buckets are fetched live

    Scenario: A crashed aggregation is a 500
      Given a bucket aggregator raises an error
      When the browser requests GET /api/today/loops
      Then the response status is 500
      And a "today_loops_aggregate_failed" event is raised

    Scenario: The policy is stale when PRIORITIES.md changed after the last digest
      Given the last digest recorded a priorities hash
      And PRIORITIES.md now has a different hash
      When the browser requests GET /api/today/loops
      Then policy_stale is true

  Rule: The operator snoozes one row

    Scenario Outline: A snooze needs a known loop type and an entity
      When the browser posts loop_type "<loop>" and entity_id "<entity>" to /api/today/snoozes
      Then the response status is <status>

      Examples:
        | loop                 | entity    | status |
        | merge_ready          | ABC-123   | 200    |
        | timesheet_underfilled | 2026-12-23 | 200   |
        | made_up_loop         | ABC-123   | 400    |
        | merge_ready          |           | 400    |

    Scenario Outline: A snooze is active until its end
      Given a snooze for "merge_ready" and "ABC-123" with snooze_until <until>
      When the browser requests GET /api/today/loops
      Then the snooze <listed>

      Examples:
        | until                      | listed         |
        | null                       | is listed      |
        | one hour from now          | is listed      |
        | one hour ago               | is not listed  |

    Scenario: A snooze is removed
      Given a snooze for "merge_ready" and "ABC-123"
      When the browser sends DELETE /api/today/snoozes/merge_ready/ABC-123
      Then the response is status "removed"

  Rule: A row launches an embedded Claude session

    Scenario Outline: Only launchable loops launch
      When the browser posts loop_type "<loop>" and ticket_key "ABC-123" to /api/today/launch
      Then the response status is <status>

      Examples:
        | loop                    | status |
        | merge_ready             | 200    |
        | pr_comments_needs_reply | 200    |
        | peer_pr_reviews         | 200    |
        | timesheet_underfilled   | 400    |
        | billcom_invoice_due     | 400    |

    Scenario: A launch needs a ticket or a repo
      When the browser posts loop_type "merge_ready" with no ticket_key and no repo to /api/today/launch
      Then the response status is 400
      And the error is "ticket_key or repo required"

    Scenario: The first launch seeds the session with context
      Given no launch exists for "merge_ready" and "ABC-123"
      When the browser posts loop_type "merge_ready" and ticket_key "ABC-123" to /api/today/launch
      Then the launch key is "today-merge_ready-ABC-123"
      And the session id is a stable UUID of "alpha|merge_ready|ABC-123"
      And Claude starts with a "Merge check" context
      And the response status is "launched"
      And a work item links the run

    Scenario: A running session is reused
      Given the session "today-merge_ready-ABC-123" is alive with an agent running
      When the browser posts the same launch again
      Then the response status is "running"
      And no new Claude starts

    Scenario: A launch with no working directory is refused
      Given the instance has no repos and no workspace root
      When the browser posts loop_type "stale_own_prs" and repo "api" and pr_id 5 to /api/today/launch
      Then the response status is 400
      And the error is "no working directory for this item"

    Scenario: The page is served from its template
      When the browser requests GET /today
      Then the server returns the template "today.html"
