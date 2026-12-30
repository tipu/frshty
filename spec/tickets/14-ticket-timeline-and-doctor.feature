Feature: Ticket timeline and ticket doctor
  The ticket detail page draws the pipeline as a timeline built from jobs, transitions, events and the docs folder.
  The Doctor button launches a work-board task that diagnoses why a ticket is stuck.
  Source: features/ticket_timeline.py, services/ticket_doctor.py, web/tickets.py

  Rule: The timeline groups jobs into phases

    Scenario: Consecutive jobs of one phase form one circle
      Given plan_tests, write_tests and run_tests_and_fix ran for ABC-123 within 30 minutes of each other
      When the operator gets /api/tickets/ABC-123/timeline
      Then the timeline has one "Testing" node for those jobs

    Scenario: Quiet over 30 minutes starts a new circle
      Given two start_reviewing jobs ran for ABC-123 45 minutes apart
      When the operator gets /api/tickets/ABC-123/timeline
      Then the timeline has two "Tri-review" nodes

    Scenario Outline: Noise tasks draw no circle
      Given a "<task>" job ran for ABC-123
      When the operator gets /api/tickets/ABC-123/timeline
      Then no node is drawn for that job

      Examples:
        | task                   |
        | advance_ticket         |
        | scan_tickets           |
        | validate_merged_ticket |
        | poll_own_prs           |
        | set_state              |

    Scenario Outline: Phase documents attach to their phase
      Given the docs folder holds "<doc>" written during the "<phase>" phase
      When the operator gets /api/tickets/ABC-123/timeline
      Then the "<phase>" node lists "<doc>" as an artifact

      Examples:
        | doc                | phase    |
        | technical-plan.md  | plan     |
        | tri-review.md      | review   |
        | test-runs.md       | test     |
        | proof.md           | prove    |
        | scope-review.md    | scope    |
        | research.md        | research |

  Rule: The gap between circles is measured and explained

    Scenario Outline: The gap label
      Given two adjacent spine nodes <seconds> seconds apart
      When the timeline computes the gap
      Then the gap label is "<label>"

      Examples:
        | seconds | label  |
        | 42      | 42s    |
        | 372     | 6m 12s |
        | 360     | 6m     |
        | 11040   | 3h 04m |
        | 7200    | 2h     |
        | 154800  | 1d 19h |
        | 86400   | 1d     |

    Scenario Outline: A gap of an hour or more names its reason
      Given two adjacent spine nodes <seconds> seconds apart
      And the ticket status at the midpoint was "<status>"
      When the timeline computes the gap
      Then the gap reason is "<why>"

      Examples:
        | seconds | status    | why                                   |
        | 3600    | pr_ready  | waiting for a human to press Submit PR |
        | 7200    | in_review | waiting for reviewers                 |
        | 7200    | blocked   | blocked, nobody was watching          |
        | 600     | pr_ready  | none                                  |

    Scenario: The key figures
      When the operator gets /api/tickets/ABC-123/timeline
      Then kpis holds the wall time, the work time, the wait time, the longest gap and work_pct
      And the response holds nodes, segments, kpis, passes and docs

    Scenario: The timeline of an unknown ticket
      When the operator gets /api/tickets/ABC-999/timeline
      Then the response status is 404

  Rule: The doctor is a work-board task per ticket thread

    Scenario Outline: The doctor refuses to launch
      Given <condition>
      When the operator posts {"description": "<text>"} to /api/tickets/ABC-123/doctor
      Then the response status is <code>

      Examples:
        | condition                          | text                   | code |
        | doctor.enabled is false            | It stays at proving    | 409  |
        | doctor.enabled is true             |                        | 400  |
        | doctor.enabled is true and ABC-123 does not exist | It stays at proving | 404 |

    Scenario: A doctor run launches a task with a snapshot
      Given doctor.enabled is true
      And no doctor run is live for ABC-123
      When the operator posts {"description": "It stays at proving"} to /api/tickets/ABC-123/doctor
      Then a work item is launched with objective "Doctor ticket ABC-123 (<instance>, status <status>). The operator reports: It stays at proving"
      And the brief holds the stored ticket state, the recent jobs, events, transitions, scheduled rows, worktrees and docs
      And the brief holds the pipeline map
      And a ticket_doctor_runs row is written
      And frshty emits "ticket_doctor_launched"

    Scenario: A second request goes to the live run
      Given a doctor run for ABC-123 is still working
      When the operator posts {"description": "It also lost its PR"} to /api/tickets/ABC-123/doctor
      Then the description is sent to that run as a reply
      And the response has action "reply" and state "agent_working"

    Scenario: A request after a finished run follows that run
      Given the last doctor run for ABC-123 is finished
      When the operator posts {"description": "Still stuck"} to /api/tickets/ABC-123/doctor
      Then a new work item is launched with the finished run as its source item

    Scenario: An instance that cannot change frshty files proposals instead
      Given this instance cannot write to the frshty checkout
      When the doctor brief is built
      Then the brief says to file a code change as a proposal on the frshty board

    Scenario: The doctor history
      Given 2 doctor runs were made for ABC-123
      When the operator gets /api/tickets/ABC-123/doctor
      Then runs lists both newest first with state, running, question, outcome and url "/tasks/<item id>"
      And the response has enabled true or false

    Scenario: Long input is trimmed
      Given a description of 3000 characters
      When the doctor records the run
      Then the stored description ends with "[truncated at 2000 characters]"
