Feature: The tickets pages and their API
  /tickets shows every ticket by stage. /tickets/{key} shows one ticket with its documents, events, transitions and terminal.
  The API lets the operator restart, override, ignore, classify, annotate and discard a ticket.
  Source: web/tickets.py, web/pages.py, features/tickets.py, core/tasks/tickets.py, core/state.py

  Rule: The pages are served as templates

    Scenario Outline: Ticket pages
      When the operator opens "<path>"
      Then the page "<template>" is served

      Examples:
        | path                           | template                 |
        | /tickets                       | tickets.html             |
        | /tickets/pr                    | tickets.html             |
        | /tickets/ABC-123               | ticket_detail.html       |
        | /tickets/ABC-123/discuss       | ticket_discuss.html      |
        | /tickets/ABC-123/presentation  | ticket_presentation.html |

  Rule: The list feeds the board

    Scenario: Done tickets are hidden by default
      Given ABC-123 has status "done" and ABC-124 has status "testing"
      When the operator gets /api/tickets/list
      Then the response holds ABC-124 and not ABC-123

    Scenario: include_old shows done tickets
      Given ABC-123 has status "done"
      When the operator gets /api/tickets/list?include_old=1
      Then the response holds ABC-123

    Scenario: Each ticket carries board fields
      When the operator gets /api/tickets/list
      Then each ticket has repo_count, pm_findings_count, validation_badge and llm_invocations
      And a ticket with no validation run has validation_badge "pending"

    Scenario Outline: The PR board puts each PR in a court
      Given ABC-123 has status "in_review" with an open PR
      And the PR has <comments>, CI "<ci>" and mergeable "<mergeable>"
      When the operator gets /api/tickets/pr-board
      Then the PR court is "<court>"

      Examples:
        | comments              | ci      | mergeable   | court      |
        | every comment handled | passing | MERGEABLE   | reviewer   |
        | 1 comment not done    | passing | MERGEABLE   | your_court |
        | 1 comment needs reply | passing | MERGEABLE   | your_court |
        | every comment handled | failing | MERGEABLE   | your_court |
        | every comment handled | passing | CONFLICTING | your_court |

    Scenario: The PR board lists only in_review and pr_failed tickets
      Given ABC-123 has status "pr_ready" with a PR entry
      When the operator gets /api/tickets/pr-board
      Then ABC-123 is not listed

  Rule: The detail view gathers the ticket evidence

    Scenario: The detail response
      Given ABC-123 exists with docs in its docs folder
      When the operator gets /api/tickets/ABC-123/detail
      Then the response holds key, state, docs, history, summary, transitions, scheduled_rows and verification
      And all_statuses lists every ticket status

    Scenario: Large documents are not inlined
      Given docs/test-runs.md is larger than 512 KB
      When the operator gets /api/tickets/ABC-123/detail
      Then docs holds "[artifact too large to inline: <size> bytes]" for test-runs.md

    Scenario: Proof videos are listed by name with their write time
      Given the docs folder holds proof.webm and notes.png
      When the operator gets /api/tickets/ABC-123/detail
      Then proof_videos lists proof.webm only

    Scenario: An unknown ticket is not found
      When the operator gets /api/tickets/ABC-999/detail
      Then the response status is 404

    Scenario: The transitions endpoint lists applied and rejected moves
      When the operator gets /api/tickets/ABC-123/transitions
      Then each row has prior_status, new_status, rejected, actor, reason, co_field_diff and ts

  Rule: Documents are served from the docs folder only

    Scenario Outline: The docs endpoint checks the file name
      When the operator gets /api/tickets/ABC-123/docs/<name>
      Then the response status is <code>

      Examples:
        | name             | code |
        | proof.md         | 200  |
        | FLOW.html        | 200  |
        | proof.webm       | 200  |
        | ..secret.md      | 400  |
        | script.sh        | 400  |
        | missing.md       | 404  |

    Scenario: A text document is shown, not downloaded
      When the operator gets /api/tickets/ABC-123/docs/proof.md
      Then the media type is "text/plain; charset=utf-8"
      And the response carries a Content-Security-Policy header

  Rule: The operator can move a ticket by hand

    Scenario: A status override resets the attempt counters
      Given ABC-123 has status "pr_failed" and ci_fix_attempts 3
      When the operator posts {"status": "pr_ready"} to /api/tickets/ABC-123/status
      Then ABC-123 has status "pr_ready"
      And ABC-123 has ci_fix_attempts 0, conflict_resolution_attempts 0 and test_fix_attempts 0
      And frshty emits "ticket_status_override"
      And the response is {"status": "pr_ready", "old_status": "pr_failed"}

    Scenario: An invalid status is refused
      When the operator posts {"status": "shipped"} to /api/tickets/ABC-123/status
      Then the response status is 400
      And the error is "invalid status: shipped"

    Scenario: An illegal override is refused
      Given ABC-123 has status "new"
      When the operator posts {"status": "in_review"} to /api/tickets/ABC-123/status
      Then the response status is 400

    Scenario: A resume into a gate status waits for the repo gate
      Given ABC-123 has status "blocked" and blocked_from "testing"
      And ABC-124 holds the repo gate
      When the operator posts {"status": "testing"} to /api/tickets/ABC-123/status
      Then the response status is 409
      And the error is "cannot resume to testing: repo busy with ABC-124"

    Scenario: An override to merged keeps the invariant
      Given ABC-123 has status "in_review", external_status "Code Review" and no merged_external_status
      When the operator posts {"status": "merged"} to /api/tickets/ABC-123/status
      Then ABC-123 has merged_external_status "Code Review"

    Scenario Outline: Restart picks the next step from the status
      Given ABC-123 has status "<status>"
      When the operator posts to /api/tickets/ABC-123/restart
      Then <outcome>
      And the response is {"status": "restarted"}

      Examples:
        | status    | outcome                                       |
        | new       | start_planning is queued                      |
        | planning  | start_planning is queued                      |
        | reviewing | start_reviewing is queued                     |
        | blocked   | ABC-123 moves to "new" and start_planning is queued |

    Scenario: Restart clears the retry counters
      Given ABC-123 has dirty_review_attempts 2 and tests_failed_at set
      When the operator posts to /api/tickets/ABC-123/restart
      Then ABC-123 has no dirty_review_attempts or tests_failed_at fields

    Scenario: Restart of a blocked ticket queues planning after the write
      Given ABC-123 has status "blocked"
      When the operator posts to /api/tickets/ABC-123/restart
      Then ABC-123 moves to "new"
      And a start_planning job is queued for ABC-123 in a separate step
      And no ticket_advance event is written for that restart

    Scenario: set-state goes through the event queue
      When the operator posts {"target": "done"} to /api/tickets/ABC-123/set-state
      Then a ui_set_state event is emitted
      And the response is {"status": "enqueued", "target": "done"}

    Scenario: set-state needs a valid target
      When the operator posts {"target": "shipped"} to /api/tickets/ABC-123/set-state
      Then the response status is 400
      And the error is "invalid target: shipped"

  Rule: The operator can ignore, discard and annotate a ticket

    Scenario: Ignore parks the ticket and drops its schedule
      Given ABC-123 has status "testing" and a scheduled create_pr
      When the operator posts to /api/tickets/ABC-123/ignore
      Then ABC-123 has status "ignored" and ignored_at set
      And the scheduled rows of ABC-123 are deleted
      And frshty emits "ticket_ignored"

    Scenario: Unignore returns the ticket to new
      Given ABC-123 has status "ignored"
      When the operator posts to /api/tickets/ABC-123/unignore
      Then ABC-123 has status "new" and no ignored_at
      And the response is {"status": "new"}

    Scenario: Unignore needs an ignored ticket
      Given ABC-123 has status "testing"
      When the operator posts to /api/tickets/ABC-123/unignore
      Then the response status is 400
      And the error is "ticket is not ignored"

    Scenario: Discard removes the worktrees, the folder and the row
      Given ABC-123 has a worktree and a ticket folder
      When the operator sends DELETE to /api/tickets/ABC-123
      Then the worktrees are removed
      And the ticket folder is deleted
      And the ABC-123 row is deleted
      And the response is {"status": "discarded"}

    Scenario Outline: Classify routes a held ticket
      Given ABC-123 has work_type "unknown"
      When the operator posts {"work_type": "<type>"} to /api/tickets/ABC-123/classify
      Then <outcome>

      Examples:
        | type     | outcome                                                     |
        | code     | start_planning is queued and frshty emits "ticket_classified_manual" |
        | research | do_research is queued and frshty emits "ticket_classified_manual"    |
        | unknown  | the response status is 400 with "work_type must be 'code' or 'research'" |

    Scenario: A note resets the ticket to plan again
      Given events are enabled
      When the operator posts {"note": "Use the new export format"} to /api/tickets/ABC-123/notes
      Then a ui_notes event is emitted
      And the apply_note_reset task writes the note under docs/notes/
      And the plan, manifest, review and test documents move to docs/archive/<time>/
      And docs/research.md is copied to the archive and kept
      And ABC-123 has status "new"

    Scenario: An empty note is refused
      When the operator posts {"note": ""} to /api/tickets/ABC-123/notes
      Then the response status is 400
      And the error is "note required"

    Scenario Outline: Start dev sets up a new ticket by hand
      Given ABC-123 <condition>
      When the operator posts to /api/tickets/ABC-123/start-dev
      Then <outcome>

      Examples:
        | condition                                         | outcome                                                    |
        | has status "new" and is in the ticket system      | the worktree is set up and the response status is "started" |
        | has status "planning"                             | the response status is 400 with "ticket is planning, not new" |
        | has status "new" and is not in the ticket system  | the response status is 404 with "ticket not found in ticket system" |
