Feature: Work board groups and views
  The work board is one global page over every project.
  Each work item is an outcome, not a ticket.
  The board sorts every work item into one group by its state.
  The operator searches the board, filters it by project, pages the done group and opens the archive view.
  Source: services/work_store.py, web/work.py, templates/work.html, templates/work_detail.html, migrations/014_work_layer.sql, migrations/015_work_autonomy.sql, migrations/041_work_critical.sql, migrations/043_drop_work_tags.sql, migrations/054_work_board_snooze.sql, tests/features/test_work_layer.py, tests/features/test_work_critical.py, tests/features/test_work_project_filter.py, tests/features/test_work_reading_pane.py, tests/features/test_work_todo.py

  Background:
    Given the work board runs on the board instance
    And the stale window is 30 minutes

  Rule: Each work item lands in exactly one group

    Scenario: The board has eight groups in a fixed order
      When the operator requests "GET /api/work/items"
      Then the response groups are "proposed", "needs_ack", "needs_you", "agent_working", "waiting_external", "failed_stale", "canceled" and "done"

    Scenario Outline: A work item lands in the group of its state
      Given a work item in state "<state>" that is not archived
      And the work item was updated 1 minute ago
      When the board groups the work items
      Then the work item is in the "<group>" group

      Examples:
        | state            | group            |
        | proposed         | proposed         |
        | needs_ack        | needs_ack        |
        | needs_you        | needs_you        |
        | agent_working    | agent_working    |
        | waiting_external | waiting_external |
        | failed_stale     | failed_stale     |
        | done             | done             |

    Scenario: A working item with no update for 30 minutes shows as failed or stale
      Given a work item in state "agent_working"
      And the work item was updated 31 minutes ago
      When the board groups the work items
      Then the work item is in the "failed_stale" group
      And the stored state is still "agent_working"

    Scenario: A waiting item whose snooze has ended asks for the operator
      Given a work item in state "waiting_external"
      And its wait snooze ended 1 minute ago
      When the board groups the work items
      Then the work item is in the "needs_you" group
      And the row shows the state "needs_you"

    Scenario: A waiting item whose snooze still runs stays in waiting
      Given a work item in state "waiting_external"
      And its wait snooze ends in 10 minutes
      When the board groups the work items
      Then the work item is in the "waiting_external" group

    Scenario: A task the agent reported done waits for acknowledgement
      Given a work item in state "needs_ack"
      When the board groups the work items
      Then the work item is in the "needs_ack" group

  Rule: The board page puts the work that waits on the operator first

    Scenario: The page orders the groups by what the operator has to do
      When the operator opens "/tasks"
      Then the groups appear in the order "needs_you", "needs_ack", "proposed", "failed_stale", "agent_working", "waiting_external", "canceled" and "done"

    Scenario: A task opens beside the list in a wide window
      Given the window is at least 1100 pixels wide
      When the operator clicks the title of a task
      Then the task opens in the reading pane
      And the list stays on the page

    Scenario: A narrow window opens the task page
      Given the window is less than 1100 pixels wide
      When the operator clicks the title of a task
      Then the browser goes to "/tasks/{id}"

    Scenario: Filing the open task opens the next one that waits on the operator
      Given the reading pane shows a task in the "needs_ack" group
      When the operator acknowledges the task
      Then the reading pane shows the next task of the groups "needs_you", "needs_ack" and "proposed"
      And the reading pane closes when no such task is left

    Scenario: A healthy disk or sign-in report stays hidden
      Given every sign-in works and no disk is high
      When the operator opens "/tasks"
      Then no disk report and no sign-in report shows
      And the Filter panel offers a box that shows them

  Rule: The board keeps closed work items until the operator archives them

    Scenario Outline: An archived closed work item leaves the board
      Given a work item in state "<state>" that is archived
      When the operator requests "GET /api/work/items"
      Then the "<state>" group does not hold the work item

      Examples:
        | state    |
        | done     |
        | canceled |

    Scenario: The archive view holds archived work items only
      Given an archived work item in state "done"
      And a work item in state "agent_working" that is not archived
      When the operator requests "GET /api/work/items?archive=1"
      Then the "done" group holds the archived work item
      And no group holds the working item

    Scenario: A search also returns archived work items
      Given an archived work item in state "done" with objective "Rotate the Limairkco API key"
      When the operator requests "GET /api/work/items?q=limairkco"
      Then the "done" group holds the archived work item

    Scenario: A search matches the objective without regard to case
      Given a work item with objective "Fix the Trihearkco export"
      And a work item with objective "Update the Didrondly invoice"
      When the operator searches the board for "TRIHEARKCO"
      Then only the work item "Fix the Trihearkco export" is shown

    Scenario: The done group is sorted by completion time
      Given a done work item that completed yesterday
      And a done work item that completed today
      When the board groups the work items
      Then the work item that completed today is first in the "done" group

    Scenario: A done work item without a completion event sorts by its last update
      Given a done work item with no completion event
      When the board groups the work items
      Then its place in the "done" group follows its updated_at time

    Scenario: The other groups are sorted by priority and then by creation time
      Given two work items in state "needs_you" with priority 0
      When the board groups the work items
      Then the newer work item comes first

  Rule: The done group is paged

    Scenario Outline: The done group shows 20 work items per page
      Given <count> work items in state "done" that are not archived
      When the operator requests "GET /api/work/items?done_page=<page>"
      Then the response reports done_pages <pages>
      And the response reports done_page <shown_page>
      And the "done" group holds <rows> work items

      Examples:
        | count | page | pages | shown_page | rows |
        | 0     | 1    | 1     | 1          | 0    |
        | 25    | 1    | 2     | 1          | 20   |
        | 25    | 2    | 2     | 2          | 5    |
        | 25    | 9    | 2     | 2          | 5    |
        | 25    | 0    | 2     | 1          | 20   |

  Rule: The project filter widens the board

    Scenario: A work item matches when it carries any picked project
      Given a work item with contexts "app-repo"
      And a work item with contexts "frshty"
      And a work item with contexts "docs"
      When the operator requests "GET /api/work/items?projects=app-repo,frshty"
      Then the board shows the "app-repo" work item and the "frshty" work item
      And the board does not show the "docs" work item

    Scenario: The project filter ignores case and spaces
      Given a work item with contexts "App-Repo, slack_int"
      When the operator requests "GET /api/work/items?projects= app-repo "
      Then the board shows the work item

  Rule: A board snooze hides a work item until the snooze ends

    Scenario: A snoozed work item is hidden and counted
      Given a work item in state "needs_you" with a board snooze that ends tomorrow
      When the operator requests "GET /api/work/items"
      Then no group holds the work item
      And the count "snoozed" is 1

    Scenario: The operator shows the snoozed work items
      Given a work item in state "needs_you" with a board snooze that ends tomorrow
      When the operator requests "GET /api/work/items?snoozed=1"
      Then the "needs_you" group holds the work item
      And the row carries board_snoozed true

    Scenario Outline: A board snooze has no effect on a closed or expired work item
      Given a work item in state "<state>" with a board snooze that ends <when>
      When the board groups the work items
      Then the row carries board_snoozed false

      Examples:
        | state      | when        |
        | done       | tomorrow    |
        | canceled   | tomorrow    |
        | needs_you  | an hour ago |

  Rule: Each row carries what the board card needs

    Scenario: A row carries the newest PROGRESS line
      Given a work item with the progress events "reading the code" and "running the tests"
      And its current checkpoint was overwritten by the final message
      When the board groups the work items
      Then the row carries latest_progress "running the tests"

    Scenario: A row carries its thread and its tickets
      Given a work item that continues another work item
      When the operator requests "GET /api/work/items"
      Then the row carries a thread with root_id and title
      And the row carries a tickets list

    Scenario: The response carries the launch options
      When the operator requests "GET /api/work/items"
      Then the response carries personal_loaded, board_instance, projects, agents and slack_available
      And the response carries the counts of every group

    Scenario: A critical work item carries the mark
      Given a work item created with critical true
      When the operator requests "GET /api/work/items"
      Then the row carries critical 1
      And the board card carries the critical class with a gold border

    Scenario: A new work item is not critical
      When a work item is created without the critical mark
      Then the work item has critical 0

  Rule: The rail badge counts the work items that wait on the operator

    Scenario Outline: The attention count includes a work item by its state
      Given a work item in state "<state>"
      When the board counts the attention items
      Then the attention count is <count>

      Examples:
        | state         | count |
        | proposed      | 1     |
        | needs_ack     | 1     |
        | needs_you     | 1     |
        | agent_working | 0     |
        | done          | 0     |

    Scenario: A waiting item with an ended snooze counts for attention
      Given a work item in state "waiting_external" whose wait snooze ended
      When the board counts the attention items
      Then the attention count is 1

    Scenario: A board snooze removes a work item from the attention count
      Given a work item in state "needs_you" with a board snooze that ends tomorrow
      When the board counts the attention items
      Then the attention count is 0

  Rule: The pages live under /tasks and /threads

    Scenario Outline: An old page path redirects permanently
      When the operator requests "GET <old>"
      Then the response status is 308
      And the response redirects to "<new>"

      Examples:
        | old              | new               |
        | /work            | /tasks            |
        | /work/7          | /tasks/7          |
        | /work/7/terminal | /tasks/7/terminal |
        | /work/7/summary  | /tasks/7/summary  |

    Scenario Outline: A board page is served without caching
      When the operator requests "GET <path>"
      Then the response header "Cache-Control" is "no-store"

      Examples:
        | path         |
        | /tasks       |
        | /threads     |
        | /threads/3   |

    Scenario Outline: A redesign page exists only for designs 1 to 3
      When the operator requests "GET /tasks/design/<n>"
      Then the response status is <status>

      Examples:
        | n | status |
        | 1 | 200    |
        | 3 | 200    |
        | 4 | 404    |

  Rule: The board keeps a todo list for the operator

    Scenario: The operator adds a todo
      When the operator posts text "Call Stest Dremand" to "/api/work/todo"
      Then the todo list holds one item with an id, the text and created_at

    Scenario: An empty todo is refused
      When the operator posts text "   " to "/api/work/todo"
      Then the response status is 400
      And the error is "todo text is empty"

    Scenario: The operator deletes a todo
      Given a todo with id "abc"
      When the operator posts to "/api/work/todo/abc/delete"
      Then the todo list is empty

    Scenario: Deleting an unknown todo is a 404
      When the operator posts to "/api/work/todo/missing/delete"
      Then the response status is 404
      And the error is "no such todo"
