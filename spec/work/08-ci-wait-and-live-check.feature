Feature: CI wait and live check
  The board waits on pull request checks for an agent, so the agent does not
  spend a turn on every poll. A day after a task names a live check, the board
  runs that check once and reopens the task when the check fails.
  Source: services/work_ci_wait.py, services/live_check.py, services/work_store.py, services/work_debrief.py, core/runtime.py

  Rule: A turn that ends on a CI wait line parks the task

    Scenario Outline: The wait line parks the task in waiting_external
      Given a work item in state "needs_you" with autocontinue on
      When the agent ends its turn with the line "<line>"
      Then the work item state is "waiting_external"
      And the stop reason is "<reason>"
      And the snooze runs for 6 hours
      And a "ci_wait" event records the payload <payload>
      And the board sends no continue prompt

      Examples:
        | line                                    | reason                                 | payload                                   |
        | waiting on PR #42 checks                | Waiting on PR #42 checks               | {"pr": 42}                                |
        | waiting on limairkco/app-repo#42 checks  | Waiting on limairkco/app-repo#42 checks | {"pr": 42, "repo": "limairkco/app-repo"}   |

    Scenario: An idle notification after the wait line keeps the wait
      Given a work item parked in "waiting_external" on a CI wait
      When the idle Notification hook arrives for the same turn
      Then the work item state stays "waiting_external"

    Scenario: A turn without the wait line still continues
      Given a work item in state "needs_you" with continues left
      When the agent ends its turn without a CI wait line
      Then the board sends the continue prompt

  Rule: The CI wait sweep resumes the agent with the check result

    Background:
      Given a work item in state "waiting_external" with a "ci_wait" event for PR #42
      And no "ci_wait_done" event follows that "ci_wait" event

    Scenario Outline: A finished check result resumes the agent
      Given the checks of PR #42 read as "<summary>"
      When the CI wait sweep runs
      Then the board sends "[frshty board] The board watched the checks of PR #42. Result: <result>." into the agent pane
      And the work item state is "agent_working"
      And the snooze and the stop reason are cleared
      And the run status is "running"
      And a "ci_wait_done" event carries the result

      Examples:
        | summary | result                                   |
        | passing | every check passed                       |
        | failing | these checks failed: lint, unit-tests    |

    Scenario: Pending checks keep the wait
      Given the checks of PR #42 read as "pending"
      And the wait started 5 minutes ago
      When the CI wait sweep runs
      Then nothing is sent into the agent pane
      And the work item state stays "waiting_external"

    Scenario: Passing checks resume the agent only once
      Given the checks of PR #42 read as "passing"
      When the CI wait sweep runs twice
      Then the agent pane receives the result once

    Scenario: No checks after the grace period resume the agent
      Given the checks of PR #42 read as "none"
      And the wait started 10 minutes ago
      When the CI wait sweep runs
      Then the result is "no checks were reported in 10 minutes"

    Scenario: No checks inside the grace period keep the wait
      Given the checks of PR #42 read as "none"
      And the wait started 9 minutes ago
      When the CI wait sweep runs
      Then nothing is sent into the agent pane

    Scenario: Checks that never finish give up after the cap
      Given the checks of PR #42 still read as "pending"
      And the wait started 120 minutes ago
      When the CI wait sweep runs
      Then the result is "the checks were still pending after 120 minutes"

    Scenario: A missing pull request resumes the agent at once
      Given GitHub cannot return the checks of PR #42
      And GitHub answers that limairkco/app-repo#42 does not exist
      When the CI wait sweep runs
      Then the result says "GitHub answered that limairkco/app-repo#42 does not exist, or that the gh account of this project cannot see it"

    Scenario: An unreadable check list of an existing pull request waits
      Given GitHub cannot return the checks of PR #42
      And the pull request exists
      And the wait started 5 minutes ago
      When the CI wait sweep runs
      Then a "work_ci_wait_read_failed" event is emitted
      And nothing is sent into the agent pane

    Scenario: A run without a GitHub repository is resumed with that fact
      Given the run directory has no origin remote
      And the "ci_wait" event names no repository
      When the CI wait sweep runs
      Then the result says the board could not read the GitHub repository of the run directory

    Scenario: A named repository is read instead of the run directory origin
      Given the "ci_wait" event names the repository "limairkco/app-repo"
      And the run directory pushes to another repository
      When the CI wait sweep runs
      Then the checks are read from "limairkco/app-repo"

    Scenario: A failed send is tried again on the next scan
      Given the checks of PR #42 read as "passing"
      And the agent pane does not accept the message
      When the CI wait sweep runs
      Then a "work_ci_wait_send_failed" event is emitted
      And no "ci_wait_done" event is written
      And the next sweep sends the result again

    Scenario: A task the operator took back is left alone
      Given the operator replied and the work item state is "agent_working"
      When the CI wait sweep runs
      Then nothing is sent into the agent pane

  Rule: The repository slug comes from the origin remote

    Scenario Outline: The slug is the owner and the name of the origin
      Given a git directory whose origin is "<url>"
      Then the repository slug is "owner/repo"

      Examples:
        | url                                   |
        | git@github.com:owner/repo.git         |
        | https://github.com/owner/repo         |
        | https://github.com/owner/repo.git     |
        | ssh://git@github-alias/owner/repo.git |

    Scenario: A directory without an origin has no slug
      Given a directory without an origin remote
      Then the repository slug is empty

  Rule: The live check runs only where it is enabled

    Scenario Outline: The instance config decides
      Given an instance with job key "<key>" and live_check enabled "<setting>"
      Then live checks are <result>

      Examples:
        | key      | setting | result   |
        | frshty   | unset   | enabled  |
        | personal | unset   | disabled |
        | personal | true    | enabled  |
        | frshty   | false   | disabled |

    Scenario: The live check task is recurring every 60 minutes
      Given an instance where live checks are enabled
      When the runtime schedules its jobs
      Then a recurring "work_live_check" job runs every 60 minutes

  Rule: The agent names the live check with a LIVE_CHECK line

    Scenario: A LIVE_CHECK line stores the command
      Given a work item with a run
      When the agent prints "LIVE_CHECK: python3 -c 'pass'"
      Then the work item live_check is "python3 -c 'pass'"
      And a "live_check_recorded" event is written
      And the last result of the check is cleared

    Scenario Outline: Prose that quotes the rule stores no command
      Given a work item with a run
      When the agent prints "<text>"
      Then the work item stores no live check

      Examples:
        | text                                                                       |
        | LIVE_CHECK: <command>                                                      |
        | Work item 303 stored a check. The rule reads: print `LIVE_CHECK: <command>`. |

    Scenario: A real command survives a later quote of the rule
      Given the agent printed "- `LIVE_CHECK: python3 -c 'pass'`"
      And later the agent printed "LIVE_CHECK: <command>"
      Then the work item live_check is "python3 -c 'pass'"

  Rule: A due live check runs once a day after it was set

    Background:
      Given an instance where live checks are enabled
      And the instance has a repository checkout

    Scenario: A passing check leaves the task closed
      Given a work item in state "needs_ack" with a live check set 25 hours ago
      And the command exits 0
      When the live check job runs
      Then live_check_exit is 0
      And a "live_check" event records passed true
      And a "work_live_check_passed" event is emitted
      And the work item state stays "needs_ack"

    Scenario: A failing check reopens the task
      Given a work item in state "done" with a live check set 25 hours ago
      And the command exits 3 and prints "still broken"
      When the live check job runs
      Then the work item state is "needs_you"
      And the stop reason starts with "The live check failed a day after deploy:"
      And the stop reason names "exit code 3" and the output "still broken"
      And the work item live_check is cleared
      And a "work_live_check_failed" event is emitted

    Scenario: A check runs only once
      Given a work item with a due live check
      When the live check job runs twice
      Then the command ran once

    Scenario: A check younger than 24 hours is skipped
      Given a work item in state "needs_ack" with a live check set 23 hours ago
      When the live check job runs
      Then the command did not run

    Scenario Outline: Only a finished task is checked
      Given a work item in state "<state>" with a live check set 25 hours ago
      When the live check job runs
      Then the command <ran>

      Examples:
        | state         | ran         |
        | needs_ack     | ran         |
        | done          | ran         |
        | agent_working | did not run |
        | needs_you     | did not run |

    Scenario: The command runs without a shell
      Given a due live check "echo hi; touch /tmp/marker"
      When the live check job runs
      Then the text "; touch /tmp/marker" is passed as arguments to echo
      And no file "/tmp/marker" is created

    Scenario Outline: A check that does not reach an exit is a failure
      Given a due live check that <problem>
      When the live check job runs
      Then live_check_exit is empty
      And the stop reason names "no exit code"
      And the work item is reopened

      Examples:
        | problem                        |
        | runs longer than 120 seconds   |
        | has unbalanced quotes          |
        | names a program that is absent |

    Scenario: A new command after a failure is checked again
      Given a live check failed and reopened the work item
      When the agent prints a new LIVE_CHECK line
      And the work item reaches "needs_ack"
      And 24 hours pass
      Then the live check job runs the new command

    Scenario Outline: A check runs only for a task of this board
      Given the board job key is "frshty"
      And a due live check on a work item with contexts "<contexts>"
      When the live check job runs
      Then the command <ran>

      Examples:
        | contexts         | ran         |
        |                  | ran         |
        | frshty           | ran         |
        | frshty,slack_int | ran         |
        | limairkco        | did not run |

    Scenario: Checks of other projects do not hold back this board's checks
      Given 6 due live checks on work items with contexts "limairkco"
      And 1 due live check on a work item of this board
      When the live check job runs
      Then the check of this board runs
      And no check of "limairkco" runs

    Scenario: At most 5 checks run per job
      Given 7 due live checks of this board
      When the live check job runs
      Then 5 checks run

    Scenario: An instance without a checkout records the failure
      Given the instance has no repository checkout that exists
      And a due live check
      When the live check job runs
      Then the output is "the instance has no repository checkout to run the check in"
      And the work item is reopened

    Scenario: The output keeps the last 20 lines
      Given a due live check that prints 50 lines and exits 1
      When the live check job runs
      Then live_check_output holds the last 20 lines, at most 2000 characters
