Feature: Machine health of the work board
  The board watches the health of the host it runs on.
  The sign-in panel tracks every integration login and opens one proposal per outage.
  The disk report suggests what to clear, and the slim sweep deletes bulky files of finished work.
  Usage counters record what the operator uses. The memory check and the Claude config check report drift on the feed.
  Source: services/auth_health.py, services/usage.py, services/disk_usage.py, services/dir_slim.py, services/memory_history.py, services/claude_config.py, web/work.py

  Rule: A broken sign-in opens one proposal per outage after its grace period

    Scenario Outline: The grace period of an integration
      Given integration "<integration>" on instance "app-repo" had no outage
      When record_broken reports "<integration>" with error "login expired"
      Then the auth_health row state is "broken"
      And an "auth_broken" event is written
      And a proposal is opened only after <grace> minutes of outage

      Examples:
        | integration | grace |
        | upwork      | 30    |
        | gvoice      | 0     |
        | gmail       | 0     |
        | billcom     | 0     |
        | gh:deploy   | 0     |
        | peer:beta   | 15    |

    Scenario: The proposal names the fix
      When record_broken reports "gvoice" on instance "app-repo"
      Then a proposal "Sign in to Google Voice again on app-repo" is put on the board
      And the row holds the proposal id
      And an "auth_task_opened" event is written

    Scenario: A peer outage uses its own objective
      Given integration "peer:beta" has been broken for 15 minutes
      When record_broken reports it again
      Then a proposal "Reconnect the beta link on app-repo" is put on the board

    Scenario: A second report of the same outage opens no second task
      Given the row of "gmail" is broken and holds proposal 50
      When record_broken reports "gmail" again
      Then no new proposal is written
      And the row last_error and last_checked_at are updated

    Scenario: A caller that already opened a task covers the outage
      When record_broken reports "billcom" with covered_by 77
      Then the row holds work item 77
      And no proposal is written

    Scenario: The error is cut to 500 characters
      When record_broken reports an error of 800 characters
      Then the row last_error holds 500 characters

    Scenario: A write failure never raises into the caller
      Given the auth_health table cannot be written
      When record_broken runs
      Then it returns None
      And a line "auth_health_record_broken_failed" is printed to stderr

  Rule: The first ok after an outage clears the row and closes an unapproved task

    Scenario: Recovery closes a proposal nobody approved
      Given the row of "gmail" is broken and holds proposal 50 in state proposed
      When record_ok reports "gmail"
      Then the row state is "ok"
      And work item 50 is canceled and archived with stop_reason "Sign-in works again"
      And an "auth_recovered" event ends with "; closed task 50"

    Scenario: Recovery leaves an approved task open
      Given the row of "gmail" is broken and holds work item 50 in state agent_working
      When record_ok reports "gmail"
      Then work item 50 keeps its state
      And the "auth_recovered" event ends with "; task 50 stays open"

    Scenario: An ok row is written at most once per 300 seconds
      Given the row of "gh:deploy" is ok and was checked 100 seconds ago
      When record_ok reports "gh:deploy"
      Then the row is not written

  Rule: The sign-in panel lists broken rows first

    Scenario: GET /api/work/auth_health
      Given the rows of "gmail" ok and "upwork" broken exist
      When the operator requests GET /api/work/auth_health
      Then the first row is "upwork" with state "broken" and a non-empty fix
      And the "gmail" row has an empty fix

    Scenario: A row of an unknown integration kind is left out
      Given a row with integration "fax" exists
      When the panel is read
      Then the row is not listed

  Rule: The disk report suggests idle units and alerts when usage is high

    Background:
      Given IDLE_DAYS is 3 and MIN_SUGGEST_BYTES is 100 MB
      And WARN_BYTES is 20 GB and WARN_FREE_PERCENT is 10

    Scenario: Worktrees, artifacts and orphaned worktrees are split into units
      Given the frshty root holds worktrees/app-repo/work-12, artifacts/work-12 and orphaned-worktrees/old
      When the disk is scanned
      Then the units have kinds "worktree", "artifact" and "orphan"
      And every other top-level entry is one unit of kind "other"

    Scenario Outline: A unit becomes a suggestion only when all conditions hold
      Given a unit of kind "worktree" that is <condition>
      When the disk is scanned
      Then the unit is <result>

      Examples:
        | condition                                          | result           |
        | 500 MB, idle 5 days, used by a done task            | suggested        |
        | 500 MB, idle 5 days, used by an agent_working task  | not suggested    |
        | 500 MB, idle 2 days, used by no task                | not suggested    |
        | 50 MB, idle 5 days, used by no task                 | not suggested    |

    Scenario: A folder named work-<id> belongs to that task
      Given a unit artifacts/work-12 and work item 12 in state needs_you
      When the disk is scanned
      Then the unit is in use

    Scenario: Suggestions come largest first, at most 15
      Given 20 units qualify
      When the disk is scanned
      Then 15 suggestions are listed, largest first
      And reclaimable_count is 20

    Scenario: A worktree suggestion counts its uncommitted files
      Given a suggested worktree unit holds a git tree with 2 dirty paths
      When the disk is scanned
      Then the suggestion has "uncommitted" 2

    Scenario Outline: The usage is high
      Given <condition>
      When the disk is refreshed
      Then the report has high true with reason "<reason>"

      Examples:
        | condition                         | reason                                  |
        | frshty holds 25 GB                | frshty holds 25.0 GB, over 20.0 GB      |
        | the filesystem has 5.0% free      | the disk has 5.0% free, under 10%       |

    Scenario: High usage alerts once and recovery reports once
      Given the last report was not high
      When a refresh finds the usage high
      Then a "disk_usage_high" event names up to 3 suggestions
      When a later refresh finds the usage not high
      Then a "disk_usage_ok" event is written

    Scenario: A refresh inside the interval returns the cached report
      Given a scan ran 10 minutes ago
      When GET /api/work/disk runs without refresh
      Then the cached report is returned

    Scenario: A forced refresh scans now
      When the operator requests GET /api/work/disk?refresh=1
      Then the disk is scanned again

    Scenario: The disk report deletes nothing
      When the disk is scanned
      Then no file is removed

  Rule: The slim sweep deletes dependency trees and videos of finished work

    Background:
      Given SLIM_AFTER_DAYS is 5 and the sweep runs at most once per 3600 seconds
      And the slim directories are node_modules, venv, .venv, .next, cdk.out and __pycache__
      And directories starting with ".webpack_cache" and files ending ".mp4" or ".webm" are slim targets

    Scenario: A finished task worktree is slimmed
      Given a created task worktree whose only work item is done, updated 6 days ago, with no live session
      And the worktree holds node_modules and demo.mp4
      When the slim sweep runs
      Then node_modules and demo.mp4 are deleted
      And the worktree itself stays
      And a "dir_slim" event reports the freed bytes

    Scenario Outline: A task worktree is not slimmed
      Given a created task worktree whose work item <condition>
      When the slim sweep runs
      Then nothing in the worktree is deleted

      Examples:
        | condition                              |
        | is agent_working                       |
        | is done and was updated 2 days ago     |
        | is done but has a live session         |

    Scenario Outline: A path is kept
      Given a slim target <condition>
      When the slim sweep deletes targets
      Then the target stays

      Examples:
        | condition                         |
        | that git tracks                   |
        | that holds a git tree             |
        | that is a symlink                 |

    Scenario Outline: Ticket folders
      Given the tickets root holds folder "<folder>" that <condition>
      And no file outside the slim directories in it changed for 6 days
      When the slim sweep runs for an instance with the tickets feature
      Then the folder is <result>

      Examples:
        | folder     | condition                            | result      |
        | dev-7      | belongs to a ticket in status merged | slimmed     |
        | dev-8      | belongs to a ticket in status coding | not slimmed |
        | scratch    | no ticket row names                  | slimmed     |
        | .cache     | no ticket row names                  | not slimmed |
        | work-90    | names a deleted work item            | slimmed     |

    Scenario: A delete error is reported
      Given a target cannot be deleted
      When the slim sweep runs
      Then a "dir_slim_error" event names the folder

    Scenario: A second sweep inside the interval does nothing
      Given the slim sweep ran 10 minutes ago
      When the slim sweep runs without force
      Then it returns no results

  Rule: Usage counters are counted in memory and flushed in the background

    Scenario Outline: Tracked and skipped paths
      Then the path "<path>" is <tracked>

      Examples:
        | path               | tracked     |
        | /api/work/items    | tracked     |
        | /api/events        | not tracked |
        | /api/usage/report  | not tracked |
        | /static/app.js     | not tracked |
        | /favicon.ico       | not tracked |

    Scenario Outline: A count outside the limits is dropped
      When usage records kind "route" name "<name>" with n <n>
      Then nothing is counted

      Examples:
        | name           | n       |
        |                | 1       |
        | GET /tasks     | 0       |
        | GET /tasks     | 1000001 |

    Scenario: Counts of one day add up
      When usage records "GET /tasks" twice on instance "app-repo"
      And the counters are flushed
      Then usage_counters holds count 2 for that instance, kind, name and day

    Scenario: A locked database keeps the batch for the next flush
      Given the database raises an OperationalError on write
      When the counters are flushed
      Then the batch returns to the pending counts
      And a "usage_record_failed" event is written

    Scenario: Aggregates per kind
      Given counters for "GET /tasks" on two instances over three days
      When aggregates for kind "route" are read
      Then the row has the summed count, first_day, last_day, days_used 3 and both instances sorted

  Rule: The memory check reports stale index entries

    Scenario Outline: A stale entry in MEMORY.md
      Given MEMORY.md holds <entries>
      When stale_entries runs on the folder
      Then a finding of kind "<kind>" is reported

      Examples:
        | entries                                                                   | kind      |
        | "- test on alpha" and "- alpha retired 2026-09-21"                         | retired   |
        | "- [notes](notes.md)" and notes.md does not exist                          | missing   |
        | "- [notes](notes.md)" twice and notes.md exists                            | duplicate |

    Scenario: An entry that declares a name retired does not flag itself
      Given MEMORY.md holds only "- alpha and beta are retired"
      When stale_entries runs
      Then no finding is reported

    Scenario Outline: Which instance runs the memory check
      Given the instance job key is "<key>" and memory_check enabled is <setting>
      Then the memory check is <result>

      Examples:
        | key      | setting | result   |
        | frshty   | unset   | enabled  |
        | app-repo | unset   | disabled |
        | app-repo | true    | enabled  |
        | frshty   | false   | disabled |

    Scenario: A folder is reported again only when its findings change
      Given the last run reported the same findings for a folder
      When the memory check runs
      Then no "memory_stale_entries" event is written for that folder

  Rule: The Claude config check reports unreadable plugin files

    Scenario Outline: A plugin file problem
      Given plugins/known_marketplaces.json under the Claude config dir <condition>
      When the Claude config check runs
      Then a "claude_config_invalid" event names the file

      Examples:
        | condition            |
        | is empty             |
        | holds invalid JSON   |
        | holds a JSON list    |
        | holds NaN            |

    Scenario: A missing file is not a problem
      Given plugins/installed_plugins.json does not exist
      When the Claude config check runs
      Then no problem is reported

    Scenario: The same problem is reported once and the recovery once
      Given the last check reported the same problems
      When the Claude config check runs
      Then no new "claude_config_invalid" event is written
      When every file reads again
      Then a "claude_config_ok" event is written
