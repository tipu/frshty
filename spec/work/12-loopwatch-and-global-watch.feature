Feature: Loop watch and global feed watch
  loopwatch reads autonomous loops that run outside the board over ssh and renders one page.
  It steers a loop by writing a human note into the loop's state document.
  global_watch checks that the /global feed covers every instance, asks a codex model to judge the instances,
  and puts one proposal on the board for each problem and each watchdog stall.
  Source: services/loopwatch.py, services/loopwatch_probe.py, services/global_watch.py

  Rule: The loop config refuses broken entries and reports why

    Scenario: A missing config file
      Given config/loops.toml does not exist
      When the loops are loaded
      Then no loop is returned
      And the error names the path and says to copy config/loops.example.toml

    Scenario Outline: A broken loop entry is refused with a reason
      Given config/loops.toml holds a loop entry where <problem>
      When the loops are loaded
      Then the entry is left out
      And the errors hold "<error>"

      Examples:
        | problem                                        | error                                   |
        | the first entry has no key                     | loops[0] has no key                     |
        | the key "games" appears twice                  | loop 'games' is named twice             |
        | the loop "games" has repo "var/games"          | loop 'games' needs an absolute repo path |

    Scenario: run_as without a host must match the local user
      Given a loop "games" with no host and run_as "other"
      And the local user is not "other"
      When the loops are loaded
      Then the entry is refused because run_as cannot be honoured

    Scenario: Defaults of a loop entry
      Given a loop entry with key "games" and repo "/srv/games" only
      When the loops are loaded
      Then the loop label is "games"
      And the loop python is "python3"
      And the loop is read on "this host"

  Rule: The probe is fed over stdin and never installed on the host

    Scenario: A local loop runs the probe with the loop python
      Given a loop "games" with no host and repo "/srv/games"
      Then the probe command is "python3 - /srv/games 5 15"

    Scenario: A remote loop runs the probe over ssh in batch mode
      Given a loop "games" with host "box" and run_as "loop"
      Then the probe command starts with ssh -o BatchMode=yes -o ConnectTimeout=10 box
      And the remote command runs through "su -s /bin/sh loop -c"

    Scenario Outline: A failed read is returned as data
      Given reading the loop <failure>
      When the loop is collected
      Then the snapshot has "ok" false
      And the snapshot error is "<error>"

      Examples:
        | failure                               | error                                    |
        | takes more than 180 seconds           | no answer in 180s                        |
        | prints "[]"                           | the probe answered with list, not an object |

    Scenario: The probe answers without JSON
      Given the probe prints no JSON and exits 1
      When the loop is collected
      Then the snapshot error starts with "unreadable answer (exit 1): "

  Rule: The probe reads a settled copy of the controller database

    Scenario: The repo directory is missing
      When the probe runs on repo "/srv/none"
      Then the probe prints ok false with error "no such directory: /srv/none"

    Scenario: The controller database is missing
      Given repo "/srv/games" has no var/controller.db
      When the probe runs on it
      Then the error is "no controller database at /srv/games/var/controller.db"

    Scenario: A database that changes during every copy is not read
      Given the database changes during each of 5 copies
      When the probe runs
      Then the error says the database changed during every one of 5 copies

    Scenario: The first runs carry detail and the rest are counted
      Given the controller database holds 30 runs
      When the probe runs with DETAIL 5 and SUMMARY 15
      Then the snapshot holds 20 runs, newest first
      And only the first 5 runs carry "detail" true with narrative and result

    Scenario: A human note reports the first run that read it
      Given the state document version 12 starts with "HUMAN NOTE 2026-12-24. stop repainting"
      And the first run with base_version 12 or higher is run 40
      When the probe runs
      Then the notes hold text "stop repainting" with read_by_run 40

  Rule: Attention lines are counts and clocks read off the snapshot

    Scenario: An unreachable loop
      Given a snapshot with ok false and error "no answer in 180s"
      Then the attention holds the bad line "unreachable: no answer in 180s"

    Scenario: An idle loop past three cadences is bad
      Given a loop with cadence 10 minutes and no active run
      And the newest run ended 40 minutes ago
      Then the attention holds the bad line "idle 40m since run <id>"

    Scenario Outline: A streak of unclean runs
      Given the newest <n> runs did not end with exit reason "done"
      Then the attention holds a <level> line "<line>"

      Examples:
        | n | level | line                                |
        | 1 | warn  | 1 run in a row did not finish clean |
        | 3 | bad   | 3 runs in a row did not finish clean |

    Scenario: A charter that no longer matches its digest
      Given the snapshot charter has sha_ok false
      Then the attention holds the bad line "the charter no longer matches its digest"

    Scenario: The same objective repeated across every run
      Given all 4 runs took the objective "Paint the lobby"
      Then the attention holds the bad line "4 of the last 4 runs took the same objective: Paint the lobby"

  Rule: Steering writes a note through bin/note.sh

    Scenario: An empty note is refused
      When the operator steers loop "games" with text "  "
      Then the steer raises "a note needs words"

    Scenario: A note to a local loop
      Given a loop "games" with no host and repo "/srv/games"
      When the operator steers it with "ship one game"
      Then the command "/srv/games/bin/note.sh" runs with the text
      And the result is ok when the command exits 0

    Scenario: Steering an unknown loop
      When the operator runs "python -m services.loopwatch steer nope text"
      Then the command prints "no loop named 'nope' in <config path>" to stderr and exits 2

  Rule: Poll writes the page and exits non-zero on any failure

    Scenario: Every loop read cleanly
      Given every loop answers ok and the config has no errors
      When the operator runs "python -m services.loopwatch poll"
      Then the page is written to artifacts/loopwatch/index.html under the frshty root
      And the command exits 0

    Scenario: One loop failed
      Given one loop is unreachable
      When the operator runs the poll
      Then the failure is printed to stderr as "<key>: <error>"
      And the command exits 1

    Scenario: The watch interval is at least 60 seconds
      When the operator runs the poll with --watch 10
      Then the poll repeats every 60 seconds

  Rule: Rule findings of the global feed alert only when they change

    Background:
      Given the global_watch defaults are interval 15 minutes, stale_hours 2, digest_minutes 30
      And the fetch limit is 5000 events per instance

    Scenario Outline: A rule finding
      Given <condition>
      When global_watch evaluates the feed
      Then a finding of kind "<kind>" names the instance

      Examples:
        | condition                                                            | kind         |
        | the feed carries an error for instance "beta"                        | unreachable  |
        | discovered instance "beta" has no event in the last 2 hours          | silent       |
        | instances "alpha" and "beta" return the same event ids               | relabelled   |
        | instance "beta" logged "job_failed" since the last run               | error_events |
        | instance "beta" returned 5000 events that all start after the last run | truncated  |

    Scenario: A new set of findings alerts once
      Given the findings changed since the last run
      When global_watch runs
      Then one "global_watch_alert" event goes to the feed

    Scenario: An unchanged set of findings stays quiet
      Given the findings match the last run's fingerprint
      When global_watch runs
      Then no "global_watch_alert" event is written

    Scenario: Findings clear
      Given the last run had findings and this run has none
      When global_watch runs
      Then a "global_watch_ok" event says the feed covers all instances again

    Scenario: An unreadable feed
      Given reading the feed raises an error
      When global_watch runs
      Then a "global_watch_error" event is written and the error is raised

  Rule: A codex model judges the digest and its problems open proposals

    Scenario: The digest leaves out the check's own events
      Given the feed holds events named "global_watch_alert"
      When the digest is built
      Then those events are not in the digest

    Scenario: The digest lists pending work per instance
      Given instance "beta" did not answer /api/work/pending
      When the digest is built
      Then its pending work line starts with "unknown ("

    Scenario: The model runs read-only in an empty directory
      When global_watch asks the model
      Then codex exec runs with --sandbox read-only and --ephemeral
      And the default model is "gpt-6-luna" with effort "low"

    Scenario Outline: A verdict the run cannot use is a failure
      Given the model <result>
      When global_watch asks the model
      Then the verdict status is "failed" with reason starting "<reason>"

      Examples:
        | result                                 | reason                                |
        | exits with code 1                      | codex exit=1                          |
        | answers text that is not the schema    | unparseable verdict:                  |
        | names a problem with no instance       | a problem names no instance or detail |

    Scenario: A failed verdict alerts once
      Given the last verdict status was not "failed"
      When the verdict fails
      Then one "global_watch_agent_failed" event is written

    Scenario: A problem key alerts when it opens and recovers when it closes
      Given the last run held open problem key "beta:job-loop"
      And this run reports problem key "beta:stale-scan" only
      When the verdict is reported
      Then a "global_watch_agent_alert" event names "beta:stale-scan"
      And a "global_watch_agent_recovered" event names "beta:job-loop"

    Scenario: A problem opens one proposal keyed by its task key
      Given the model reports a problem on "beta" with task_key "Job Loop" and task "Find why the job repeats"
      When global_watch proposes tasks
      Then a proposal "[beta] Find why the job repeats" is put on the board
      And its proposal_key is "global_watch:job-loop"
      And a "global_watch_task_proposed" event is written

    Scenario: A held key opens nothing
      Given a proposal with proposal_key "global_watch:job-loop" is still open
      When the model reports task_key "job-loop" again
      Then no new proposal is written

    Scenario: The open proposal cap holds tasks back
      Given 5 global_watch proposals are in state proposed
      When the model reports a new task key
      Then no proposal is written
      And a "global_watch_task_capped" event names the held task key once

    Scenario: Proposals can be turned off
      Given the global_watch setting propose_tasks is false
      When the model reports a problem
      Then no proposal is written

  Rule: Each watchdog stall opens one doctor proposal

    Scenario: A stall opens a proposal keyed by instance, bucket, entity and start
      Given instance "beta" reports a due stall for entity "DEV-9" in bucket "stuck_ci" first seen "2026-12-24T08:00"
      When global_watch proposes stalls
      Then a proposal "[beta] <objective>" is put on the board
      And its proposal_key is "watchdog:beta:stuck_ci:DEV-9:2026-12-24T08:00"
      And its note is "Stall reported by the watchdog on beta"

    Scenario: The stall cap
      Given 5 watchdog proposals are in state proposed
      When a new stall is reported
      Then no proposal is written

    Scenario: An instance whose stalls cannot be read
      Given instance "beta" answers /api/watchdog/due with an error
      When the set of unreadable instances changed since the last run
      Then a "global_watch_stalls_unread" event names "beta"
