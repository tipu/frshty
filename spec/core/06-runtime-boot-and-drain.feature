Feature: Runtime boot, configuration and deploy drain
  One frshty.py process serves one or more instances.
  It loads each instance config, proves each commit identity, and starts the event system.
  A drain signal makes it finish its live jobs before it exits.
  Source: frshty.py, core/runtime.py, core/config.py, core/registry.py, core/discovery.py, core/paths.py, core/standby.py, core/drain.py, core/tz.py, web/middleware.py, tests/core/test_config.py, tests/core/test_git_identity.py, tests/core/test_runtime_standby.py, tests/core/test_drain.py, tests/test_tz.py

  Rule: The command line selects one config or several

    Scenario: No config and no --multi is an error
      When frshty.py starts with no arguments
      Then argparse fails with "pass a config path or --multi <config1> <config2> ..."

    Scenario: One config serves one instance on its own port
      When frshty.py starts with "config/alpha.toml"
      Then the server listens on job.port of that config
      And it binds job.bind, which defaults to "127.0.0.1"

    Scenario: --multi serves several instances in one process
      When frshty.py starts with "--multi config/alpha.toml config/beta.toml --port 7000"
      Then one process serves both instances on port 7000
      And the first config is the primary config

    Scenario: --multi routes a request by its Host header
      Given config "alpha" sets job.host "https://alpha.example.test"
      When a request arrives with Host "alpha.example.test:443"
      Then the request uses the config of "alpha"

    Scenario: An unknown Host falls through to the primary config
      When a request arrives with Host "other.example.test"
      Then the request uses the primary config

    Scenario: Two configs that claim one host name are refused
      Given configs "alpha" and "beta" both set host "board.example.test"
      When frshty.py starts with --multi
      Then start-up raises "hostname board.example.test claimed by two configs"

    Scenario: The board file publishes the bound address
      When frshty.py starts with --host "0.0.0.0" and port 7000
      Then board.json under FRSHTY_ROOT holds base_url "http://127.0.0.1:7000"

    Scenario: uvicorn runs with websocket pings
      When frshty.py starts
      Then uvicorn pings websockets every 60 seconds with a 60 second timeout
      And auto reload is off

  Rule: load_config fills defaults and derived keys

    Scenario: Missing sections and keys get defaults
      Given a config with only [job] and [workspace] root
      When the config loads
      Then workspace.tickets_dir is "tickets" and workspace.ticket_layout is "flat"
      And workspace.base_branch is "main"
      And features.auto_review is true and features.correspondence is true and features.upwork is false
      And pr.auto_pr is true, pr.auto_merge is false and pr.merge_strategy is "squash"
      And pr.steward is "off"
      And llm.provider is "claude"

    Scenario: Derived keys
      Given a config with job.key "alpha" and job.port 7131 and no job.host
      When the config loads
      Then _state_dir is FRSHTY_ROOT joined with "alpha"
      And _base_url is "http://localhost:7131"

    Scenario Outline: Invalid configs are refused
      Given a config with <setting>
      When the config loads
      Then a ValueError names <problem>

      Examples:
        | setting                                       | problem                                                    |
        | workspace.review_prisma set                   | workspace.review_prisma was removed                        |
        | pr.steward "on"                               | pr.steward must be "off" or "shadow"                       |
        | two [[slack.workspaces]] with the same name   | every [[slack.workspaces]] entry needs its own workspace name |

    Scenario Outline: Slack messages_dir and raw_path fill each other
      Given the [slack] block sets <given>
      When the config loads
      Then messages_dir and raw_path name the same capture

      Examples:
        | given                                   |
        | messages_dir "~/cap/alpha"              |
        | raw_path "~/cap/alpha/messages.jsonl"   |

    Scenario: A feature toggle rewrites the config file
      Given the config file sets "tickets = false"
      When the feature "tickets" is toggled on
      Then the file reads "tickets = true"
      And the loaded config has features.tickets true

    Scenario: Repositories come from workspace.repos or projects_dir
      Given workspace.projects_dir holds git repos "app-repo" and "infra-repo" and a plain folder
      And workspace.exclude lists "infra-repo"
      Then get_repos returns only "app-repo"

  Rule: Paths and the timezone come from the environment

    Scenario Outline: State paths
      Given <env>
      Then the state root is <root> and the database is <db>

      Examples:
        | env                                  | root            | db                    |
        | no FRSHTY_ROOT and no FRSHTY_DB      | ~/.frshty       | ~/.frshty/frshty.db   |
        | FRSHTY_ROOT "/srv/state"             | /srv/state      | /srv/state/frshty.db  |
        | FRSHTY_DB "/var/lib/frshty/frshty.db" | ~/.frshty      | /var/lib/frshty/frshty.db |

    Scenario Outline: FRSHTY_TIMEZONE sets the server calendar day
      Given FRSHTY_TIMEZONE is "<value>"
      Then the local zone is "<zone>"

      Examples:
        | value               | zone                |
        |                     | UTC                 |
        | America/Los_Angeles | America/Los_Angeles |
        | Not/AZone           | UTC                 |

    Scenario: Stored timestamps stay in UTC
      Given FRSHTY_TIMEZONE is "America/Los_Angeles"
      Then today_local returns the Los Angeles date
      And now_utc returns a UTC datetime

  Rule: The instance registry refuses duplicates

    Scenario: Two configs with one instance key are refused
      When the registry adds two configs with job.key "alpha"
      Then a ValueError "duplicate instance_key: alpha" is raised

    Scenario: Two instances cannot claim one Slack workspace
      When the registry adds "alpha" and "beta" with slack.workspace "team-ws"
      Then a ValueError says "slack workspace team-ws already claimed by alpha"

    Scenario Outline: Discovery skips scratch and example configs
      Given the config folder holds "<file>"
      Then discovery <result> it

      Examples:
        | file                  | result   |
        | alpha.toml            | lists    |
        | test.toml             | skips    |
        | alpha-test.toml       | skips    |
        | alpha.example.toml    | skips    |
        | example.toml          | skips    |
        | discovery.toml        | skips    |

  Rule: An instance that cannot prove its commit identity is not loaded

    Scenario: An instance without a [git] block is never gated
      Given instance "alpha" has no [git] block
      When the event system starts
      Then instance "alpha" is loaded

    Scenario: A verified identity is written to every repo
      Given instance "alpha" sets [git] name "Stest Dremand" and email "stest@example.test"
      When the event system starts
      Then every repo of "alpha" has local user.name and user.email set to that identity
      And every linked worktree reports that identity for author and committer
      And a "git_identity_set" event with category "noise" is written per repo

    Scenario Outline: An unprovable identity drops the instance
      Given instance "alpha" <problem>
      When the event system starts
      Then a "<event>" event is written
      And instance "alpha" is not loaded
      And an "instance_not_loaded" event is written
      And the scheduler rows of "alpha" are deleted with a "scheduler_rows_dropped" event

      Examples:
        | problem                                                       | event                     |
        | sets [git] name but no email                                  | git_identity_incomplete   |
        | sets GIT_AUTHOR_NAME in [llm.claude.env]                      | git_identity_env_conflict |
        | names a repo path that does not exist                         | git_identity_error        |
        | has a worktree-local identity that outranks the repo config   | git_identity_unverified   |

    Scenario: Two instances claiming one clone with two identities both fail
      Given instances "alpha" and "beta" share one git directory
      And "alpha" claims "Stest Dremand" and "beta" claims "Ceark Traipeax"
      When the event system starts
      Then a "git_identity_collision" event is written for each
      And neither instance is loaded
      And no repo is half written

    Scenario: Two instances that agree on one clone both load
      Given instances "alpha" and "beta" share one git directory with the same identity
      When the event system starts
      Then both instances are loaded

    Scenario: A single-instance server refuses to start without its identity
      Given the single config "alpha" fails its identity check
      When frshty.py starts
      Then it exits with "refusing to start: instance 'alpha' could not prove its commit identity."

    Scenario: A --multi host of an unloaded instance answers 503
      Given "beta" in a --multi start fails its identity check and sets host "beta.example.test"
      When a request arrives with Host "beta.example.test"
      Then the response status is 503
      And a "host_route_disabled" event was written at start

  Rule: start_events starts each thread once

    Scenario: A second call returns the same registry
      Given the event system started
      When start_events runs again
      Then it returns the existing instances and starts nothing new

    Scenario: Start-up marks model calls the restart killed
      Given claude_invocations rows with status "running" or "queued"
      When the event system starts
      Then each row except function "work_task" gets status "error" and output ending "[killed by restart]"

    Scenario: Normal start-up runs every thread
      When the event system starts
      Then the worker pool, the dispatcher, the beat thread and the "cron-ticker" thread run
      And an "events_started" event names the instance count, worker count, "cron=240s" and "beat=60s"

    Scenario: A zero interval turns the beat or the cron off
      When the event system starts with cron_interval 0 and beat_interval 0
      Then no beat thread and no cron ticker start
      And "events_started" says "cron=off" and "beat=off"

  Rule: Standby runs the board and nothing else

    Background:
      Given FRSHTY_STANDBY is "1"

    Scenario: Standby starts no worker, dispatcher, beat or cron
      When the event system starts
      Then the instances are loaded
      And no worker pool, dispatcher, beat thread or cron ticker runs
      And no recurring row is seeded
      And an "events_standby" event is written

    Scenario Outline: Standby answers only reads
      When a <method> request reaches the board
      Then the response is <outcome>

      Examples:
        | method  | outcome                                                                          |
        | GET     | served                                                                           |
        | HEAD    | served                                                                           |
        | OPTIONS | served                                                                           |
        | POST    | 503 with error "this instance runs in standby and only shows its board"          |
        | DELETE  | 503 with error "this instance runs in standby and only shows its board"          |

    Scenario Outline: Standby closes every websocket but the VNC viewer
      When a websocket opens on "<path>"
      Then the websocket is <outcome>

      Examples:
        | path                     | outcome            |
        | /ws/vnc/:99              | passed through     |
        | /ws/terminal/ABC-123     | closed with 1013   |

  Rule: A drain signal finishes live jobs before the process exits

    Scenario: SIGUSR1 starts the drain on its own thread
      Given the drain handler is installed
      When the process receives SIGUSR1
      Then drain_and_exit runs on a thread named "drain"

    Scenario: The drain stops claiming and waits up to 600 seconds
      Given jobs 41 and 42 are live
      When the drain runs with its default timeout
      Then a "drain_started" event says it waits up to 600 seconds
      And no worker claims a new job
      And the board keeps answering requests

    Scenario: No live job left ends the drain at once
      Given no job is live
      When the drain runs
      Then a "drain_finished" event is written
      And the process sends itself SIGTERM

    Scenario: Jobs still live at the deadline are named
      Given jobs 41 and 42 are still live at the deadline
      When the drain runs
      Then a "drain_deadline_passed" event names "job_ids=41,42"
      And the process sends itself SIGTERM

    Scenario: A process still alive 30 seconds after SIGTERM exits hard
      When the server is still running 30 seconds after the drain sent SIGTERM
      Then a "drain_exit_forced" event is written
      And the process exits with code 1

    Scenario: A second drain call returns at once
      Given a drain is running
      When the drain is called again
      Then the second call returns without draining
