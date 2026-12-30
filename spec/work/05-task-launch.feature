Feature: Launching, resuming and stopping an agent run on a task
  The operator types an objective into the intake box of the work board.
  The board validates the launch, writes a work item, opens a tmux pane named
  work-<item id>, seeds the agent with a launch brief and kicks it off.
  A proposal, a follow-up and a resume go through the same launch path.
  Source: services/work_launch.py, services/work_artifacts.py, web/work.py, tests/features/test_work_codex.py, tests/features/test_work_cancel.py, tests/features/test_work_intake_images.py, tests/features/test_work_project_filter.py, tests/features/test_work_project_routing.py, tests/features/test_work_continue.py, tests/api/test_work_launch_command.py

  Background:
    Given the board instance is loaded as the personal instance
    And the board lists the projects app-repo and limairkco

  Rule: A launch is validated before any work item is written

    Scenario Outline: The intake refuses an invalid launch
      When the operator posts to "/api/work/intake" with <input>
      Then the response status is <status>
      And the error reads "<error>"
      And no work item is written

      Examples:
        | input                                  | status | error                                                 |
        | an empty objective                     | 400    | empty objective                                       |
        | the agent "gemini"                     | 400    | unknown agent: gemini                                 |
        | the cwd "/no/such/dir"                 | 400    | cwd does not exist: /no/such/dir                      |
        | a valid objective and no board config  | 503    | personal instance not loaded; work layer is read-only |

    Scenario: The agent name defaults to claude and is matched case-insensitively
      When the operator launches "Fix the login page" with the agent "  CODEX "
      Then the run is recorded with the provider "codex"

    Scenario: Two selected projects that pin their own agent environment are refused
      Given the projects app-repo and limairkco each pin their own claude environment
      When the operator launches a claude task with both projects selected
      Then the error reads "projects app-repo, limairkco each pin their own claude environment; select one of them"

    Scenario: One selected project that pins an environment runs with its account
      Given the project limairkco pins a claude config_dir
      When the operator launches a claude task with the project limairkco
      Then the run records the env_key "limairkco"
      And the run records that config directory

    Scenario: A task with no environment-pinning project runs on the default account
      When the operator launches a claude task with the project app-repo
      Then the run records an empty env_key

  Rule: The working directory resolves from the caller, the single project, or the workspace root

    Scenario Outline: The working directory of a launch
      Given the operator names the cwd "<cwd>" and selects <projects>
      When the launch resolves
      Then the plan starts in <resolved>

      Examples:
        | cwd        | projects                       | resolved                              |
        | /work/repo | no project                     | /work/repo                            |
        |            | only the project app-repo      | the root directory of app-repo        |
        |            | the projects app-repo and limairkco | the workspace root of the board config |
        |            | no project                     | the workspace root of the board config |

  Rule: The launch brief carries the objective and every rule of the run

    Scenario: The brief names the objective and the work item
      When the operator launches item 42 with the objective "Fix the login page"
      Then the brief starts with "# Work item 42"
      And the brief holds the section "## Objective" with "Fix the login page"

    Scenario: The brief lists each selected project and its rule files
      Given the project app-repo holds a CLAUDE.md file
      When the operator launches a task with the project app-repo
      Then the brief holds the section "## Context sources"
      And it lists "- Project app-repo: workspace <root>, repos: <repos>, rules: <file>"
      And it tells the agent to read every listed rules file before anything else

    Scenario: The Slack archive is named when the operator ticks Slack
      When the operator launches a task with Slack on
      Then the brief names the archive "messages/<workspace>/filtered.jsonl" under the slack_int directory
      And the item contexts end with the label "slack_int"

    Scenario: The brief for a follow-up names the previous work item
      Given work item 7 finished with the summary "Login fixed" and one artifact
      When the operator launches a follow-up of work item 7
      Then the brief holds the section "## Previous work item"
      And it reads "This job follows completed work item 7"
      And it lists the artifacts that job produced

    Scenario: A follow-up of an unknown source is refused
      When the operator launches a task with source work item 999
      Then the error reads "unknown source work item: 999"

    Scenario Outline: The brief carries the fixed rules of a run
      When the operator launches a task
      Then the brief contains "<text>"

      Examples:
        | text                                                           |
        | If the objective is a question, answer it and stop             |
        | Never wait on `pgrep -f <pattern>`                             |
        | waiting on PR #N checks                                        |
        | state a one-line checkpoint that starts with `Checkpoint:`     |
        | ARTIFACT: /absolute/path - one-line description                |
        | Never add a session link, a Co-Authored-By trailer             |
        | end your final message with the single line WORK_DONE          |

    Scenario: The brief carries the live check rule only when live checks are on
      Given live checks are enabled in the board config
      When the operator launches a task
      Then the brief contains the rule that starts "When your change is deployed, print one line starting LIVE_CHECK:"

    Scenario: The delivery rule stops at the pull request on a project that holds merges
      Given the project limairkco does not allow a merge
      When the operator launches a task with the project limairkco
      Then the brief says "Stop at the pull request"
      And the brief says "A merge on limairkco needs an operator review"

    Scenario: The delivery rule tells the agent to merge on a project that allows it
      Given the project app-repo sets auto_merge = true in its [pr] block
      When the operator launches a task with the project app-repo
      Then the brief says "merge it when it is mergeable"

    Scenario Outline: The work item id rule depends on the projects
      When the operator launches item 42 with <projects>
      Then the brief <presence> the rule "Never write the work item id 42 in a commit message"

      Examples:
        | projects                         | presence          |
        | only the project frshty          | does not contain  |
        | the project app-repo             | contains          |
        | the projects frshty and app-repo | contains          |

    Scenario Outline: The other model cross-checks a code change
      When the operator launches a <agent> task
      Then the brief tells the agent to double check a code change with <other>
      And the brief sends the same question to deepseek in the same pass
      And the brief says "Run at most four passes in total"
      And the brief says "If you changed no code, do not run <other> or deepseek"

      Examples:
        | agent  | other  |
        | claude | codex  |
        | codex  | claude |

    Scenario: Agy reviews beside the others when the board asks for it
      Given the board config sets [work] agy_review = true
      When the operator launches a claude task
      Then the brief sends the same question to agy as a third reviewer

    Scenario: Deepseek leaves the brief when the board turns it off
      Given the board config sets [llm] deepseek = false
      And the board config sets [work] agy_review = true
      When the operator launches a claude task
      Then the brief does not name deepseek
      And the brief sends the same question to agy as a second reviewer

    Scenario: The detail payload carries the launch command
      Given the run of work item 42 wrote its launch command file
      When the operator requests "/api/work/items/42/detail"
      Then the field "launch_command" holds that command line
      But a run with no recorded command reports an empty "launch_command"

  Rule: The operator can paste images into the intake box

    Scenario: Pasted images are stored and named in the brief
      When the operator launches a task with two pasted png images
      Then the images are written to "work-<id>/intake/pasted-1.png" and "pasted-2.png" in the artifact store
      And the brief holds the section "## Attached images" with both paths
      And the brief says "Read every one of them before you start."

    Scenario Outline: A paste the board cannot store refuses the launch
      When the operator launches a task with <images>
      Then the error reads "<error>"
      And no work item is written

      Examples:
        | images                              | error                                                         |
        | nine images                         | too many images: 9; at most 8 per task                        |
        | an image of type image/bmp          | image 1 has unsupported type image/bmp; paste a png, jpeg, gif or webp |
        | an image with no type               | image 1 has unsupported type (none); paste a png, jpeg, gif or webp |
        | an image that is not base64         | image 1 is not valid base64                                   |
        | an image with empty data            | image 1 is empty                                              |
        | an image over 10485760 bytes        | image 1 is 10485761 bytes, over the 10485760 byte limit       |
        | a value that is not a list          | images must be a list                                         |
        | a list holding a string             | image 1 is not an object                                      |

    Scenario: An image write that fails cancels the new item
      Given the artifact folder cannot be written
      When the operator launches a task with one pasted png image
      Then the work item is canceled
      And the response status is 500
      And the error starts with "launch failed: pasted images could not be stored"

  Rule: The run starts in a tmux pane and is kicked off in the background

    Scenario: A successful launch returns the run
      When the operator launches item 42 with the claude agent
      Then the item is written with the instance key of the board and state "agent_working"
      And a run is written with the tmux key "work-42" and a new session id
      And the response holds "item_id", "run_id", "session_id", "tmux_key", "state", "agent", "cwd" and "worktree"
      And the response "counts" holds the size of every board group

    Scenario: A pane that does not start fails the launch
      Given tmux reports the session of work-42 is not alive after the launch
      When the operator launches item 42
      Then the run is marked launch failed with "RuntimeError: tmux session did not start"
      And the response status is 500
      And the error starts with "launch failed:"

    Scenario: A task canceled while its launch materializes gets no agent
      Given the operator cancels item 42 while its worktree is being created
      When the launch reaches the tmux step
      Then no run is written
      And the error reads "the task was canceled before its agent started"

    Scenario: A working directory removed before the pane opens is rebuilt
      Given the worktree of item 42 is removed after it was materialized
      When the launch reaches the tmux step
      Then the worktree is rebuilt from its recorded row
      And the pane opens in the rebuilt directory

    Scenario: The claude kickoff sends the first prompt
      Given a claude agent comes up in the pane
      When the kickoff sees the agent running
      Then it sends "Begin the objective from your system prompt now."

    Scenario: The codex kickoff sends no prompt
      Given a codex agent comes up in the pane
      When the kickoff sees the agent running
      Then it answers the codex directory trust question if it shows
      And it sends no prompt

    Scenario: A kickoff that never sees the agent fails the run
      Given the agent never runs in the pane during 30 polls of 3 seconds
      When the kickoff ends
      Then the run is marked launch failed with "kickoff never delivered: claude did not start in the pane"

    Scenario: A newer kickoff supersedes an older one on the same pane
      Given a kickoff is polling the pane work-42
      When a relaunch starts a second kickoff on work-42
      Then the first kickoff stops without a prompt and without a failure

  Rule: A proposal launches only when the operator approves it

    Scenario: Approving a proposal starts its agent
      Given work item 50 is in the state "proposed"
      When the operator posts to "/api/work/items/50/approve"
      Then the item is claimed into "agent_working" with the event "proposal_approved"
      And the agent starts in the recorded launch directory with the recorded launch brief

    Scenario: An edited objective replaces the proposed one
      Given work item 50 is in the state "proposed"
      When the operator approves it with the objective "Fix only the header"
      Then the item objective is "Fix only the header"

    Scenario: Approving a task that is not proposed is refused
      Given work item 50 is in the state "done"
      When the operator posts to "/api/work/items/50/approve"
      Then the response status is 409
      And the error reads "work item 50 is not awaiting approval (state: done)"

    Scenario: A follow-up proposal runs on the agent of its source
      Given work item 50 is a proposal whose source ran on codex
      When the operator approves it with the agent "claude"
      Then the run is recorded with the provider "codex"

    Scenario: A launch that produced no run puts the proposal back
      Given work item 50 is in the state "proposed"
      And its launch fails before a run is written
      When the operator approves it
      Then the item state is "proposed" again

    Scenario: A recorded directory that is gone is dropped for a follow-up proposal
      Given work item 50 is a follow-up proposal whose recorded directory no longer exists
      When the operator approves it
      Then the launch resolves a new directory instead of refusing

  Rule: Another instance can file a proposal on this board

    Scenario: A proposal names known projects and runs in the first one
      When a peer posts to "/api/work/proposals" the objective "Bump the parser" and the projects "app-repo"
      Then a proposal is written with the contexts "app-repo"
      And its launch directory is the root of app-repo

    Scenario Outline: A proposal is refused
      When a peer posts to "/api/work/proposals" <body>
      Then the response status is <status>
      And the error reads "<error>"

      Examples:
        | body                                               | status | error                                         |
        | with an empty objective                            | 400    | empty objective                               |
        | with no projects                                   | 400    | unknown projects: none named                  |
        | with the project "nosuch"                          | 400    | unknown projects: nosuch                      |
        | with a proposal key that work item 12 holds        | 409    | work item #12 holds this proposal key         |

  Rule: A follow-up inherits from its finished source

    Scenario: A follow-up with no projects and no agent inherits both
      Given work item 7 is in the state "done" with the contexts "app-repo,slack_int" and ran on codex
      When the operator posts a follow-up of work item 7 with no projects and no agent
      Then the follow-up has the contexts "app-repo,slack_int"
      And the follow-up runs on codex
      And the follow-up has the source item 7

    Scenario: A follow-up with the same projects inherits the source worktree
      Given work item 7 is done and holds a live worktree
      When the operator posts a follow-up of work item 7 with the same projects
      Then the follow-up starts in the worktree of work item 7

    Scenario: A follow-up that changes the projects does not inherit the directory
      Given work item 7 is done with the contexts "app-repo"
      When the operator posts a follow-up of work item 7 with the projects "limairkco"
      Then the follow-up does not start in the directory of work item 7

    Scenario: A follow-up inherits the critical mark unless the caller sends one
      Given work item 7 is done and critical
      When the operator posts a follow-up of work item 7 with no critical value
      Then the follow-up is critical

    Scenario: A follow-up of an unfinished task is refused
      Given work item 7 is in the state "agent_working"
      When the operator posts a follow-up of work item 7
      Then the response status is 400
      And the error reads "source work item 7 is not done (state: agent_working)"

    Scenario: A thread launches a task from its newest finished member
      Given a thread with root 3 has no finished member
      When the operator posts to "/api/work/threads/3/tasks"
      Then the response status is 409
      And the error reads "no completed task in this thread yet; a new task continues a completed one"

  Rule: The operator can edit the projects of a task

    Scenario: An edit replaces the projects and keeps the Slack label
      Given work item 42 has the contexts "app-repo,slack_int"
      When the operator posts to "/api/work/items/42/projects" the projects "limairkco"
      Then the item contexts are "limairkco,slack_int"

    Scenario: An edit does not add the Slack label
      Given work item 42 has the contexts "app-repo"
      When the operator posts the projects "limairkco,slack_int"
      Then the item contexts are "limairkco"

    Scenario Outline: A bad edit is refused
      When the operator posts to "/api/work/items/<id>/projects" the body <body>
      Then the response status is <status>
      And the error reads "<error>"

      Examples:
        | id  | body                    | status | error                   |
        | 42  | with projects "x"       | 400    | projects must be a list |
        | 999 | with projects ["x"]     | 404    | unknown work item       |

  Rule: The intake routes a launch to the host that owns the project

    Scenario: Each project routes to its own host
      Given the peers limairkco and trihearkco each offer their own project
      When the operator selects the project trihearkco in the intake box
      Then the launch goes to the host trihearkco

    Scenario: A task with no project launches on the personal host
      When the operator selects no project
      Then the launch goes to the host personal

    Scenario: A project of another host replaces the selection
      Given the operator selected two projects of the personal host
      When the operator selects the project trihearkco
      Then the selection holds only trihearkco
      And the launch goes to the host trihearkco

    Scenario: A project whose host is down is not offered for launch
      Given the host of the project frshty does not answer
      Then the intake catalog does not offer frshty
      But the project filter still lists frshty

  Rule: Cancel stops the task and kills its pane

    Scenario: Cancel kills every tmux session of the task
      Given work item 42 is in the state "agent_working" with the pane work-42
      When the operator posts the action "cancel" for work item 42
      Then the item state is "canceled" with the stop reason "Canceled by the operator"
      And the item is archived in the same step
      And the open run is marked "stopped"
      And any kickoff polling work-42 is superseded
      And the tmux session work-42 is killed
      And the response lists "work-42" under "killed"

    Scenario Outline: Cancel is refused on a closed task
      Given work item 42 is in the state "<state>"
      When the operator posts the action "cancel" for work item 42
      Then the response status is 400
      And the error reads "<error>"
      And the tmux session is not killed

      Examples:
        | state     | error                                         |
        | canceled  | only an open task can be canceled             |
        | done      | only an open task can be canceled             |
        | needs_ack | only an open task can be canceled             |
        | proposed  | a proposal can only be approved or declined   |

    Scenario: A late kickoff failure does not revive a canceled task
      Given work item 42 was canceled while its kickoff was polling
      When the kickoff would report a failure
      Then the item stays "canceled"

  Rule: A session is suspended when idle and resumed on demand

    Scenario Outline: An idle finished session is suspended
      Given the tmux session term-work-42 has been idle for 30 minutes
      And work item 42 is in the state "<state>"
      When the suspend sweep runs
      Then the session of work item 42 is killed
      And the event "work_sessions_suspended" is emitted

      Examples:
        | state     |
        | done      |
        | needs_ack |
        | canceled  |

    Scenario: An open session is never suspended
      Given the tmux session term-work-42 has been idle for 2 hours
      And work item 42 is in the state "needs_you"
      When the suspend sweep runs
      Then the session of work item 42 is kept

    Scenario: A resume relaunches the agent on the recorded session id
      Given work item 42 has a run whose agent produced events and whose pane holds no agent
      When the operator posts to "/api/work/items/42/resume"
      Then the agent is relaunched with resume on the same session id in the run directory
      And the response is "resumed" true

    Scenario: A resume is a no-op while the agent still runs
      Given the agent of work item 42 is running
      When the operator resumes work item 42
      Then no agent is relaunched
      And the resume reports success

    Scenario: A canceled task is not resumed
      Given work item 42 is in the state "canceled"
      When the operator posts to "/api/work/items/42/resume"
      Then the response status is 409
      And the error reads "the agent session could not be restarted; open the terminal to see why"

    Scenario: A run that never reached an agent is launched again as a first run
      Given work item 42 is open and its run produced no agent event
      When the operator resumes work item 42
      Then the agent is launched as a first run on the same session id
      And a new kickoff starts on the pane

    Scenario: A resume refuses when the pinned project no longer loads
      Given the run of work item 42 recorded the env_key "limairkco"
      And the project limairkco no longer loads
      When the operator resumes work item 42
      Then no agent is relaunched
      And the event "work_agent_env_missing" is emitted

    Scenario: A task that had a worktree is never resumed in the shared checkout
      Given the worktree of work item 42 is gone and cannot be rebuilt
      When the operator resumes work item 42
      Then no agent is relaunched
      And the event "work_resume_failed" is emitted

    Scenario: A codex resume uses the recorded codex thread
      Given the codex run of work item 42 recorded an agent session id
      When the operator resumes work item 42
      Then codex resumes that thread

    Scenario: Restart restores every open session that lost its pane
      Given the host restarted and the panes of open tasks are gone
      When the board restores open sessions
      Then each open task whose run reached an agent is resumed
      And a proposed, finished, canceled or archived task is skipped
      And a codex run with no recorded thread id is skipped
      And each resumed task that was "agent_working" is told "frshty restarted and killed your session"

  Rule: A reply restarts a gone agent before it is sent

    Scenario: A reply to a task whose agent is gone resumes the session first
      Given work item 42 holds a question and its pane holds no agent
      When the operator posts the reply "yes" to "/api/work/items/42/reply"
      Then the session is resumed
      And the reply is sent once the agent runs and has settled for 4 seconds

    Scenario: A reply that cannot restart the agent is refused
      Given work item 42 holds a question and its session cannot be resumed
      When the operator posts the reply "yes"
      Then the response status is 409
      And the error reads "the agent session is gone and could not be restarted; open the terminal to see why"

    Scenario: An empty reply is refused
      When the operator posts the reply "  " to "/api/work/items/42/reply"
      Then the response status is 400
      And the error reads "empty reply"
