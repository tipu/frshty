Feature: Task worktrees and the write gate
  A code task must not run in a shared checkout, because other agents hold
  uncommitted work there. The board plans where each launch runs, creates a
  git worktree for the task when a single writable repository resolves, and
  denies an edit that walks back into a shared checkout. The sweep reclaims a
  worktree only when it can prove nothing is left in it.
  Source: services/work_worktree.py, services/work_launch.py, scripts/work_hook.py, web/work.py, tests/features/test_work_worktree.py, tests/features/test_work_worktree_gates.py, tests/features/test_work_worktree_launch.py

  Background:
    Given the project app-repo holds one git repository app-repo
    And the shared checkout of app-repo is writable

  Rule: The plan picks the first matching rule and writes nothing

    Scenario Outline: Where one launch runs
      Given <situation>
      When the board plans the launch
      Then the plan rule is "<rule>"
      And the plan creates a worktree: <create>

      Examples:
        | situation                                                                    | rule | create |
        | the task already has a worktree that exists on disk                          | R1   | no     |
        | the resolved directory is already a git worktree                             | R2   | no     |
        | the resolved directory is a ticket directory holding a worktree              | R3   | no     |
        | no directory is named and the objective names a ticket with a worktree       | R4   | no     |
        | the task selects app-repo and a single writable repository resolves          | R5   | yes    |
        | the task selects a project that holds two repositories and no repo is picked | R6   | no     |
        | the task selects app-repo with the worktree opt-out                          | R6   | no     |
        | the single repository has a git directory this process cannot write          | R6   | no     |

    Scenario: A repo pick narrows a project with several repositories
      Given the task selects a project holding the repositories api and web
      When the board plans the launch with the repo pick "web"
      Then the plan rule is "R5"
      And the plan names the repository web

    Scenario: The worktree opt-out is stored on the item
      When the operator launches a task with "no_worktree" true
      Then the item has worktree_opt_out set to 1
      And the run starts in the resolved directory, not a worktree

  Rule: A worktree is created on a branch named for the task

    Scenario Outline: The branch name of a task
      Given the project config sets the branch prefix "<prefix>"
      When the board creates a worktree for item 42 with the objective "Fix the login page"
      Then the branch is "<branch>"

      Examples:
        | prefix | branch                       |
        |        | work-42-fix-the-login-page   |
        | stest  | stest/work-42-fix-the-login-page |

    Scenario: The worktree starts from the fetched base branch
      Given the project config names the base branch "main"
      When the board creates a worktree for item 42
      Then it fetches origin main
      And it creates the branch from "origin/main", else "main", else "HEAD"
      And it adds the worktree and installs the project dependencies
      And it records a work_worktrees row with the origin "created"

    Scenario: A project with no config uses origin/HEAD for the base
      Given the repository has no project config and origin/HEAD points to "origin/trunk"
      Then the base branch is "trunk"
      But a repository with no origin/HEAD uses "main"

    Scenario: The worktree is idempotent per task and repository
      Given item 42 already has a worktree row for app-repo on the branch it expects
      When the board creates a worktree for item 42 again
      Then it returns the same row

    Scenario: A branch the canonical checkout holds moves to the next candidate
      Given the canonical checkout has the branch "work-42-fix" checked out
      When the board creates a worktree for item 42 with the objective "Fix"
      Then the branch is "work-42-fix-2"

    Scenario: Every candidate branch is taken
      Given the candidates "work-42-fix" through "work-42-fix-9" are all held by the canonical checkout
      When the board creates a worktree for item 42 with the objective "Fix"
      Then no worktree is made
      And the event "work_worktree_failed" says "no free branch name for app-repo; the task stays in" the shared checkout

    Scenario Outline: A directory already at the worktree path
      Given the worktree path of item 42 already holds <occupant>
      When the board creates a worktree for item 42
      Then the result is <result>

      Examples:
        | occupant                                         | result                                   |
        | nothing                                          | a new worktree                           |
        | an empty directory                               | a new worktree                           |
        | a worktree of app-repo on the expected branch    | the existing worktree, reused            |
        | a file that is not a directory                   | an error naming "a file that is not a directory" |
        | a directory that is not a git checkout           | an error naming "a directory that is not a git checkout" |
        | a separate clone of app-repo                     | an error naming "a separate clone"       |
        | a worktree of app-repo on another branch         | an error naming "a worktree of the same repository on" |

    Scenario: A launch never fails because a worktree could not be made
      Given the worktree add fails
      When the operator launches a task with the project app-repo
      Then the run starts in the directory the plan already had
      And the event "work_worktree_failed" is emitted

    Scenario: The brief tells the agent where its worktree is
      Given item 42 runs in a worktree on the branch "work-42-fix" from "main"
      Then the brief holds the section "## Working tree"
      And it says "You are in a git worktree for this task"
      And it says "Do not detach HEAD"
      And it names the shared checkout and says "Do not edit it"

    Scenario: A follow-up in its source worktree adopts it
      Given item 7 created a worktree
      When a follow-up item 8 starts in that worktree
      Then a work_worktrees row is recorded for item 8 with the origin "reused_worktree"

  Rule: The write gate keeps an edit out of a shared checkout

    Scenario Outline: The write gate decides on one write tool call
      Given a work-board session of item 42 without the worktree opt-out
      When the agent calls the tool "<tool>" on <target>
      Then the write is <decision>

      Examples:
        | tool         | target                                          | decision |
        | Edit         | a file in the shared checkout of app-repo       | denied   |
        | Write        | a new file in the shared checkout of app-repo   | denied   |
        | MultiEdit    | a file in the shared checkout of app-repo       | denied   |
        | NotebookEdit | a notebook in the shared checkout of app-repo   | denied   |
        | Edit         | a file in a git worktree                        | allowed  |
        | Write        | a file outside any git checkout                 | allowed  |

    Scenario: A denied write names the worktree the board made
      Given a work-board session of item 42
      When the agent edits a file in the shared checkout of app-repo
      Then the hook posts the repository to "/api/work/items/42/worktree"
      And the deny reason says "Write blocked by the work-layer write gate"
      And the deny reason names the worktree path and branch
      And a "write_gate" event with the verdict "fail" is recorded

    Scenario: A task with the worktree opt-out may write in the shared checkout
      Given a work-board session of item 42 with the worktree opt-out
      When the agent edits a file in the shared checkout of app-repo
      Then the write is allowed

    Scenario: A repository no project owns is the agent's own clone
      Given the agent edits a file in a clone that no project owns
      When the board answers "shared" false
      Then the write is allowed

    Scenario: The write gate denies when the board address is unknown
      Given the board file is missing and the run recorded no board url
      When the agent edits a file in the shared checkout of app-repo
      Then the deny reason says "the address of the work board could not be resolved"

    Scenario: The write gate denies when the board refuses a worktree
      Given the board answers the worktree request with status 409
      When the agent edits a file in the shared checkout of app-repo
      Then the deny reason says "the work board refused to create a worktree for this task"
      And it holds "the board answered 409"

    Scenario: The board address in the board file outranks the recorded one
      Given the board file names one address and the run recorded another
      When the hook requests a worktree
      Then it tries the board file address first

    Scenario: A gate error denies the write
      Given the write gate raises an error while it decides
      When the agent edits a file
      Then the deny reason says "the gate could not decide"

  Rule: The worktree endpoint serves the gates

    Scenario Outline: The worktree endpoint answers a gate
      When the hook posts to "/api/work/items/42/worktree" <body>
      Then the response is <response>

      Examples:
        | body                                             | response                                                |
        | with an empty repo_path                          | status 400 with the error "repo_path is required"       |
        | with a repository that no project owns           | "shared" false with that repository root                |
        | with the shared checkout of app-repo             | the path, branch, base_branch and repo_path of the worktree |
        | with a path that is not in a git checkout        | status 409 with the error naming "is not in a git checkout" |

    Scenario: A worktree handed out mid-session moves the run
      When the hook gets a worktree for item 42
      Then the newest run of item 42 records the worktree as its cwd

  Rule: The sweep reclaims a created worktree only when nothing is lost

    Scenario: A worktree whose directory is gone is marked removed
      Given a created worktree row whose directory no longer exists
      When the worktree sweep runs
      Then the row is marked removed with the result "already gone"

    Scenario Outline: The sweep keeps a worktree
      Given a created worktree of item 42
      And <condition>
      When the worktree sweep runs
      Then the worktree is kept

      Examples:
        | condition                                                          |
        | item 42 is open                                                    |
        | item 42 is done and was updated less than 7 days ago               |
        | item 42 is done 7 days ago but its session is alive                |
        | a follow-up that runs in the same directory is still open          |
        | the worktree holds uncommitted files                               |
        | the worktree holds an ignored .env file                            |
        | the worktree holds an ignored png file                             |
        | HEAD is detached rather than on the recorded branch                |
        | the branch is ahead of its base and origin does not hold its HEAD  |
        | the git link of the worktree is broken                             |
        | the worktree holds an initialized submodule                        |

    Scenario: An archived task frees its worktree at once
      Given a created worktree of item 42
      And item 42 is archived
      And the worktree is clean and on its branch with no commits ahead of base
      When the worktree sweep runs
      Then the worktree is removed and its branch is deleted
      And the row is marked removed

    Scenario: A merged branch is removed once origin holds its HEAD
      Given a created worktree of item 42 done 8 days ago
      And the branch is ahead of base but origin holds its HEAD
      When the worktree sweep runs
      Then the worktree is removed

    Scenario: An ignored file inside a dependency directory does not keep a worktree
      Given the only ignored file is "node_modules/pkg/icon.png"
      Then that file is not a reason to keep the worktree

    Scenario: A reused or adopted worktree is never removed by the sweep
      Given a worktree row with the origin "reused_worktree"
      When the worktree sweep runs
      Then that row is not considered

    Scenario: A broken worktree is reported once
      Given git status fails in a worktree
      When the worktree sweep runs twice
      Then the event "work_worktree_fault" is emitted once

    Scenario: An untracked task worktree is removed after its tasks are archived
      Given an agent made a git worktree under the work-42 folder of the task worktree root
      And no work_worktrees row names it
      And item 42 was archived 7 days ago and has no live session
      And the tree is clean and origin holds its HEAD
      When the untracked worktree sweep runs
      Then the worktree is removed and its branch is deleted

    Scenario: An untracked worktree locked by another owner is kept
      Given an untracked worktree locked with a reason that is not frshty's
      When the untracked worktree sweep runs
      Then the worktree is kept
