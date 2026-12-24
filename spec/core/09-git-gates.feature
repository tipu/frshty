Feature: Git seam with write, commit, push and merge gates
  The work hook runs before each tool call of an agent session.
  The write and commit gates keep an agent out of a shared checkout.
  The commit gate removes agent attribution and keeps the work item id out of history.
  The push gate lints and tests every repository a push targets.
  The merge gate enforces the auto_merge rule of each project.
  frshty commits never bypass pre-commit hooks, and a pre-push hook rejects a client or person name.
  Source: scripts/work_hook.py, services/work_launch.py, core/git_util.py, scripts/git-hooks/pre-push, scripts/name_guard.py, tests/test_name_guard.py, tests/core/test_commit_no_bypass.py, tests/core/test_commit_outcome.py, tests/features/test_work_commit_gate.py, tests/features/test_work_worktree_gates.py, tests/features/test_work_push_gate.py

  Background:
    Given the work hook reads the database at FRSHTY_DB or "<FRSHTY_ROOT>/frshty.db"
    And session "s-1" is a run of work item 12 on the work board

  Rule: The hook ignores input it cannot act on

    Scenario: Input without a session id or event name allows the call
      When the hook receives JSON with no session_id
      Then it prints nothing and exits with code 0

    Scenario: A session that is not a work run is not gated
      Given session "s-9" has no row in work_runs
      When session "s-9" runs a Bash "git commit -m fix" in a shared checkout
      Then the hook prints nothing

    Scenario: An unreadable database still guards correspondence
      Given the database cannot be read
      And the personal instance forbids messaging a person
      When a session runs a Bash command that sends a message to a person
      Then the hook denies the call

    Scenario: A crash in the hook is recorded and does not block
      Given the hook raises an error while handling a Stop event
      Then the error is recorded as a hook error on the event feed
      And the hook exits with code 0

  Rule: The write gate keeps writes out of a shared checkout

    Scenario Outline: A write tool into a shared checkout is denied with a worktree
      Given "/src/app-repo" is a shared checkout that a project owns
      And the board returns worktree "/wt/work-12/app-repo" on branch "work-12"
      When session "s-1" calls <tool> on "/src/app-repo/main.py"
      Then the hook denies the call
      And the reason names "/wt/work-12/app-repo" and branch "work-12"
      And a "write_gate" event with result "fail" is recorded for the session

      Examples:
        | tool         |
        | Edit         |
        | Write        |
        | MultiEdit    |
        | NotebookEdit |

    Scenario Outline: Writes the write gate allows
      Given <case>
      When session "s-1" calls Write on that path
      Then the hook allows the call

      Examples:
        | case                                                                 |
        | the path lies outside every git checkout                             |
        | the path lies in a linked worktree                                   |
        | the work item opted out of worktrees                                 |
        | the board answers that no project owns the repository                |

    Scenario: A write is denied when the board address is unknown
      Given board.json is missing and the run recorded no board_url
      When session "s-1" calls Write in a shared checkout
      Then the hook denies the call with a reason that names the board file

    Scenario: A board refusal is final
      Given the board answers HTTP 409 to the worktree request
      When session "s-1" calls Write in a shared checkout
      Then the hook denies the call with "the board answered 409"
      And the hook does not try the next board address

    Scenario: The board file outranks the address the run recorded
      Given board.json names "http://127.0.0.1:7000" and the run recorded "http://127.0.0.1:7001"
      When the hook requests a worktree
      Then it asks "http://127.0.0.1:7000/api/work/items/12/worktree" first

    Scenario: A gate that cannot decide denies
      Given the write gate raises an exception
      When session "s-1" calls Write in a shared checkout
      Then the hook denies with "the gate could not decide"

  Rule: The commit gate removes attribution and keeps commits out of a shared checkout

    Scenario: The gate runs for a command that names commit in any quoting
      When session "s-1" runs Bash "git c'ommit' -m fix"
      Then the commit gate runs

    Scenario: An attribution trailer is stripped and the commit goes through
      Given session "s-1" works in its own worktree
      When it commits with a multi-line message whose last line is a "Co-Authored-By:" trailer
      Then the hook allows the call with an updated command that drops the trailer line
      And the reason tells the agent that the attribution was removed
      And a "commit_gate" event with result "stripped" is recorded

    Scenario: An attribution the gate cannot strip is denied
      Given the commit command is one line whose only message is attribution
      When session "s-1" commits
      Then the hook denies with a reason that starts "Commit blocked by the work-layer commit gate: the message credits the agent"

    Scenario: A commit into a shared checkout is denied
      Given session "s-1" has cwd "/src/app-repo", a shared checkout
      When it runs Bash "git commit -am fix"
      Then the hook denies with a reason that names a worktree for the task
      And a "commit_gate" event with result "fail" is recorded

    Scenario: A stripped message does not carry a commit into the shared checkout
      Given session "s-1" has cwd "/src/app-repo", a shared checkout
      When it commits a message with an attribution trailer
      Then the hook denies the call

    Scenario: A commit message that names the work item id is denied
      Given the project of work item 12 keeps the task id out of history
      When session "s-1" commits with message "work-12 fix parser"
      Then the hook denies with a reason that names work item id 12

    Scenario: A commit in a repo no project owns is allowed
      Given the board answers that no project owns the repository
      When session "s-1" commits in that repository
      Then the hook allows the call with reason "no project owns this repository"

  Rule: The push gate lints and tests every pushed repository

    Scenario: Lint failure denies before the tests run
      Given the outgoing files fail the repository pre-commit hooks
      When session "s-1" runs Bash "git push"
      Then the hook denies with a reason that names lint
      And the test suite does not run
      And a "push_gate" event with result "fail" is recorded

    Scenario: A failing suite denies the push
      Given lint passes and the test suite fails
      And the suite passes at the merge base
      When session "s-1" pushes
      Then the hook denies with a reason that names the test suite and its tail

    Scenario: A suite already red at the merge base allows the push
      Given lint passes and the test suite fails
      And the suite also fails at the merge base
      When session "s-1" pushes
      Then the hook allows the push
      And a "push_gate" event with result "already_red" is recorded

    Scenario: A push with no outgoing change skips the suite
      Given the repository has no file change against its upstream
      And the command line runs no commit
      When session "s-1" pushes
      Then the push is allowed with reason "no outgoing change in this repository"

    Scenario: A commit and push on one line still runs the suite
      When session "s-1" runs Bash "git commit -m fix && git push"
      Then the push gate runs the test suite

    Scenario: A push whose repository cannot be resolved is allowed and recorded
      Given the push starts in a folder outside any repository
      When session "s-1" pushes
      Then the push is allowed with reason "no repository resolved"
      And a "push_gate" event with result "skipped" is recorded

    Scenario: All pushes on one line share one 2640 second budget
      When a command line runs two pushes
      Then each push is gated in order and the first deny wins
      And the tests of one push run for at most 2400 seconds

    Scenario Outline: Lint status decides the push
      Given the lint step reports "<status>"
      Then lint <decision> the push

      Examples:
        | status         | decision |
        | pass           | passes   |
        | no_config      | passes   |
        | skipped        | passes   |
        | hook_failed    | denies   |
        | tooling_failed | denies   |

  Rule: The merge gate enforces the project merge rule

    Scenario: A PR merge on a project that needs a review is denied
      Given the project of work item 12 sets pr.auto_merge false
      And the operator did not ask for a merge
      When session "s-1" runs Bash "gh pr merge 7"
      Then the hook denies with a reason that starts "Blocked by the work-layer merge gate"
      And a "merge_gate" event with result "fail" is recorded

    Scenario: The operator asked for the merge
      Given the objective of work item 12 asks for the merge
      When session "s-1" runs Bash "gh pr merge 7"
      Then the hook allows the call
      And a "merge_gate" event with result "operator_asked" is recorded

    Scenario: Every selected project allows a merge
      Given every project of work item 12 sets pr.auto_merge true
      When session "s-1" runs Bash "gh pr merge 7"
      Then the hook allows the call with reason "every selected project allows a merge"

  Rule: frshty commits run the hooks and never bypass them

    Scenario: A repo with pre-commit config but no binary is a tooling failure
      Given app-repo has ".pre-commit-config.yaml" and no pre-commit binary in .venv/bin, ~/.local/bin, /usr/local/bin, /usr/bin or PATH
      When frshty commits in app-repo
      Then the outcome is "tooling_failed" in phase "locate_runner" with exit code 127
      And a "git_pre_commit_unavailable" event is written
      And no commit is made

    Scenario: Hooks that fail twice never reach git commit
      Given pre-commit run fails on both passes
      When frshty commits in app-repo
      Then the outcome is "hook_failed" in phase "hook_pass_2"
      And a "git_pre_commit_unresolved" event is written
      And git commit does not run

    Scenario: Auto-fixing hooks pass on the second run
      Given pre-commit run fixes files on the first pass and passes on the second
      When frshty commits in app-repo
      Then the fixed files are staged and the outcome is "committed"

    Scenario: A repo with no pre-commit config keeps its native hooks
      Given app-repo has no ".pre-commit-config.yaml"
      When frshty commits in app-repo
      Then git commit runs without "--no-verify"

    Scenario: commit_with_hooks with check raises on failure
      Given the hooks fail
      When commit_with_hooks runs with check true
      Then CalledProcessError is raised with the hook output

  Rule: The pre-push name guard rejects a client or person name

    Scenario: The hook runs the guard with the checkout venv first
      Given the checkout has ".venv/bin/python"
      When git runs scripts/git-hooks/pre-push
      Then it runs "scripts/name_guard.py pre-push" with that python
      And it falls back to python3 when the venv python is missing

    Scenario: A clean push passes
      Given the term list holds "didrondlyco"
      When a push carries no term
      Then the guard exits with code 0

    Scenario Outline: A term anywhere in the new objects rejects the push
      Given the term list holds "didrondlyco"
      When a push carries the term in <place>
      Then the guard prints "name guard: the push carries a client or person name."
      And it exits with code 1

      Examples:
        | place                       |
        | the branch name             |
        | a pushed tag                |
        | a commit author             |
        | a commit message            |
        | a file path                 |
        | a renamed file path         |
        | a file body                 |

    Scenario: A term inside a longer word passes
      Given the term list holds "didrondly"
      When a push carries the word "didrondlyco"
      Then the guard exits with code 0

    Scenario: Content the remote already holds is not scanned again
      Given the remote already holds a commit with the term
      When a push adds a clean commit on top
      Then the guard exits with code 0

    Scenario: A branch deletion passes
      When a push deletes a branch
      Then the guard exits with code 0

    Scenario: A missing or empty term list rejects the push
      Given config/name_guard_terms.tsv is missing and FRSHTY_NAME_TERMS is unset
      When a push runs
      Then the guard prints "name guard: no terms in <path>; the push is rejected."
      And it exits with code 1

    Scenario: The term file takes the first column and skips comment lines
      Given the term file holds "Didrondly Co<TAB>crm", "# note" and an empty line
      Then the terms are exactly "didrondly co"
