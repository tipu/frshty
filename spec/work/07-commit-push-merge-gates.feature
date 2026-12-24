Feature: Commit, push and merge gates on a work session
  A work-board session runs every Bash command through a pre-tool hook. A
  command that mentions commit, push or merge passes the commit gate, then
  the push gate, then the merge gate. The first denial wins. Each gate
  records its verdict as a work event on the task.
  Source: services/work_launch.py, scripts/work_hook.py, services/work_worktree.py, tests/features/test_work_commit_gate.py, tests/features/test_work_push_gate.py, tests/features/test_work_merge_gate.py, tests/features/test_work_worktree_gates.py

  Background:
    Given a work-board session of item 42 that runs in a worktree of app-repo

  Rule: The commit gate keeps agent attribution out of the history

    Scenario Outline: A commit message that credits the agent
      When the agent runs a git commit whose message holds "<text>"
      Then the commit gate matches the label "<label>"

      Examples:
        | text                                          | label                   |
        | https://claude.ai/code/session_abc            | agent session link      |
        | Claude-Session: abc                           | agent session trailer   |
        | Co-Authored-By: Claude <noreply@example.com>  | agent co-author trailer |
        | Generated with Claude Code                    | agent credit line       |
        | AI-generated                                  | agent authorship label  |

    Scenario: A message about agent code is not attribution
      When the agent commits with the message "run a work item with codex instead of claude"
      Then the commit gate allows the commit with the reason "no agent attribution"

    Scenario: The gate strips an attribution line and lets the commit through
      When the agent runs git commit with a heredoc message whose last line is "Co-Authored-By: Claude <noreply@example.com>"
      Then the gate returns the same command without that line
      And the decision is "allow"
      And a "commit_gate" event with the verdict "stripped" is recorded
      And the hook tells the agent "The work-layer commit gate removed the agent attribution from this commit message"

    Scenario: The gate strips attribution from a message file
      Given the file "msg.txt" holds a subject and the line "Generated with Claude Code"
      When the agent runs "git commit -F msg.txt"
      Then the gate rewrites "msg.txt" without that line
      And the commit is allowed

    Scenario Outline: The gate denies when it cannot vouch for a rewrite
      Given <case>
      When the agent commits
      Then the decision is "deny"
      And the reason starts with "Commit blocked by the work-layer commit gate: the message credits the agent that wrote the change."
      And a "commit_gate" event with the verdict "fail" is recorded

      Examples:
        | case                                                                   |
        | the -m message is nothing but an attribution line                      |
        | the message file holds only an attribution line                        |
        | the command does not parse as shell tokens                             |
        | removing the attribution line would change a token other than the message |

    Scenario: A command that is not a commit is not gated
      When the agent runs "git status"
      Then the commit gate allows it with the reason "not a commit"

  Rule: The commit gate keeps a commit out of a shared checkout

    Scenario: A commit into the shared checkout is denied with a worktree
      Given the task has no worktree opt-out
      When the agent runs "git commit -m 'Fix the header'" in the shared checkout of app-repo
      Then the commit gate denies with "need_worktree" naming the shared checkout
      And the hook asks the board for a worktree of that repository
      And the deny reason says "Commit blocked by the work-layer commit gate"
      And a "commit_gate" event with the verdict "fail" is recorded

    Scenario: A commit with "git -C" into the shared checkout is denied
      When the agent runs "git -C /work/app-repo commit -m fix" from its worktree
      Then the commit gate denies with "need_worktree" "/work/app-repo"

    Scenario: A commit in the task worktree is allowed
      When the agent runs "git commit -m 'Fix the header'" in its worktree
      Then the commit gate allows it

    Scenario: A task with the worktree opt-out commits in the shared checkout
      Given the task has the worktree opt-out
      When the agent commits in the shared checkout of app-repo
      Then the commit gate allows it

    Scenario: A repository no project owns is allowed
      Given the agent commits in a clone that no project owns
      When the board answers "shared" false
      Then the hook allows the commit with the reason "no project owns this repository"

    Scenario: A stripped commit into the shared checkout is still denied
      When the agent commits with an attribution line in the shared checkout of app-repo
      Then the commit gate denies with "need_worktree"
      And the denial carries the rewritten command

  Rule: A project outside frshty keeps the work item id out of its history

    Scenario Outline: The commit gate and the work item id
      Given item 42 has the contexts "<contexts>"
      When the agent commits with the message "<message>"
      Then the decision is "<decision>"

      Examples:
        | contexts  | message                   | decision |
        | frshty    | Fix work item 42 header   | allow    |
        | app-repo  | Fix work item 42 header   | deny     |
        | app-repo  | Fix work-42 header        | deny     |
        | app-repo  | Fix header for 420 users  | allow    |
        |           | Fix work item 42 header   | deny     |

    Scenario: The id denial names the match
      Given item 42 has the contexts "app-repo"
      When the agent commits with the message "Fix work item 42 header"
      Then the reason starts with "Commit blocked by the work-layer commit gate: the message names the work item id 42."
      And the reason holds "Matched:"

    Scenario Outline: A local git merge that would name the id
      Given item 42 has the contexts "app-repo"
      When the agent runs "<command>"
      Then the merge gate decision is "<decision>"

      Examples:
        | command                                         | decision |
        | git merge work-42-fix                           | deny     |
        | git merge -m 'Bring in the header fix' work-42-fix | allow |
        | git merge -m 'Merge work-42-fix' work-42-fix    | deny     |
        | git merge --ff-only work-42-fix                 | allow    |
        | git merge --abort                               | allow    |
        | git merge --squash work-42-fix                  | allow    |

    Scenario: A local merge denial tells the agent how to finish
      Given item 42 has the contexts "app-repo"
      When the agent runs "git merge work-42-fix"
      Then the reason says "Run the merge again with -m and a message about the change only"

  Rule: The push gate lints and tests every pushed repository

    Scenario: A push with passing lint and tests is allowed
      Given the outgoing files pass pre-commit and the test suite passes
      When the agent runs "git push"
      Then the decision is "allow" with the reason "lint and tests passed"
      And a "push_gate" event with the verdict "pass" is recorded

    Scenario: A lint failure denies before the tests run
      Given pre-commit fails on the outgoing files
      When the agent runs "git push"
      Then the decision is "deny"
      And the reason starts with "Push blocked by the work-layer code gate: lint failed."
      And the test suite does not run

    Scenario: A push with no outgoing change skips the suite
      Given the branch has no file change against its upstream
      When the agent runs "git push"
      Then the decision is "allow" with the reason "no outgoing change in this repository"

    Scenario: A commit and push on one line still runs the suite
      Given the branch has no file change against its upstream yet
      When the agent runs "git commit -m fix && git push"
      Then the push gate runs the test suite

    Scenario: A push from no repository is allowed and recorded
      When the agent runs "git push" from a directory outside any git repository
      Then the decision is "allow" with the reason "no repository resolved"
      And a "push_gate" event with the verdict "skipped" is recorded

    Scenario: A branch with no remote base skips lint
      Given the branch has no upstream and origin has no HEAD
      When the agent runs "git push"
      Then lint is "skipped" with "no remote base to diff against; lint skipped"

    Scenario: Python tests without a local virtualenv fail the gate
      Given the repository has Python tests and no .venv, Pipfile, uv.lock or poetry.lock
      When the agent runs "git push"
      Then the decision is "deny"
      And the reason holds "Python tests detected but no local virtualenv solution found"

    Scenario: Each push on one command line is gated, and the first denial wins
      When the agent runs a command line with two pushes into two repositories
      And the first repository fails its tests
      Then the decision is "deny" for the first repository
      And all pushes share one deadline of 2640 seconds

    Scenario: The push gate runs a package.json suite with CI=true unless every project turns it off
      Given item 42 selects two projects and only one turns the CI environment off
      When the push gate runs a package.json test script
      Then the script runs with CI=true

  Rule: A failing suite is measured against the merge base

    Scenario: A suite already red at the merge base lets the push through
      Given the suite fails at HEAD
      And the same suite fails at the merge base
      When the agent runs "git push"
      Then the decision is "allow"
      And the reason starts with "the suite already failed at the merge base"
      And a "push_gate" event with the verdict "already_red" is recorded

    Scenario: A suite green at the merge base blocks the push
      Given the suite fails at HEAD and passes at the merge base
      When the agent runs "git push"
      Then the decision is "deny"
      And the reason says "The same suite passes at the merge base"
      And the reason says "so this change is what broke it"

    Scenario Outline: A baseline the gate cannot establish keeps the denial
      Given the suite fails at HEAD
      And <cause>
      When the agent runs "git push"
      Then the decision is "deny"
      And the reason says "The gate could not measure the merge base"
      And the reason says "Until it can, every failure of this suite blocks the push."

      Examples:
        | cause                                                     |
        | the merge base cannot be checked out                      |
        | the merge base resolves no test runner                    |
        | the merge base runs a different suite command             |
        | the suite at HEAD used all of the gate time               |

    Scenario: The baseline is cached beside the git metadata
      Given a baseline ran for one base commit, suite command and CI setting
      When the agent pushes again within 6 hours
      Then the gate reads the result from "frshty-push-gate-baseline.json" in the git common directory
      And the baseline does not run again

    Scenario Outline: A cached baseline that does not apply is ignored
      Given a cached baseline exists
      And <difference>
      When the push gate needs a baseline
      Then the baseline runs again

      Examples:
        | difference                                  |
        | the merge base commit changed               |
        | the suite command changed                   |
        | the CI setting changed                      |
        | the cached result is older than 6 hours     |

    Scenario: A baseline that times out is not cached
      Given the baseline run times out
      Then no baseline file is written

    Scenario: The baseline checkout is always removed
      When a baseline run ends by any path
      Then its detached checkout is removed from git and from disk

  Rule: The merge gate holds a pull request merge for operator review

    Scenario Outline: What counts as a pull request merge
      When the agent runs "<command>"
      Then the command is a pull request merge: <merge>

      Examples:
        | command                                                                 | merge |
        | gh pr merge 184                                                         | yes   |
        | gh pr --repo owner/app-repo merge 184                                   | yes   |
        | glab mr merge 12                                                        | yes   |
        | curl -X PUT https://api.github.com/repos/o/r/pulls/184/merge            | yes   |
        | gh api -X PUT repos/o/r/pulls/184/merge                                 | yes   |
        | curl https://api.github.com/repos/o/r/pulls/184/merge                   | no    |
        | grep /pulls/184/merge notes.txt                                         | no    |
        | git merge origin/main                                                   | no    |
        | bash -c 'gh pr merge 184'                                               | yes   |

    Scenario Outline: The merge gate decision
      Given item 42 selects the project "<project>"
      And <project> <allows> a merge
      And the objective is "<objective>"
      When the agent runs "gh pr merge 184 --squash"
      Then the decision is "<decision>"
      And a "merge_gate" event with the verdict "<verdict>" is recorded

      Examples:
        | project | allows       | objective                  | decision | verdict        |
        | frshty  | does allow   | Fix the header             | allow    | pass           |
        | app-repo | does not allow | Fix the header           | deny     | fail           |
        | app-repo | does not allow | Merge PR 184 into main   | allow    | operator_asked |

    Scenario: An operator reply that mentions a merge opens the gate
      Given item 42 selects a project that does not allow a merge
      And the operator replied "yes, merge it"
      When the agent runs "gh pr merge 184 --squash"
      Then the decision is "allow" with the reason "the operator asked for this merge"

    Scenario: A held merge names the projects and the setting
      Given item 42 selects the project "app-repo" that does not allow a merge
      When the agent runs "gh pr merge 184 --squash"
      Then the reason starts with "Blocked by the work-layer merge gate: a merge on app-repo needs an operator review"
      And the reason says "A project lets its tasks merge by setting auto_merge = true in the [pr] block of its frshty config."

    Scenario Outline: A pull request merge commit that would name the id
      Given item 42 has the contexts "app-repo" and the project allows a merge
      When the agent runs "<command>"
      Then the decision is "<decision>"

      Examples:
        | command                                                 | decision |
        | gh pr merge 184 --merge                                 | deny     |
        | gh pr merge 184 --merge --subject 'Fix the header'      | allow    |
        | gh pr merge 184 --squash --subject 'Fix work item 42'   | deny     |
        | gh pr merge 184 --squash                                | allow    |

    Scenario: A session that is not a work-board run is not gated
      Given the session belongs to no work item
      When the agent runs "gh pr merge 184"
      Then the decision is "allow" with the reason "not a work-board session"
