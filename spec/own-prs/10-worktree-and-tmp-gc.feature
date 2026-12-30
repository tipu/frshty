Feature: Garbage collection of PR worktrees and container /tmp
  The PR worktree sweep removes each PR worktree frshty locked that was idle for 3
  days, or whose pull requests are all merged or closed, when removal loses no
  local work. The /tmp sweep removes stale pytest runs and extracted libraries
  that no live process uses. Each sweep runs at most once per 3600 seconds.
  Source: features/pr_worktree_gc.py, features/tmp_gc.py, core/git_util.py, core/tasks/routes.py, core/tasks/polls.py, tests/features/test_pr_worktree_gc.py, tests/features/test_tmp_gc.py

  Rule: The PR worktree sweep runs on instances that keep PR worktrees

    Scenario: The cron fan-out queues the sweep
      Given the feature "review_prs", "pr_autofix" or "tickets" is on
      When the cron event fires
      Then the pr_worktree_gc task is queued for the instance

    Scenario: A second sweep within 3600 seconds is throttled
      Given a sweep ran 10 minutes ago
      When the pr_worktree_gc task runs without force
      Then the sweep returns throttled
      And no worktree is removed

  Rule: The sweep looks only at worktrees frshty locked under its own folders

    Background:
      Given the repository app-repo has worktrees under "pr_worktrees" and "autofix_worktrees" in the state directory

    Scenario: A worktree without frshty's lock is left alone
      Given an idle worktree under "pr_worktrees" carries no lock
      And another idle worktree carries the lock reason "someone else"
      When the sweep runs
      Then nothing is removed and nothing is reported

    Scenario: An idle clean pushed worktree is removed
      Given the worktree "done" was last used 4 days ago
      And its HEAD is on a remote branch
      And it has no local changes
      When the sweep runs
      Then "done" is removed
      And the event "pr_worktree_gc" is emitted

    Scenario Outline: An idle worktree that would lose work is kept
      Given the worktree was last used 4 days ago
      And <condition>
      When the sweep runs
      Then the worktree is kept with the reason "<reason>"
      And the worktree keeps frshty's lock
      And the event "pr_worktree_gc_kept" is emitted

      Examples:
        | condition                                                  | reason                                               |
        | it holds an untracked file                                 | local changes                                        |
        | it holds an untracked file that status config hides        | local changes                                        |
        | it holds an unpushed commit with a new tree                | HEAD is on no remote branch                          |
        | a file is changed behind skip-worktree                     | a file is marked skip-worktree or assume-unchanged   |

    Scenario: An unpushed commit whose tree origin already holds is removed
      Given the worktree was last used 4 days ago
      And its HEAD is an unpushed revert whose tree a remote branch holds
      When the sweep runs
      Then the worktree is removed

    Scenario: A worktree used during the sweep keeps its lock
      Given a job marks the worktree used while the sweep releases it
      When the sweep releases the worktree
      Then the release reports "used during the sweep"
      And the worktree keeps frshty's lock

    Scenario: A failed remove puts the lock back
      Given "git worktree remove" fails with "boom"
      When the sweep releases the worktree
      Then the release reports "git worktree remove failed: boom"
      And the worktree keeps frshty's lock

  Rule: A recent worktree goes when every pull request of its branch is closed

    Scenario Outline: The pull request state of a recent worktree
      Given the worktree was last used 1 hour ago
      And the branch pull request state is <state>
      When the sweep runs
      Then <outcome>

      Examples:
        | state                          | outcome                                                    |
        | "CLOSED"                       | the worktree is removed without the idle wait              |
        | "OPEN"                         | the worktree stays and is not reported                     |
        | "NONE"                         | the worktree stays and is not reported                     |
        | unknown                        | the worktree is kept with the reason "PR state query failed" |

    Scenario: A closed pull request worktree with local changes is kept
      Given the branch pull request state is "CLOSED"
      And the worktree holds an untracked file
      When the sweep runs
      Then the worktree is kept with the reason "local changes"

    Scenario: A slashed branch is read from the remote branch name
      Given the worktree directory "feat-x" belongs to the remote branch "feat/x"
      And the branch pull request state of "feat/x" is "CLOSED"
      When the sweep runs
      Then the sweep asks the platform about "feat/x"
      And the worktree is removed

    Scenario: Two branches that share a directory name both count
      Given the remote branches "feat/x" and "feat-x" both map to the directory "feat-x"
      And "feat-x" is CLOSED and "feat/x" is OPEN
      When the sweep runs
      Then the worktree stays

    Scenario Outline: GitHub reports the branch pull request state
      Given GitHub lists <open> open pull requests and <all> pull requests in any state for the branch
      When frshty reads the branch pull request state
      Then the state is <state>

      Examples:
        | open | all | state    |
        | 1    | 1   | "OPEN"   |
        | 0    | 1   | "CLOSED" |
        | 0    | 0   | "NONE"   |

  Rule: A refresh by the own PR poll does not count as use

    Scenario: A reset and base merge leave the worktree idle
      Given the worktree was last used 4 days ago
      And the own PR poll reset it to origin and merged the base since
      When the sweep runs
      Then the worktree is removed

    Scenario: A commit after the refresh counts as use
      Given the own PR poll refreshed the worktree
      And a commit landed in the worktree after that
      And the branch pull request state is "OPEN"
      When the sweep runs
      Then the worktree stays

    Scenario: A job that marks the worktree used keeps it
      Given the own PR poll refreshed the worktree
      And a fix job marked the worktree used
      And the branch pull request state is "OPEN"
      When the sweep runs
      Then the worktree stays

  Rule: The PR worktree sweep has a dry run and a path filter

    Scenario: A dry run removes nothing
      Given an idle clean worktree "done" and an idle worktree "dirty" with an untracked file
      When the sweep runs as a dry run
      Then the result lists "done" as removed and "dirty" as kept with "local changes"
      And "done" still exists with frshty's lock

    Scenario: --only limits the sweep
      Given two idle clean worktrees "done" and "fresh"
      When the sweep runs with only "done"
      Then only "done" is removed

  Rule: The /tmp sweep removes stale pytest runs and extracted libraries

    Background:
      Given the tmp_gc task is queued for every instance on each cron tick

    Scenario: Stale entries are removed and everything else stays
      Given "/tmp/pytest-of-tester/pytest-3" did not change for 7 hours
      And "/tmp/.0123456789abcdef-01234567.so" is 7 hours old
      And "/tmp/claude-1000" and "/tmp/.X11-unix" exist
      When the tmp_gc sweep runs
      Then the pytest run and the library file are removed
      And "/tmp/claude-1000" and "/tmp/.X11-unix" stay
      And the event "tmp_gc" names the freed megabytes

    Scenario Outline: An entry the sweep keeps
      Given a stale pytest run <condition>
      When the tmp_gc sweep runs
      Then the pytest run stays

      Examples:
        | condition                                              |
        | is the target of pytest-current                        |
        | has a .lock that names a live pid                      |
        | is the cwd of a live process                           |
        | holds a file a live process has open                   |
        | holds a file a live process maps                       |
        | changed 2 hours ago                                    |

    Scenario Outline: A lock that does not protect the run
      Given a stale pytest run has a .lock that <lock>
      When the tmp_gc sweep runs
      Then the pytest run is removed

      Examples:
        | lock                                  |
        | is older than 3 days                  |
        | is a symlink                          |
        | is a fifo                             |

    Scenario: An unreadable live process stops the sweep
      Given the /proc entry of a live process cannot be read
      When the tmp_gc sweep runs
      Then the sweep stops without removing the next entry
      And the event "tmp_gc_failed" is emitted

    Scenario: A zombie process with an unreadable fd directory is skipped
      Given every thread of a process has exited
      And its fd directory cannot be read
      When the tmp_gc sweep runs
      Then the sweep goes on

    Scenario: A zombie leader with a live thread stops the sweep
      Given the leader thread of a process has exited
      And another thread of it still runs
      And its fd directory cannot be read
      When the tmp_gc sweep runs
      Then the sweep stops

    Scenario: A map path that is not UTF-8 is read
      Given a live process maps a file whose path is not valid UTF-8
      When the tmp_gc sweep reads the live paths
      Then the path is read without an error

    Scenario: A dry run removes nothing
      When the tmp_gc sweep runs as a dry run
      Then the result lists what a sweep would remove
      And nothing is removed

    Scenario: A second /tmp sweep within 3600 seconds is throttled
      Given a /tmp sweep ran 10 minutes ago
      When the tmp_gc sweep runs without force
      Then the sweep returns throttled
