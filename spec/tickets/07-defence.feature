Feature: Defence of a drafted reply
  Before a drafted reply claims that the code already handles a review comment, frshty backs the claim with a test.
  A model names one existing test. frshty builds the command from the repo's own runner.
  The test runs in two scratch checkouts of the same commit: one as the branch stands, one with the branch source reversed.
  The claim is kept only when the test passes with the change, fails by assertion without it, and an independent judge accepts the output.
  Source: features/defence.py, features/ticket_pr.py, core/tasks/tickets.py

  Rule: The evidence run is queued off the comment poll

    Scenario Outline: substantiate_reply answers without a run
      Given <condition>
      When frshty substantiates a drafted reply for comment 42 on app-repo PR 7
      Then the verdict is "INCONCLUSIVE" with reason "<reason>"

      Examples:
        | condition                         | reason                             |
        | features.defence is false         | features.defence disabled          |
        | the drafted reply is empty        | no drafted reply to substantiate   |
        | the job config has no key         | no instance key to queue against   |

    Scenario: A drafted reply queues the evidence run
      Given features.defence is true
      And the drafted reply says "The empty list is already handled"
      When frshty substantiates the drafted reply for comment 42 on app-repo PR 7
      Then a substantiate_reply job is queued with repo "app-repo", pr_id 7 and comment_id "42"
      And the verdict is "PENDING" with reason "evidence run queued"

    Scenario: The job writes its verdict on the comment row
      Given a substantiate_reply job for comment 42
      When the job finishes
      Then the comment_state row of comment 42 carries the defence result

    Scenario: A comment that is no longer tracked is skipped
      Given comment 42 has no comment_state row
      When the substantiate_reply job runs
      Then the job is skipped with "comment 42 is no longer tracked"

  Rule: Only an existing test file can be the probe

    Scenario Outline: Test paths
      Given the repo-relative path "<path>"
      Then it <is> a test path

      Examples:
        | path                          | is     |
        | tests/test_export.py          | is     |
        | app/__tests__/export.js       | is     |
        | app/export_test.py            | is     |
        | web/export.spec.ts            | is     |
        | web/export.test.jsx           | is     |
        | app/export.py                 | is not |

    Scenario Outline: The claim cannot be tested
      Given <condition>
      When frshty substantiates the claim
      Then the verdict is "INCONCLUSIVE"
      And the reason is "<reason>"

      Examples:
        | condition                                          | reason                                                     |
        | the branch changes only test files                 | branch has no source changes against its base              |
        | the model says no existing test decides the claim  | the reason the model gave                                  |
        | the model names a file that does not exist         | proposed test does not exist in the branch: <file>::<name> |
        | the model names a source file as the probe         | proposed probe is not a test file: <file>                  |
        | the test file has no known runner                  | no known test runner for <file>                            |
        | the source change cannot be reversed               | could not reverse the source change: <git error>           |

  Rule: The command comes from the repo runner, never from the model

    Scenario Outline: The runner for one named test
      Given the test file "<file>" in a worktree that has <setup>
      When frshty builds the command for test "test_empty"
      Then the command is "<command>"

      Examples:
        | file               | setup                         | command                                               |
        | tests/test_a.py    | a Pipfile                     | pipenv run pytest tests/test_a.py::test_empty -x -q   |
        | tests/test_a.py    | .venv/bin/python              | <worktree>/.venv/bin/python -m pytest tests/test_a.py::test_empty -x -q |
        | web/a.test.ts      | a vitest script               | npx vitest run web/a.test.ts -t test_empty            |
        | web/a.test.ts      | a jest script                 | npx jest web/a.test.ts -t test_empty                  |
        | web/a.test.ts      | no package.json               | none                                                  |

  Rule: The test must pass with the change and fail by assertion without it

    Background:
      Given the model names "tests/test_a.py::test_empty"

    Scenario: A test that fails on the branch proves nothing
      Given the test exits 1 with the branch source
      When frshty substantiates the claim
      Then the verdict is "INCONCLUSIVE"
      And the reason is "the proposed test does not pass on this branch"

    Scenario Outline: The reversed run must be a failed assertion
      Given the test exits 0 with the branch source
      And the test with the source reversed <result>
      When frshty substantiates the claim
      Then the verdict is "INCONCLUSIVE"
      And the reason starts with "<reason>"

      Examples:
        | result                                 | reason                                                  |
        | exits 0                                | the test passes with the source change reversed         |
        | does not finish within 600 seconds     | the run without the change did not finish               |
        | exits 4                                | the run without the change exited 4                     |
        | exits 1 and prints "ImportError"       | the run without the change reported 'ImportError'       |
        | exits 1 and prints "ERROR collecting"  | the run without the change reported 'ERROR collecting'  |

    Scenario Outline: The judge decides after a clean differential
      Given the test exits 0 with the branch source
      And the test exits 1 by assertion with the source reversed
      And the judge answers "<judge>"
      When frshty substantiates the claim
      Then the verdict is "<verdict>"
      And frshty emits "defence_result"

      Examples:
        | judge          | verdict        |
        | SUBSTANTIATED  | SUBSTANTIATED  |
        | REFUTED        | REFUTED        |
        | INCONCLUSIVE   | INCONCLUSIVE   |
        | no parse       | INCONCLUSIVE   |

    Scenario: The judge is codex and falls back to claude
      Given codex returns no answer to the judge prompt
      When frshty asks for a judgment
      Then claude judges the output
      And the result records judge "claude"

    Scenario: Both runs use the same pinned commit in separate directories
      When frshty substantiates the claim
      Then both scratch checkouts sit at the recorded head_sha
      And the reversed run happens in its own directory
      And both scratch checkouts are removed afterwards

    Scenario: The evidence block is machine readable
      Given a result with verdict "SUBSTANTIATED" for "tests/test_a.py::test_empty"
      When frshty renders the evidence block
      Then the first line is "VERDICT: SUBSTANTIATED"
      And a line reads "PROOF: tests/test_a.py::test_empty with_change=0 without_change=1"
