Feature: Gate mutation harness
  scripts/mutation_check.py removes each gate from a throwaway copy of the tree.
  It requires the named test to fail on a decided assertion.
  scripts/harness_check.sh attacks the harness and requires it to refuse each attack.
  Both run in CI.
  Source: scripts/mutation_check.py, scripts/harness_check.sh

  Rule: The mutation table names a gate, a test and one exact replacement

    Scenario: The built-in table holds 34 mutations
      Then the table holds 34 entries
      And each entry has a label, a target test, a path, an old anchor and a new text

    Scenario Outline: Some gates the table removes
      Then the table holds mutation "<label>"

      Examples:
        | label                                   |
        | commit_gate_attribution_blind           |
        | commit_gate_shared_checkout_open        |
        | write_gate_shared_checkout_open         |
        | push_gate_lint_ignored                  |
        | push_gate_tests_ignored                 |
        | proof_gate_always_proving               |
        | scope_gate_merge_open                   |
        | hard_block_retried                      |
        | sweep_closes_a_live_ticket              |
        | merge_proposed_without_an_approval      |

    Scenario Outline: A table file with a bad shape is refused
      Given a table file that <shape>
      When "python3 scripts/mutation_check.py --table <file>" runs
      Then it exits with "<message>"

      Examples:
        | shape                          | message                                         |
        | holds an empty list            | does not hold a non-empty list of mutations     |
        | holds an entry that is a string | entry 0 is not an object                       |
        | holds an entry with no target  | entry 0 is missing ['target']                   |

    Scenario Outline: --only selects labels
      When "python3 scripts/mutation_check.py --only <value>" runs
      Then <result>

      Examples:
        | value                    | result                                           |
        | push_gate_tests_ignored  | only that mutation runs                          |
        | no_such_label            | it exits with "no such mutation: ['no_such_label']" |
        | " "                      | it exits with "--only names no mutation"         |

  Rule: A control run proves the target files are green first

    Scenario: A red control file fails the run before any mutant
      Given a target test file has a failing test in the unmutated copy
      When the harness runs
      Then it prints "CONTROL RUN IS NOT GREEN: <file>"
      And it prints "MUTATION CHECK FAILED: the control run is not green in [...]"
      And it exits with code 1

    Scenario: Only the target test file runs per mutant
      When a mutant runs
      Then pytest runs only the file of its target test with a 900 second timeout
      And the junit report is written outside the copied tree

  Rule: Each mutant must kill its gate with a decided assertion

    Scenario Outline: Outcomes that fail the run
      Given a mutation where <case>
      When the harness runs it
      Then it prints a line that starts "<line>"
      And the run exits with code 1

      Examples:
        | case                                                    | line                       |
        | the target test is not in the control results           | UNKNOWN TARGET TEST        |
        | the anchor is not present in the file                   | PATCH DID NOT APPLY        |
        | the anchor occurs more than once                        | PATCH DID NOT APPLY        |
        | the replacement equals the anchor                       | PATCH DID NOT APPLY        |
        | the path is absolute                                    | PATCH DID NOT APPLY        |
        | the path escapes the copy with ".."                     | PATCH DID NOT APPLY        |
        | the tree hash is unchanged after the patch              | PATCH DID NOT APPLY        |
        | pytest writes no report                                 | MUTANT SUITE DID NOT RUN   |
        | the target test did not run                             | TARGET TEST DID NOT RUN    |
        | the target test errors in setup or teardown             | NOT A KILL                 |
        | the target test fails with a message that is not an assertion | NOT A KILL           |
        | the target test still passes                            | MUTATION SURVIVED          |

    Scenario: A decided assertion failure is a kill
      Given a mutation whose target test fails with a message that starts "assert"
      When the harness runs it
      Then it prints "killed: <label> -> <test name>"

    Scenario: Every gate killed passes the run
      Given every mutation is killed
      When the harness runs
      Then it prints "all <n> gates went red when removed"
      And it exits with code 0

    Scenario: The real checkout is never edited
      When the harness runs any mutation
      Then each mutant edits only its own copy under a temporary directory
      And the temporary directory is removed at the end

  Rule: harness_check.sh requires the harness to refuse each attack

    Scenario Outline: The harness rejects an attack for the right reason
      When harness_check.sh hands the harness <attack>
      Then the harness exits non-zero with output that contains "<needle>"

      Examples:
        | attack                                                       | needle                       |
        | a suite whose autouse fixture raises                         | CONTROL RUN IS NOT GREEN     |
        | a patch whose anchor is gone                                 | PATCH DID NOT APPLY          |
        | a patch that replaces text with itself                       | PATCH DID NOT APPLY          |
        | an anchor that matches more than one place                   | PATCH DID NOT APPLY          |
        | a target test that does not exist                            | UNKNOWN TARGET TEST          |
        | a mutation no named test kills                               | MUTATION SURVIVED            |
        | a mutant whose interpreter dies while a stale report sits in the tree | MUTANT SUITE DID NOT RUN |
        | a mutant that crashes the test instead of failing it         | NOT A KILL                   |
        | a patch path that is absolute                                | PATCH DID NOT APPLY          |
        | a patch path that escapes by traversal                       | PATCH DID NOT APPLY          |
        | a selection that names no mutation                           | --only names no mutation     |

    Scenario: The attacks leave the real checkout unchanged
      When harness_check.sh runs the path attacks
      Then the sha256 of features/defence.py is the same before and after

    Scenario: The harness accepts an honest mutation
      When harness_check.sh hands the harness an honest mutation of features/defence.py
      Then the harness exits with code 0

    Scenario: A harness that does not notice an attack fails the check
      Given the harness exits 0 for an attack
      When harness_check.sh runs
      Then it prints "HARNESS DID NOT NOTICE: <attack>"
      And it prints "HARNESS CHECK FAILED" and exits with code 1

    Scenario: A harness that fails for the wrong reason fails the check
      Given the harness exits non-zero without the expected text
      When harness_check.sh runs
      Then it prints "HARNESS FAILED FOR THE WRONG REASON: <attack>, wanted <needle>"

    Scenario: A clean run passes
      When every attack is refused and the honest mutation passes
      Then harness_check.sh prints "harness check passed" and exits with code 0
