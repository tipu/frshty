Feature: Consensus scope review gate
  When a ticket is code complete, independent reviewers answer one question from one identical prompt: does every change on the branch serve the ticket.
  The vote is counted in code. A FAIL verdict holds the proof, the PR and the auto-merge.
  frshty then takes the named changes off the branch itself, up to a budget of 2 correction passes.
  Source: core/consensus_scope.py, core/tasks/tickets.py, features/tickets.py, features/ticket_states.py, core/ticket_status.py, web/tickets.py

  Background:
    Given features.scope_review is true
    And ABC-123 has a slug and a branch diff in app-repo

  Rule: The verdict is keyed on the branch diff fingerprint

    Scenario Outline: The gate state of a ticket
      Given <condition>
      When frshty reads the scope gate state of ABC-123
      Then the state is "<state>"

      Examples:
        | condition                                                       | state    |
        | features.scope_review is false                                  | disabled |
        | no worktree has a branch diff                                   | disabled |
        | no verdict is recorded                                          | pending  |
        | the recorded verdict is for another fingerprint                 | pending  |
        | the recorded verdict is "pass" for the current fingerprint      | pass     |
        | the recorded verdict is "fail" for the current fingerprint      | fail     |
        | a pass is recorded and a scope correction is marked incomplete  | fail     |
        | no branch diff exists and a scope correction is marked incomplete | fail   |

    Scenario: The fingerprint changes when the branch content changes
      Given the fingerprint of ABC-123 is recorded
      When a commit changes a file on the branch
      Then the fingerprint differs
      And the fingerprint has the form "app-repo:<16 hex characters>"

  Rule: The vote is counted in code and a tie fails

    Scenario Outline: Votes decide the verdict
      Given the voices claude, codex, agy and deepseek review the branch
      And the voices that returned a verdict voted <votes>
      When the scope review counts the votes
      Then the verdict is "<verdict>"

      Examples:
        | votes                       | verdict |
        | PASS, PASS, PASS, PASS      | pass    |
        | PASS, PASS, PASS, FAIL      | pass    |
        | PASS, PASS, FAIL, FAIL      | fail    |
        | PASS, PASS, FAIL            | pass    |
        | PASS, FAIL                  | fail    |
        | FAIL                        | fail    |

    Scenario: Deepseek has no vote when the config turns it off
      Given the config sets [llm] deepseek = false
      When scope_review runs
      Then the voices are claude, codex and agy

    Scenario: A voice without a verdict line is dropped
      Given codex answers without a "SCOPE VERDICT:" line
      When the scope review counts the votes
      Then codex is listed as dropped with "no SCOPE VERDICT line"
      And the votes of the other voices decide the verdict

    Scenario: The last verdict line of a voice counts
      Given claude writes "SCOPE VERDICT: FAIL" and later "SCOPE VERDICT: PASS"
      When the scope review counts the votes
      Then the vote of claude is PASS

    Scenario: No usable verdict fails the job without a verdict
      Given no voice returns a verdict line
      When scope_review runs
      Then the job fails with "no reviewer produced a verdict"
      And ABC-123 keeps its status

    Scenario: The report records every voice and the vote
      When scope_review records a verdict
      Then docs/scope-review.md holds a "Votes:" line
      And docs/scope-review.md holds one section per voice that voted, with its text
      And docs/scope-review.md ends with "SCOPE VERDICT: PASS" or "SCOPE VERDICT: FAIL"
      And ABC-123 records scope_review with fingerprint, verdict, reason and time

    Scenario Outline: The review result event
      When scope_review records the verdict "<verdict>"
      Then frshty emits "<event>"

      Examples:
        | verdict | event                       |
        | pass    | ticket_scope_review_passed  |
        | fail    | ticket_scope_review_failed  |

    Scenario: A branch without a diff is not reviewed
      Given no worktree of ABC-123 has a branch diff
      When scope_review runs
      Then the job is skipped with "no branch diff to review"

    Scenario Outline: scope_review runs only on code-complete statuses
      Given ABC-123 has status "<status>"
      When scope_review runs
      Then the job is <outcome>

      Examples:
        | status    | outcome |
        | proving   | run     |
        | pr_ready  | run     |
        | in_review | run     |
        | testing   | skipped |

  Rule: The gate holds the proof, the PR and the merge

    Scenario Outline: The proving handler waits for the gate
      Given ABC-123 has status "proving"
      And the scope gate state is "<state>"
      And <budget>
      And docs/proof.md does not exist
      When the proving handler runs
      Then "<task>" is queued

      Examples:
        | state   | budget                         | task               |
        | pending | 0 correction passes were spent | scope_review       |
        | fail    | 0 correction passes were spent | fix_scope_findings |
        | fail    | 2 correction passes were spent | prove              |
        | pass    | 0 correction passes were spent | prove              |

    Scenario Outline: The pr_ready handler holds the PR
      Given ABC-123 has status "pr_ready" and pr.auto_pr is true
      And the scope gate state is "<state>"
      When the pr_ready handler runs
      Then <outcome>

      Examples:
        | state   | outcome                                      |
        | pending | scope_review is queued and no PR is opened   |
        | fail    | no PR is opened                              |
        | pass    | the PRs are opened                           |

    Scenario: A new commit during review leaves the verdict stale
      Given scope_review captured the fingerprint before the review
      And a commit lands on the branch while the voices run
      When the verdict is recorded
      Then the gate state reads "pending"

  Rule: frshty corrects a failed branch up to the budget

    Scenario: A correction pass removes the named changes
      Given ABC-123 has status "proving"
      And the recorded verdict is "fail" for the current fingerprint
      And docs/scope-review.md names 2 offending changes
      When fix_scope_findings runs
      Then ABC-123 has scope_fix attempts 1
      And frshty emits "ticket_scope_fix_started"
      And the removal is committed with a subject that describes the diff
      And the subject falls back to "chore: ABC-123 remove out-of-scope changes"
      And docs/scope-fix.md is written
      And frshty emits "ticket_scope_fix_committed"

    Scenario: A correction at pr_ready sends the ticket back to prove
      Given ABC-123 has status "pr_ready" and docs/proof.md
      When fix_scope_findings succeeds
      Then docs/proof.md is moved to docs/proof.prev.md
      And ABC-123 has proof_feedback naming the removed changes
      And ABC-123 has no pr_descriptions_generated_at field
      And ABC-123 has status "proving"

    Scenario: A correction pass on an in_review ticket is skipped
      Given ABC-123 has status "in_review"
      When fix_scope_findings runs
      Then the job is skipped on its precondition

    Scenario: The operator opens the PR while a correction pass runs
      Given fix_scope_findings started at status "pr_ready"
      And the operator opened the PR in app-repo during the run
      When the removal is committed
      Then frshty pushes the removal to the open PR branch
      And ABC-123 keeps status "in_review"

    Scenario: A removal that does not reach the PR leaves the pass open
      Given fix_scope_findings started at status "pr_ready"
      And the operator opened the PR in app-repo during the run
      And the push to app-repo fails
      When the removal is committed
      Then frshty emits "ticket_scope_fix_push_failed"
      And ABC-123 has scope_fix incomplete "the removal did not reach the PR branch of app-repo"
      And the job fails

    Scenario Outline: A correction pass that cannot act
      Given ABC-123 has status "proving"
      And <condition>
      When fix_scope_findings runs
      Then the job <outcome>

      Examples:
        | condition                                          | outcome                                                                 |
        | docs/scope-review.md names no offending change     | fails with "the scope review report names no change to correct" and hard_block true |
        | the scope fix attempts are 2                       | is skipped with "scope correction already ran 2 times"                  |
        | the branch moved since the recorded verdict        | is skipped with "the branch moved since the verdict; a fresh review runs first" |
        | the recorded verdict is "pass"                     | fails with "the recorded verdict for this branch is not fail, so this pass has nothing to correct" |
        | the agent leaves the branch diff unchanged         | fails with "scope correction left the branch diff unchanged"            |

    Scenario: A blocked commit leaves the pass open
      Given a pre-commit hook blocks the removal commit
      When fix_scope_findings runs
      Then the job fails with hard_block true
      And ABC-123 has scope_fix incomplete "a commit was blocked part way: ..."
      And ABC-123 has status "blocked"

    Scenario: An open correction pass holds every ship path
      Given ABC-123 has scope_fix incomplete "a scope correction started and did not finish"
      When frshty reads the scope gate state of ABC-123
      Then the state is "fail"

    Scenario: A finished pass clears the open mark
      Given fix_scope_findings ran to its end and passed every postcondition
      When its success hook runs
      Then ABC-123 has no scope_fix incomplete reason

    Scenario: The budget counts job rows, not the ticket copy
      Given 2 fix_scope_findings jobs ran for ABC-123 and 1 more was skipped
      And the ticket copy says scope_fix attempts 0
      When frshty checks the correction budget
      Then the budget is spent

  Rule: The operator can open the PR over the gate

    Scenario: Submit PR on a failed verdict answers 409
      Given ABC-123 has status "pr_ready"
      And the recorded verdict is "fail" for the current fingerprint
      When the operator posts the repos to /api/tickets/ABC-123/submit-pr
      Then the response status is 409
      And the body has scope_review "fail" and can_force true
      And the body lists the votes and the findings from docs/scope-review.md
      And the body has a fix_state of "queued", "running", "exhausted" or ""

    Scenario: Submit PR on a stale verdict queues a fresh review
      Given ABC-123 has status "pr_ready"
      And no verdict matches the current fingerprint
      When the operator posts the repos to /api/tickets/ABC-123/submit-pr
      Then the response status is 409
      And the body has queue_state "queued"
      And the body has an empty report_url

    Scenario: Force opens the PR and records the override
      Given ABC-123 has status "pr_ready"
      And the recorded verdict is "fail" for the current fingerprint
      When the operator posts the repos with force true to /api/tickets/ABC-123/submit-pr
      Then the PRs are opened
      And frshty emits "ticket_scope_review_overridden"
      And the transition reason is "manual create-pr, scope review fail overridden"
      And ABC-123 has status "in_review"

    Scenario: Approvals replace a failed verdict at merge
      Given ABC-123 has status "in_review" with CI passing
      And pr.merge_when_all_approved is true
      And the recorded verdict is "fail" and no correction pass is open
      And every PR is approved by an account other than its author
      When the in_review handler runs
      Then frshty emits "ticket_scope_fail_overridden_by_approval" once
      And the merge proceeds
