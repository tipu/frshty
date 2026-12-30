Feature: Reviewer personas and review providers
  Three reviewer personas read the diff of a peer pull request in parallel.
  Spec checks the ticket. Breakage checks production. Maintainability checks the cost in three months.
  The config key reviewer.providers chooses which model providers run the personas.
  Source: features/reviewer.py, tests/features/test_review_providers.py, tests/features/test_reviewer.py

  Background:
    Given the instance reviews app-repo pull request 42 on the branch "feature/dev-12-login"

  Rule: Claude runs one session for each of the three personas

    Scenario: The three personas run in parallel
      Given reviewer.providers is not set
      When the review runs
      Then the provider "claude" runs the personas "spec", "breakage" and "maintainability"
      And each persona runs in its own session
      And no codex session runs

    Scenario Outline: Each persona has one concern
      When the persona "<persona>" reviews the diff
      Then its prompt asks "<question>"

      Examples:
        | persona         | question                                                                 |
        | spec            | does this diff solve what the ticket or PR description asks for?         |
        | breakage        | will this diff break something in production?                            |
        | maintainability | would you regret merging this in 3 months?                               |

    Scenario: Every persona prompt carries the shared rules
      When the persona prompts are built
      Then every prompt carries the proportion rules
      And every prompt carries the severity rules, the line number rules and the body rules
      And the spec, breakage and combined prompts accept an empty issues list as a valid answer

    Scenario: A persona with a checkout reads the code with read-only tools
      Given the review worktree of the branch exists
      When a persona runs
      Then it runs as an agentic session in the worktree
      And it may use only the read-only tools
      And the write tools are denied
      And each of its issues is marked tool_assisted true

    Scenario: The diff is staged on disk and not pasted into the prompt
      When the review runs
      Then the diff is written to diff.txt in the review folder
      And the persona prompt names the diff file and lists the changed files

    Scenario Outline: A persona that does not answer yields no result
      Given the persona "breakage" <failure>
      When the review runs
      Then the event "<event>" is logged
      And the persona "breakage" contributes no issues

      Examples:
        | failure                               | event                  |
        | times out after 1200 seconds          | review_persona_timeout |
        | cannot start because of an OS error   | review_persona_error   |

  Rule: Codex runs one session over the combined persona

    Scenario: reviewer.providers lists claude and codex
      Given reviewer.providers is ["claude", "codex"]
      When the review runs
      Then claude runs one session for each of the three personas
      And codex runs exactly one session with the persona "combined"
      And claude never gets the persona "combined"

    Scenario: The combined persona keeps the three lenses
      When the combined persona prompt is built
      Then it names the lenses spec, production breakage and maintainability
      And it asks to report each defect once at its worst consequence

    Scenario: Codex runs without a review worktree
      Given the codex session gets no working folder
      When the codex session runs
      Then the codex run folder is placed under the system temporary folder
      And the review does not crash

    Scenario: A codex session with a non-zero exit gives no result
      Given the codex session exits with code 1
      When the review runs
      Then the provider "codex" contributes no issues

  Rule: Each provider writes its own review and the primary review joins them

    Scenario: Both providers write their own artifacts
      Given reviewer.providers is ["claude", "codex"]
      When both providers return findings
      Then the review folder holds review.json and queued_comments.json for claude
      And the review folder holds review.codex.json and queued_comments.codex.json for codex

    Scenario: A provider that returns nothing writes nothing
      Given reviewer.providers is ["claude", "codex"]
      And no codex persona returns valid output
      When the review runs
      Then the event "review_provider_empty" is logged for codex
      And no codex artifacts are written

    Scenario: Claude failing does not deny codex its review
      Given reviewer.providers is ["claude", "codex"]
      And no claude persona returns valid output
      When the review runs
      Then the primary review is built from the codex review

    Scenario: No provider succeeds
      Given every persona of every provider fails
      When the review runs
      Then no review file is written
      And the review result is empty

    Scenario: A blocker only codex found changes the verdict
      Given reviewer.providers is ["claude", "codex"]
      And claude found no blocking issue
      And codex found one blocking issue
      When the primary review is built
      Then the primary verdict is "changes_requested"
      And the codex blocker is queued as a comment
      And the event "review_provider_only_blocker" is logged

  Rule: The ticket path reviews all pull requests of a ticket as one change

    Scenario: The personas read every pull request of the ticket together
      Given ticket DEV-12 has pull request 42 in app-repo and pull request 7 in another repository
      When the ticket review runs
      Then one set of persona prompts covers both pull requests
      And every issue must name the repository it anchors to
      And the ticket path and the peer path use the same provider fan-out

    Scenario: An already reviewed sibling pull request joins as context only
      Given pull request 7 of ticket DEV-12 was reviewed in an earlier batch and is still open
      When the ticket review runs for pull request 42
      Then the prompt includes the diff of pull request 7 marked as context only
      And no issue is raised against the files of pull request 7

    Scenario Outline: An issue is attributed to one pull request
      Given ticket DEV-12 has pull request 42 in app-repo and pull request 7 in lib-repo
      And an issue names the repository "<repo>" and the path "<path>"
      When the issues are split by pull request
      Then the issue goes to <target>

      Examples:
        | repo     | path              | target                    |
        | app-repo | src/app.py        | pull request 42           |
        |          | lib/util.py       | the pull request whose diff holds lib/util.py |
        |          | unknown/file.py   | no pull request and the event "review_issue_unattributed" is logged |

