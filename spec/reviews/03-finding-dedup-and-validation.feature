Feature: Dedup, validation and rewrite of review findings
  The findings of the three personas and of every provider become one comment list.
  frshty merges duplicates, drops a finding only when the code proves it false, and rewrites each body in the house voice.
  The verdict follows the stored findings.
  Source: features/reviewer.py, tests/features/test_reviewer.py, tests/features/test_review_providers.py

  Rule: The persona merge folds duplicate findings of one provider

    Scenario: A single persona result is kept as it is
      Given only the persona "spec" returned a result
      When the persona results are merged
      Then no merge model runs
      And every issue has agreed_by ["spec"]

    Scenario: The merge model folds duplicates across personas
      Given the personas "spec", "breakage" and "maintainability" returned results
      When the persona results are merged
      Then the merge model gets all three reviews
      And a merged issue lists every persona that found it in agreed_by
      And a merged issue keeps the most severe rating
      And the verdict is "changes_requested" when any persona requested changes

    Scenario: A failed merge model falls back to a merge in code
      Given the merge model returns nothing
      When the persona results are merged
      Then the event "review_merge_fallback" is logged
      And the persona lists are joined
      And duplicates on the same path and line are collapsed

    Scenario Outline: Findings collapse only on the exact path and line
      Given the persona "spec" reports an issue at "<first>"
      And the persona "breakage" reports an issue at "<second>"
      When the persona duplicates are collapsed
      Then <count> issue remains

      Examples:
        | first         | second        | count |
        | src/app.py:10 | src/app.py:10 | 1     |
        | src/app.py:10 | src/app.py:11 | 2     |
        | general       | general       | 2     |

    Scenario: A collapsed finding keeps the strongest parts
      Given the persona "spec" reports a "suggestion" at src/app.py:10 with a short body
      And the persona "breakage" reports a "blocking" issue at src/app.py:10 with a longer body
      When the persona duplicates are collapsed
      Then one issue remains with severity "blocking"
      And the issue keeps the longer body and the persona "breakage"
      And agreed_by is ["breakage", "spec"]
      And the event "review_duplicate_findings_collapsed" is logged

  Rule: The provider union joins the findings of every provider

    Scenario Outline: Findings of two providers collapse within five lines
      Given claude reports an issue at src/app.py line <claude_line>
      And codex reports an issue at src/app.py line <codex_line>
      When the provider findings are joined
      Then <count> comment results

      Examples:
        | claude_line | codex_line | count |
        | 10          | 10         | 1     |
        | 10          | 15         | 1     |
        | 10          | 16         | 2     |

    Scenario: Two nearby findings from one provider stay two
      Given codex reports issues at src/app.py line 10 and line 12
      When the provider findings are joined
      Then 2 comments result

    Scenario: The more severe rating wins on a shared finding
      Given claude reports a "suggestion" at src/app.py line 10
      And codex reports a "blocking" issue at src/app.py line 11
      When the provider findings are joined
      Then one comment remains with severity "blocking"
      And the comment takes the codex body
      And found_by is ["claude", "codex"]

    Scenario Outline: The verdict follows the stored findings
      Given the joined findings hold <blocking> blocking issues
      When the primary review is written
      Then the verdict is "<verdict>"

      Examples:
        | blocking | verdict           |
        | 0        | approved          |
        | 1        | changes_requested |

  Rule: A finding is dropped only when a cited line proves it false

    Scenario Outline: The validator keeps or drops a finding
      Given the review worktree exists
      And an issue sits at src/app.py line 40
      And the validator answers "<decision>" with defeating line <line>
      When the findings are validated
      Then the issue is <outcome>

      Examples:
        | decision       | line | outcome                                                        |
        | valid          | null | kept                                                           |
        | uncertain      | null | kept                                                           |
        | false_positive | null | kept and the event "review_validation_kept" is logged          |
        | false_positive | 999  | kept because line 999 is not in the context window             |
        | false_positive | 35   | dropped and the event "review_validation_dropped" is logged    |

    Scenario: The context window spans 59 lines before the issue and 60 after
      Given an issue sits at src/app.py line 100
      When the validator reads the code context
      Then the context holds lines 41 to 160 with their numbers

    Scenario Outline: A finding skips validation
      Given <condition>
      When the findings are validated
      Then the issue is kept without a model call

      Examples:
        | condition                                  |
        | no review worktree exists                  |
        | the issue has no path                      |
        | the issue has no line                      |

    Scenario: An unparsable validator answer keeps the finding
      Given a review worktree holds src/app.py
      And an issue sits at src/app.py line 12
      When the findings are validated
      And the validator model returns no parsable answer
      Then the issue is kept after one model call

    Scenario: A line past the end of the file is logged
      Given src/app.py has 50 lines
      And an issue sits at src/app.py line 200
      When the findings are validated
      Then the event "review_line_out_of_range" is logged
      And the issue is kept without a model call

  Rule: Every surviving body is rewritten in the house voice

    Scenario: A body is rewritten
      Given a finding survives validation
      When the bodies are simplified
      Then the body is rewritten to open with a question that asks for the change

    Scenario: An empty rewrite keeps the original body
      Given the rewrite model returns nothing
      When the bodies are simplified
      Then the original body is kept
