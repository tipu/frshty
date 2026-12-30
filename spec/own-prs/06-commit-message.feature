Feature: Commit messages for automated fixes
  Every automated fix commit gets a subject that says what the change does. A
  model derives the subject from the pending diff. The model reply is untrusted,
  so frshty filters it, and it falls back to a fixed sentence when the reply is
  unusable. An instance can put the ticket key first in every commit message.
  Source: core/commit_message.py, features/own_prs.py, features/pr_autofix.py, tests/core/test_commit_message.py

  Rule: The subject comes from the pending diff, or from the fallback

    Scenario: A pending change gets the model sentence
      Given the worktree has an unstaged change to "a.py"
      And the fallback is "fix: address review comment on a.py"
      And the model replies "Raise the counter start value"
      When frshty builds the commit subject
      Then the subject is "fix: raise the counter start value"
      And the model prompt holds the review comment that asked for the change

    Scenario: A staged change is seen as well
      Given the worktree has a staged change to "a.py"
      And the model replies "Raise the counter start value"
      When frshty builds the commit subject
      Then the subject is "fix: raise the counter start value"

    Scenario Outline: The fallback stands when no usable subject exists
      Given the fallback is "fix: address review comment on a.py"
      And <condition>
      When frshty builds the commit subject
      Then the subject is "fix: address review comment on a.py"

      Examples:
        | condition                                  |
        | the worktree is clean                      |
        | the directory is not a git repository      |
        | the model replies with an empty string     |
        | the model call raises an error             |
        | the diff is not valid UTF-8                |

    Scenario: A clean worktree never calls the model
      Given the worktree is clean
      When frshty builds the commit subject
      Then the model is not called

  Rule: The model reply is reduced to one lower-case sentence

    Scenario Outline: A reply is cleaned
      Given the model replies <raw>
      When frshty cleans the reply
      Then the subject is "<subject>"

      Examples:
        | raw                                                   | subject                                               |
        | "Guard the empty reply list"                          | guard the empty reply list                            |
        | "fix: guard the empty reply list"                     | guard the empty reply list                            |
        | "- guard the empty reply list"                        | guard the empty reply list                            |
        | "1. guard the empty reply list"                       | guard the empty reply list                            |
        | "Subject: restore the row count"                      | restore the row count                                 |
        | "fix: Subject: restore the row count"                 | restore the row count                                 |
        | "Restore the row count. It was dropped earlier."      | restore the row count                                 |
        | "Restore the count! Remove the guard"                 | restore the count                                     |
        | "guard empty pages, e.g. the first poll after a reset" | guard empty pages, e.g. the first poll after a reset |

    Scenario Outline: A reply that must never reach a commit is rejected
      Given the model replies <raw>
      When frshty cleans the reply
      Then the reply is rejected

      Examples:
        | raw                                                |
        | "Here is the subject: restore the row count"       |
        | "made with a model, restore the row count"         |
        | "[skip ci] restore the row count"                  |
        | "[ci skip] restore the row count"                  |
        | "restore the row count [skip-ci]"                  |
        | "restore the row count, fixes #123"                |
        | "restore the row count, closed owner/repo#7"       |
        | "see https://example.com/report for the fix"       |
        | "co-authored-by: someone"                          |
        | "ok"                                               |
        | "-- restore the row count"                         |

    Scenario: A control character in the reply becomes a space
      Given the model reply is "restore", a NUL character, and " the row count"
      When frshty cleans the reply
      Then the subject is "restore the row count"

    Scenario: A long reply is cut on a word boundary
      Given the model replies "guard the empty reply list so the poller stops raising on an empty page"
      When frshty cleans the reply
      Then the subject has between 10 and 64 characters
      And the subject starts with "guard the empty reply list"
      And the subject does not end with a space

  Rule: The whole message stays one safe line of at most 72 characters

    Scenario: A directive in the fallback never reaches a commit
      Given the fallback is "fix: address review comment on src/[skip ci]/report.py"
      When frshty makes the message safe
      Then the message is "fix: commit the pending change"

    Scenario: An empty message becomes the default
      When frshty makes the message "  " safe
      Then the message is "fix: commit the pending change"

    Scenario: A long single token keeps the description
      When frshty makes the message "fix: DEV-635" followed by a 70 character token safe
      Then the message has at most 72 characters
      And the message starts with "fix: DEV-635 x"

  Rule: The fallback type and the ticket key prefix the subject

    Scenario Outline: The subject prefix
      Given the fallback is "<fallback>"
      And the ticket key is "<key>"
      When frshty builds the subject prefix
      Then the prefix without its trailing space is "<prefix>"

      Examples:
        | fallback                                        | key     | prefix        |
        | fix: address review comment on a.py             |         | fix:          |
        | fix: address reported issue                     | DEV-635 | fix: DEV-635  |
        | address review comment                          |         |               |
        | fix: address review comment on src/(API-2)/x.py |         | fix:          |

    Scenario: The ticket key appears exactly once in upper case
      Given the ticket key is "DEV-635"
      And the model replies "DEV-635 raise the counter start value"
      When frshty builds the commit subject
      Then the subject is "fix: DEV-635 raise the counter start value"

    Scenario: A subject that is only the ticket key falls back
      Given the ticket key is "DEV-635"
      And the model replies "DEV-635"
      When frshty builds the commit subject
      Then the subject is the fallback
      And the event "commit_subject_fallback" is emitted

  Rule: commits.key_first puts the ticket key at the front

    Scenario Outline: The key moves to the front
      Given commits.key_first is true
      When frshty keys the message "<message>" with "PROJ-1"
      Then the message is "<expected>"

      Examples:
        | message                | expected                      |
        | fix: PROJ-1 add retry  | PROJ-1 fix: add retry         |
        | fix: PROJ-1: add retry | PROJ-1 fix: add retry         |
        | test: scaffold tests   | PROJ-1 test: scaffold tests   |
        | PROJ-1: add retry      | PROJ-1: add retry             |
        | add retry              | PROJ-1 add retry              |
        | fix: PROJ-12 add retry | PROJ-1 fix: PROJ-12 add retry |

    Scenario: key_first is off by default
      Given the config has no commits.key_first
      When frshty keys the message "fix: PROJ-1 add retry" with "PROJ-1"
      Then the message is "fix: PROJ-1 add retry"

    Scenario: A merge commit starts with the key under key_first
      Given commits.key_first is true
      When frshty merges "origin/main" for the ticket key "PROJ-1"
      Then the merge message is "PROJ-1 Merge origin/main"

    Scenario Outline: The ticket key a branch carries
      When frshty reads the ticket key of the branch "<branch>"
      Then the key is "<key>"

      Examples:
        | branch                                    | key                            |
        | PROJ-1-add-retry                          | PROJ-1                         |
        | someone/feature/PROJ-22-add-retry         | PROJ-22                        |
        | PROJ-12-34-retries                        | PROJ-12                        |
        | PRD-FUNCTIONAL_REQUIREMENTS-3-add-retry   | PRD-FUNCTIONAL_REQUIREMENTS-3  |
        | PROJ-1                                    | PROJ-1                         |
        | PROJ-x                                    |                                |
        | main                                      |                                |
        | work-129-add-rules                        |                                |

  Rule: Fix prompts carry the commit subject rule

    Scenario: The rule text
      When a fix prompt is built for a review comment or an autofix finding
      Then the prompt says to write one lower-case sentence of at most 64 characters after "fix:"
      And the prompt says not to name any tool or model
      And the prompt says not to add a co-author trailer
