Feature: Releases and whole-release inspection
  The operator tags tickets to a release. When every ticket of a release reaches a terminal status, frshty runs one inspection over the whole release.
  An inspection runs again only when the ticket set or the release.md focus file changes, or when the operator forces it.
  Source: features/releases.py, pm/release_runner.py, core/tasks/releases.py, core/state.py, web/tickets.py

  Background:
    Given features.releases is true

  Rule: A release key has a fixed shape

    Scenario Outline: Release key validation
      When the operator assigns ABC-123 to the release "<key>"
      Then the assignment is <result>

      Examples:
        | key               | result   |
        | 2026.12           | accepted |
        | sprint-14_b       | accepted |
        | rel 14            | refused with status 400 and "invalid release_key" |
        | rel/14            | refused with status 400 and "invalid release_key" |

    Scenario: A key longer than 64 characters is refused
      When the operator assigns ABC-123 to a release key of 65 characters
      Then the response status is 400

  Rule: The operator assigns tickets through the API

    Scenario: Assigning creates the release
      Given no release "2026.12" exists
      When the operator posts {"release_key": "2026.12", "title": "December"} to /api/tickets/ABC-123/release
      Then the release "2026.12" exists with status "open" and title "December"
      And ABC-123 has release_key "2026.12"
      And frshty emits "ticket_release_updated"

    Scenario Outline: An empty key unassigns the ticket
      Given ABC-123 has release_key "2026.12"
      When the operator posts {"release_key": <value>} to /api/tickets/ABC-123/release
      Then ABC-123 has no release_key

      Examples:
        | value |
        | null  |
        | ""    |

    Scenario: A non-string key is refused
      When the operator posts {"release_key": 14} to /api/tickets/ABC-123/release
      Then the response status is 400
      And the error is "release_key must be string or null"

    Scenario: The release API is off with the feature
      Given features.releases is false
      When the operator gets /api/releases
      Then the response status is 404
      And the error is "releases feature disabled"

    Scenario: The release list carries counts
      Given release "2026.12" holds ABC-123 at "merged" and ABC-124 at "testing"
      When the operator gets /api/releases
      Then release "2026.12" has ticket_count 2 and terminal_count 1

    Scenario: An unknown release is not found
      When the operator gets /api/releases/2027.01
      Then the response status is 404
      And the error is "release not found"

  Rule: The last terminal ticket triggers the inspection

    Scenario Outline: Terminal statuses
      Given release "2026.12" holds ABC-123 at "testing" and ABC-124 at "done"
      When ABC-123 moves to "<status>"
      Then release_inspect is <queued>

      Examples:
        | status     | queued     |
        | merged     | queued     |
        | validation | queued     |
        | done       | queued     |
        | pr_ready   | not queued |

    Scenario: A release with a non-terminal ticket is not inspected
      Given release "2026.12" holds ABC-123 at "testing" and ABC-124 at "proving"
      When ABC-123 moves to "merged"
      Then release_inspect is not queued

    Scenario: A ticket without a release triggers nothing
      Given ABC-123 has no release_key
      When ABC-123 moves to "done"
      Then release_inspect is not queued

  Rule: The inspection is idempotent against unchanged inputs

    Scenario: A first inspection writes a review
      Given every ticket of release "2026.12" is terminal
      And the model answers verdict "pass" with 1 finding
      When release_inspect runs for "2026.12"
      Then release_review holds verdict "pass" and 1 finding
      And release "2026.12" has status "inspected" and a ticket_set_hash
      And frshty emits "release_review_complete"

    Scenario: The same inputs skip the inspection
      Given release "2026.12" was inspected with the current ticket_set_hash
      When release_inspect runs for "2026.12"
      Then frshty emits "release_inspect_skipped" with "idempotent: ticket_set_hash unchanged"

    Scenario: A changed release.md runs the inspection again
      Given release "2026.12" was inspected
      And workspace.root/releases/2026.12/release.md changed since
      When release_inspect runs for "2026.12"
      Then a new release_review row is written

    Scenario: Force runs the inspection over an unchanged hash
      Given release "2026.12" was inspected with the current ticket_set_hash
      When the operator posts {"force": true} to /api/releases/2026.12/inspect
      Then release_inspect is queued with force true
      And a new release_review row is written

    Scenario Outline: The inspection is skipped
      Given <condition>
      When release_inspect runs
      Then frshty emits "release_inspect_skipped" with "<reason>"

      Examples:
        | condition                                  | reason                    |
        | the release id does not exist              | release missing           |
        | the release holds no tickets               | no tickets                |
        | one ticket of the release is not terminal  | not all tickets terminal  |

    Scenario: An empty model answer writes no review
      Given every ticket of release "2026.12" is terminal
      And the model returns nothing
      When release_inspect runs for "2026.12"
      Then frshty emits "release_inspect_failed"
      And no release_review row is written

    Scenario: The payload carries each ticket and its change manifest
      Given ABC-123 of release "2026.12" has docs/change-manifest.md
      When frshty builds the inspection payload
      Then the payload starts with "RELEASE: 2026.12"
      And the payload holds "## ABC-123" and the change manifest text

    Scenario: The finding categories are fixed
      Then a finding category is one of scope_drift, cohesion, regression_risk, missing_focus and quality
      And a finding severity is one of info, warning and high
