Feature: PRD intake
  frshty reads one product requirements file, splits it into ## sections and turns each new or changed section into tickets.
  Generated tickets carry structured acceptance criteria and pass the approval gate like any other ticket.
  A deleted section closes its unmerged tickets.
  Source: prd/orchestrator.py, prd/parser.py, prd/diff.py, prd/reader.py, prd/generator.py, core/tasks/prd.py, web/prd.py, features/tickets.py

  Rule: The parser splits the file into ## sections

    Scenario: Sections start at a level-two header
      Given the PRD file holds "# Product", "## User Login", body text, "### Details" and "## Export"
      When frshty parses the PRD
      Then there are 2 sections
      And the first section has header "User Login" and stable_key "user-login"
      And the "### Details" line is content of "User Login"
      And the "# Product" line is ignored

    Scenario: A header inside a code fence is content
      Given a section body holds a fenced code block with the line "## Not a section"
      When frshty parses the PRD
      Then "## Not a section" is content of the enclosing section

    Scenario: Duplicate headers get numbered keys
      Given the PRD file holds two sections named "## Export"
      When frshty parses the PRD
      Then the stable keys are "export" and "export-2"

    Scenario: A header with no letters or digits
      Given the PRD file holds the header "## !!!"
      When frshty parses the PRD
      Then the stable key is "section"

  Rule: A scan acts only on changed sections

    Scenario Outline: The scan stops early
      Given <condition>
      When the PRD scan runs
      Then the result is <result>

      Examples:
        | condition                               | result                          |
        | prd.enabled is false                    | {"skipped": "prd disabled"}     |
        | prd.enabled is true and prd.file is unset | {"error": "no file configured"} |
        | the PRD file does not exist             | {"error": "file unreadable"}    |
        | the file hash equals the last scan hash | {"skipped": "file unchanged"}   |

    Scenario: A new section creates tickets
      Given the generator returns 2 tickets for the new section "User Login"
      And ticket_approval.required is false
      When the PRD scan runs
      Then tickets PRD-USER_LOGIN-1 and PRD-USER_LOGIN-2 exist with source "prd" and status "new"
      And each ticket carries acceptance_criteria_json from the generator
      And each ticket is linked to the section
      And start_planning is queued for each ticket
      And frshty emits "prd_scan_complete" with tickets_created 2

    Scenario Outline: Generated tickets respect the approval gate
      Given ticket_approval.required is true
      And ticket_approval.sources is <sources>
      When the PRD scan creates a ticket for a new section
      Then the ticket has status "<status>"

      Examples:
        | sources    | status           |
        | not set    | pending_approval |
        | ["prd"]    | pending_approval |
        | ["jira"]   | new              |

    Scenario: The PM agent reviews each generated ticket
      Given pm_agent is enabled
      When the PRD scan creates a ticket
      Then pm_pre_approval is queued for the ticket

    Scenario: A changed section adds tickets with free keys
      Given section "export" already links PRD-EXPORT-1
      And the content of section "export" changed
      And the generator returns 1 ticket
      When the PRD scan runs
      Then ticket PRD-EXPORT-2 is created
      And pm_prd_update is queued with the old and new section text

    Scenario: A deleted section closes its unmerged tickets
      Given section "export" links PRD-EXPORT-1 at "testing" and PRD-EXPORT-2 at "merged"
      And the section is removed from the PRD file
      When the PRD scan runs
      Then PRD-EXPORT-1 has status "done", approval_status "rejected" and obsolete_at set
      And PRD-EXPORT-2 keeps status "merged" with obsolete_at set
      And the section has deleted_at set
      And the scan result has tickets_obsoleted 1 and tickets_flagged 1

    Scenario: An informational section yields no tickets
      Given the generator returns an empty ticket list for a section
      When the PRD scan runs
      Then no ticket is created for that section

    Scenario: A generator answer that does not parse yields no tickets
      Given the generator returns text that is not valid JSON
      When the PRD scan runs
      Then frshty emits "prd_generator_parse_failed"
      And no ticket is created for that section

  Rule: PRD tickets keep re-queuing planning until it starts

    Scenario: A materialized PRD ticket in new re-queues planning each tick
      Given PRD-EXPORT-1 has source "prd", status "new" and a slug
      When the ticket scan runs
      Then start_planning is queued for PRD-EXPORT-1

    Scenario: A PRD ticket file in the docs folder
      Given PRD-EXPORT-1 was materialized
      Then the ticket docs folder holds docs/ticket.md

  Rule: The PRD page reads and rescans the file

    Scenario: The PRD API without an instance
      Given the job config has no key
      When the operator gets /api/prd
      Then the response is {"prd": null, "sections": []}

    Scenario: The PRD API lists sections with their tickets
      Given the PRD was scanned
      When the operator gets /api/prd
      Then each section lists its tickets with key, status, approval_status, obsolete_at and summary
      And the response holds post_shipping_findings

    Scenario: Reload runs a scan
      When the operator posts to /api/prd/reload
      Then the PRD scan runs and its summary is returned

    Scenario: Regenerate creates tickets with non-colliding keys
      Given section 4 links PRD-EXPORT-1 and PRD-EXPORT-2
      And the generator returns 1 ticket
      When the operator posts to /api/prd/sections/4/regenerate
      Then ticket PRD-EXPORT-3 is created
      And the response is {"created": 1, "section_id": 4}
      And frshty emits "prd_section_regenerated"

    Scenario: Regenerating an unknown section
      When the operator posts to /api/prd/sections/999/regenerate
      Then the response status is 404
      And the error is "section not found"

    Scenario: The parse_prd task skips a disabled PRD
      Given prd.enabled is false
      When parse_prd runs
      Then the job succeeds with skipped "prd disabled"
