Feature: Correspondence gate on outward messages
  A work-board task holds a shell, a browser and MCP servers.
  The correspondence gate refuses every route that sends a message to a person: chat, email, and pull request or issue comments.
  Reading those surfaces stays open. A rule matches the act of sending, not the surface.
  The gate is per instance and defaults open.
  Source: core/correspondence.py, scripts/work_hook.py, features/platforms.py, services/work_launch.py, web/upwork.py, tests/core/test_correspondence.py

  Rule: The features.correspondence flag decides the gate

    Scenario Outline: The flag value opens or closes the gate
      Given an instance config whose features block is <features>
      When the gate is asked whether the instance may correspond
      Then the answer is <answer>

      Examples:
        | features                            | answer |
        | missing                             | true   |
        | present without correspondence      | true   |
        | correspondence = true               | true   |
        | correspondence = false              | false  |
        | correspondence = "false"            | false  |
        | correspondence = "true"             | false  |

    Scenario: The tool hook reads the config off disk
      Given the board instance config file cannot be parsed
      When the tool hook asks the gate
      Then the gate is closed

    Scenario: An open gate lets every tool call through
      Given the board instance config sets features.correspondence = true
      When a task runs a shell command that comments on a pull request
      Then the tool hook allows the command

  Rule: A closed gate refuses shell commands that send

    Background:
      Given the board instance config sets features.correspondence = false

    Scenario Outline: A sending command is refused
      When a task runs the shell command "<command>"
      Then the tool hook denies it with the correspondence deny reason

      Examples:
        | command                                                    |
        | gh pr comment 12 --repo org/repo --body hi                 |
        | gh issue comment 3 --body hi                               |
        | gh pr review 12 --approve                                  |
        | gh api repos/org/repo/pulls/1/comments -f body=hi          |
        | glab mr note 4 -m hi                                       |
        | sendmail someone@example.com                               |
        | curl -X POST https://hooks.slack.com/services/T/B/X        |
        | curl http://localhost:8000/api/upwork/rooms/r1/reply       |
        | curl http://localhost:8000/api/upwork/rooms/r1/%72eply     |
        | curl http://localhost:8000/api/wizard/slack_ping           |

    Scenario Outline: A reading command is allowed
      When a task runs the shell command "<command>"
      Then the tool hook allows it

      Examples:
        | command                                         |
        | gh api repos/org/repo/pulls/1/comments          |
        | gh pr view 12 --comments                        |
        | curl https://api.linear.app/graphql             |

    Scenario: The deny reason tells the task to draft instead
      When a task runs a sending command under a closed gate
      Then the reason says to put the draft in the answer and tell the operator to send it

  Rule: A closed gate refuses MCP tools by server and leading verb

    Background:
      Given the board instance config sets features.correspondence = false

    Scenario Outline: An MCP tool is judged by its server and its first verb
      When a task calls the MCP tool "<tool>"
      Then the tool hook <outcome>

      Examples:
        | tool                                     | outcome  |
        | mcp__claude_ai_Gmail__search_threads     | allows   |
        | mcp__claude_ai_Gmail__create_draft       | denies   |
        | mcp__slack__list_drafts                  | allows   |
        | mcp__slack__search_messages_by_sender    | allows   |
        | mcp__github__create_pull_request         | allows   |
        | mcp__github__add_issue_comment           | denies   |
        | mcp__github__get_issue_comments          | allows   |
        | Read                                     | allows   |

  Rule: The client pipeline refuses comments under a closed gate

    Scenario: A pull request comment returns the deny reason
      Given an instance with features.correspondence = false
      When the pipeline posts a pull request comment
      Then the platform call returns status "error" with the correspondence deny reason
      And no request reaches the code host

    Scenario Outline: The launch prompt states the rule of the gate
      Given an instance with features.correspondence = <flag>
      When a work task is launched
      Then the launch prompt says <rule>

      Examples:
        | flag  | rule                                                                       |
        | true  | never send outward communications unless the operator explicitly asks     |
        | false | never send a message to a person                                           |
