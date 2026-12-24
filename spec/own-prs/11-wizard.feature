Feature: The /wizard page
  The /wizard page shows one card per pull request or ticket that needs an action
  from the operator: merge, rerun a failed ticket review, reply to a comment,
  approve a ticket, or nudge a reviewer on Slack. The cards come from the stale
  work aggregator and are sorted by priority.
  Source: web/wizard.py, web/pages.py, manager/staleness.py, tests/api/test_wizard_routes.py

  Background:
    Given the instance key is "inst"
    And slack_targets maps the login "ceark-traipeax" to the workspace "trihearkco" and the Slack user "U1"

  Rule: The page and the queue endpoint

    Scenario: The page is served
      When the operator opens "/wizard"
      Then the page "wizard.html" is returned

    Scenario: An empty aggregate gives an empty queue
      Given the aggregator returns no item in any loop
      When the client calls GET "/api/wizard/queue"
      Then the response status is 200
      And the items list is empty
      And address_book_logins is ["ceark-traipeax"]
      And the response holds generated_at

    Scenario: No instance key gives 400
      Given the instance has no job key
      When the client calls GET "/api/wizard/queue"
      Then the response status is 400 with the error "no instance"

    Scenario: A crash in the queue build gives 500
      Given the aggregator raises an error
      When the client calls GET "/api/wizard/queue"
      Then the response status is 500
      And the event "wizard_queue_failed" is emitted

  Rule: Each loop becomes one kind of card with a fixed priority

    Scenario Outline: The card of each loop
      Given the aggregator loop "<loop>" holds one entry
      When the client calls GET "/api/wizard/queue"
      Then the card has priority <priority> and block_reason "<reason>"
      And the card has source_loop "<loop>"
      And the card snooze_entity_id is <entity>

      Examples:
        | loop                    | priority | reason                | entity                                            |
        | merge_ready             | 0        | awaiting_merge        | the ticket key                                    |
        | pr_failed_tickets       | 1        | ci_failing            | the ticket key                                    |
        | pr_comments_needs_reply | 2        | needs_review_response | the ticket key                                    |
        | pending_approvals_stuck | 3        | awaiting_approval     | the ticket key                                    |
        | stale_own_prs           | 4        | stale_no_activity     | the repository and pull request id joined by "/"  |

    Scenario: One entry in each loop sorts by priority
      Given each of the five loops holds one entry
      When the client calls GET "/api/wizard/queue"
      Then the card priorities are 0, 1, 2, 3, 4 in that order

    Scenario: Cards of one priority sort by sort key and then by id
      Given two pr_failed_tickets entries with different discovered_at values
      When the client calls GET "/api/wizard/queue"
      Then the entry discovered first comes first

    Scenario: A merge card posts to the ticket merge endpoint
      Given the merge_ready loop holds the ticket PROJ-1 with app-repo#42 approved by "ceark-traipeax"
      When the client calls GET "/api/wizard/queue"
      Then the card has one "merge" action with the endpoint "/api/tickets/PROJ-1/merge" and the method POST
      And block_detail lists the approver "ceark-traipeax"

    Scenario: A failed card offers a ticket review rerun
      Given the pr_failed_tickets loop holds the ticket PROJ-1 with 2 CI fix attempts
      When the client calls GET "/api/wizard/queue"
      Then the card has one "rerun_ci" action labelled "Rerun ticket review"
      And the action endpoint is "/api/reviews/rerun-ticket/PROJ-1"
      And block_detail holds ci_fix_attempts 2 and the pr_failed_reason

    Scenario: A failed ticket without pull requests still gets a card
      Given the pr_failed_tickets loop holds the ticket PROJ-1 with no pull requests
      When the client calls GET "/api/wizard/queue"
      Then one card for PROJ-1 is returned with no repository

    Scenario: An approval card has no action
      Given the pending_approvals_stuck loop holds the ticket PROJ-1
      When the client calls GET "/api/wizard/queue"
      Then the card id is "ticket:PROJ-1"
      And the card has no action

  Rule: A reply card groups the comments of one pull request and caps the drafts at 3

    Scenario: Five owed comments give three reply actions
      Given the pr_comments_needs_reply loop holds 5 comments on app-repo#42 for PROJ-1
      When the client calls GET "/api/wizard/queue"
      Then one card is returned for app-repo#42
      And the card has 3 "post_reply" actions
      And block_detail holds total_needs_reply 5

    Scenario: A reply action carries the drafted reply
      Given a comment 10 on app-repo#42 has the suggested reply "Covered by the retry test."
      When the client calls GET "/api/wizard/queue"
      Then the action endpoint is "/api/tickets/PROJ-1/pr-comments/10/reply"
      And the action draft_text is "Covered by the retry test."
      And the comment body and the draft are cut to 200 characters

    Scenario: Comments of two pull requests give two cards
      Given the ticket PROJ-1 owes replies on app-repo#42 and app-repo#43
      When the client calls GET "/api/wizard/queue"
      Then two reply cards are returned

    Scenario: A comment without a repository or a pull request id is skipped
      Given an owed comment has no pr_repo
      When the client calls GET "/api/wizard/queue"
      Then the comment is in no card

  Rule: The stale card nudges each listed login

    Scenario: A mapped login gets a Slack ping action
      Given a stale own pull request lists the login "ceark-traipeax"
      When the client calls GET "/api/wizard/queue"
      Then the card has one "slack_ping" action labelled "Ping ceark-traipeax on Slack"
      And the action target is the workspace "trihearkco" and the channel "U1"

    Scenario: An unmapped login gets a re-review request hint
      Given a stale own pull request lists the login "fiond-genund"
      When the client calls GET "/api/wizard/queue"
      Then the card has one "request_re_review" action
      And the cli_hint names "gh pr review --request fiond-genund"

    Scenario Outline: A Slack target that is incomplete counts as unmapped
      Given slack_targets maps the login "fiond-genund" to <target>
      When frshty resolves the Slack target of "fiond-genund"
      Then no target is found

      Examples:
        | target                                           |
        | a Slack user with no workspace                   |
        | a workspace with no Slack user and no DM channel |

    Scenario: A DM channel wins over the Slack user id
      Given slack_targets maps "fiond-genund" to the workspace "didrondly", the Slack user "U2" and the DM channel "D2"
      When frshty resolves the Slack target of "fiond-genund"
      Then the channel is "D2"

    Scenario: A login listed twice gets one action
      Given a stale own pull request lists "ceark-traipeax" twice
      When the client calls GET "/api/wizard/queue"
      Then the card has one action

  Rule: Drafting a reply

    Scenario: A stored suggested reply is returned as it is
      Given the ticket PROJ-1 is in_review
      And its comment 10 on app-repo#42 has the suggested reply "Covered by the retry test."
      When the client posts to "/api/wizard/draft_reply" with repo "app-repo", pr_id 42 and comment_id 10
      Then the response text is "Covered by the retry test."
      And no model is called

    Scenario: A comment without a suggestion gets a fast model draft
      Given the comment 10 has no suggested reply
      When the client posts to "/api/wizard/draft_reply" with repo "app-repo", pr_id 42 and comment_id 10
      Then the fast model drafts a reply under 80 words with no pleasantry and no sign-off
      And the response holds the draft and the comment body

    Scenario Outline: A bad draft_reply request
      When the client posts to "/api/wizard/draft_reply" with <body>
      Then the response status is <status>

      Examples:
        | body                                        | status |
        | no repo                                     | 400    |
        | no pr_id                                    | 400    |
        | no comment_id                               | 400    |
        | a comment id that no in_review ticket holds | 404    |

  Rule: Nudging a reviewer on Slack

    Scenario Outline: Drafting a ping
      When the client posts to "/api/wizard/draft_ping" with the login "<login>"
      Then the response text is the fast model draft
      And the response target is <target>

      Examples:
        | login          | target                                          |
        | ceark-traipeax | the workspace "trihearkco" and the channel "U1" |
        | fiond-genund   | null                                            |

    Scenario: A ping draft without a login is refused
      When the client posts to "/api/wizard/draft_ping" with no github_login
      Then the response status is 400

    Scenario: A dry run returns the message without sending
      When the client posts to "/api/wizard/slack_ping" with the login "ceark-traipeax", the text "hello" and dry_run true
      Then the response status is 200
      And the response is would_send with the workspace "trihearkco", the channel "U1" and the text "hello"
      And the Slack bridge is not called

    Scenario: A real send forwards to the Slack bridge
      Given the Slack bridge answers ok with the ts "1234.5678"
      When the client posts to "/api/wizard/slack_ping" with the login "ceark-traipeax", the text "real ping" and dry_run false
      Then the bridge receives the workspace "trihearkco", the channel "U1" and the text "real ping"
      And the response status is 200 with the bridge answer

    Scenario: A thread ts is forwarded
      When the client posts to "/api/wizard/slack_ping" with a thread_ts "1700.1"
      Then the bridge payload holds the thread_ts "1700.1"

    Scenario: The bridge token is sent as a bearer token
      Given slack_bridge.token is set
      When the wizard posts to the Slack bridge
      Then the request carries the header "Authorization: Bearer" with the token

    Scenario: The bridge URL defaults to the local bridge
      Given slack_bridge.url is not set
      When the wizard posts to the Slack bridge
      Then the request goes to "http://127.0.0.1:8900/send"

    Scenario: An unreachable bridge gives 502
      Given the Slack bridge cannot be reached
      When the client posts to "/api/wizard/slack_ping" with the login "ceark-traipeax", the text "x" and dry_run false
      Then the response status is 502
      And the response error starts with "slack bridge unavailable"
      And the event "wizard_slack_bridge_unavailable" is emitted

    Scenario Outline: A bad slack_ping request gives 400
      When the client posts to "/api/wizard/slack_ping" with <body>
      Then the response status is 400

      Examples:
        | body                                               |
        | no github_login                                    |
        | the login "ceark-traipeax" and an empty text       |
        | the unmapped login "fiond-genund" and the text "x" |
