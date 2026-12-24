Feature: The /slack triage page and the /slack/app client
  /slack shows the mentions, the reply suggestions and the channel digests the Slack scan stored.
  The operator sends a suggested reply from /slack with one press.
  /slack/app is a Slack client. The browser names a workspace and a Web API method, and the server calls Slack with the session slack_int captured.
  The browser never holds a Slack token.
  Source: web/slack.py, web/slack_app.py, web/pages.py, core/slack_capture.py, tests/api/test_slack_app.py

  Background:
    Given an instance with features.slack enabled
    And the [slack] block names workspace "limairkco"

  Rule: /api/slack/data returns what the scan stored

    Scenario: One workspace returns its whole state blob
      Given the instance reads one Slack capture
      When the browser requests GET /api/slack/data
      Then the response is the "slack" state blob with mentions, replies and channel_digests

    Scenario: Several workspaces return channel digests prefixed by workspace
      Given the [slack] block lists workspaces "limairkco" and "didrondly"
      And "limairkco" has a digest for "#general"
      When the browser requests GET /api/slack/data
      Then channel_digests holds the key "limairkco #general"

  Rule: A suggested reply is sent with the captured session

    Scenario Outline: The send route refuses a bad request
      Given <state>
      When the browser posts <body> to /api/slack/send/<reply_id>
      Then the response status is <status>
      And the error is "<error>"

      Examples:
        | state                                            | body          | reply_id | status | error                                               |
        | the slack state holds reply "111.1"               | an empty text | 111.1    | 400    | text required                                       |
        | the slack state holds no reply "999.9"            | text "on it"  | 999.9    | 404    | reply_id not found                                  |
        | two workspaces both hold reply "111.1"            | text "on it"  | 111.1    | 409    | reply_id names a message in more than one workspace |
        | tokens.json is missing two levels above raw_path  | text "on it"  | 111.1    | 500    | tokens.json not found                               |
        | tokens.json holds no entry for "limairkco"        | text "on it"  | 111.1    | 400    | no token for workspace limairkco                    |
        | the [slack] block sets no raw_path                | text "on it"  | 111.1    | 400    | slack not configured                                |

    Scenario: A sent reply posts in the thread and raises an event
      Given the slack state holds reply "111.1" with channel "C100" and thread_ts "100.1"
      And tokens.json holds a token and cookie for "limairkco"
      When the browser posts text "on it" to /api/slack/send/111.1
      Then frshty calls the Slack post-message method of "limairkco" with channel "C100", text "on it" and thread_ts "100.1"
      And the response is status "sent"
      And a "slack_reply_sent" event links to "/slack"

    Scenario: Slack refuses the post
      Given Slack answers ok false with error "channel_not_found"
      When the browser posts text "on it" to /api/slack/send/111.1
      Then the response status is 400
      And the error is "channel_not_found"

  Rule: The client page lists only the workspaces the instance names

    Scenario: The workspace list joins every Slack key
      Given [slack] workspace is "limairkco"
      And [[slack.workspaces]] lists "trihearkco"
      And [slack] client_workspaces lists "didrondly"
      When the browser requests GET /api/slack-app/workspaces
      Then the workspaces are "limairkco", "trihearkco" and "didrondly"
      And each entry says whether tokens.json holds a token for it

  Rule: The proxy passes only allowlisted methods for named workspaces

    Scenario Outline: The proxy checks the method and the workspace
      Given tokens.json holds a session for "limairkco"
      When the browser posts to /api/slack-app/<workspace>/call/<method>
      Then the response status is <status>

      Examples:
        | workspace  | method                       | status |
        | limairkco  | conversations.history        | 200    |
        | limairkco  | subscriptions.thread.getView | 200    |
        | limairkco  | reactions.add                | 200    |
        | limairkco  | admin.users.remove           | 403    |
        | trihearkco | conversations.history        | 404    |

    Scenario: A call carries the captured session
      When the browser posts {"channel": "C100"} to /api/slack-app/limairkco/call/conversations.history
      Then frshty posts to "https://limairkco.slack.com/api/conversations.history"
      And the form body carries the captured token
      And the Cookie header carries the captured cookie with ", " replaced by "; "

    Scenario: An object parameter is sent as JSON text
      When the browser posts {"blocks": [{"type": "section"}]} to the proxy for a write method
      Then the form field "blocks" holds the JSON text of the list

    Scenario: A failed write reaches the event feed
      Given Slack answers ok false to a write method
      When the browser calls the write method through the proxy
      Then a "slack_app_error" event links to "/slack/app"

    Scenario: A failed read is returned without an event
      Given Slack answers ok false to "conversations.history"
      When the browser calls conversations.history through the proxy
      Then the Slack answer is returned
      And no "slack_app_error" event is raised

    Scenario: A successful post raises a sent event
      Given Slack answers ok true with ts "200.2" to the post-message method
      When the browser calls the post-message method through the proxy
      Then a "slack_app_sent" event records the workspace, channel and ts "200.2"

    Scenario: A transport error is a 502
      Given the call to Slack raises an HTTP error
      When the browser calls conversations.history through the proxy
      Then the response status is 502
      And a "slack_app_error" event is raised

  Rule: User search goes to the Slack edge API

    Scenario Outline: User search checks the team id
      When the browser posts team "<team>" to /api/slack-app/limairkco/users/search
      Then the response status is <status>

      Examples:
        | team     | status |
        | T0123ABC | 200    |
        | E0123ABC | 200    |
        | bad-team | 400    |

    Scenario: User search asks for 25 active people
      When the browser posts team "T0123ABC" and query "ste" to /api/slack-app/limairkco/users/search
      Then frshty posts to "https://edgeapi.slack.com/cache/T0123ABC/users/search"
      And the body asks for count 25 and filter "NOT deactivated"

  Rule: The file proxy fetches only Slack files

    Scenario Outline: The file proxy checks the URL
      When the browser requests GET /api/slack-app/limairkco/file with url "<url>"
      Then the response status is <status>

      Examples:
        | url                                        | status |
        | https://files.slack.com/files-pri/T1/a.png | 200    |
        | http://files.slack.com/files-pri/T1/a.png  | 400    |
        | https://evil.example.com/a.png             | 400    |

    Scenario: A redirect off Slack files is refused
      Given files.slack.com answers a redirect to "https://evil.example.com/a.png"
      When the browser requests the file through the proxy
      Then the response status is 502

    Scenario: A fetched file is served sandboxed
      When the browser requests a Slack file through the proxy
      Then the response carries "Cache-Control: private, max-age=86400"
      And the response carries a sandbox Content-Security-Policy
      And the response carries "X-Content-Type-Options: nosniff"

  Rule: The pages are served from templates

    Scenario Outline: A Slack page is served
      When the browser requests GET <path>
      Then the server returns the template "<template>"

      Examples:
        | path       | template       |
        | /slack     | slack.html     |
        | /slack/app | slack_app.html |
