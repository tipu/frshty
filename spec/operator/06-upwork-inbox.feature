Feature: Upwork inbox, reply drafts and replies
  frshty reads the Upwork inbox through the REST API with a bearer lifted from a logged-in Chrome on this machine.
  One room is one client and one job. A settled room is screened for prompt injection, then judged.
  A room that waits on the operator opens a task in the "proposed" state. The task writes a reply draft onto the room.
  frshty sends nothing by itself. The operator presses the reply button on /upwork.
  Source: features/upwork_inbox.py, core/upwork_client.py, web/upwork.py, templates/upwork.html, core/tasks/upwork.py, core/correspondence.py, tests/features/test_upwork_inbox.py, tests/api/test_upwork_draft_route.py, tests/core/test_upwork_client.py

  Background:
    Given an instance with features.upwork enabled
    And [upwork] sets the operator id of the Upwork account

  Rule: The scan indexes rooms that moved

    Scenario: A disabled feature reads nothing
      Given features.upwork is off
      When the upwork inbox check runs
      Then the result is messages 0, rooms 0, proposed 0 and skipped "features.upwork is off"

    Scenario: A room whose recent timestamp did not move is not fetched
      Given room "r1" is indexed with recent timestamp 1000
      And the room list reports room "r1" with recentTimestamp 1000
      When the inbox is ingested
      Then the stories of room "r1" are not fetched

    Scenario: A new client message raises an event
      Given client "Stest Dremand" writes a new message in room "r1" for job "Build a dashboard"
      When the inbox is ingested
      Then an "upwork_message" event says "Stest Dremand wrote in Build a dashboard"
      And the event links to "/upwork"

    Scenario: A message of the operator raises no event
      Given the operator writes a new message in room "r1"
      When the inbox is ingested
      Then no "upwork_message" event is raised

  Rule: A room is a candidate only when it waits on the operator

    Scenario Outline: The candidate test
      Given room "r1" holds messages
      And <condition>
      When the proposer builds its candidates
      Then room "r1" <outcome>

      Examples:
        | condition                                                    | outcome             |
        | its last client message is 10 minutes old                     | is a candidate      |
        | its last message is 2 minutes old                             | is not a candidate  |
        | its last message is 73 hours old                              | is not a candidate  |
        | its newest message is the operator's                          | is not a candidate  |
        | the task it opened is still in state "proposed"               | is not a candidate  |
        | the task it opened was declined and the client wrote again    | is a candidate      |
        | judged_ts equals its last message ts                          | is not a candidate  |
        | the last judgement returned nothing 30 minutes ago            | is not a candidate  |

    Scenario Outline: The windows and caps come from config
      Given [upwork] <key> is not set
      When the proposer runs
      Then the <setting> is <value>

      Examples:
        | key                     | setting                          | value       |
        | settle_minutes          | settle window                    | 5 minutes   |
        | max_age_hours           | maximum room age                 | 72 hours    |
        | max_pending             | cap on pending proposals         | 3           |
        | max_judgements_per_scan | judgements per scan              | 3           |
        | judge_retry_minutes     | back-off after an empty verdict  | 60 minutes  |
        | unreachable_scans       | failed scans before an alert     | 2           |

    Scenario: propose_tasks false stops the screen and the judge
      Given [upwork] propose_tasks is false
      When the upwork_scan task runs
      Then the inbox is indexed
      And no screen and no judge call runs

  Rule: Every room is screened before it is judged

    Scenario: A room that fails the screen is held back
      Given the screen answers injection true with reason "asks the reader to ignore its instructions"
      When the proposer runs
      Then room "r1" is marked injected with that reason
      And an "upwork_injection_blocked" event is raised
      And no judge call runs for the room
      And /upwork shows "prompt injection — held back" on the room

    Scenario Outline: An empty model answer records an attempt
      Given the <call> returns no verdict
      When the proposer runs
      Then the result counts the room under unanswered
      And an "<event>" event links to "/upwork"

      Examples:
        | call   | event                 |
        | screen | upwork_screen_failed  |
        | judge  | upwork_judge_failed   |

    Scenario: A room that waits on a reply opens a drafting task
      Given the screen answers injection false
      And the judge answers needs_reply true with objective "send the estimate for the sample"
      And the room is client "Stest Dremand" on job "Build a dashboard"
      When the proposer runs
      Then a task opens in state "proposed" with objective "Reply to Stest Dremand on Upwork about Build a dashboard. send the estimate for the sample"
      And the task contexts are the instance key and "upwork"
      And an "upwork_reply_task_opened" event links to the path "/tasks/" followed by the new task id

    Scenario: A room that needs no reply records the judgement only
      Given the judge answers needs_reply false
      When the proposer runs
      Then judged_ts of the room is its last message ts
      And no task opens

    Scenario: A room that wrote again after its last task names the earlier task
      Given room "r1" opened task 30
      And task 30 is done
      And the client writes again
      When the proposer opens a new task 31
      Then the event says the room wrote again after task 30

  Rule: A run of unreadable scans opens one outage task

    Scenario: An unreadable inbox is reported per scan
      Given the room list call fails
      When the upwork_scan task runs
      Then an "upwork_inbox_unreachable" event is raised
      And the result has complete false and skipped "the inbox could not be read"

    Scenario Outline: The outage task opens after the threshold
      Given the instance key is "alpha"
      And [upwork] unreachable_scans is not set
      And <previous> previous scans could not read the inbox
      When the upwork_scan task fails to read the inbox again
      Then <outcome>

      Examples:
        | previous | outcome                                                             |
        | 0        | no outage task opens and failed_scans is 1                           |
        | 1        | an outage task opens with objective "Restore the Upwork inbox reader on alpha. The last 2 scheduled scans could not read the inbox, so no client message has been indexed since. Find the cause and fix it." |

    Scenario: The outage task opens once per outage
      Given an outage task is open for the current outage
      When another scan fails to read the inbox
      Then no second outage task opens

    Scenario: A scan that reads the inbox ends the outage
      Given an outage task was opened
      When a scan reads the inbox
      Then the record of the open outage is dropped
      And auth health records "upwork" as ok

    Scenario: A broken Upwork sign-in covers the outage
      Given auth health holds "upwork" as broken
      When a scan fails to read the inbox
      Then no outage task opens from the upwork scan

  Rule: The /upwork page shows rooms, drafts and the scan status

    Scenario: The page data holds rooms and status
      When the browser requests GET /api/upwork/data
      Then the response holds rooms newest first with the last 20 visible messages each
      And each message says whether the operator wrote it
      And the status holds runs_24h, failures_24h, pending, max_pending and unanswered_rooms

    Scenario Outline: Refresh indexes the inbox now
      Given <state>
      When the browser posts to /api/upwork/refresh
      Then the response status is <status>

      Examples:
        | state                         | status |
        | features.upwork is off        | 400    |
        | the inbox cannot be read      | 502    |
        | the inbox reads               | 200    |

    Scenario: Refresh runs no screen and no judge
      When the browser posts to /api/upwork/refresh
      Then only the index is refreshed

  Rule: A task records a draft and never sends it

    Scenario: A draft lands in the box and is not sent
      Given room "r1" is indexed for instance "alpha"
      When a task posts text "Here is the estimate" to /api/upwork/rooms/r1/draft?instance=alpha
      Then the response is status "recorded"
      And room "r1" holds reply_draft "Here is the estimate"
      And reply_sent_at of room "r1" is unchanged
      And an "upwork_draft_recorded" event names "r1 of alpha"

    Scenario Outline: A bad draft is refused
      When a task posts <body> to /api/upwork/rooms/<room>/draft?instance=<instance>
      Then the response status is <status>

      Examples:
        | body                       | room | instance | status |
        | an empty text              | r1   | alpha    | 400    |
        | a text of 4001 characters  | r1   | alpha    | 400    |
        | text "hi"                  | r9   | alpha    | 404    |
        | text "hi"                  | r1   | beta     | 404    |

  Rule: Only the operator sends a reply

    Scenario: The operator sends a reply from /upwork
      Given room "r1" holds a draft
      When the operator posts text "Here is the estimate" to /api/upwork/rooms/r1/reply
      Then frshty posts the story to "/rooms/r1/stories" on the Upwork API
      And room "r1" records the reply text and reply_sent_at
      And an "upwork_reply_sent" event links to "/upwork"
      And the response is status "sent"

    Scenario Outline: A reply that cannot be sent is visible
      Given <state>
      When the operator posts <body> to /api/upwork/rooms/r1/reply
      Then the response status is <status>

      Examples:
        | state                          | body                      | status |
        | features.upwork is on          | an empty text             | 400    |
        | features.upwork is on          | a text of 4001 characters | 400    |
        | features.upwork is off         | text "hi"                 | 400    |
        | the Upwork API answers HTTP 500 | text "hi"                | 502    |

    Scenario: A failed send raises an event
      Given the Upwork API answers HTTP 500
      When the operator sends a reply to room "r1"
      Then an "upwork_reply_failed" event says the reply to room r1 was not sent

    Scenario: A task cannot reach the reply route
      Given the board instance config sets features.correspondence = false
      When a task runs a shell command that names "/api/upwork/rooms/r1/reply"
      Then the tool hook denies it
