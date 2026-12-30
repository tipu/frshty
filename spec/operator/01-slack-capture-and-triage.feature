Feature: Slack capture and mention triage
  slack_int writes a capture of one Slack workspace to disk.
  frshty reads the capture, finds the messages that mention the operator or are direct messages to the operator, and triages them on /slack.
  It also keeps a short digest per channel.
  frshty never sends a Slack message from this scan.
  Source: core/slack_capture.py, features/slack_monitor.py, core/tasks/slack.py, core/tasks/routes.py, tests/features/test_slack_capture.py

  Background:
    Given an instance with features.slack enabled
    And the [slack] block names workspace "limairkco"

  Rule: The scan reads the filtered log when it exists and falls back to the raw log

    Scenario: The filtered log is read when slack_int wrote one
      Given the capture directory holds "messages.jsonl" and "filtered.jsonl"
      When the capture path is resolved
      Then the scan reads "filtered.jsonl"

    Scenario: The raw log is read when there is no filtered log
      Given the capture directory holds only "messages.jsonl"
      When the capture path is resolved
      Then the scan reads "messages.jsonl"

    Scenario: A raw_path setting alone still finds the filtered log beside it
      Given the [slack] block sets only raw_path to "/capture/messages.jsonl"
      And "/capture" holds "filtered.jsonl"
      When the capture path is resolved
      Then the scan reads "/capture/filtered.jsonl"

    Scenario: A directory with no capture names nothing
      Given the [slack] block sets neither messages_dir nor raw_path
      When the capture path is resolved
      Then the capture path is empty
      And the scan returns without reading

    Scenario: Display names come from users.json beside the filtered log
      Given "users.json" maps user "U1" to name "Stest Dremand"
      When the scan resolves user "U1"
      Then the name is "Stest Dremand"

    Scenario: A broken users.json names nobody
      Given "users.json" is not valid JSON
      When the scan reads the user index
      Then the user index is empty

  Rule: A filtered line is converted back to the raw capture record shape

    Scenario Outline: A filtered line becomes a capture record
      Given a filtered line with <fields>
      When the line is converted
      Then the result is <result>

      Examples:
        | fields                                   | result                                                          |
        | ws, ch, ts and text                       | a record whose payload is a message in channel ch               |
        | ws, ts, text and thread_ts equal to a parent | a message payload that carries thread_ts                    |
        | ws, ts, text and no thread_ts             | a message payload with no thread_ts                             |
        | ws, ts and edited set                     | a "message_changed" wrapper with the text under "message"       |
        | ws, ts and deleted set                    | a "message_deleted" wrapper with the text under "previous_message" |
        | ws, ts and a bot name                     | a message payload with subtype "bot_message"                    |
        | kind "file"                               | no record                                                       |
        | ws and text but no ts                     | no record                                                       |

    Scenario: A raw record is never taken for a filtered one
      Given a capture line that carries a "payload" field
      When the scan classifies the line
      Then the line is read as a raw record

  Rule: The scan reads each capture file from its own position

    Scenario: The first scan skips the backlog
      Given the slack state has no last_dt
      When the slack_scan task runs
      Then last_dt is set to the current UTC time
      And the stored position of the capture file is its size
      And no event is raised

    Scenario: A second scan reads only what arrived after the first
      Given a previous scan stopped at the end of "filtered.jsonl"
      And one new mention line arrives
      When the slack_scan task runs
      Then only the new line is read

    Scenario: The positions of the filtered and the raw log are kept apart
      Given the stored positions hold 160000000 for "messages.jsonl"
      When the scan reads "filtered.jsonl" of 1000000 bytes
      Then the scan starts "filtered.jsonl" at its own stored position

    Scenario: A capture file that shrank is read from the start
      Given the stored position of "filtered.jsonl" is larger than the file
      When the slack_scan task runs
      Then the scan reads "filtered.jsonl" from offset 0

    Scenario: A legacy single position is read as the raw log position
      Given the slack state holds file_offset 500 and no offsets map
      When the scan loads its positions
      Then the position of "messages.jsonl" is 500

    Scenario: A message older than the high-water mark is skipped
      Given last_dt is "2026-12-24T10:00:00+00:00"
      And a REST history pull delivers a message whose Slack ts is from 2026-12-01
      When the slack_scan task runs
      Then the message raises no event

    Scenario: A message from another workspace is not read
      Given a filtered record names workspace "trihearkco"
      When the slack_scan task runs
      Then the record is skipped

    Scenario: One message captured twice raises one event
      Given the same mention reaches the capture live and in a REST pull
      When the slack_scan task runs
      Then exactly one "slack_mention_detected" event is raised

  Rule: The operator id decides what counts as a mention

    Scenario: The configured user_id wins over a stored one
      Given [slack] user_id is "U_OPERATOR"
      And the slack state stores user_id "U_STALE"
      When the slack_scan task runs
      Then mentions are matched against "U_OPERATOR"

    Scenario: A missing operator id is reported once
      Given [slack] user_id is not set
      And the slack state holds no user_id
      When the slack_scan task runs twice
      Then exactly one "slack_user_id_missing" event is raised
      And the event says to set [slack] user_id

    Scenario Outline: A message is a mention or a direct message
      Given the operator id is "U_OPERATOR"
      And a message in channel "<channel>" from "<sender>" with text "<text>"
      When the slack_scan task runs
      Then the message <outcome>

      Examples:
        | channel | sender     | text                  | outcome                      |
        | C100    | U2         | hi <@U_OPERATOR>      | is a mention                 |
        | C100    | U2         | <!here> standup       | is a mention                 |
        | C100    | U2         | <!channel> deploy     | is a mention                 |
        | D200    | U2         | can you look          | is a direct message          |
        | D200    | U_OPERATOR | note to self          | is not a direct message      |
        | C100    | U2         | lunch anyone          | is not a mention             |

    Scenario: A message that names no channel raises no event
      Given a REST pull message that carries no channel
      When the slack_scan task runs
      Then no attention event is raised for it
      But the high-water mark still moves past it

  Rule: A young mention is triaged as reply, react or ignore

    Scenario: A mention older than notify_max_age_hours raises no event
      Given notify_max_age_hours is not set
      And a mention was written 3 hours ago
      When the slack_scan task runs
      Then no "slack_mention_detected" event is raised

    Scenario Outline: The triage model decides the action
      Given a mention written 10 minutes ago
      And the triage model answers "<answer>"
      When the slack_scan task runs
      Then <result>

      Examples:
        | answer | result                                                                        |
        | REPLY  | a "slack_mention_detected" event with action "reply" and a suggested reply is raised |
        | REACT  | a "slack_mention_detected" event with action "react" and suggestion "+1" is raised |
        | IGNORE | no event is raised for the mention                                            |
        |        | a "slack_mention_detected" event with action "reply" is raised                |

    Scenario: A detected mention stores a reply context
      Given a mention with ts "1766570000.000100" in channel "C100"
      When the mention is triaged as reply
      Then the slack state stores reply "1766570000.000100" with channel "C100" and workspace "limairkco"
      And the reply thread_ts is the message thread_ts or its own ts

    Scenario: A direct message is labelled with the sender name
      Given a direct message in "D200" from user "U2" named "Ceark Traipeax"
      When the mention event is raised
      Then the event summary starts with "DM in DM:Ceark Traipeax"

    Scenario: An actionable thread reply raises an event
      Given a thread reply written 10 minutes ago
      And the actionable classifier answers actionable true
      When the slack_scan task runs
      Then a "slack_actionable_item" event is raised

  Rule: Stored mentions and digests age out

    Scenario: Stored mentions older than mention_max_age_hours are dropped
      Given mention_max_age_hours is not set
      And a stored mention is 49 hours old
      When the slack_scan task runs
      Then the stored mention is removed

    Scenario: At most 50 mentions are stored
      Given 60 stored mentions are younger than 48 hours
      When the slack_scan task runs
      Then the slack state keeps the newest 50 mentions

    Scenario: Each channel with new messages gets a digest
      Given new messages arrive in channel "C100" named "#general"
      When the slack_scan task runs
      Then channel_digests holds "#general" with a summary, message_count and updated_at

    Scenario: Direct messages are not digested
      Given new messages arrive only in channel "D200"
      When the slack_scan task runs
      Then channel_digests gains no entry

  Rule: Several workspaces are read one capture at a time

    Scenario: Each listed workspace keeps its own state module
      Given the [slack] block lists workspaces "limairkco" and "didrondly"
      When the slack_scan task runs
      Then the scan reads state module "slack:limairkco" and "slack:didrondly"

    Scenario: The scan runs on the cron tick
      Given features.slack is enabled
      When a cron_tick event is routed
      Then jobs "slack_scan" and "slack_conversation_scan" are enqueued for the instance
