Feature: Slack conversation index and task proposals
  frshty indexes each instance's Slack capture by conversation, not by message.
  A conversation is a Slack thread. A top-level message is the root of its own thread.
  A settled conversation that asks the operator for concrete work opens a task on /tasks in the "proposed" state.
  Nothing runs on a proposal until the operator approves it.
  Source: features/slack_conversations.py, core/slack_capture.py, core/tasks/slack.py, core/runtime.py, services/work_store.py, tests/features/test_slack_conversations.py, tests/features/test_slack_capture.py

  Background:
    Given an instance with features.slack enabled
    And the [slack] block sets user_id "U_OPERATOR"

  Rule: Indexing runs whenever the capture is configured

    Scenario: A scan with no capture configured reports it
      Given the [slack] block names no capture directory
      When the slack_conversation_scan task runs
      Then the result has proposed 0 and skipped "no capture configured"

    Scenario: Indexing runs even when propose_tasks is off
      Given [slack] propose_tasks is not set
      And the capture holds 3 new messages
      When the slack_conversation_scan task runs
      Then the conversation index holds the 3 messages
      And the result has proposed 0 and skipped "propose_tasks is off"

    Scenario: A thread lands in one conversation
      Given a root message with ts "100.1" and two replies with thread_ts "100.1"
      When the capture is ingested
      Then the index holds one conversation with thread_ts "100.1" and message_count 3

    Scenario: Replaying the same bytes writes no duplicate rows
      Given the capture was ingested once
      When the same capture is ingested again
      Then the message rows are unchanged

    Scenario: An edit rewrites the message it changes and clears the judgement
      Given a conversation that was judged and opened no proposal
      When an edit of one of its messages is ingested
      Then the message text is the edited text
      And judged_ts of the conversation is empty
      And the revision of the conversation rises by 1

    Scenario: A deletion removes the message from the count
      Given a conversation with 2 messages
      When a deletion of one message is ingested
      Then message_count of the conversation is 1

    Scenario: A bot message opens no conversation
      Given a filtered record from a bot
      When the capture is ingested
      Then no conversation is written for it

    Scenario: Rotated siblings of the capture are read too
      Given the capture directory holds "filtered.jsonl" and "filtered.jsonl.1"
      When the capture files are listed
      Then the list is "filtered.jsonl" then "filtered.jsonl.1"

    Scenario: A directory listing that fails marks the read incomplete
      Given the capture directory cannot be listed
      When the slack_conversation_scan task runs
      Then the result has complete false
      And no proposal is opened from that scan

  Rule: Involvement is a property of the channel

    Scenario Outline: A conversation involves the operator
      Given a message in channel "<channel>" from "<sender>" with text "<text>"
      When the capture is ingested
      Then involves_operator of its conversation is <involved>

      Examples:
        | channel | sender     | text               | involved |
        | C100    | U_OPERATOR | moving the board   | 1        |
        | C100    | U2         | ping <@U_OPERATOR> | 1        |
        | D200    | U2         | are you around     | 1        |
        | C300    | U2         | lunch at noon      | 0        |

    Scenario: Every conversation in a channel the operator wrote in is read
      Given the operator wrote one message in channel "C100"
      And user "U2" wrote a separate top-level message in "C100" that names nobody
      When the capture is ingested
      Then both conversations in "C100" have involves_operator 1

  Rule: A conversation is judged only when it is a candidate

    Scenario Outline: The candidate test
      Given propose_tasks is true
      And a conversation that involves the operator
      And <condition>
      When the proposer builds its candidates
      Then the conversation <outcome>

      Examples:
        | condition                                                   | outcome          |
        | its last message is 10 minutes old and another user wrote   | is a candidate   |
        | its last message is 2 minutes old                           | is not a candidate |
        | its last message is 49 hours old                            | is not a candidate |
        | judged_ts equals its last message ts                        | is not a candidate |
        | every message was deleted                                   | is not a candidate |
        | only the operator wrote in it                               | is not a candidate |
        | a proposal is open for it and was not declined              | is not a candidate |
        | the last judgement failed 30 minutes ago and its last message is 10 minutes old | is not a candidate |
        | the last judgement failed 30 minutes ago and its last message is 47 hours 45 minutes old | is a candidate |

    Scenario Outline: The settle and age windows come from config
      Given [slack] <key> is <value>
      When the candidate test runs
      Then the <window> is <value> <unit>

      Examples:
        | key                         | value | window             | unit    |
        | propose_settle_minutes      | 5     | settle window      | minutes |
        | propose_max_age_hours       | 48    | maximum age        | hours   |
        | propose_judge_retry_minutes | 60    | judge back-off     | minutes |

    Scenario: A conversation the model never answered goes behind unread ones
      Given conversation "A" has a failed judgement attempt
      And conversation "B" has never been judged
      When the proposer orders its candidates
      Then "B" comes before "A"

  Rule: The proposer is bounded by pending proposals and a judgement allowance

    Scenario: The pending cap stops the scan
      Given propose_max_pending is not set
      And 3 proposals of this instance are in state "proposed"
      When the proposer runs
      Then no conversation is judged

    Scenario: The legacy key propose_max_per_day sets the cap
      Given [slack] propose_max_per_day is 1
      And 1 proposal of this instance is in state "proposed"
      When the proposer runs
      Then no conversation is judged

    Scenario: At most 3 judgements run per scan by default
      Given 5 candidate conversations
      When the proposer runs
      Then at most 3 conversations are judged

  Rule: The judge decides and the proposer opens the task

    Scenario: An actionable conversation opens a proposed task
      Given a candidate conversation in "#ops" where "Stest Dremand" asks the operator to move ABC-123 to another board
      And the judge answers actionable true with objective "Move ABC-123 to the PLT board"
      When the proposer runs
      Then a work item in state "proposed" opens with objective "Move ABC-123 to the PLT board"
      And its contexts are the instance key and "slack"
      And its note starts with "Proposed from Slack #ops:"
      And its brief quotes the transcript as data inside a fence
      And a "slack_proposal_opened" event links to the path "/tasks/" followed by the new task id

    Scenario: A non-actionable verdict records the judgement and opens nothing
      Given the judge answers actionable false
      When the proposer runs
      Then judged_ts of the conversation is its last message ts
      And no work item opens

    Scenario: A judge that returns nothing records an attempt
      Given the judge returns no verdict
      When the proposer runs
      Then judged_at of the conversation is set and judged_ts stays empty
      And a "slack_proposal_judge_failed" event is raised

    Scenario: A conversation that changed during the model call opens nothing
      Given the judge answers actionable true
      And a message in the conversation is edited before the claim
      When the proposer runs
      Then no work item opens from the stale transcript

  Rule: A declined proposal releases its thread only when somebody asks again

    Scenario: A declined thread comes back when another user writes
      Given the conversation opened task 41
      And the operator declined task 41
      And user "U2" writes a new message in the thread
      When the proposer runs
      Then the conversation is judged again
      And the judge reads a line that marks how far the declined proposal read

    Scenario: A declined thread stays closed when only the operator writes
      Given the operator declined the task the conversation opened
      And only the operator writes in the thread afterwards
      When the proposer runs
      Then the conversation is not judged

    Scenario: A reworded repeat of a declined objective is dropped
      Given the declined task had objective "Move ABC-123 to the PLT board"
      And the judge answers objective "Move ABC-123 to the PLT board please"
      When the proposer runs
      Then no work item opens
      And a "slack_proposal_repeat_dropped" event is raised

    Scenario: An objective with a different identifier is not a repeat
      Given the declined task had objective "Move ABC-123 to the PLT board"
      And the judge answers objective "Move ABC-124 to the PLT board"
      When the proposer runs
      Then a new work item opens in state "proposed"
      And the "slack_proposal_opened" event says the channel asks again after the declined task

  Rule: One request written as two messages opens one task

    Scenario: The second message waits for its neighbour to be judged
      Given two top-level messages in "#ops" written seconds apart
      And the second names nothing its own objective names
      And the first has not been judged yet
      When the proposer judges the second first
      Then the second is held
      And a "slack_proposal_held_for_neighbour" event is raised

    Scenario: A neighbour task that covers the same work drops the second proposal
      Given the neighbour conversation already opened task 52
      And the same-work check answers SAME
      When the proposer judges the second conversation
      Then no work item opens
      And a "slack_proposal_duplicate_dropped" event is raised

  Rule: The scan wakes when the capture grows

    Scenario: The settle window wakes the scan
      Given a Slack message lands in the capture
      When the settle window of 5 minutes and a margin of 5 seconds passes
      Then a slack_tick event enqueues the conversation scan for the instance
