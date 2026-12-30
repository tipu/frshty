Feature: Direct inbox follow-ups from email and text messages
  frshty reads the operator's direct email through the Gmail connector and the operator's text messages through the Google Voice CLI.
  A conversation that waits on the operator opens a task on /tasks in the "proposed" state.
  frshty sends nothing. The task drafts the follow-up and the operator sends it.
  Source: features/direct_inbox.py, core/tasks/direct_inbox.py, core/tasks/routes.py, services/work_store.py, tests/features/test_direct_inbox.py

  Background:
    Given an instance with features.direct_inbox enabled
    And [direct_inbox] operator_name is "Fiond Genund"

  Rule: The scan runs on the cron tick and respects its interval

    Scenario: The feature flag routes the scan
      When a cron_tick event is routed
      Then a "direct_inbox_scan" job is enqueued for the instance

    Scenario: A disabled feature reads nothing
      Given features.direct_inbox is off
      When the direct inbox check runs
      Then the result is proposed 0 and skipped "features.direct_inbox is off"

    Scenario Outline: The interval gates the scan
      Given [direct_inbox] interval_minutes is not set
      And the last scan was <ago> minutes ago
      When the direct inbox check runs
      Then the scan <outcome>

      Examples:
        | ago | outcome                                                      |
        | 10  | reads nothing and returns skipped "interval has not passed"  |
        | 30  | reads both surfaces                                          |
        | 45  | reads both surfaces                                          |

    Scenario: A surface can be turned off
      Given [direct_inbox] texts is false
      When the direct inbox check runs
      Then only email is read

  Rule: Email is read by a confined connector run

    Scenario: The Gmail run may only read
      When the direct inbox reads email
      Then the model run is allowed only the Gmail search_threads, get_thread, get_message and list_labels tools
      And the Gmail send, reply, forward, draft, label, trash and spam tools are denied
      And Bash, Read, Write, Edit, WebFetch and Agent are denied

    Scenario: The search query and window come from config
      Given [direct_inbox] gmail_query is not set
      And [direct_inbox] window_hours is not set
      When the direct inbox reads email
      Then the search query is "in:inbox to:me -category:promotions -category:social -category:updates -category:forums newer_than:72h"

    Scenario Outline: An unconfined model run does not read Gmail
      Given llm.provider is "<provider>"
      And llm.claude.args <args>
      When the direct inbox reads email
      Then the run is refused
      And a "direct_inbox_gmail_failed" event is raised

      Examples:
        | provider | args                                              |
        | codex    | are empty                                         |
        | claude   | contain "--dangerously-skip-permissions"          |

    Scenario: A failed Gmail run carries the CLI error
      Given the connector run returns no output with error "connector not connected"
      When the direct inbox reads email
      Then a "direct_inbox_gmail_failed" event carries the error
      And auth health records "gmail" as broken

    Scenario: An empty Gmail answer is reported
      Given the connector run returns text that holds no thread list
      When the direct inbox reads email
      Then a "direct_inbox_gmail_failed" event says the run returned no thread list

  Rule: Texts are grouped by participant and only unanswered threads reach the model

    Scenario: A text the operator already answered never reaches the judge
      Given a text thread with "Ceark Traipeax" whose newest message is outgoing
      When the direct inbox reads texts
      Then the model is not called for it
      And a verdict is recorded with needs_reply false and reason "the operator wrote last"

    Scenario: A text that ends on the other person reaches the judge and opens a task
      Given a text thread with "Ceark Traipeax" whose newest message is incoming
      And the judge answers needs_reply true with objective "confirm the meeting time"
      When the direct inbox check runs
      Then a task opens in state "proposed" with objective "Follow up with Ceark Traipeax on text message: confirm the meeting time"
      And the task contexts are the instance key and "followup"
      And a "direct_followup_task_opened" event links to the path "/tasks/" followed by the new task id

    Scenario: Two threads with one label are one conversation
      Given two text threads both labelled "Stest Dremand"
      And the operator answered one of them
      When the direct inbox reads texts
      Then one conversation is judged and it holds only the unanswered thread

    Scenario: A thread with no label joins the unnamed senders
      Given a text thread with no participant label
      When the direct inbox reads texts
      Then the conversation key is "an unnamed sender"

    Scenario: The gvoice command reads the window with a limit
      Given [direct_inbox] gvoice_bin is not set
      When the direct inbox reads texts
      Then frshty runs "gvoice recent 72h --limit 100 --json"

    Scenario Outline: A gvoice failure is reported and email still runs
      Given <failure>
      When the direct inbox check runs
      Then a "direct_inbox_gvoice_failed" event says <message>
      And the email verdicts are still recorded

      Examples:
        | failure                                          | message                                              |
        | gvoice is not installed                          | the Google Voice CLI "gvoice" is not installed       |
        | gvoice recent runs past 180 seconds              | the command ran past 180s                            |
        | gvoice recent exits 2                            | the session is signed out and names gvoice-login     |
        | gvoice recent exits 1 and gvoice status exits 2  | the session is signed out and names gvoice-login     |
        | gvoice recent exits 1 and gvoice status exits 0  | the exit code and names no login                     |
        | gvoice recent prints no message list             | the command printed no message list                  |

    Scenario: A configured CDP URL reaches gvoice
      Given [direct_inbox] gvoice_cdp_url is "http://localhost:9333"
      When the direct inbox reads texts
      Then gvoice runs with GVOICE_CDP_URL "http://localhost:9333"

  Rule: A message is judged once and opens at most one task

    Scenario: The same email message opens no second task
      Given the email thread "t1" was judged at its newest message
      When the direct inbox check runs again with no new message
      Then no second verdict and no second task are written

    Scenario: A closed task does not reopen for the same message
      Given the task for thread "t1" is done
      When the direct inbox check runs again with no new message
      Then no new task opens

    Scenario: A new message waits while the earlier task is open
      Given the task for thread "t1" is still in state "proposed"
      And a new message arrives in thread "t1"
      When the direct inbox check runs
      Then the new verdict is recorded
      And no second task opens

    Scenario: An email that asks nothing opens nothing
      Given the judge answers needs_reply false for thread "t1"
      When the direct inbox check runs
      Then no task opens

  Rule: The pending cap holds verdicts back without losing them

    Scenario: The pending cap holds the rest back
      Given [direct_inbox] max_pending is not set
      And 5 direct follow-up tasks are in state "proposed"
      And a sixth conversation waits on the operator
      When the direct inbox check runs
      Then no task opens for the sixth conversation
      And its verdict stays recorded

    Scenario: A held back message opens its task after it leaves the window
      Given a waiting verdict was held back by the cap
      And its message is now older than the read window
      When the cap has room on a later scan
      Then the task opens from the recorded verdict

    Scenario: A reply by the operator supersedes a held back message
      Given a waiting verdict was held back by the cap
      And a newer verdict for the same thread records needs_reply false
      When the direct inbox check runs
      Then no task opens for the thread

  Rule: A declined proposal holds its thread for 7 days

    Scenario Outline: The decline hold
      Given the operator declined the task of thread "t1" <when>
      And <reply>
      And a new message in thread "t1" waits on the operator
      When the direct inbox check runs
      Then <outcome>

      Examples:
        | when       | reply                                         | outcome                       |
        | 2 days ago | the operator did not write after it            | no task opens for "t1"        |
        | 8 days ago | the operator did not write after it            | a task opens for "t1"         |
        | 2 days ago | a later verdict records the operator wrote     | a task opens for "t1"         |

    Scenario: A declined proposal holds no other thread
      Given the operator declined the task of thread "t1" 2 days ago
      And thread "t2" waits on the operator
      When the direct inbox check runs
      Then a task opens for "t2"

    Scenario: A refused task is reported once and its verdict waits
      Given the board refuses the proposal with a suppression rule
      When the direct inbox check runs twice within 24 hours
      Then exactly one "direct_followup_refused" event is raised
      And the verdict stays without a task
      And the result counts it under refused
