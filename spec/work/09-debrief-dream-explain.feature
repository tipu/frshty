Feature: Debrief, follow-ups, memory review and explanations
  A finished task gets a debrief: a short summary and up to three follow-up
  drafts. A required follow-up becomes a proposal the operator approves. The
  nightly memory review proposes memory changes from corrections that repeat.
  The board explains a dense follow-up or proposal in plain language on demand.
  Source: services/work_debrief.py, services/work_dream.py, services/work_explain.py, services/work_tickets.py, web/work.py, core/runtime.py

  Rule: The debrief output is parsed strictly

    Scenario: A valid output stores the summary and the follow-ups
      Given a finished work item with a transcript
      And the model answers with a summary and two follow-ups
      When the debrief runs
      Then the work item summary is the summary
      And two follow-ups are stored with status "draft"
      And a "debrief_done" event is written

    Scenario Outline: An invalid output is rejected
      Given the model answers "<output>"
      When the debrief output is parsed
      Then the parse fails with "<error>"

      Examples:
        | output                         | error                          |
        | no json here                   | no json object in output       |
        | {"followups": []}              | debrief output has no summary  |

    Scenario: At most three follow-ups are kept
      Given the model proposes 5 follow-ups
      When the debrief output is parsed
      Then 3 follow-ups are kept

    Scenario Outline: A follow-up with an empty draft or an unknown kind is dropped
      Given the model proposes a follow-up of kind "<kind>" with draft "<draft>"
      When the debrief output is parsed
      Then the follow-up is <result>

      Examples:
        | kind          | draft            | result  |
        | work_item     |                  | dropped |
        | email         | Send the report  | dropped |
        | slack_message | Ping the review  | kept    |
        | work_item     | Push the branch  | kept    |

    Scenario Outline: Required is decided by the named unfinished step
      Given the model proposes a "work_item" follow-up with required true and unfinished "<unfinished>"
      When the debrief output is parsed
      Then the follow-up required flag is <required>

      Examples:
        | unfinished | required |
        | commit     | true     |
        | push       | true     |
        | pr         | true     |
        | merge      | true     |
        | release    | true     |
        | deploy     | false    |
        |            | false    |

    Scenario: A slack_message is never required
      Given the model proposes a "slack_message" follow-up with required true and unfinished "push"
      When the debrief output is parsed
      Then the follow-up required flag is false

  Rule: The debrief budget separates failures from postponements

    Scenario: A task waiting for acknowledgement is debriefed
      Given a work item in state "needs_ack" with a run
      When the debrief scan runs
      Then the work item is debriefed

    Scenario: A missing transcript postpones without spending the budget
      Given a finished work item whose run has no transcript file
      When the debrief runs
      Then a "debrief_postponed" event is written with a retry_after 1800 seconds ahead
      And no "debrief_failed" event is written

    Scenario: The eighth postponement skips the debrief for good
      Given a finished work item with 7 "debrief_postponed" events
      When the debrief is postponed again
      Then a "debrief_skipped" event is written

    Scenario: A model error is recorded as a failure
      Given the model call fails
      When the debrief runs
      Then a "debrief_failed" event is written with the error

    Scenario: Three failures in 24 hours stop the retries for the day
      Given a finished work item with 3 "debrief_failed" events in the last 24 hours
      When the debrief scan runs
      Then the work item is not debriefed
      And the debrief status is "retrying"

    Scenario: Twelve failures exhaust the debrief
      Given a finished work item with 12 "debrief_failed" events
      Then the debrief status is "exhausted"

    Scenario: A concurrent debrief of the same item is refused
      Given a debrief of work item 7 is running
      When the operator posts to "/api/work/items/7/debrief"
      Then the response status is 409
      And the error is "debrief already running for this item"

    Scenario: An item without a run is not debriefed
      Given a declined proposal in state "canceled"
      And a work item in state "done" with no run
      When the debrief scan runs
      Then neither item is debriefed

    Scenario: An item archived more than 48 hours ago is not debriefed
      Given a work item in state "done" archived 49 hours ago
      When the debrief scan runs
      Then the work item is not debriefed

  Rule: A summary is keyed to the newest run

    Scenario: A closed run is not debriefed again on transcript growth
      Given a debriefed work item whose run status is "finished"
      And the transcript grew after the debrief read it
      And no agent turn happened since the debrief read the run
      When the debrief scan runs
      Then the work item is not debriefed again

    Scenario Outline: An agent turn after the debrief read the run reopens it
      Given a debriefed work item whose run status is "finished"
      And the transcript grew after the debrief read it
      And a "<kind>" event happened after the debrief read the run
      When the debrief scan runs
      Then the work item is debriefed again

      Examples:
        | kind             |
        | SessionStart     |
        | UserPromptSubmit |
        | Stop             |

    Scenario: An open run is debriefed again when its transcript grows
      Given a debriefed work item whose run status is "running"
      And the transcript grew after the debrief read it
      When the debrief scan runs
      Then the work item is debriefed again

    Scenario: A newer run is always debriefed
      Given a debriefed work item
      And a new run started after the debrief
      When the debrief scan runs
      Then the work item is debriefed again

  Rule: A new debrief replaces the drafts and the proposals of the old one

    Scenario: A new debrief dismisses the old drafts
      Given a work item with a follow-up in status "draft"
      When the debrief runs again
      Then the old follow-up status is "dismissed" with detail "superseded by new debrief"

    Scenario: A new debrief withdraws the proposal the old one opened
      Given a follow-up in status "proposed" with detail "proposed work item #12"
      And the new debrief proposes different work
      When the debrief runs again
      Then work item 12 is withdrawn
      And the old follow-up detail ends with "(superseded by new debrief)"
      And a "work_proposal_superseded" event is emitted

    Scenario: A second debrief of the same work keeps the open proposal
      Given a follow-up in status "proposed" with detail "proposed work item #12"
      And the new debrief asks for the same proposal key
      When the debrief runs again
      Then work item 12 stays "proposed"
      And the new follow-up has status "proposed" and detail "proposed work item #12"

    Scenario: An approved proposal is left alone
      Given the proposal the old debrief opened is already approved
      When the debrief runs again
      Then that work item is not withdrawn

  Rule: A proposal key names the work a required follow-up asks for

    Scenario Outline: The key is the stage and the pull request
      Given a required follow-up of work item 5 with unfinished "<unfinished>" and draft "<draft>"
      Then the proposal key is "<key>"

      Examples:
        | unfinished | draft                                                         | key                                           |
        | merge      | Merge https://github.com/limairkco/app-repo/pull/198          | deliver:github.com/limairkco/app-repo/198     |
        | push       | Push https://github.com/limairkco/app-repo/pull/198           | deliver:github.com/limairkco/app-repo/198     |
        | release    | Release https://github.com/limairkco/app-repo/pull/198        | release:github.com/limairkco/app-repo/198     |
        | push       | Push the branch                                               | deliver:item/5                                |

    Scenario: Two tasks that name one pull request propose it once
      Given work item 5 and work item 6 both leave https://github.com/limairkco/app-repo/pull/198 unmerged
      When the required follow-ups are proposed
      Then one proposal is opened
      And the other follow-up is dismissed with detail "same work as work item #<id> (proposed)"

    Scenario: A branch proposal moves onto its pull request
      Given an open proposal keyed "deliver:item/5"
      When work item 5 later names https://github.com/limairkco/app-repo/pull/198 in a required follow-up
      Then the proposal key becomes "deliver:github.com/limairkco/app-repo/198"

    Scenario: A declined proposal is not proposed again
      Given the operator declined the proposal for a required follow-up
      When a new debrief writes the same follow-up
      Then no new proposal is opened

  Rule: Required follow-ups are proposed by the scan

    Scenario: A required draft on a finished item becomes a proposal
      Given a work item in state "needs_ack" with a required "work_item" follow-up with unfinished "push"
      When the required follow-ups are proposed
      Then a proposal is opened with the note "the debrief of work item <id> reported this work as authorised and unfinished"
      And the follow-up status is "proposed"
      And a "work_followup_proposed" event is emitted

    Scenario Outline: A follow-up that is not eligible is not proposed
      Given a "work_item" follow-up where <condition>
      When the required follow-ups are proposed
      Then no proposal is opened

      Examples:
        | condition                                          |
        | required is false                                  |
        | the item is in state "agent_working"               |
        | the item was archived 49 hours ago                 |
        | the item holds a pending question                  |
        | the follow-up status is "dismissed"                |

    Scenario: A proposal is not opened while a debrief of the same item runs
      Given a debrief of the source item holds its lock
      When the follow-up is proposed
      Then the error is "debrief already running for this item"
      And the follow-up stays "draft"

  Rule: A merge follow-up waits for the whole ticket and its approvals

    Scenario: A merge waits for the ticket's other pull requests
      Given ticket DEV-728 is "in_review" and holds three open pull requests
      And a required merge follow-up names one of them
      And one sibling has no approver
      When the required follow-ups are proposed
      Then the follow-up stays "draft"
      And its detail is "held: DEV-728 is not approved in full; waiting on <sibling url>"

    Scenario: The hold is written once however often the scan runs
      Given a held merge follow-up
      When the scan runs three times
      Then one "work_followup_held" event is emitted

    Scenario: The proposal names every pull request once all are approved
      Given every open pull request of ticket DEV-728 has an approver and passing CI
      When the required follow-ups are proposed
      Then the last line of the proposal objective starts with "DEV-728 holds 3 open pull requests and every one of them is approved. Merge all of them in this run, not one by one:"

    Scenario: Merging the named pull request by hand does not release the hold
      Given the named pull request of a held follow-up is merged by hand
      And a sibling is still unapproved
      When the required follow-ups are proposed
      Then the follow-up stays held

    Scenario: A ticket with one pull request is proposed as the debrief wrote it
      Given ticket DEV-635 holds only the named pull request
      When the required follow-ups are proposed
      Then the proposal objective is the draft unchanged

    Scenario: A step that is not a merge is never held
      Given a required follow-up with unfinished "push" that names a pull request of a ticket with unapproved siblings
      When the required follow-ups are proposed
      Then a proposal is opened

    Scenario Outline: A client merge waits for approval and passing CI
      Given a required merge follow-up on a client project "limairkco"
      And the named pull request has <approval> and CI "<ci>"
      When the required follow-ups are proposed
      Then the follow-up is <result>

      Examples:
        | approval      | ci      | result                                                                               |
        | no approver   | passing | held with "held: a merge on limairkco waits for an approval the operator does not give himself" |
        | an approver   | failing | held with "held: a merge on limairkco waits for passing CI"                          |
        | an approver   | pending | held with "held: a merge on limairkco waits for passing CI"                          |
        | an approver   | passing | proposed                                                                             |

    Scenario: An unapproved pull request with red CI names both reasons
      Given a required merge follow-up on a client project whose pull request has no approver
      And another pull request of the ticket has an approver and failing CI
      When the required follow-ups are proposed
      Then the detail names the approval reason and the CI reason joined by "; "

    Scenario: A draft that names no pull request is held on a client project
      Given a required merge follow-up on a client project whose draft names no pull request address
      When the required follow-ups are proposed
      Then the detail says "this draft names no open pull request whose approval can be read"

    Scenario: A project the operator reviews himself is never held
      Given a required merge follow-up on project "frshty"
      And the named pull request has no approver and failing CI
      When the required follow-ups are proposed
      Then a proposal is opened

  Rule: The operator sends or dismisses a follow-up draft

    Scenario: A work_item follow-up launches a follow-up task
      Given a "work_item" follow-up in status "draft"
      When the operator posts to "/api/work/followups/<id>/send"
      Then a follow-up task launches from the source item with the draft as objective
      And the follow-up status is "sent" with detail "launched work item #<new id>"
      And a "followup_sent" event is written

    Scenario: The operator text replaces the draft before sending
      Given a "work_item" follow-up in status "draft"
      When the operator sends it with the text "Push and open the pull request"
      Then the launched objective is "Push and open the pull request"

    Scenario: A follow-up is sent only once
      Given a follow-up in status "sent"
      When the operator sends it again
      Then the response status is 409
      And the error is "followup is not a draft (status: sent)"

    Scenario: A delivery error marks the follow-up failed
      Given the launch of the follow-up fails
      When the operator sends the follow-up
      Then the follow-up status is "failed"
      And a "followup_failed" event is written
      And the response status is 409

    Scenario Outline: A slack_message follow-up is refused by a delivery rule
      Given a "slack_message" follow-up where <condition>
      When the operator sends the follow-up
      Then the follow-up status is "failed" with an error naming "<error>"

      Examples:
        | condition                                    | error                                                          |
        | the workspace is unknown                     | unknown workspace                                              |
        | the draft contains "<!here>"                 | draft contains a broadcast mention; remove it before sending   |
        | the recipient is "C0123ABC"                  | channel targets are not allowed; use a person's name or email  |
        | the workspace is empty                       | followup has no workspace                                      |
        | the instance does not allow correspondence   | the correspondence deny reason                                 |

    Scenario: A recipient that resolves to more than one person is refused
      Given a "slack_message" follow-up to "Stest" that resolves to two people
      When the operator sends the follow-up
      Then the follow-up status is "failed"
      And the error says "recipient 'Stest' resolves to 2 known people"

    Scenario: A slack_message to one person is sent
      Given a "slack_message" follow-up to "Stest Dremand" in a known workspace
      When the operator sends the follow-up
      Then the follow-up status is "sent" with detail starting "sent to Stest Dremand"

    Scenario: A slack_message carries no images
      Given a "slack_message" follow-up
      When the operator sends it with one pasted image
      Then the error is "kind 'slack_message' carries no images"

    Scenario Outline: Dismiss accepts only a draft or a failed follow-up
      Given a follow-up in status "<status>"
      When the operator posts to "/api/work/followups/<id>/dismiss"
      Then the response status is <code>

      Examples:
        | status    | code |
        | draft     | 200  |
        | failed    | 200  |
        | sent      | 409  |
        | proposed  | 409  |

  Rule: The nightly memory review proposes memory changes

    Scenario Outline: The memory review runs only where it is enabled
      Given an instance with job key "<key>" and dream enabled "<setting>"
      Then the memory review is <result>

      Examples:
        | key      | setting | result   |
        | frshty   | unset   | enabled  |
        | personal | unset   | disabled |
        | personal | true    | enabled  |
        | frshty   | false   | disabled |

    Scenario: The memory review is scheduled daily at 4 local time
      Given an instance where the memory review is enabled
      When the runtime schedules its jobs
      Then a recurring "work_dream" job has the cadence "daily_4_local"

    Scenario: The memory folder defaults to the checkout's Claude project
      Given the instance checkout is "/home/op/app-repo"
      And no dream memory_dir is set
      Then the memory folder is "~/.claude/projects/-home-op-app-repo/memory"

    Scenario: A pattern seen in two sessions is proposed and memory is untouched
      Given two finished tasks in the last 7 days each hold an operator correction
      And the model proposes an "add" of "testing.md" quoting both corrections exactly
      When the memory review runs
      Then a proposal is opened with the proposal key "memory:add:testing.md"
      And no memory file is written
      And a "work_dream_proposed" event is emitted

    Scenario: Fewer than two corrected sessions skip the model
      Given one finished task in the last 7 days holds an operator correction
      When the memory review runs
      Then the model is not called

    Scenario Outline: A proposal that fails verification is dropped
      Given the memory folder holds "existing.md"
      And the model proposes <proposal>
      When the memory review runs
      Then the proposal is dropped with "<reason>"

      Examples:
        | proposal                                           | reason                                      |
        | a "rename" of "x.md"                               | unknown change 'rename'                     |
        | an "add" of "Bad Name.txt"                         | bad memory file name 'Bad Name.txt'         |
        | an "add" of "MEMORY.md"                            | bad memory file name 'MEMORY.md'            |
        | an "add" of "existing.md"                          | existing.md already exists; an add cannot replace it |
        | an "update" of "missing.md"                        | missing.md does not exist; nothing to update |
        | an "update" of "existing.md" with no memory text   | update of existing.md gives no memory text  |
        | an "add" of "new.md" backed by one session         | add new.md: 1 verified sessions, 2 needed   |

    Scenario: A quote not in the session does not count
      Given the model cites a quote that is not in the digest of the task it names
      When the memory review runs
      Then that quote does not count as evidence

    Scenario: Board prompts and the launch prompt are not corrections
      Given a run whose first prompt is the launch prompt
      And a later prompt is a task-notification wake-up
      Then neither prompt is a correction in the task digest

    Scenario Outline: Board events count as corrections
      Given a finished task with a "<kind>" event
      Then the task digest holds "<line>"

      Examples:
        | kind            | line                                         |
        | operator_reply  | OPERATOR: <the reply text>                   |
        | btw             | OPERATOR: side question: <the question>      |
        | operator_reopen | OPERATOR: the operator reopened the task     |

    Scenario: A failed model call is retried once
      Given the first model call fails
      And the second model call answers
      When the memory review runs
      Then the model is called twice

    Scenario: A failed model call files nothing
      Given both model calls fail
      When the memory review runs
      Then no proposal is opened
      And a "work_dream_error" event is emitted

    Scenario: A declined change is not proposed again
      Given another proposal already holds the key "memory:add:testing.md"
      When the memory review proposes the same change
      Then the proposal is dropped with "held by work item"

    Scenario: The memory review does not read its own proposals
      Given a finished task whose proposal key starts with "memory:"
      When the memory review collects the window
      Then that task is not read

  Rule: The board explains a follow-up or a task in plain language

    Scenario: A follow-up explanation carries the draft and the source outcome
      Given a follow-up of work item 5 with unfinished "push"
      When the operator posts to "/api/work/followups/<id>/explain"
      Then the model prompt holds "FOLLOW-UP TEXT:" with the draft
      And the prompt holds "it reports the delivery step 'push' as unfinished."
      And the prompt holds "SOURCE TASK #5 OUTCOME SUMMARY:"

    Scenario: A proposal explanation carries the note, the brief and the source
      Given a proposed work item with a note and a launch brief and a source item
      When the operator posts to "/api/work/items/<id>/explain"
      Then the prompt holds "WHY FRSHTY PROPOSED IT:"
      And the prompt holds "EVIDENCE FRSHTY ACTED ON:" with at most 4000 characters of the brief

    Scenario: A second press reads the answer back
      Given the board explained a follow-up once
      When the operator asks for the same explanation again
      Then the model is not called again
      And the same text is returned

    Scenario Outline: The explain routes map errors to statuses
      Given <condition>
      When the operator posts to "<route>"
      Then the response status is <code>

      Examples:
        | condition                         | route                               | code |
        | no follow-up 999 exists           | /api/work/followups/999/explain     | 404  |
        | no work item 999 exists           | /api/work/items/999/explain         | 404  |
        | the model returns an empty answer | /api/work/items/5/explain           | 502  |

    Scenario: An empty answer is an error on the event feed
      Given the model returns an empty answer
      When the operator asks for an explanation
      Then a "work_explain_failed" event is emitted
      And the error is "the model returned no explanation; see /claude for the invocation record"
