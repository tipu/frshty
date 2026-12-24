Feature: Billing, invoices and the bill.com push
  frshty turns work days into invoices at a fixed rate plus flat fees.
  Invoices are created as drafts on bill.com and never emailed by frshty.
  A recurring schedule generates the invoice weekly or monthly at 19:00 local time.
  Source: features/billing.py, features/billcom.py, features/billing_snapshot.py, web/billing.py, core/runtime.py, core/scheduler.py, core/tasks/billing.py, core/tasks/polls.py, tests/test_billing_preview.py, tests/test_billing_refresh.py

  Background:
    Given an instance with features.billing enabled
    And [billing] sets name "Limairkco", rate 90, invoice_prefix "PR" and billcom_customer_id "cust1"
    And BILLCOM_DEV_KEY, BILLCOM_EMAIL, BILLCOM_PASSWORD and BILLCOM_ORG_ID are set

  Rule: The client settings drive the page

    Scenario: The client route reports settings and availability
      When the browser requests GET /api/billing/client
      Then the response holds name "Limairkco", rate 90, billing_freq "weekly" and invoice_prefix "PR"
      And billcom_available is true
      And timesheet_available is true only when features.timesheet is on and [jira] base_url is set

    Scenario Outline: bill.com credentials need all four variables
      Given <missing> is not set
      When the browser requests GET /api/billing/client
      Then billcom_available is false

      Examples:
        | missing           |
        | BILLCOM_DEV_KEY   |
        | BILLCOM_EMAIL     |
        | BILLCOM_PASSWORD  |
        | BILLCOM_ORG_ID    |

  Rule: Work days default to 8 hours on weekdays

    Scenario Outline: A day entry is stored by date
      When the browser posts <entry> to /api/billing/entries
      Then the entry for "2026-12-22" has type "<type>" and hours <hours>

      Examples:
        | entry                                                  | type    | hours |
        | {"date": "2026-12-22"}                                 | work    | 8     |
        | {"date": "2026-12-22", "type": "work", "hours": 5}     | work    | 5     |
        | {"date": "2026-12-22", "type": "holiday"}              | holiday | 0     |

    Scenario: An entry with no date is ignored
      When the browser posts [{"type": "work"}] to /api/billing/entries
      Then the response is ok true with count 0

    Scenario: Entries are listed by month
      Given entries exist for 2026-11-30 and 2026-12-01
      When the browser requests GET /api/billing/entries?month=2026-12
      Then only the entry for 2026-12-01 is returned

    Scenario: An entry is deleted
      When the browser sends DELETE /api/billing/entries/2026-12-22
      Then the response is ok true
      And no entry exists for 2026-12-22

    Scenario Outline: The work days of a period
      Given the period is Monday 2026-12-21 to Sunday 2026-12-27
      And <entries>
      When the work days are computed
      Then the work days are <days>

      Examples:
        | entries                                          | days                                              |
        | no entries exist                                 | 2026-12-21 to 2026-12-25 at 8 hours each          |
        | 2026-12-25 has type "holiday"                    | 2026-12-21 to 2026-12-24 at 8 hours each          |
        | 2026-12-23 has type "work" and hours 4           | five days with 4 hours on 2026-12-23              |
        | 2026-12-26 has type "work" and hours 8           | 2026-12-21 to 2026-12-25 at 8 hours each          |

  Rule: A day bills flat 8 hours from 7 hours up

    Scenario Outline: The billed hours of one day
      Given a work day with <worked> hours
      When the line items are built
      Then the day bills <billed> hours

      Examples:
        | worked | billed |
        | 10     | 8      |
        | 8      | 8      |
        | 7      | 8      |
        | 6.5    | 6.5    |
        | 4      | 4      |

  Rule: Flat fees apply once per month

    Background:
      Given [billing] extras is { ai_tool = 20 }

    Scenario Outline: Extras on a weekly invoice apply only in the first week of the month
      Given [billing] billing_freq is "weekly"
      When the line items are built for a period starting <start>
      Then the line items <outcome> a line "ai tool" of quantity 1 and price 20

      Examples:
        | start      | outcome          |
        | 2026-03-02 | include          |
        | 2026-03-07 | include          |
        | 2026-03-09 | do not include   |

    Scenario: Extras on a monthly invoice always apply
      Given [billing] billing_freq is "monthly"
      When the line items are built for 2026-03-01 to 2026-03-31
      Then the line items include a line "ai tool"

    Scenario: Extras do not count as hours
      Given a weekly period from 2026-03-02 with 3 work days of 8 hours
      When the invoice totals are computed
      Then hours is 24
      And amount is 24 times 90 plus 20

  Rule: Line item descriptions name the day

    Scenario: A plain invoice names each day
      Given [billing] include_daily_descriptions is false
      And Monday 2026-03-02 is a work day of 8 hours
      When the line items are built
      Then the line reads "Monday, March 2" with quantity 8 and price 90

    Scenario: A period with no work days bills one consulting line
      Given [billing] include_daily_descriptions is false
      And the period has no work days
      When the line items are built
      Then the only hours line reads "Consulting services" with quantity 0

    Scenario: Daily descriptions summarize Jira worklogs
      Given [billing] include_daily_descriptions is true
      And features.timesheet is on with [jira] base_url set
      And Jira holds worklogs on ABC-1 "Login fix" and ABC-2 "Cache" for 2026-03-02
      When the line items are built
      Then the line reads "Monday, March 2 — ABC-1: Login fix; ABC-2: Cache"

    Scenario: A day with no worklog falls back to its hours
      Given [billing] include_daily_descriptions is true
      And Jira holds no worklog in the period 2026-03-02 to 2026-03-06
      When the line items are built
      Then the line reads "Tuesday, March 3 · 8h"
      And an "invoice_description_fallback" event is raised

    Scenario: The preview route returns the descriptions
      Given 2026-03-02 is a work day
      When the browser requests GET /api/billing/preview?start=2026-03-02&end=2026-03-06
      Then the descriptions include a line with "Monday" and "March"

  Rule: Invoice numbers continue the highest number of the customer

    Scenario: The next number scans local and remote invoices of the customer
      Given bill.com holds "PR-1" and "PR-2" for "cust1" and "PR-9" for another customer
      When the browser requests GET /api/billing/next-invoice-number
      Then the response is {"number": "PR-3"}
      And the bill.com list call is filtered to customer "cust1"

    Scenario: A bill.com outage still numbers from local invoices
      Given the local invoices hold "PR-4"
      And the bill.com list call fails
      When the next invoice number is computed
      Then the number is "PR-5"

  Rule: The operator creates an invoice by hand

    Scenario: A created invoice is pushed as a draft and recorded
      When the browser posts start "2026-12-21" and end "2026-12-25" to /api/billing/invoices
      Then bill.com receives the invoice with dueDate "2026-12-25" and processingOptions sendEmail false
      And the local invoices store it with status "pending" and source "billcom"
      And an "invoice_created" event links to "/billing"

    Scenario Outline: Invoice creation fails visibly
      Given <state>
      When the browser posts start "2026-12-21" and end "2026-12-25" to /api/billing/invoices
      Then the response status is <status>

      Examples:
        | state                                                        | status |
        | an invoice already covers 2026-12-24 to 2026-12-31           | 409    |
        | [billing] billcom_customer_id is empty                       | 400    |
        | BILLCOM_DEV_KEY is not set                                   | 400    |
        | bill.com answers an HTTP error                               | 502    |

    Scenario: An unexpected draft state is reported after creation
      Given bill.com returns the new invoice with a non-zero invoicePdfId
      When the invoice is created
      Then an "invoice_verify_warning" event is raised

  Rule: The invoice list merges bill.com and local records

    Scenario Outline: A remote invoice is normalized
      Given bill.com returns invoice "<number>" for customer "<customer>" with status "<status>"
      When the browser requests GET /api/billing/invoices
      Then the invoice <outcome>

      Examples:
        | number | customer | status       | outcome                             |
        | PR-7   | cust1    | PAID_IN_FULL | is listed with status "paid"        |
        | PR-8   | cust1    | OPEN         | is listed with status "pending"     |
        | PR-9   | other    | OPEN         | is not listed                       |
        | XX-1   | cust1    | OPEN         | is not listed                       |

    Scenario: An archived remote invoice hides its local copy
      Given the local invoices hold "PR-6"
      And bill.com returns "PR-6" with recordStatus "INACTIVE"
      When the browser requests GET /api/billing/invoices
      Then "PR-6" is not listed

    Scenario: The period of a remote invoice is parsed from its descriptions
      Given a remote invoice dated 2026-03-06 has lines "Monday, March 2" and "Friday, March 6"
      When the invoice is normalized
      Then its start is 2026-03-02 and its end is 2026-03-06

    Scenario: The hours of a remote invoice leave out the AI tool line
      Given a remote invoice has lines of 8, 8 and 1 with descriptions "Monday, March 2", "Tuesday, March 3" and "AI tool"
      When the invoice is normalized
      Then its hours is 16

  Rule: A pending invoice is refreshed from Jira

    Scenario: A stale invoice rebuilds its line items from Jira
      Given [billing] include_daily_descriptions is true and Jira is configured
      And invoice "inv1" for 2026-03-02 to 2026-03-06 is unpaid on bill.com
      When the browser posts to /api/billing/invoices/inv1/refresh
      Then bill.com receives a PUT of "inv1" with the rebuilt line items and the same number
      And an "invoice_refreshed" event shows the old and new hours

    Scenario Outline: A refresh is refused
      Given <state>
      When the browser posts to /api/billing/invoices/inv1/refresh
      Then the response status is 400
      And the error is "<error>"
      And bill.com receives no PUT

      Examples:
        | state                                                         | error                                                   |
        | invoice "inv1" PR-3 has status "PAID_IN_FULL"                 | invoice PR-3 has payments; it cannot be refreshed       |
        | invoice "inv1" PR-3 has status "PARTIAL_PAYMENT"              | invoice PR-3 has payments; it cannot be refreshed       |
        | invoice "inv1" PR-3 has recordStatus "INACTIVE"               | invoice PR-3 is archived; it cannot be refreshed        |
        | invoice "inv1" belongs to another customer                    | invoice does not belong to this client                  |
        | [billing] include_daily_descriptions is false                 | invoice descriptions from Jira are not configured       |

    Scenario: A refresh with Jira unreachable is refused
      Given Jira search answers 500
      When the browser posts to /api/billing/invoices/inv1/refresh
      Then the response status is 400
      And the error starts with "Jira worklog fetch failed"

  Rule: The invoice PDF is served from bill.com

    Scenario: The PDF downloads with a safe file name
      Given bill.com renders invoice "inv1" as a PDF
      When the browser requests GET /api/billing/invoices/inv1/pdf?number=PR 3/x
      Then the response is application/pdf
      And the file name is "PR_3_x.pdf"

    Scenario: A non-PDF answer is a 502
      Given bill.com answers an HTML page for invoice "inv1"
      When the browser requests GET /api/billing/invoices/inv1/pdf
      Then the response status is 502
      And an "invoice_pdf_failed" event is raised

  Rule: The invoice is generated on schedule

    Scenario Outline: The fire time of the cadence
      Given [billing] billing_freq is "<freq>"
      And the local time is <now>
      When the next fire time is computed
      Then the next fire is <next>

      Examples:
        | freq    | now                | next               |
        | weekly  | 2026-12-21 10:00   | 2026-12-25 19:00   |
        | weekly  | 2026-12-25 19:30   | 2027-01-01 19:00   |
        | monthly | 2026-12-10 10:00   | 2026-12-31 19:00   |
        | monthly | 2026-12-31 20:00   | 2027-01-31 19:00   |

    Scenario Outline: The billing check acts only in its due window
      Given [billing] billing_freq is "<freq>"
      And the local time is <now>
      When the billing_check task runs
      Then <outcome>

      Examples:
        | freq    | now               | outcome                                                    |
        | weekly  | 2026-12-25 18:59  | nothing happens                                            |
        | weekly  | 2026-12-25 19:00  | an invoice for 2026-12-21 to 2026-12-25 is generated       |
        | weekly  | 2026-12-24 19:00  | nothing happens                                            |
        | monthly | 2026-12-31 19:05  | an invoice for 2026-12-01 to 2026-12-31 is generated       |

    Scenario: A generated invoice is recorded in the autogen marker
      Given the weekly check is due on 2026-12-25
      When the billing_check task runs
      Then the "billing_autogen" marker "2026-12-25|2026-12-21|2026-12-25" holds the invoice id and number
      And an "invoice_autogenerated" event is raised

    Scenario Outline: The autogen marker records a skip
      Given the weekly check is due on 2026-12-25
      And <state>
      When the billing_check task runs
      Then the marker records <record>
      And no invoice is created

      Examples:
        | state                                         | record             |
        | every weekday of the period is a holiday       | skipped "no_work"  |
        | an invoice already covers the period           | skipped "exists"   |
        | listing the invoices raises an unexpected error | an error         |

    Scenario: A marked period is not generated twice
      Given the marker "2026-12-25|2026-12-21|2026-12-25" exists
      When the billing_check task runs again
      Then no invoice is created

    Scenario: The schedule status reports the last run
      Given the latest autogen marker holds skipped "exists"
      When the browser requests GET /api/billing/schedule-status
      Then last_run.result is "skipped:exists"
      And next_fire is the next Friday at 19:00 local time

    Scenario: A missed weekly run does not catch up
      Given the billing_check last fired on 2026-12-04 19:00
      And the process was down until 2026-12-24 12:00
      When the beat advances the schedule
      Then the next run is 2026-12-25 19:00

  Rule: A remote snapshot keeps /today off the bill.com API

    Scenario: The cron tick refreshes the snapshot
      When a cron_tick event is routed
      Then a "poll_billing_invoices" job is enqueued for the instance

    Scenario: The snapshot stores the merged invoice list
      When the poll_billing_invoices task runs
      Then the "billing_invoices_remote" state holds items and refreshed_at

    Scenario: A crashed refresh keeps the previous snapshot
      Given the snapshot holds 3 invoices
      And the invoice list raises an error
      When the poll_billing_invoices task runs
      Then a "billing_snapshot_refresh_failed" event is raised
      And the snapshot still holds 3 invoices
