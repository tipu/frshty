Feature: Artifacts, ticket links and peer boards
  A task writes the files it hands the operator into its own artifact folder.
  The board lists, serves and sweeps those files. A task is linked to the
  tickets its objective names. An admin board reads the boards of peer hosts
  through a proxy that reaches only the work API.
  Source: services/work_artifacts.py, services/work_store.py, services/work_tickets.py, services/work_peers.py, web/work.py

  Rule: Each work item has a durable artifact folder

    Scenario: The folder is created per item
      Given the artifact store is empty
      When the folder of work item 7 is requested
      Then the folder "work-7" exists under the artifact store

    Scenario: The store moves with FRSHTY_ARTIFACT_ROOT
      Given FRSHTY_ARTIFACT_ROOT is "/srv/artifacts"
      Then the artifact store is "/srv/artifacts"

    Scenario: Only top-level visible files of the folder are item files
      Given the folder of work item 7 holds "report.html", ".hidden" and the subfolder "intake"
      Then the item files of work item 7 are only "report.html"

  Rule: The agent registers artifacts with ARTIFACT lines

    Scenario Outline: An ARTIFACT line records a path and a note
      Given a work item with a run
      When the agent prints "<line>"
      Then an artifact row has path "<path>" and note "<note>"

      Examples:
        | line                                                        | path                                      | note          |
        | ARTIFACT: /home/op/.frshty/artifacts/work-7/report.html - the report | /home/op/.frshty/artifacts/work-7/report.html | the report |
        | ARTIFACT: /home/op/.frshty/artifacts/work-7/video.mp4       | /home/op/.frshty/artifacts/work-7/video.mp4 |             |

    Scenario: A relative path is not recorded
      Given a work item with a run
      When the agent prints "ARTIFACT: report.html"
      Then no artifact row is recorded

    Scenario: A marker in the middle of a line is not recorded
      Given a work item with a run
      When the agent prints "I will print ARTIFACT: /tmp/x.html later"
      Then no artifact row is recorded

    Scenario: A file in the folder without an ARTIFACT line is still listed
      Given the folder of work item 7 holds "summary.html"
      And the agent printed no ARTIFACT line
      When the run closes on an idle stop
      Then an artifact row with an empty note is recorded for "summary.html"

    Scenario Outline: A task closed without an idle stop records its folder
      Given the folder of work item 7 holds "summary.html"
      When the operator applies the action "<action>"
      Then an artifact row is recorded for "summary.html"

      Examples:
        | action |
        | done   |
        | cancel |

  Rule: Pasted intake images are checked before a launch

    Scenario Outline: An image list that cannot be stored refuses the launch
      Given the launch carries <images>
      When the images are decoded
      Then the error is "<error>"

      Examples:
        | images                                     | error                                                                   |
        | a value that is not a list                 | images must be a list                                                   |
        | 9 images                                   | too many images: 9; at most 8 per task                                  |
        | an image of type "image/bmp"               | image 1 has unsupported type image/bmp; paste a png, jpeg, gif or webp  |
        | an image whose data is not base64          | image 1 is not valid base64                                             |
        | an image with empty data                   | image 1 is empty                                                        |
        | an image of 10485761 bytes                 | image 1 is 10485761 bytes, over the 10485760 byte limit                 |

    Scenario Outline: A supported image is stored under the intake folder
      Given the launch of work item 7 carries one image of type "<type>"
      When the images are saved
      Then the file "work-7/intake/pasted-1<suffix>" exists

      Examples:
        | type       | suffix |
        | image/png  | .png   |
        | image/jpeg | .jpg   |
        | image/gif  | .gif   |
        | image/webp | .webp  |

  Rule: The artifact sweep deletes bulky files of old folders

    Scenario: An old folder keeps its report and loses its video
      Given the folder of work item 7 was last written 31 days ago
      And it holds "report.html" and "demo.mp4"
      When the artifact sweep runs
      Then "demo.mp4" is deleted
      And "report.html" is kept
      And the artifact row of "demo.mp4" is forgotten
      And a "work_artifact_gc" event is emitted

    Scenario Outline: The size and type rules decide what is bulky
      Given an old folder holds the file "<name>" of <size> bytes
      When the artifact sweep runs
      Then the file is <result>

      Examples:
        | name       | size    | result  |
        | demo.mp4   | 10      | deleted |
        | demo.webm  | 10      | deleted |
        | repo.pack  | 10      | deleted |
        | big.png    | 1048577 | deleted |
        | small.png  | 1048576 | kept    |
        | big.html   | 5000000 | kept    |
        | big.md     | 5000000 | kept    |

    Scenario: A folder with a recent nested file is kept whole
      Given a folder last written 31 days ago at the top level
      And a nested file written yesterday
      When the artifact sweep runs
      Then nothing in that folder is deleted

    Scenario: An old folder that ends up empty stays
      Given an old folder holds only "demo.mp4"
      When the artifact sweep runs
      Then the folder still exists

    Scenario: The sweep never follows a symlink
      Given an old folder holds a symlink to a large file elsewhere
      When the artifact sweep runs
      Then the symlink and its target stay

    Scenario: The sweep covers the legacy store
      Given an old folder in the legacy store "~/.frshty/artifacts"
      When the artifact sweep runs
      Then its bulky files are deleted

    Scenario: A store that is the legacy store is swept once
      Given the artifact store and the legacy store are the same directory
      When the artifact sweep runs
      Then each folder is swept once

    Scenario: The sweep runs at most once per day
      Given the sweep ran 1 hour ago
      When the artifact sweep runs without force
      Then the result is throttled

    Scenario: An old row whose scratch file is gone is forgotten
      Given an artifact row older than 30 days points to "/tmp/report.html"
      And that file does not exist
      When the artifact sweep runs
      Then the artifact row is deleted

    Scenario: The sweep creates the store when it is absent
      Given the artifact store does not exist
      When the artifact sweep runs
      Then the artifact store exists

  Rule: The board serves artifact files from allowed roots only

    Scenario: A non-HTML artifact is served inline
      Given artifact 3 points to an existing file "/home/op/.frshty/artifacts/work-7/chart.png"
      When the browser gets "/api/work/artifact_file/3"
      Then the response is the file with content disposition "inline"
      And the response carries a Content-Security-Policy header

    Scenario: An HTML artifact redirects to its folder
      Given artifact 3 points to "report.html"
      When the browser gets "/api/work/artifact_file/3"
      Then the response status is 307
      And the location is "/api/work/artifact_file/3/"

    Scenario: The folder URL serves the HTML file and its relative assets
      Given artifact 3 points to "work-7/report.html"
      And the folder holds "style.css"
      When the browser gets "/api/work/artifact_file/3/style.css"
      Then the file "style.css" is served

    Scenario Outline: The artifact file routes refuse bad requests
      Given <condition>
      When the browser gets "<url>"
      Then the response status is <code>
      And the error starts with "<error>"

      Examples:
        | condition                                     | url                                        | code | error                                       |
        | no artifact 999 exists                        | /api/work/artifact_file/999                | 404  | unknown artifact                            |
        | artifact 3 points to a file that is gone      | /api/work/artifact_file/3                  | 404  | file missing:                               |
        | artifact 3 points to "/etc/passwd"            | /api/work/artifact_file/3                  | 403  | artifact path outside the run's workspace:  |
        | artifact 3 points to "work-7/report.html"     | /api/work/artifact_file/3/../../secret.txt | 403  | asset path outside the artifact folder:     |

    Scenario Outline: The allowed roots
      Given artifact 3 points to an existing file under <root>
      When the browser gets the artifact file
      Then the file is served

      Examples:
        | root                                  |
        | the artifact store                    |
        | the legacy store                      |
        | /tmp/                                 |
        | the cwd of a run of its work item     |
        | the root of a configured project      |

    Scenario Outline: The media type falls back by content
      Given an artifact file "<name>" whose content <content>
      Then it is served as "<type>"

      Examples:
        | name        | content           | type                     |
        | notes.zzz   | has no zero byte  | text/plain               |
        | blob.bin    | has a zero byte   | application/octet-stream |
        | chart.png   | is an image       | image/png                |

    Scenario: The artifact search matches path, note and objective
      Given 25 artifacts match the query "report"
      When the browser gets "/api/work/artifacts?q=report"
      Then 20 artifacts are returned, newest first

    Scenario: The artifact viewer page is never cached
      When the browser gets "/artifacts/3"
      Then the page carries the header "Cache-Control: no-store"

  Rule: The operator can ask a Claude session about one artifact

    Scenario Outline: The artifact session start refuses bad requests
      Given <condition>
      When the operator posts to "/api/work/artifacts/3/claude/start"
      Then the response status is <code>

      Examples:
        | condition                                  | code |
        | no artifact 3 exists                       | 404  |
        | the file of artifact 3 is gone             | 404  |
        | artifact 3 points outside the allowed roots | 403  |
        | the personal instance is not loaded        | 409  |

    Scenario: The session starts in the artifact folder
      Given artifact 3 of work item 7 exists
      When the operator posts to "/api/work/artifacts/3/claude/start"
      Then the terminal key is "artifact-3"
      And the session runs in the folder of the artifact
      And its context names the artifact path, the note and the objective of work item 7

  Rule: The operator keeps favorite artifacts

    Scenario: A favorite is added once per artifact and peer
      When the operator posts the favorite artifact_id 3 with peer "" twice
      Then the favorites list holds one entry for artifact 3

    Scenario: A favorite without a title gets a default title
      When the operator posts the favorite artifact_id 3 with no title
      Then the favorite title is "artifact #3"

    Scenario Outline: An invalid favorite is refused
      When the operator posts the favorite <body>
      Then the response status is 400
      And the error is "<error>"

      Examples:
        | body                       | error                                  |
        | artifact_id 0              | artifact_id must be a positive integer |
        | artifact_id "3"            | artifact_id must be a positive integer |
        | artifact_id true           | artifact_id must be a positive integer |
        | artifact_id 3 and peer 5   | peer must be a string                  |

    Scenario: Deleting an unknown favorite is a 404
      When the operator posts to "/api/work/artifact_favorites/nope/delete"
      Then the response status is 404
      And the error is "no such favorite"

  Rule: A task links to the tickets its objective names

    Background:
      Given the tickets table holds DEV-635, SC-12 and PRD-6_FUNCTIONAL_REQUIREMENTS-3

    Scenario: Every known key is found once and in order
      Given the objective "Fix SC-12 then DEV-635 and SC-12 again"
      Then the ticket keys are "SC-12, DEV-635"

    Scenario Outline: A key counts only when it stands on its own
      Given the objective "<objective>"
      Then the ticket keys are "<keys>"

      Examples:
        | objective                                | keys                              |
        | Ship DEV-635 today                       | DEV-635                           |
        | Ship DEV-63 today                        |                                   |
        | Ship XDEV-635 today                      |                                   |
        | Ship DEV-635_b today                     |                                   |
        | Read PRD-6_FUNCTIONAL_REQUIREMENTS-3     | PRD-6_FUNCTIONAL_REQUIREMENTS-3   |

    Scenario: No tickets at all is no keys
      Given the tickets table is empty
      Then the objective "Ship DEV-635" names no ticket keys

    Scenario: A today task links through scope_ref
      Given a work item with scope "ticket" and scope_ref "DEV-635"
      And the objective does not name DEV-635
      Then the work item links to DEV-635

    Scenario: The selected project wins a key two instances hold
      Given DEV-635 exists on instances "limairkco" and "trihearkco"
      And a work item with contexts "trihearkco" names DEV-635
      Then the work item links only to DEV-635 on "trihearkco"

    Scenario: A key two instances hold and no project selected reports both
      Given DEV-635 exists on instances "limairkco" and "trihearkco"
      And a work item with no contexts names DEV-635
      Then the work item links to DEV-635 on both instances

    Scenario: A selected project that is not loaded never becomes another instance
      Given DEV-635 exists on loaded instance "limairkco" and unloaded instance "trihearkco"
      And a work item with contexts "trihearkco" names DEV-635
      Then the work item has no ticket link

    Scenario: Every instance counts when no registry is loaded
      Given no instance registry is loaded
      And DEV-635 exists on instance "limairkco"
      Then a work item naming DEV-635 links to it

    Scenario Outline: The link points to the right place
      Given DEV-635 on instance "limairkco" has <url>
      Then the link url is "<link>"

      Examples:
        | url                                                | link                                                |
        | the external url "https://jira.example/DEV-635"    | https://jira.example/DEV-635                        |
        | no external url and base url "https://lim.local"   | https://lim.local/tickets/DEV-635                   |

    Scenario: The board row and the task detail carry their tickets
      Given a work item naming DEV-635
      When the browser gets "/api/work/items" and "/api/work/items/<id>/detail"
      Then both carry the DEV-635 link in "tickets"

    Scenario: A row naming no ticket carries an empty list
      Given a work item naming no ticket
      When the browser gets "/api/work/items"
      Then its "tickets" is an empty list

  Rule: A ticket page lists the tasks linked to it

    Scenario: The tasks of a ticket are listed newest first
      Given work items 4 and 9 name DEV-635 on instance "limairkco"
      When the tasks of DEV-635 on "limairkco" are listed
      Then the list is work item 9, then work item 4
      And each entry carries its state, its projects without "slack_int", and the url "/tasks/<id>"

    Scenario Outline: A task that does not link is not listed
      Given a work item with the objective "<objective>"
      When the tasks of DEV-635 on "limairkco" are listed
      Then the work item is not listed

      Examples:
        | objective        |
        | Ship DEV-6351    |
        | Ship DEVX635     |

    Scenario: An underscore in the key is not a wildcard
      Given the ticket PRD_6 exists
      And a work item with the objective "Read PRDX6"
      When the tasks of PRD_6 are listed
      Then the work item is not listed

    Scenario Outline: An empty or unknown key asks nothing
      When the tasks of "<key>" are listed
      Then the list is empty

      Examples:
        | key     |
        |         |
        | NOPE-1  |

  Rule: A follow-up draft couples to a ticket through pull request addresses

    Scenario Outline: A pull request address is read in one form
      Given the text "<text>"
      Then the pull request key is "<key>"

      Examples:
        | text                                                               | key                                       |
        | https://github.com/Limairkco/App-Repo/pull/198                     | github.com/limairkco/app-repo/198         |
        | https://bitbucket.org/limairkco/app-repo/pull-requests/198/overview | bitbucket.org/limairkco/app-repo/198     |

    Scenario: Text that names no pull request has no scope
      Given the text "Push the branch"
      Then the merge scopes are empty

    Scenario: A sibling nobody approved is reported
      Given ticket DEV-728 is "in_review" with open pull requests 198 and 199
      And pull request 199 has no approver
      When the text names pull request 198
      Then the scope of DEV-728 names 198 and reports 199 as unapproved

    Scenario Outline: Which pull requests count
      Given ticket DEV-728 holds the named pull request 198 and a sibling 199
      And <condition>
      Then <result>

      Examples:
        | condition                                       | result                                       |
        | the sibling is merged                           | the sibling is not counted                   |
        | the named pull request has no approver          | the named pull request is not unapproved     |
        | the named pull request is merged                | the ticket still resolves and named is empty |
        | the ticket status is "done"                     | the ticket is not resolved                   |

    Scenario: A pull request no ticket holds has no scope
      Given no in_review ticket holds pull request 300
      When the text names pull request 300
      Then the merge scopes are empty

  Rule: Peer boards are read from config/peers.toml

    Scenario: No file means no peers
      Given config/peers.toml does not exist
      Then the peer list is empty

    Scenario: A peer carries its key, base url and label
      Given config/peers.toml names a peer with key "lab", base_url "https://lab.local/" and label "Lab"
      Then the peer list holds key "lab", base_url "https://lab.local" and label "Lab"

    Scenario: The label defaults to the key
      Given a peer entry with key "lab" and no label
      Then the peer label is "lab"

    Scenario Outline: Some entries are dropped
      Given a peer entry where <condition>
      Then the entry is not in the peer list

      Examples:
        | condition                                         |
        | the key is missing                                |
        | the base_url is missing                           |
        | the key repeats an earlier entry                  |
        | the key equals FRSHTY_PEER_SELF                   |

    Scenario: A broken file reports the failure
      Given config/peers.toml does not parse
      Then the peer list is empty
      And a "work_peers_load_error" event is emitted

    Scenario: An edited file is read again
      Given the peer list was read
      When config/peers.toml changes its modification time
      Then the next read returns the new peers

  Rule: Only an admin board proxies to peers

    Scenario: A board that is not admin lists no peers
      Given the board config sets [work] admin to false
      When the browser gets "/api/work/peers"
      Then the peers list is empty

    Scenario Outline: A board that is not admin refuses every proxy route
      Given the board config sets [work] admin to false
      When the browser calls "<route>"
      Then the response status is 403
      And the error is "this board is not [work] admin; it reads no peer"

      Examples:
        | route                                               |
        | GET /api/work/peers/lab/api/work/items              |
        | POST /api/work/peers/lab/api/work/items/5/action    |
        | GET /api/work/peers/lab/api/work/artifact_file/3    |

  Rule: The peer proxy reaches only the work API

    Background:
      Given the board is admin
      And peer "lab" is configured

    Scenario: An unknown peer is a 404
      When the browser gets "/api/work/peers/nope/api/work/items"
      Then the response status is 404
      And the error is "unknown peer 'nope'"

    Scenario Outline: A path outside the work API is refused
      When the browser gets "/api/work/peers/lab/<path>"
      Then the response status is 403
      And the error starts with "peer path not allowed:"

      Examples:
        | path                         |
        | api/config                   |
        | api/work/../config           |

    Scenario: A GET is forwarded with its query
      When the browser gets "/api/work/peers/lab/api/work/items?q=report"
      Then the peer receives GET "/api/work/items" with q "report"

    Scenario: A POST is forwarded with its body
      When the browser posts {"action": "done"} to "/api/work/peers/lab/api/work/items/5/action"
      Then the peer receives that body

    Scenario: The peer status is passed through
      Given the peer answers 409 with a JSON error
      When the browser calls the peer through the proxy
      Then the response status is 409 with the same body

    Scenario Outline: A failed peer call is a 502
      Given the peer <failure>
      When the browser calls the peer through the proxy
      Then the response status is 502
      And the error starts with "<error>"
      And the auth health row "peer:lab" is marked broken

      Examples:
        | failure                                 | error                       |
        | does not answer                         | peer 'lab' is unreachable:  |
        | answers 200 with HTML                   | peer 'lab' answered 200 with |

    Scenario: A slow peer is cut at 15 seconds
      Given the peer answers after 20 seconds
      When the browser gets a board path through the proxy
      Then the error is "peer 'lab' is unreachable: no answer within 15s"

    Scenario: An explain call through a peer waits for the model
      When the browser posts to "/api/work/peers/lab/api/work/items/5/explain"
      Then the proxy timeout is 135 seconds

    Scenario: A healthy answer marks the peer ok
      Given the peer answers 200 with JSON
      When the browser calls the peer through the proxy
      Then the auth health row "peer:lab" is marked ok

    Scenario: A JSON list is wrapped in data
      Given the peer answers 200 with a JSON list
      When the browser calls the peer through the proxy
      Then the response body is {"data": <the list>}

  Rule: Peer artifact files and terminals stream through this host

    Background:
      Given the board is admin
      And peer "lab" is configured

    Scenario: A peer artifact file streams with its file headers
      When the browser gets "/api/work/peers/lab/api/work/artifact_file/3" with a Range header
      Then the Range header is forwarded
      And the response keeps the peer content-type, content-range and content-security-policy headers

    Scenario: A peer HTML redirect stays inside the proxy
      Given the peer answers with a redirect to "/api/work/artifact_file/3/"
      Then the location is "/api/work/peers/lab/api/work/artifact_file/3/"

    Scenario: A peer redirect outside the artifact files is refused
      Given the peer answers with a redirect to "/login"
      Then the response status is 502
      And the error is "peer 'lab' redirected outside the artifact files: /login"

    Scenario Outline: Only an artifact or discuss terminal is relayed
      When the browser opens the websocket "/ws/peers/lab/terminal/<term_key>"
      Then the socket is <result>

      Examples:
        | term_key    | result                                                 |
        | artifact-3  | relayed to "wss://lab.local/ws/terminal/artifact-3"    |
        | discuss-5   | relayed to "wss://lab.local/ws/terminal/discuss-5"     |
        | work-5      | closed with code 1008                                  |

    Scenario: An opaque origin is refused
      When a websocket with an opaque origin opens "/ws/peers/lab/terminal/artifact-3"
      Then the socket is closed with code 1008 and reason "opaque origin"

    Scenario: An unreachable peer terminal closes with 1008
      Given the peer websocket does not connect
      When the browser opens "/ws/peers/lab/terminal/artifact-3"
      Then the socket is closed with code 1008 and reason "peer 'lab' is unreachable"
