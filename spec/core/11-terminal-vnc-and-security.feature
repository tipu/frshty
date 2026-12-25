Feature: Terminal, VNC viewer and network security
  The embedded terminal attaches a browser websocket to a tmux session on a private socket.
  The VNC viewer relays a browser websocket to an X display through x11vnc, with no VNC port.
  The board binds 127.0.0.1, its endpoints are unauthenticated, and its websockets refuse an opaque origin.
  Source: core/terminal.py, core/vnc.py, web/tickets.py, web/vnc.py, web/sandbox.py, web/middleware.py, frshty.py, gateway.py, tests/core/test_vnc.py, tests/core/test_web_sandbox.py, tests/core/test_terminal_launch.py

  Rule: Websocket routes refuse an opaque origin and a disabled host

    Scenario Outline: A websocket handshake from a sandboxed document is refused
      When a websocket opens on "<path>" with Origin "<origin>"
      Then it is <result>

      Examples:
        | path                          | origin                     | result                            |
        | /ws/terminal/ABC-123          | null                       | closed with 1008 "opaque origin"  |
        | /ws/terminal/ABC-123          | NULL                       | closed with 1008 "opaque origin"  |
        | /ws/vnc/:99                   | null                       | closed with 1008 "opaque origin"  |
        | /ws/discuss/s-1               | null                       | closed with 1008 "opaque origin"  |
        | /ws/peers/beta/terminal/x     | null                       | closed with 1008 "opaque origin"  |
        | /ws/terminal/ABC-123          | http://127.0.0.1:7000      | accepted                          |

    Scenario: A websocket to the host of an unloaded instance is refused
      Given the Host of the request belongs to an instance that was not loaded
      When a websocket opens on "/ws/terminal/ABC-123"
      Then it is closed with 1011 "instance disabled"

  Rule: Board files the board did not write run sandboxed

    Scenario Outline: The content security policy depends on the file type
      When the board serves "<file>"
      Then the Content-Security-Policy is the <policy> policy

      Examples:
        | file          | policy |
        | report.html   | page   |
        | report.HTM    | page   |
        | demo.mp4      | media  |
        | notes.mp3     | media  |
        | data.json     | data   |
        | plan.md       | data   |

    Scenario: The page policy runs scripts but cannot reach the board
      Then the page policy is "sandbox allow-scripts allow-modals allow-popups allow-popups-to-escape-sandbox allow-downloads; connect-src blob: data:; frame-src 'none'; object-src 'none'"
      And it holds no allow-same-origin

    Scenario: The media policy loads media from the board only
      Then the media policy is "default-src 'none'; media-src 'self'"

  Rule: The servers bind the loopback address

    Scenario: frshty.py binds 127.0.0.1 unless the config names another
      Given the config sets no job.bind
      When frshty.py starts without --host
      Then it listens on 127.0.0.1

    Scenario: Static files must be revalidated
      When the browser requests a path under "/static/"
      Then the response has "Cache-Control: no-cache, must-revalidate"

    Scenario: Every response carries its time
      When the browser requests any page
      Then the response has an "X-Response-Time" header in seconds

  Rule: A terminal websocket attaches to the tmux session of its key

    Background:
      Given tmux runs on the socket "~/.frshty-tmux"

    Scenario: The first attach creates the tmux session in the ticket directory
      Given ticket "ABC-123" has slug "abc-123" and its ticket directory exists
      And no tmux session "term-ABC-123" exists
      When the browser opens "/ws/terminal/ABC-123"
      Then tmux creates a detached session "term-ABC-123" of 80 by 24 in the ticket directory
      And mouse mode is on for every session on the socket
      And a pty attaches to the session

    Scenario: A bash pane reads the pane rcfile
      Given SHELL is "/bin/bash"
      Then the pane shell is "/bin/bash --rcfile scripts/pane_bashrc -i"

    Scenario: Another shell runs as a login shell
      Given SHELL is "/bin/zsh"
      Then the pane shell is "/bin/zsh -l"

    Scenario: A ticket with no directory reuses an existing session
      Given ticket "ABC-123" has no ticket directory
      And tmux session "term-ABC-123" exists
      When the browser opens "/ws/terminal/ABC-123"
      Then the pty attaches in the current path of the pane

    Scenario: A key with no directory and no session is refused
      Given no ticket directory and no tmux session for key "ZZZ-9"
      When the browser opens "/ws/terminal/ZZZ-9"
      Then the websocket is accepted and closed with code 1008

    Scenario: A new reader gets the scrollback first
      Given the terminal of "ABC-123" has printed output
      When a second browser attaches
      Then it receives the kept scrollback without device attribute replies
      And then it receives every new chunk

    Scenario: The scrollback keeps the last 1 MiB
      When a terminal prints more than 1048576 bytes
      Then only the last 1048576 bytes are kept

    Scenario: A resize message sets the pty size
      When the browser sends text {"type": "resize", "cols": 120, "rows": 40}
      Then the pty window size is 120 columns by 40 rows
      And nothing is written to the pty

    Scenario: Other text and binary frames go to the pty
      When the browser sends the text "ls\r"
      Then the bytes "ls\r" are written to the pty

    Scenario: A work terminal resumes its session first
      When the browser opens "/ws/terminal/work-12"
      Then the work session of item 12 is resumed before the attach

    Scenario: Killing a terminal ends the pty and the tmux session
      When the browser sends DELETE "/api/tickets/ABC-123/terminal"
      Then the pty process gets SIGKILL
      And tmux session "term-ABC-123" is killed
      And the response is {"status": "ok"}

    Scenario: Session health checks the agent under the pane
      Given tmux session "term-ABC-123" exists and its pane runs claude
      Then session_healthy reports alive true and agent_running true

    Scenario: A missing session is not alive
      Given tmux session "term-ABC-123" does not exist
      Then session_healthy reports alive false and agent_running false

    Scenario: The redacted agent command hides every value but the config dir
      Given the agent env sets CLAUDE_CONFIG_DIR and an API key
      When the board shows the launch command
      Then the API key value is "***" and CLAUDE_CONFIG_DIR keeps its value

  Rule: The VNC viewer relays one display per websocket

    Scenario: The display list holds live X sockets
      Given "/tmp/.X11-unix" holds "X99" with a listening socket and "X98" with no listener
      And display ":99" accepts a known cookie, shows a window and x11vnc opens it
      When the browser requests "/api/vnc/displays"
      Then the displays are [":99"]
      And x11vnc reports whether the binary is installed

    Scenario: An abstract X socket counts only when this instance holds its Xauthority file
      Given an abstract X socket for display 42 listens
      And an xauth file under the state root names display 42
      Then display ":42" is listed

    Scenario Outline: Display names
      Then parse_display of "<value>" is <result>

      Examples:
        | value   | result |
        | :99     | ":99"  |
        | 99      | ":99"  |
        | :007    | ":7"   |
        | abc     | None   |
        | :123456 | None   |

    Scenario Outline: A relay that cannot start closes the websocket
      Given <problem>
      When the browser opens "/ws/vnc/:99"
      Then the websocket closes with <code> "<reason>"

      Examples:
        | problem                          | code | reason                    |
        | display :99 does not exist       | 1008 | no such display           |
        | x11vnc is not installed          | 1011 | x11vnc is not installed   |
        | x11vnc cannot be started         | 1011 | x11vnc did not start      |

    Scenario: A relay runs x11vnc in inetd mode on a socket pair
      Given display ":99" is live
      When the browser opens "/ws/vnc/:99"
      Then x11vnc runs with "-inetd -display :99 -nopw -noshm -q"
      And no VNC port is opened
      And x11vnc is killed when the websocket closes

    Scenario: The relay finds the cookie the display accepts
      Given display ":99" refuses a client with no cookie
      And a file in "/tmp/frshty-xauth" holds the cookie the display accepts
      When the relay starts
      Then x11vnc runs with "-auth" and that file
