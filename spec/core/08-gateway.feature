Feature: Gateway in front of the instance containers
  The gateway runs no instance of its own.
  It reads the instances from config/peers.toml and adds an instance dropdown to every HTML page.
  It forwards each page, action and websocket to the container of the picked instance.
  The picked instance lives in the browser cookie "frshty_instance".
  Source: gateway.py, services/work_peers.py, scripts/instance.py, tests/test_gateway.py

  Background:
    Given config/peers.toml lists instance "alpha" with label "Limairkco" and instance "beta" with label "Trihearkco"
    And each peer has its own base_url

  Rule: The gateway starts as its own container

    Scenario: gateway-up starts the gateway container on a port
      When "scripts/instance.py gateway-up --port 7130" runs
      Then any container named "gateway" or "frshty-gateway" is removed first
      And a container "gateway" runs "/app/gateway.py --port 7130" with "--restart unless-stopped" and the host network
      And it mounts only the code and the peers file "~/.frshty-containers/peers.toml" read-only

    Scenario: gateway-up needs a peers file
      Given "~/.frshty-containers/peers.toml" does not exist
      When "scripts/instance.py gateway-up" runs
      Then it exits with "<peers path> does not exist; list the instance containers in it first"

    Scenario: The gateway binds 127.0.0.1 by default
      When gateway.py starts with no arguments
      Then it listens on 127.0.0.1 port 7130

    Scenario: A peers entry without key or base_url, or a repeated key, is skipped
      Given peers.toml holds an entry with no base_url and a second entry for "alpha"
      Then the gateway lists "alpha" once and skips the incomplete entry

  Rule: The instance picker and the cookie

    Scenario: The instance list defaults to the first instance
      When the browser requests "/api/gateway/instances" without a cookie
      Then the response lists "alpha" and "beta" with their labels
      And current is "alpha"

    Scenario: Selecting an instance sets a one-year cookie and returns to the page
      When the browser requests "/api/gateway/select?key=beta&next=/tickets"
      Then the response is a 303 redirect to "/tickets"
      And the cookie "frshty_instance" is "beta" with max age 31536000 seconds and SameSite "lax"
      And the response carries "Referrer-Policy: no-referrer"

    Scenario: Selecting an unknown instance is refused
      When the browser requests "/api/gateway/select?key=ghost"
      Then the response is 404 with error "unknown instance 'ghost'"

    Scenario Outline: Select never redirects off the gateway
      When the browser requests "/api/gateway/select?key=beta&next=<next>"
      Then the response redirects to "<target>"

      Examples:
        | next                    | target     |
        | /work                   | /work      |
        | //evil.example.test     | /          |
        | https://evil.example.test | /        |

    Scenario: Every forwarded HTML page gets the picker script
      When the browser requests an HTML page
      Then the body has '<script src="/api/gateway/picker.js"></script>' before "</body>"

    Scenario: A JSON response passes through untouched
      When the browser requests a JSON endpoint
      Then the body is the instance body byte for byte

  Rule: Requests go to the instance the cookie names

    Scenario Outline: Routing by cookie
      Given the cookie "frshty_instance" is <cookie>
      When the browser requests "/tickets"
      Then the request goes to instance "<target>"

      Examples:
        | cookie  | target |
        | absent  | alpha  |
        | "beta"  | beta   |
        | "gone"  | alpha  |

    Scenario: The forwarded request keeps its query, cookies and encoded path
      When the browser requests "/a%3Fb?x=1&x=2" with two cookies
      Then the instance receives the path "/a%3Fb" and both query values and both cookies
      And the Host header is the instance netloc and X-Forwarded-Host is the gateway host

    Scenario: An unreachable instance answers 502
      Given instance "alpha" does not answer
      When the browser requests "/"
      Then the response is 502 with an error that starts "instance 'alpha' is unreachable"

    Scenario: A gateway with no instances answers 503
      Given peers.toml names no instance
      When the browser requests "/"
      Then the response is 503 with error "config/peers.toml names no instance"

    Scenario Outline: A redirect from the instance stays on the gateway
      Given the instance base_url is "http://127.0.0.1:7131"
      When the instance redirects to "<location>"
      Then the gateway sends Location "<result>"

      Examples:
        | location                          | result                      |
        | http://127.0.0.1:7131             | /                           |
        | http://127.0.0.1:7131/tickets     | /tickets                    |
        | https://other.example.test/x      | https://other.example.test/x |

    Scenario: Peer and global feed links point at the gateway
      When the browser requests "/api/work/peers" or "/api/global/events"
      Then each base_url of a known instance becomes "/api/gateway/at/<key>"

  Rule: A pinned tab stays on its own instance

    Scenario: A peer path redirects to a pinned page
      When the browser requests "/api/gateway/at/beta/tickets/ABC-123"
      Then the response is a 303 redirect to "/tickets/ABC-123?frshty_instance=beta"

    Scenario: A peer path with an unknown instance is refused
      When the browser requests "/api/gateway/at/ghost/"
      Then the response is 404 with error "unknown instance 'ghost'"

    Scenario: The pin beats the cookie and is not forwarded
      Given the cookie "frshty_instance" is "alpha"
      When the browser requests "/tickets?frshty_instance=beta&x=1"
      Then the request goes to instance "beta" with query "x=1"
      And the cookie is not changed

    Scenario: An unknown pin answers 404
      When the browser requests "/tickets?frshty_instance=ghost"
      Then the response is 404 with error "unknown instance 'ghost'"

    Scenario: A pinned page loads the pin script first
      When the browser requests a pinned HTML page
      Then '<script src="/api/gateway/pin.js"></script>' follows the head tag

    Scenario: A GET from a pinned page follows its referer
      Given the referer has query "frshty_instance=beta"
      When the browser requests "/static/app.js" without a pin
      Then the response is a 303 redirect to "/static/app.js?frshty_instance=beta" with "Cache-Control: no-store"

    Scenario: A POST from a pinned page goes to the referer instance
      Given the referer has query "frshty_instance=beta"
      When the browser posts to "/api/poll"
      Then the request goes to instance "beta"

    Scenario: A redirect in a pinned tab stays pinned
      Given a pinned request to "beta"
      When the instance redirects to "/work"
      Then the gateway sends Location "/work?frshty_instance=beta"

  Rule: A sandboxed page is served under its instance path

    Scenario: A sandboxed HTML page moves under /api/gateway/in/<key>/
      Given the instance answers an HTML page with a Content-Security-Policy that holds "sandbox"
      When the browser requests "/artifacts/report.html" for instance "alpha"
      Then the response is a 303 redirect to "/api/gateway/in/alpha/artifacts/report.html"

    Scenario: A page under the instance path loads without cookie or referer
      When the browser requests "/api/gateway/in/beta/artifacts/report.html" with no cookie
      Then the request goes to instance "beta" at "/artifacts/report.html"
      And the page gets no picker

    Scenario: A redirect under the instance path stays there
      When an instance under "/api/gateway/in/beta/" redirects to "/x"
      Then the gateway sends Location "/api/gateway/in/beta/x"

    Scenario: A page without a sandbox stays in place
      Given the instance answers an HTML page with no sandbox policy
      Then the gateway serves it at the requested path with the picker

  Rule: Websockets are forwarded to the routed instance

    Scenario: A websocket is relayed both ways
      Given the cookie "frshty_instance" is "beta"
      When the browser opens a websocket on "/ws/terminal/ABC-123"
      Then the gateway connects to the ws URL of instance "beta" with the same path and query
      And it forwards the Origin and Cookie headers
      And text and binary frames flow both ways until one side closes

    Scenario Outline: A websocket that cannot be routed closes with 1011
      Given <problem>
      When the browser opens a websocket
      Then the gateway closes it with code 1011

      Examples:
        | problem                                |
        | peers.toml names no instance           |
        | the instance refuses the connection    |
