Feature: LSP gate on definition greps
  Pipeline agent sessions carry the FRSHTY_LSP_GATE flag.
  A pre-tool hook refuses a grep that looks up the definition of a symbol before the session looked that symbol up with LSP.
  The gate opens per symbol. Nothing in a refused command runs.
  Source: core/lsp_gate.py, scripts/work_hook.py

  Background:
    Given a session transcript with no LSP call

  Rule: A definition grep needs an LSP lookup of the same name

    Scenario Outline: A definition grep is refused
      When the agent runs the command <command>
      Then the gate refuses it with the deny reason for "<name>"
      And the reason says "Nothing in this command ran."

      Examples:
        | command                                                   | name             |
        | grep -n "class OpenCodeProvider" -A 200 core/llm.py       | OpenCodeProvider |
        | grep -rn "def parse_structured" -A40 core/                | parse_structured |
        | rg 'async def launch_task' services/                      | launch_task      |
        | git grep -n "interface TaskRowView"                       | TaskRowView      |
        | cat a.py \| grep -n "def fetch_rows"                      | fetch_rows       |
        | grep -rnE "def\s+parse_structured" core/                  | parse_structured |
        | bash -c 'grep -rn "def fetch_rows" core/'                 | fetch_rows       |

    Scenario Outline: A grep that is not a definition lookup runs
      When the agent runs the command <command>
      Then the gate allows it

      Examples:
        | command                                      |
        | grep -rn "llm_schema_invalid" core/          |
        | git log --grep "class FetchRows"             |
        | echo "def fetch_rows"                        |
        | grep -rnE "def\s+\w+" core/                  |
        | grep -n "def test_" tests/test_a.py          |
        | grep -n "def get_.*" a.py                    |
        | ls -la                                       |

    Scenario: A heredoc body is not a command
      When the agent writes a file whose heredoc body holds grep -n 'def fetch_rows' a.py
      Then the gate allows it

    Scenario: A ToolSearch alone keeps the gate shut
      Given the transcript shows a ToolSearch that loaded LSP
      When the agent runs the command grep -n "def fetch_rows" a.py
      Then the gate refuses it with the deny reason for "fetch_rows"

    Scenario: A workspaceSymbol call for the name opens the gate for that name
      Given the transcript shows an LSP workspaceSymbol call with query "fetch_rows"
      When the agent runs the command grep -n "def fetch_rows" a.py
      Then the gate allows it

    Scenario: A lookup for another name keeps the gate shut
      Given the transcript shows an LSP workspaceSymbol call with query "fetch_rowsbar"
      When the agent runs the command grep -n "def fetch_rows" a.py
      Then the gate refuses it with the deny reason for "fetch_rows"

    Scenario: A lookup result that names the symbol opens the gate
      Given an LSP workspaceSymbol call for "parse" returned "parse_structured (Function) - Line 40"
      When the agent runs the command grep -n "def parse_structured" core/llm.py
      Then the gate allows it

    Scenario: Every definition in one command needs a lookup
      Given the transcript shows an LSP lookup of "fetch_rows" only
      When the agent runs a command that greps for "def fetch_rows" and "def build_index"
      Then the gate refuses it with the deny reason for "build_index"

  Rule: Short names need documentSymbol on the named file

    Scenario: A name of 8 characters or fewer in a file grep asks for documentSymbol
      When the agent runs the command grep -n "def loop" core/a.py
      Then the gate refuses it with the short deny reason for file "core/a.py"
      And the reason asks for operation documentSymbol on "core/a.py"

    Scenario: A short name in a grep that names no file runs
      When the agent runs the command grep -rn "def loop" core/
      Then the gate allows it

    Scenario Outline: The name length picks the notice
      When the agent runs the command grep -n "def <name>" core/a.py
      Then the gate refuses it with the <notice> reason

      Examples:
        | name       | notice                  |
        | run_task   | short documentSymbol    |
        | fetch_rows | workspaceSymbol         |

  Rule: A refused name stays refused until an LSP lookup names it

    Scenario: The same name cannot be grepped in another form
      Given the gate refused a definition grep for "fetch_rows"
      When the agent runs the command grep -n "fetch_rows" a.py
      Then the gate refuses it with the repeat reason for "fetch_rows"

    Scenario: A longer name is not the refused name
      Given the gate refused a definition grep for "fetch_rows"
      When the agent runs the command grep -n "fetch_rowsbar" a.py
      Then the gate allows it

    Scenario: An LSP lookup releases a refused name
      Given the gate refused a definition grep for "fetch_rows"
      And the transcript then shows an LSP workspaceSymbol call with query "fetch_rows"
      When the agent runs the command grep -n "fetch_rows" a.py
      Then the gate allows it

  Rule: Some answers open the gate for the whole session

    Scenario: No LSP server opens the gate
      Given an LSP call answered "No LSP server available for file type: .sh"
      When the agent runs the command grep -n "def fetch_rows" a.py
      Then the gate allows it

    Scenario: A ToolSearch that finds no LSP tool opens the gate
      Given a ToolSearch for "select:LSP" answered "No matching deferred tools found"
      When the agent runs the command grep -n "def fetch_rows" a.py
      Then the gate allows it

    Scenario: An unreadable transcript opens the gate
      Given the transcript file cannot be read
      When the agent runs the command grep -n "def fetch_rows" a.py
      Then the gate allows it

  Rule: The hook applies to task and pipeline sessions only

    Scenario: The hook denies a definition grep in a work task
      Given a session that belongs to a work-board task run
      When the agent runs the command grep -n "def parse_structured" core/llm.py
      Then the hook answers permissionDecision "deny"

    Scenario: The hook denies a definition pattern in the Grep tool
      Given a pipeline session
      When the agent calls the Grep tool with pattern "def\s+parse_structured"
      Then the hook answers permissionDecision "deny"

    Scenario: The hook leaves other sessions alone
      Given a session that is neither a task run nor a pipeline run
      When the agent runs the command grep -n "def parse_structured" core/llm.py
      Then the hook writes nothing
