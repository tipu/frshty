import core.llm as llm
import core.terminal as terminal

OPT_IN = {"llm": {"claude": {"use_oauth_token": True}}}


def test_provider_drops_the_token_without_opt_in(monkeypatch):
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in llm.ClaudeProvider({})._env()
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in llm.ClaudeProvider()._env()


def test_provider_passes_the_token_with_opt_in(monkeypatch):
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    assert llm.ClaudeProvider(OPT_IN)._env()["CLAUDE_CODE_OAUTH_TOKEN"] == "tok"


def test_provider_opt_in_without_a_token_sets_nothing(monkeypatch):
    monkeypatch.delenv("CLAUDE_CODE_OAUTH_TOKEN", raising=False)
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in llm.ClaudeProvider(OPT_IN)._env()


def test_pane_command_has_no_token_without_opt_in(monkeypatch):
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in terminal.claude_cmd({})
    assert "CLAUDE_CODE_OAUTH_TOKEN" not in terminal._child_env()
    assert not any("CLAUDE_CODE_OAUTH_TOKEN" in a for a in terminal._pane_env_args())


def test_pane_command_has_the_token_with_opt_in(monkeypatch):
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    assert terminal.claude_cmd(OPT_IN).startswith("CLAUDE_CODE_OAUTH_TOKEN=tok ")


def test_redacted_pane_command_masks_the_token(monkeypatch):
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    cmd = terminal.claude_cmd(OPT_IN, redact=True)
    assert "CLAUDE_CODE_OAUTH_TOKEN=*** " in cmd
    assert "tok" not in cmd.replace("CLAUDE_CODE_OAUTH_TOKEN", "")


def test_an_explicit_env_override_wins_over_the_container_token(monkeypatch):
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "tok")
    cfg = {"llm": {"claude": {"use_oauth_token": True, "env": {"CLAUDE_CODE_OAUTH_TOKEN": "mine"}}}}
    assert llm.ClaudeProvider(cfg)._env()["CLAUDE_CODE_OAUTH_TOKEN"] == "mine"
    assert terminal.claude_cmd(cfg).startswith("CLAUDE_CODE_OAUTH_TOKEN=mine ")
