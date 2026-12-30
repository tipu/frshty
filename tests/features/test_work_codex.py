import base64
import json
import os
import pathlib
import subprocess
import sys
from unittest.mock import MagicMock, patch

import core.codex_session as codex_session
import core.db as db
import core.llm as llm
import core.terminal as terminal
from services import work_launch, work_store


def _rollout(dirpath, thread_id, items, cwd="", at="2026-08-25T03:51:41.043Z"):
    """A codex rollout file holding `items` as item_completed events, plus the
    developer preamble a real rollout carries and the timeline must drop."""
    day = dirpath / "sessions" / "2026" / "08" / "24"
    day.mkdir(parents=True, exist_ok=True)
    path = day / f"rollout-2026-08-24T20-51-40-{thread_id}.jsonl"
    meta = {"session_id": thread_id}
    if cwd:
        meta["cwd"] = cwd
        meta["timestamp"] = at
    lines = [json.dumps({"timestamp": at, "type": "session_meta", "payload": meta}),
             json.dumps({"timestamp": "2026-08-25T03:51:41.796Z", "type": "response_item",
                         "payload": {"type": "message", "role": "developer",
                                     "content": [{"type": "input_text", "text": "PREAMBLE"}]}})]
    for n, item in enumerate(items):
        lines.append(json.dumps({
            "timestamp": f"2026-08-25T03:51:4{n}.000Z", "type": "event_msg",
            "payload": {"type": "item_completed", "thread_id": thread_id, "item": item}}))
    path.write_text("\n".join(lines) + "\n")
    return str(path)


def _mkrun(objective, provider="codex"):
    item_id = work_store.create_item(objective)
    sid = f"sid-codex-{item_id}"
    work_store.add_run(item_id, sid, f"work-{item_id}", "/tmp", provider=provider)
    return item_id, sid


class TestCodexCommand:
    def test_first_run_seeds_context_and_notify(self, tmp_path, monkeypatch):
        sent = []
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        monkeypatch.setattr(terminal, "launch_pane_command",
                            lambda k, cwd, cmd: sent.append(cmd))
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        terminal.launch_codex("work-1", "/tmp", "sess-uuid-1", "the context", True)
        cmd = sent[0]
        assert "codex --dangerously-bypass-approvals-and-sandbox" in cmd
        assert "scripts/codex_notify.py" in cmd
        assert "sess-uuid-1" in cmd
        assert f"$(cat {tmp_path}/sess-uuid-1.md)" in cmd
        assert (tmp_path / "sess-uuid-1.md").read_text() == "the context"

    def test_resume_uses_recorded_codex_thread(self, tmp_path, monkeypatch):
        sent = []
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        monkeypatch.setattr(terminal, "launch_pane_command",
                            lambda k, cwd, cmd: sent.append(cmd))
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        terminal.launch_codex("work-1", "/tmp", "sess-uuid-2", "", False,
                              agent_session_id="thread-abc")
        assert "codex resume --dangerously-bypass-approvals-and-sandbox" in sent[0]
        assert sent[0].endswith("thread-abc")

    def test_resume_without_thread_falls_back_to_last(self, tmp_path, monkeypatch):
        sent = []
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": False})
        monkeypatch.setattr(terminal, "launch_pane_command",
                            lambda k, cwd, cmd: sent.append(cmd))
        monkeypatch.setattr(terminal, "LAUNCH_CONTEXT_DIR", str(tmp_path))
        terminal.launch_codex("work-1", "/tmp", "sess-uuid-3", "", False)
        assert sent[0].endswith("--last")

    def test_running_codex_is_not_relaunched(self, monkeypatch):
        sent = []
        monkeypatch.setattr(terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": True})
        monkeypatch.setattr(terminal, "launch_pane_command",
                            lambda k, cwd, cmd: sent.append(cmd))
        terminal.launch_codex("work-1", "/tmp", "sess-uuid-4", "", True)
        assert sent == []


def _launch_prompt(tmp_path, monkeypatch, agent, work=None, llm_config=None):
    """The launch context one work item hands its agent."""
    config = {"workspace": {"root": tmp_path}}
    if work is not None:
        config["work"] = work
    if llm_config is not None:
        config["llm"] = llm_config
    monkeypatch.setattr(work_launch, "personal_config", lambda: config)
    launcher = MagicMock()
    with patch("services.work_launch.terminal.launch_agent", launcher), \
         patch("services.work_launch.terminal.session_healthy",
               return_value={"alive": True, "agent_running": True}), \
         patch("services.work_launch.threading.Thread"):
        work_launch.launch("check the work", agent=agent)
    return launcher.call_args.args[3]


class TestCodexLaunch:
    def test_launch_records_codex_provider(self, tmp_path, monkeypatch):
        monkeypatch.setattr(work_launch, "personal_config",
                            lambda: {"workspace": {"root": tmp_path}})
        launcher = MagicMock()
        with patch("services.work_launch.terminal.launch_agent", launcher), \
             patch("services.work_launch.terminal.session_healthy",
                   return_value={"alive": True, "agent_running": True}), \
             patch("services.work_launch.threading.Thread"):
            out = work_launch.launch("run this on codex", agent="codex")
        assert out["agent"] == "codex"
        assert launcher.call_args.kwargs["agent"] == "codex"
        run = db.query_one("SELECT provider FROM work_runs WHERE session_id = ?",
                           (out["session_id"],))
        assert run["provider"] == "codex"

    def test_a_claude_run_is_cross_checked_by_codex(self, tmp_path, monkeypatch):
        prompt = _launch_prompt(tmp_path, monkeypatch, "claude")
        assert "double check the change with codex before you" in prompt
        assert "codex exec" in prompt
        assert "--skip-git-repo-check" in prompt
        assert "with claude" not in prompt

    def test_a_codex_run_is_cross_checked_by_claude(self, tmp_path, monkeypatch):
        prompt = _launch_prompt(tmp_path, monkeypatch, "codex")
        assert "double check the change with claude before you" in prompt
        assert "claude --dangerously-skip-permissions --session-id <session-id> -p" in prompt
        assert "with codex" not in prompt

    def test_the_reviewer_question_goes_on_stdin(self):
        for agent in ("claude", "codex"):
            reviewer = work_launch._reviewer_cmd(agent, {})
            assert reviewer["first"].split()[-1] in ("-", "-p")
            assert reviewer["resume"].split()[-1] in ("-", "-p")

    def test_a_later_pass_resumes_the_first_session(self, tmp_path, monkeypatch):
        for agent, other, resume in (
                ("claude", "codex",
                 "codex exec resume <session-id> "
                 "--dangerously-bypass-approvals-and-sandbox --skip-git-repo-check -"),
                ("codex", "claude",
                 "claude --dangerously-skip-permissions --resume <session-id> -p")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert f"Run {other} again when a high or critical finding is left " \
                   "that you did not reject" in prompt
            assert f"run that pass as `{resume}`" in prompt
            assert "with the session id of the first run" in prompt
            assert "instead of reading the tree again" in prompt

    def test_a_later_pass_sends_only_what_changed(self, tmp_path, monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert "A resumed session already holds the earlier passes, so give " \
                   f"{other} only what changed since the pass before it" in prompt

    def test_the_prompt_says_where_the_session_id_comes_from(self, tmp_path, monkeypatch):
        codex_checks = _launch_prompt(tmp_path, monkeypatch, "claude")
        assert "Keep the session id of the codex run" in codex_checks
        assert "writes a `session id: <session-id>` line on stderr" in codex_checks
        claude_checks = _launch_prompt(tmp_path, monkeypatch, "codex")
        assert "Keep the session id of the claude run" in claude_checks
        assert "pick a fresh uuid with `uuidgen` and pass it as the id" in claude_checks

    def test_the_resume_command_carries_the_config_dir(self):
        config = {"llm": {"claude": {"config_dir": "~/.raven-claude"},
                          "codex": {"config_dir": "~/.alt-codex"}}}
        claude = work_launch._reviewer_cmd("codex", config)
        codex = work_launch._reviewer_cmd("claude", config)
        assert claude["resume"].startswith(
            f"CLAUDE_CONFIG_DIR={os.path.expanduser('~/.raven-claude')} ")
        assert codex["resume"].startswith(
            f"CODEX_HOME={os.path.expanduser('~/.alt-codex')} ")

    def test_the_reviewer_is_asked_for_high_and_critical_defects_only(self, tmp_path,
                                                                      monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert f"Ask {other} to report only high severity and critical defects" in prompt
            assert "behavior that differs from the stated objective" in prompt
            assert f"Tell {other} to skip every nit that does not change behavior" in prompt
            assert "style, naming, formatting, comment wording, and test coverage" in prompt
            assert f"Tell {other} to give the severity and the concrete failure case" in prompt
            assert "find what is wrong" not in prompt

    def test_a_task_that_changed_no_code_is_released_from_the_review(self, tmp_path,
                                                                     monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert f"If you changed code, double check the change with {other} before" in prompt
            assert f"If you changed no code, do not run {other}" in prompt
            assert "Double check your analysis and your code" not in prompt

    def test_the_review_stops_on_the_verdict(self, tmp_path, monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert f"Stop when {other} and deepseek report no high or critical " \
                   "defect" in prompt
            assert "every finding still open is one you rejected with a stated " \
                   "reason" in prompt
            assert "a second time only when you fixed" not in prompt
            assert "Never run it a third time" not in prompt

    def test_deepseek_reviews_beside_the_other_model(self, tmp_path, monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert "send the same question to deepseek as a second reviewer" in prompt
            assert f"OPENCODE_DISABLE_CLAUDE_CODE=1 opencode run -m {llm.DEEPSEEK_REVIEWER_MODEL} " \
                   '"$(cat <question-file>)" < /dev/null' in prompt
            assert f"Weigh the deepseek findings like the {other} findings" in prompt
            assert f"do not run {other} or deepseek" in prompt

    def test_agy_reviews_on_neon_when_the_board_config_asks(self, tmp_path, monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent,
                                    work={"agy_review": True})
            assert "send the same question to agy as a third reviewer: run " \
                   "`agy --dangerously-skip-permissions --model gemini-4-neon-xhigh -p " \
                   '"$(cat <question-file>)" < /dev/null`' in prompt
            assert "Deepseek and agy keep no session between passes" in prompt
            assert f"Weigh the deepseek and agy findings like the {other} findings" in prompt
            assert f"Stop when {other}, deepseek and agy report no high" in prompt
            assert f"do not run {other}, deepseek or agy," in prompt

    def test_a_board_without_agy_review_skips_agy(self, tmp_path, monkeypatch):
        for work in (None, {}, {"agy_review": False}, {"agy_review": "true"}):
            for agent, other in (("claude", "codex"), ("codex", "claude")):
                prompt = _launch_prompt(tmp_path, monkeypatch, agent, work=work)
                assert "agy" not in prompt
                assert "Deepseek keeps no session between passes" in prompt
                assert f"Weigh the deepseek findings like the {other} findings" in prompt
                assert f"Stop when {other} and deepseek report no high" in prompt
                assert f"do not run {other} or deepseek," in prompt

    def test_a_board_without_deepseek_reviews_with_agy(self, tmp_path, monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent,
                                    work={"agy_review": True, "agy_model": "gemini-4-hydrogen-xhigh"},
                                    llm_config={"deepseek": False})
            assert "deepseek" not in prompt.lower()
            assert "opencode" not in prompt.lower()
            shell = "`agy --dangerously-skip-permissions --model gemini-4-hydrogen-xhigh -p "
            assert "send the same question to agy as a second reviewer: run " + shell in prompt
            assert "add agy as one more voice beside the others: run " + shell in prompt
            assert "Agy keeps no session between passes" in prompt
            assert f"Stop when {other} and agy report no high" in prompt
            assert f"do not run {other} or agy," in prompt

    def test_a_board_without_extra_voices_reviews_with_the_other_model(self, tmp_path, monkeypatch):
        for agent, other in (("claude", "codex"), ("codex", "claude")):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent, llm_config={"deepseek": False})
            assert "deepseek" not in prompt.lower()
            assert "agy" not in prompt
            assert "confer with the boys" not in prompt
            assert "with that file on stdin. Fix every finding you agree with." in prompt
            assert f"Stop when {other} reports no high" in prompt
            assert f"do not run {other}, and say so" in prompt

    def test_the_review_is_capped_at_four_passes(self, tmp_path, monkeypatch):
        for agent in ("claude", "codex"):
            prompt = _launch_prompt(tmp_path, monkeypatch, agent)
            assert "Run at most four passes in total" in prompt
            assert "Stop at the fourth pass even when a finding is still open, and " \
                   "name that finding in your checkpoint" in prompt

    def test_the_brief_stops_a_question_task_at_the_answer(self, tmp_path, monkeypatch):
        prompt = _launch_prompt(tmp_path, monkeypatch, "claude")
        assert "Do only what the objective asks" in prompt
        assert "If the objective is a question, answer it and stop" in prompt
        assert "do not build, install or change anything to answer it" in prompt

    def test_the_brief_forbids_a_shell_loop_that_polls(self, tmp_path, monkeypatch):
        prompt = _launch_prompt(tmp_path, monkeypatch, "claude")
        assert "Do not wait for a process in a shell loop that sleeps and checks" in prompt
        assert "Run the long command in the background" in prompt
        assert "Never wait on `pgrep -f <pattern>`" in prompt

    def test_the_brief_hands_a_ci_wait_to_the_board(self, tmp_path, monkeypatch):
        prompt = _launch_prompt(tmp_path, monkeypatch, "claude")
        assert "end your turn with the line `waiting on PR #N checks`" in prompt
        assert "the board polls the checks and resumes you with the result" in prompt
        assert work_store.CI_WAIT_RE.search("waiting on PR #7 checks")
        assert "write `waiting on owner/repo#N checks`" in prompt
        assert work_store.CI_WAIT_RE.search("waiting on owner/repo#7 checks")

    def test_the_prompt_puts_the_question_file_on_stdin(self, tmp_path, monkeypatch):
        prompt = _launch_prompt(tmp_path, monkeypatch, "claude")
        assert "Write your question to a file" in prompt
        assert "with that file on stdin" in prompt
        assert "<<" not in prompt

    def test_a_config_dir_env_override_wins_over_config_dir(self):
        config = {"llm": {"claude": {"config_dir": "~/.ignored",
                                     "env": {"CLAUDE_CONFIG_DIR": "~/.chosen"}},
                          "codex": {"config_dir": "~/.ignored",
                                    "env": {"CODEX_HOME": "~/.chosen"}}}}
        claude_cmd = work_launch._reviewer_cmd("codex", config)["first"]
        codex_cmd = work_launch._reviewer_cmd("claude", config)["first"]
        assert claude_cmd.startswith(f"CLAUDE_CONFIG_DIR={os.path.expanduser('~/.chosen')} ")
        assert codex_cmd.startswith(f"CODEX_HOME={os.path.expanduser('~/.chosen')} ")
        assert ".ignored" not in claude_cmd and ".ignored" not in codex_cmd

    def test_a_binary_path_with_a_space_is_quoted(self):
        config = {"llm": {"claude": {"bin": "/opt/Claude CLI/claude"},
                          "codex": {"bin": "/opt/Codex CLI/codex"}}}
        claude_cmd = work_launch._reviewer_cmd("codex", config)["first"]
        codex_cmd = work_launch._reviewer_cmd("claude", config)["first"]
        assert claude_cmd.startswith("'/opt/Claude CLI/claude' ")
        assert codex_cmd.startswith("'/opt/Codex CLI/codex' ")

    def test_the_reviewer_command_carries_only_the_config_dir(self):
        config = {"llm": {"claude": {"config_dir": "~/.raven-claude",
                                     "env": {"ANTHROPIC_API_KEY": "sk-secret"}},
                          "codex": {"config_dir": "~/.alt-codex",
                                    "env": {"OPENAI_API_KEY": "sk-secret"}}}}
        claude_cmd = work_launch._reviewer_cmd("codex", config)["first"]
        codex_cmd = work_launch._reviewer_cmd("claude", config)["first"]
        assert "sk-secret" not in claude_cmd and "sk-secret" not in codex_cmd
        assert claude_cmd.startswith(f"CLAUDE_CONFIG_DIR={os.path.expanduser('~/.raven-claude')} ")
        assert codex_cmd.startswith(f"CODEX_HOME={os.path.expanduser('~/.alt-codex')} ")

    def test_a_secret_env_override_stays_out_of_the_launch_prompt(self, tmp_path, monkeypatch):
        monkeypatch.setattr(work_launch, "personal_config",
                            lambda: {"workspace": {"root": tmp_path},
                                     "llm": {"codex": {"env": {"OPENAI_API_KEY": "sk-secret"}}}})
        launcher = MagicMock()
        with patch("services.work_launch.terminal.launch_agent", launcher), \
             patch("services.work_launch.terminal.session_healthy",
                   return_value={"alive": True, "agent_running": True}), \
             patch("services.work_launch.threading.Thread"):
            work_launch.launch("check the work", agent="claude")
        assert "sk-secret" not in launcher.call_args.args[3]

    def test_unknown_agent_is_rejected(self, tmp_path, monkeypatch):
        monkeypatch.setattr(work_launch, "personal_config",
                            lambda: {"workspace": {"root": tmp_path}})
        out = work_launch.launch("run this somewhere", agent="gemini")
        assert out == {"error": "unknown agent: gemini"}

    def test_codex_kickoff_sends_no_prompt(self, monkeypatch):
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": True})
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        work_launch._kickoff("work-1", 1, "codex")
        sender.assert_not_called()

    def test_configured_projects_are_offered(self, monkeypatch, tmp_path):
        board = MagicMock()
        board.config = {"workspace": {"root": str(tmp_path / "board"), "repos": []},
                        "work": {"admin": True,
                                 "projects": {"tool-a": str(tmp_path / "a"),
                                              "tool-b": "~/b"}}}
        monkeypatch.setattr(work_launch.runtime, "instances",
                            lambda: {work_launch.core_config.BOARD_INSTANCE_KEY: board})
        monkeypatch.setenv("HOME", str(tmp_path))
        keys = {e["key"] for e in work_launch.project_entries()}
        assert "tool-a" not in keys and "tool-b" not in keys
        (tmp_path / "a").mkdir()
        (tmp_path / "b").mkdir()
        entries = {e["key"]: e for e in work_launch.project_entries()}
        assert entries["tool-a"]["root"] == str(tmp_path / "a")
        assert entries["tool-b"]["root"] == str(tmp_path / "b")
        assert entries["tool-b"]["primary"] is True

    def test_a_board_that_is_not_admin_offers_only_its_instances(self, monkeypatch, tmp_path):
        board = MagicMock()
        board.config = {"workspace": {"root": str(tmp_path / "board"), "repos": []},
                        "work": {"projects": {"tool": str(tmp_path / "tool")}}}
        monkeypatch.setattr(work_launch.runtime, "instances",
                            lambda: {work_launch.core_config.BOARD_INSTANCE_KEY: board})
        (tmp_path / "tool").mkdir()
        assert work_launch.board_admin() is False
        assert [e["key"] for e in work_launch.project_entries()] == [
            work_launch.core_config.BOARD_INSTANCE_KEY]
        board.config["work"]["admin"] = "true"
        assert work_launch.board_admin() is False
        board.config["work"]["admin"] = True
        assert work_launch.board_admin() is True
        assert "tool" in {e["key"] for e in work_launch.project_entries()}

    def test_no_project_is_offered_without_config(self, monkeypatch, tmp_path):
        monkeypatch.setattr(work_launch.runtime, "instances", lambda: {})
        monkeypatch.setattr(work_launch, "_CONFIG_DIR", str(tmp_path / "config"))
        monkeypatch.setenv("HOME", str(tmp_path))
        (tmp_path / "tool").mkdir()
        assert {e["key"] for e in work_launch.project_entries()} <= {"frshty"}

    def test_an_instance_is_primary_unless_it_opts_out(self, monkeypatch, tmp_path):
        def _inst(config):
            entry = MagicMock()
            entry.config = config
            return entry
        instances = {
            "shown": _inst({"workspace": {"root": str(tmp_path), "repos": []}}),
            "hidden": _inst({"workspace": {"root": str(tmp_path), "repos": []},
                             "work": {"dispatch": False}}),
        }
        monkeypatch.setattr(work_launch.runtime, "instances", lambda: instances)
        primary = {e["key"]: e["primary"] for e in work_launch.project_entries()}
        assert primary["shown"] is True
        assert primary["hidden"] is False

    def test_board_offers_every_project_the_server_lists(self, monkeypatch, tmp_path):
        board = MagicMock()
        board.config = {"workspace": {"root": str(tmp_path), "repos": []},
                        "work": {"admin": True,
                                 "projects": {"tool": str(tmp_path / "tool")}}}
        monkeypatch.setattr(work_launch.runtime, "instances",
                            lambda: {work_launch.core_config.BOARD_INSTANCE_KEY: board})
        (tmp_path / "tool").mkdir()
        assert all(e["primary"] for e in work_launch.project_entries())
        for name in ("templates/work.html", "templates/thread_detail.html"):
            text = pathlib.Path(name).read_text()
            assert 'v-for="p in visibleProjects"' in text, f"{name} omits the chip loop"
            assert "DISPATCH_PROJECTS" not in text, f"{name} carries its own project list"
            assert "p.primary" in text, f"{name} ignores the server's primary flag"


class TestCodexNotify:
    def _notify(self, sid, payload, codex_home=""):
        env = {**os.environ, "FRSHTY_DB": str(db._DB_PATH)}
        if codex_home:
            env["CODEX_HOME"] = str(codex_home)
        return subprocess.run(
            [sys.executable, "scripts/codex_notify.py", sid, json.dumps(payload)],
            capture_output=True, text=True, timeout=15, env=env,
        )

    def test_turn_complete_records_thread_and_needs_you(self):
        item_id, sid = _mkrun("codex notify turn")
        r = self._notify(sid, {"type": "agent-turn-complete", "thread-id": "thread-1",
                               "last-assistant-message": "Which repo should I touch?"})
        assert r.returncode == 0, r.stderr
        run = db.query_one("SELECT agent_session_id FROM work_runs WHERE session_id = ?", (sid,))
        assert run["agent_session_id"] == "thread-1"
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_you"
        assert "Which repo should I touch?" in item["stop_reason"]
        kinds = [e["kind"] for e in db.query_all(
            "SELECT kind FROM work_events WHERE work_item_id = ? ORDER BY id", (item_id,))]
        assert "question_detected" in kinds

    def test_done_marker_finishes_the_item(self):
        item_id, sid = _mkrun("codex notify done")
        r = self._notify(sid, {"type": "agent-turn-complete", "thread-id": "thread-2",
                               "last-assistant-message": "Shipped it.\nWORK_DONE"})
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_ack"

    def test_artifact_line_is_recorded(self):
        item_id, sid = _mkrun("codex notify artifact")
        r = self._notify(sid, {"type": "agent-turn-complete", "thread-id": "thread-3",
                               "last-assistant-message": "ARTIFACT: /tmp/report.html - the report"})
        assert r.returncode == 0, r.stderr
        art = db.query_one("SELECT path, note FROM work_artifacts WHERE work_item_id = ?",
                           (item_id,))
        assert art["path"] == "/tmp/report.html"
        assert art["note"] == "the report"

    def test_a_progress_line_survives_a_finish_in_the_same_turn(self):
        item_id, sid = _mkrun("codex notify progress")
        r = self._notify(sid, {"type": "agent-turn-complete", "thread-id": "thread-4",
                               "last-assistant-message": "PROGRESS: cut the release branch\nWORK_DONE"})
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_ack"
        events = db.query_all("SELECT payload FROM work_events WHERE work_item_id = ? "
                              "AND kind = 'progress'", (item_id,))
        assert [json.loads(e["payload"])["text"] for e in events] == ["cut the release branch"]

    def test_a_progress_line_from_an_earlier_message_is_recorded(self, tmp_path):
        item_id, sid = _mkrun("codex notify earlier progress")
        _rollout(tmp_path, "thread-5", [
            {"type": "AgentMessage",
             "content": [{"type": "Text", "text": "PROGRESS: migrations applied"}]},
            {"type": "AgentMessage", "phase": "final_answer",
             "content": [{"type": "Text", "text": "Done.\nWORK_DONE"}]}])
        r = self._notify(sid, {"type": "agent-turn-complete", "thread-id": "thread-5",
                               "last-assistant-message": "Done.\nWORK_DONE"},
                         codex_home=tmp_path)
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_ack"
        events = db.query_all("SELECT payload FROM work_events WHERE work_item_id = ? "
                              "AND kind = 'progress'", (item_id,))
        assert [json.loads(e["payload"])["text"] for e in events] == ["migrations applied"]

    def test_a_live_check_from_an_earlier_message_is_recorded(self, tmp_path):
        item_id, sid = _mkrun("codex notify earlier live check")
        _rollout(tmp_path, "thread-6", [
            {"type": "AgentMessage",
             "content": [{"type": "Text", "text": "LIVE_CHECK: test -f /app/ready"}]},
            {"type": "AgentMessage", "phase": "final_answer",
             "content": [{"type": "Text", "text": "Done.\nWORK_DONE"}]}])
        r = self._notify(sid, {"type": "agent-turn-complete", "thread-id": "thread-6",
                               "last-assistant-message": "Done.\nWORK_DONE"},
                         codex_home=tmp_path)
        assert r.returncode == 0, r.stderr
        item = db.query_one("SELECT live_check FROM work_items WHERE id = ?", (item_id,))
        assert item["live_check"] == "test -f /app/ready"

    def test_foreign_session_writes_nothing(self):
        before = db.query_one("SELECT COUNT(*) AS n FROM work_events")["n"]
        r = self._notify("sid-not-a-work-session",
                         {"type": "agent-turn-complete", "last-assistant-message": "hi"})
        assert r.returncode == 0
        assert db.query_one("SELECT COUNT(*) AS n FROM work_events")["n"] == before

    def test_other_notification_types_are_ignored(self):
        item_id, sid = _mkrun("codex notify other type")
        r = self._notify(sid, {"type": "agent-turn-started", "last-assistant-message": ""})
        assert r.returncode == 0
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"


class TestCodexSweep:
    def test_pane_activity_keeps_a_live_codex_item_working(self, monkeypatch):
        from datetime import datetime, timedelta, timezone
        item_id, sid = _mkrun("codex long turn")
        stale = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
        with db.tx() as c:
            c.execute("UPDATE work_items SET updated_at = ? WHERE id = ?", (stale, item_id))
        fresh = datetime.now(timezone.utc).isoformat()
        monkeypatch.setattr(work_store, "pane_activity", lambda k: fresh)
        monkeypatch.setattr(work_store, "agent_running",
                            lambda k, a="claude": (_ for _ in ()).throw(AssertionError))
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "refreshed"} in actions
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"

    def test_dead_codex_pane_fails_the_item(self, monkeypatch):
        from datetime import datetime, timedelta, timezone
        item_id, sid = _mkrun("codex dead pane")
        stale = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
        with db.tx() as c:
            c.execute("UPDATE work_items SET updated_at = ? WHERE id = ?", (stale, item_id))
        monkeypatch.setattr(work_store, "pane_activity", lambda k: "")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        actions = work_store.sweep_stale_items()
        assert {"id": item_id, "action": "failed"} in actions

    def test_pane_activity_reads_the_format_tmux_advances_on_output(self):
        """tmux freezes session_activity at the time the session was created,
        so the pane freshness signal has to read window_activity."""
        captured = {}

        def fake_run(argv, **kwargs):
            captured["argv"] = argv
            return subprocess.CompletedProcess(argv, 0, stdout="1787792497\n", stderr="")

        with patch("services.work_store.subprocess.run", fake_run):
            stamp = work_store.pane_activity("work-42")
        assert "#{window_activity}" in captured["argv"]
        assert "#{session_activity}" not in captured["argv"]
        assert stamp.startswith("2026-")

    def test_a_resumed_agent_revives_a_failed_item(self, monkeypatch, tmp_path):
        from datetime import datetime, timedelta, timezone
        item_id, sid = _mkrun("codex resumed in the same pane")
        transcript = tmp_path / "rollout.jsonl"
        transcript.write_text("{}\n")
        failed_at = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
        with db.tx() as c:
            c.execute("UPDATE work_items SET state = 'failed_stale', "
                      "stop_reason = 'Agent process gone without a Stop event', "
                      "updated_at = ? WHERE id = ?", (failed_at, item_id))
            c.execute("UPDATE work_runs SET status = 'stopped', transcript_path = ? "
                      "WHERE work_item_id = ?", (str(transcript), item_id))
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        assert {"id": item_id, "action": "revived"} in work_store.sweep_stale_items()
        item = db.query_one("SELECT state, stop_reason FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "agent_working"
        assert item["stop_reason"] == ""
        run = db.query_one("SELECT status FROM work_runs WHERE work_item_id = ?", (item_id,))
        assert run["status"] == "running"

    def test_a_dead_pane_leaves_a_failed_item_alone(self, monkeypatch, tmp_path):
        from datetime import datetime, timedelta, timezone
        item_id, sid = _mkrun("codex still dead")
        transcript = tmp_path / "dead.jsonl"
        transcript.write_text("{}\n")
        failed_at = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat()
        with db.tx() as c:
            c.execute("UPDATE work_items SET state = 'failed_stale', updated_at = ? WHERE id = ?",
                      (failed_at, item_id))
            c.execute("UPDATE work_runs SET status = 'stopped', transcript_path = ? "
                      "WHERE work_item_id = ?", (str(transcript), item_id))
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": False)
        assert {"id": item_id, "action": "revived"} not in work_store.revive_resumed_runs()
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"

    def test_a_transcript_older_than_the_failure_leaves_the_item_alone(self, monkeypatch, tmp_path):
        from datetime import datetime, timezone
        item_id, sid = _mkrun("codex idle pane")
        transcript = tmp_path / "old.jsonl"
        transcript.write_text("{}\n")
        failed_at = datetime.now(timezone.utc).isoformat()
        with db.tx() as c:
            c.execute("UPDATE work_items SET state = 'failed_stale', updated_at = ? WHERE id = ?",
                      (failed_at, item_id))
            c.execute("UPDATE work_runs SET status = 'stopped', transcript_path = ? "
                      "WHERE work_item_id = ?", (str(transcript), item_id))
        os.utime(transcript, (0, 0))
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        assert {"id": item_id, "action": "revived"} not in work_store.revive_resumed_runs()
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "failed_stale"

    def test_reply_needs_a_live_codex(self, monkeypatch):
        item_id, sid = _mkrun("codex reply")
        seen = {}

        def fake_running(key, agent="claude"):
            seen["agent"] = agent
            return False

        monkeypatch.setattr(work_store, "agent_running", fake_running)
        out = work_store.reply(item_id, "carry on")
        assert seen["agent"] == "codex"
        assert "no live Codex" in out["error"]

    def test_side_question_refuses_a_codex_run(self):
        item_id, sid = _mkrun("codex btw")
        out = work_store.side_question(item_id, "what is left?")
        assert "side questions need a claude session" in out["error"]


USER_ITEM = {"type": "UserMessage", "content": [{"type": "text", "text": "count the files"}]}
AGENT_ITEM = {"type": "AgentMessage", "phase": "final_answer",
              "content": [{"type": "Text", "text": "Top-level files: 32"}]}
EXEC_ITEM = {"type": "CommandExecution", "command": ["/usr/bin/zsh", "-lc", "ls | wc -l"]}
NOISE_ITEMS = [{"type": "Reasoning", "summary_text": []},
               {"type": "ContextCompaction", "id": "x"}]


class TestCodexRollout:
    def test_rollout_path_finds_the_thread_file(self, tmp_path):
        path = _rollout(tmp_path, "thread-find", [USER_ITEM])
        assert codex_session.rollout_path("thread-find", str(tmp_path)) == path
        assert codex_session.rollout_path("thread-missing", str(tmp_path)) == ""
        assert codex_session.rollout_path("", str(tmp_path)) == ""

    def test_is_rollout_only_matches_codex_files(self, tmp_path):
        assert codex_session.is_rollout(_rollout(tmp_path, "thread-kind", []))
        assert not codex_session.is_rollout("/home/x/.claude/projects/p/abc.jsonl")
        assert not codex_session.is_rollout("")

    def test_timeline_reads_prompts_text_and_commands(self, tmp_path):
        path = _rollout(tmp_path, "thread-tl",
                        [USER_ITEM, EXEC_ITEM, AGENT_ITEM] + NOISE_ITEMS)
        tl = codex_session.timeline(path)
        assert [e["kind"] for e in tl] == ["prompt", "tool", "text"]
        assert tl[0]["text"] == "count the files"
        assert tl[1] == {"kind": "tool", "name": "exec", "arg": "ls | wc -l",
                         "at": "2026-08-25T03:51:41.000Z"}
        assert tl[2]["text"] == "Top-level files: 32"

    def test_timeline_drops_the_developer_preamble(self, tmp_path):
        path = _rollout(tmp_path, "thread-pre", [USER_ITEM])
        assert all("PREAMBLE" not in e.get("text", "") for e in codex_session.timeline(path))

    def test_timeline_exposes_inline_image_as_lazy_reference(self, tmp_path):
        image_bytes = b"\x89PNG\r\n\x1a\ntranscript image"
        path = _rollout(tmp_path, "thread-image", [USER_ITEM])
        with open(path) as f:
            lines = f.read().splitlines()
        lines.insert(2, json.dumps({
            "timestamp": "2026-08-25T03:51:39.000Z", "type": "response_item",
            "payload": {"type": "message", "role": "user", "content": [
                {"type": "input_text", "text": "count the files"},
                {"type": "input_image", "image_url": "data:image/png;base64," +
                 base64.b64encode(image_bytes).decode()},
            ]},
        }))
        with open(path, "w") as f:
            f.write("\n".join(lines) + "\n")

        prompt = codex_session.timeline(path)[0]
        assert len(prompt["images"]) == 1
        assert prompt["images"][0]["media_type"] == "image/png"
        assert codex_session.embedded_image(path, prompt["images"][0]["id"]) == \
            (image_bytes, "image/png")
        assert codex_session.embedded_image(path, "not-an-image") is None

    def test_last_assistant_text_is_the_final_agent_message(self, tmp_path):
        path = _rollout(tmp_path, "thread-last", [USER_ITEM, AGENT_ITEM])
        assert codex_session.last_assistant_text(path) == "Top-level files: 32"
        assert codex_session.assistant_texts(path) == ["Top-level files: 32"]

    def test_missing_file_reads_empty(self, tmp_path):
        assert codex_session.timeline(str(tmp_path / "rollout-nope.jsonl")) == []
        assert codex_session.last_assistant_text(str(tmp_path / "rollout-nope.jsonl")) == ""


class TestCodexTranscriptInWorkStore:
    def test_work_store_readers_dispatch_on_a_rollout(self, tmp_path):
        art = {"type": "AgentMessage",
               "content": [{"type": "Text", "text": "ARTIFACT: /tmp/r.html - the report"}]}
        path = _rollout(tmp_path, "thread-ws", [USER_ITEM, EXEC_ITEM, AGENT_ITEM, art])
        assert [e["kind"] for e in work_store.transcript_timeline(path)] == \
            ["prompt", "tool", "text", "text"]
        assert work_store.last_assistant_text(path) == "ARTIFACT: /tmp/r.html - the report"
        assert work_store._assistant_texts(path) == ["Top-level files: 32",
                                                     "ARTIFACT: /tmp/r.html - the report"]
        assert work_store.pending_tool_calls(path) is False

    def test_notify_records_the_rollout_as_the_transcript(self, tmp_path):
        item_id, sid = _mkrun("codex notify transcript")
        path = _rollout(tmp_path, "thread-notify", [USER_ITEM, EXEC_ITEM, AGENT_ITEM])
        r = TestCodexNotify()._notify(
            sid, {"type": "agent-turn-complete", "thread-id": "thread-notify",
                  "last-assistant-message": "Top-level files: 32"}, codex_home=tmp_path)
        assert r.returncode == 0, r.stderr
        run = db.query_one("SELECT transcript_path FROM work_runs WHERE session_id = ?", (sid,))
        assert run["transcript_path"] == path

    def test_debrief_reads_a_codex_rollout(self, tmp_path, monkeypatch):
        from services import work_debrief
        item_id, sid = _mkrun("codex debrief")
        path = _rollout(tmp_path, "thread-debrief", [USER_ITEM, EXEC_ITEM, AGENT_ITEM])
        with db.tx() as c:
            c.execute("UPDATE work_runs SET transcript_path = ? WHERE session_id = ?",
                      (path, sid))
        work_store.apply_action(item_id, "done")
        seen = {}

        def fake_llm(prompt, **kw):
            seen["prompt"] = prompt
            return '{"summary": "counted the files", "followups": []}'

        monkeypatch.setattr(work_debrief.llm, "run_balanced", fake_llm)
        out = work_debrief.run_debrief(item_id)
        assert out["summary"] == "counted the files"
        assert "OPERATOR: count the files" in seen["prompt"]
        assert "TOOL: exec ls | wc -l" in seen["prompt"]
        assert "AGENT: Top-level files: 32" in seen["prompt"]


class TestRunningCodexTranscript:
    """A codex run has no transcript path until its notify program runs, and
    that program runs only after the first turn completes. These cover the
    discovery that fills the gap so a working item still shows its timeline."""

    def _times(self):
        """Three instants in the past: before the run started, the moment the
        run started, and the moment codex opened its rollout."""
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        return tuple((now - timedelta(minutes=m)).isoformat().replace("+00:00", "Z")
                     for m in (15, 10, 5))

    def test_find_rollout_matches_the_cwd_and_the_start(self, tmp_path):
        earlier, started, opened = self._times()
        old = _rollout(tmp_path, "thread-earlier", [USER_ITEM], cwd="/tmp/work-a", at=earlier)
        wanted = _rollout(tmp_path, "thread-live", [USER_ITEM], cwd="/tmp/work-a", at=opened)
        _rollout(tmp_path, "thread-other", [USER_ITEM], cwd="/tmp/work-b", at=opened)
        assert codex_session.find_rollout("/tmp/work-a", started, str(tmp_path)) == wanted
        assert codex_session.find_rollout("/tmp/work-a", earlier, str(tmp_path)) == old
        assert codex_session.find_rollout("/tmp/work-c", started, str(tmp_path)) == ""
        assert codex_session.find_rollout("/tmp/work-a", "", str(tmp_path)) == ""

    def test_a_session_opened_long_after_the_launch_is_not_taken(self, tmp_path):
        """A run whose codex never started must not adopt the next run's
        rollout in the same directory."""
        from datetime import datetime, timedelta, timezone
        started = datetime.now(timezone.utc) - timedelta(hours=1)
        late = started + timedelta(seconds=codex_session.LAUNCH_WINDOW_SECONDS + 60)
        _rollout(tmp_path, "thread-someone-else", [USER_ITEM], cwd="/tmp/work-a",
                 at=late.isoformat().replace("+00:00", "Z"))
        start = started.isoformat().replace("+00:00", "Z")
        assert codex_session.find_rollout("/tmp/work-a", start, str(tmp_path)) == ""
        assert codex_session.find_rollout("/tmp/work-a", start, str(tmp_path),
                                          within_seconds=7200) != ""

    def test_rollout_thread_id_reads_the_file_name(self, tmp_path):
        path = _rollout(tmp_path, "01a03798-7aa7-72a0-be04-7f6dc18fe0a7", [])
        assert codex_session.rollout_thread_id(path) == \
            "01a03798-7aa7-72a0-be04-7f6dc18fe0a7"
        assert codex_session.rollout_thread_id("/x/claude.jsonl") == ""

    def test_detail_shows_a_working_codex_run_before_the_first_notify(
            self, tmp_path, monkeypatch):
        _, started, opened = self._times()
        item_id, sid = _mkrun("codex still on its first turn")
        path = _rollout(tmp_path, "thread-first-turn", [USER_ITEM, EXEC_ITEM, AGENT_ITEM],
                        cwd="/tmp", at=opened)
        with db.tx() as c:
            c.execute("UPDATE work_runs SET started_at = ? WHERE session_id = ?",
                      (started, sid))
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))
        detail = work_store.item_detail(item_id)
        assert [e["kind"] for e in detail["timeline"]] == ["prompt", "tool", "text"]
        run = db.query_one(
            "SELECT transcript_path, agent_session_id FROM work_runs WHERE session_id = ?",
            (sid,))
        assert run["transcript_path"] == path
        assert run["agent_session_id"] == "thread-first-turn"

    def test_a_recorded_thread_id_is_used_before_any_search(self, tmp_path, monkeypatch):
        item_id, sid = _mkrun("codex thread already known")
        path = _rollout(tmp_path, "thread-known", [USER_ITEM, AGENT_ITEM])
        with db.tx() as c:
            c.execute("UPDATE work_runs SET agent_session_id = 'thread-known' "
                      "WHERE session_id = ?", (sid,))
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))
        monkeypatch.setattr(codex_session, "find_rollout",
                            lambda *a, **k: (_ for _ in ()).throw(AssertionError))
        assert [e["kind"] for e in work_store.item_detail(item_id)["timeline"]] == \
            ["prompt", "text"]

    def test_a_missing_recorded_thread_falls_back_to_the_matching_run(
            self, tmp_path, monkeypatch):
        _, started, opened = self._times()
        item_id, sid = _mkrun("codex recorded a phantom thread")
        path = _rollout(tmp_path, "thread-actual", [USER_ITEM, EXEC_ITEM, AGENT_ITEM],
                        cwd="/tmp", at=opened)
        with db.tx() as c:
            c.execute("UPDATE work_runs SET started_at = ?, "
                      "agent_session_id = 'thread-phantom' WHERE session_id = ?",
                      (started, sid))
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))

        detail = work_store.item_detail(item_id)

        assert [e["kind"] for e in detail["timeline"]] == ["prompt", "tool", "text"]
        run = db.query_one(
            "SELECT transcript_path, agent_session_id FROM work_runs WHERE session_id = ?",
            (sid,))
        assert run["transcript_path"] == path
        assert run["agent_session_id"] == "thread-actual"

    def test_a_claude_run_is_never_searched(self, tmp_path, monkeypatch):
        item_id, sid = _mkrun("claude run without a transcript", provider="claude")
        _rollout(tmp_path, "thread-not-mine", [USER_ITEM], cwd="/tmp",
                 at=self._times()[2])
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))
        assert work_store.item_detail(item_id)["timeline"] == []
        run = db.query_one("SELECT transcript_path FROM work_runs WHERE session_id = ?", (sid,))
        assert run["transcript_path"] == ""

    def test_a_rollout_claimed_by_another_run_is_not_taken_twice(self, tmp_path, monkeypatch):
        _, started, opened = self._times()
        first_id, first_sid = _mkrun("codex first run")
        second_id, second_sid = _mkrun("codex second run")
        path = _rollout(tmp_path, "thread-shared", [USER_ITEM, AGENT_ITEM], cwd="/tmp", at=opened)
        with db.tx() as c:
            c.execute("UPDATE work_runs SET started_at = ?, transcript_path = ? "
                      "WHERE session_id = ?", (started, path, first_sid))
            c.execute("UPDATE work_runs SET started_at = ? WHERE session_id = ?",
                      (started, second_sid))
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))
        work_store.item_detail(second_id)
        run = db.query_one("SELECT transcript_path FROM work_runs WHERE session_id = ?",
                           (second_sid,))
        assert run["transcript_path"] == ""

    def test_the_debrief_reads_a_discovered_rollout(self, tmp_path, monkeypatch):
        from services import work_debrief
        _, started, opened = self._times()
        item_id, sid = _mkrun("codex debrief without a recorded transcript")
        _rollout(tmp_path, "thread-debrief-find", [USER_ITEM, EXEC_ITEM, AGENT_ITEM],
                 cwd="/tmp", at=opened)
        with db.tx() as c:
            c.execute("UPDATE work_runs SET started_at = ? WHERE session_id = ?",
                      (started, sid))
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))
        work_store.apply_action(item_id, "done")
        seen = {}

        def fake_llm(prompt, **kw):
            seen["prompt"] = prompt
            return '{"summary": "counted the files", "followups": []}'

        monkeypatch.setattr(work_debrief.llm, "run_balanced", fake_llm)
        assert work_debrief.run_debrief(item_id)["summary"] == "counted the files"
        assert "AGENT: Top-level files: 32" in seen["prompt"]

    def test_the_stale_sweep_reads_a_discovered_rollout(self, tmp_path, monkeypatch):
        from datetime import datetime, timedelta, timezone
        now = datetime.now(timezone.utc)
        started = (now - timedelta(hours=3)).isoformat().replace("+00:00", "Z")
        opened = (now - timedelta(hours=2, minutes=55)).isoformat().replace("+00:00", "Z")
        item_id, sid = _mkrun("codex sweep discovery")
        done = {"type": "AgentMessage",
                "content": [{"type": "Text", "text": "All set.\nWORK_DONE"}]}
        path = _rollout(tmp_path, "thread-sweep", [USER_ITEM, done], cwd="/tmp", at=opened)
        quiet = (now - timedelta(hours=2, minutes=50)).timestamp()
        os.utime(path, (quiet, quiet))
        stale = (now - timedelta(hours=3)).isoformat()
        with db.tx() as c:
            c.execute("UPDATE work_runs SET started_at = ? WHERE session_id = ?",
                      (started, sid))
            c.execute("UPDATE work_items SET updated_at = ? WHERE id = ?", (stale, item_id))
        monkeypatch.setattr(codex_session, "HOME_DIR", str(tmp_path))
        monkeypatch.setattr(work_store, "pane_activity", lambda k: "")
        monkeypatch.setattr(work_store, "agent_running", lambda k, a="claude": True)
        work_store.sweep_stale_items()
        item = db.query_one("SELECT state FROM work_items WHERE id = ?", (item_id,))
        assert item["state"] == "needs_ack"


class TestCodexFollowupAgent:
    def test_followup_send_carries_the_agent(self, monkeypatch):
        from services import work_debrief
        item_id, _ = _mkrun("codex followup source")
        work_store.apply_action(item_id, "done")
        now = work_store._now()
        with db.tx() as c:
            fid = c.execute(
                "INSERT INTO work_followups(work_item_id, kind, workspace, recipient, "
                "draft, created_at, updated_at) VALUES (?, 'work_item', '', '', ?, ?, ?)",
                (item_id, "do the next thing", now, now)).lastrowid
        seen = {}

        def fake_launch(source_item_id, objective, cwd="", contexts=None, slack=False,
                        agent="claude", images=None):
            seen["agent"] = agent
            return {"item_id": 1}

        monkeypatch.setattr(work_debrief.work_launch, "launch_followup", fake_launch)
        out = work_debrief.send_followup(fid, agent="codex")
        assert out["status"] == "sent"
        assert seen["agent"] == "codex"


TRUST_PANE = ("> You are in /home/user/Documents/dev/frshty/frshty\n"
              "  Do you trust the contents of this directory? Working with untrusted contents\n"
              "\u203a 1. Yes, continue\n  2. No, quit\n")
READY_PANE = "> _ OpenAI Codex (v0.149.1)\n\u203a Ask Codex to do anything\n"


class TestCodexTrustPrompt:
    def test_enter_is_sent_only_while_the_question_shows(self, monkeypatch):
        calls = []
        monkeypatch.setattr(terminal, "_tmux_session_exists", lambda n: True)
        monkeypatch.setattr(terminal.subprocess, "run",
                            lambda argv, **kw: calls.append(argv) or MagicMock(returncode=0))
        monkeypatch.setattr(terminal, "pane_text", lambda k: TRUST_PANE)
        assert terminal.answer_codex_trust("work-1") is True
        assert calls[-1][-3:] == ["-t", "=term-work-1:", "Enter"]
        calls.clear()
        monkeypatch.setattr(terminal, "pane_text", lambda k: READY_PANE)
        assert terminal.answer_codex_trust("work-1") is False
        assert calls == []

    def test_pane_text_is_empty_without_a_session(self, monkeypatch):
        monkeypatch.setattr(terminal, "_tmux_session_exists", lambda n: False)
        assert terminal.pane_text("work-gone") == ""

    def test_kickoff_answers_the_trust_question_before_the_health_check(self, monkeypatch):
        order = []
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        panes = [TRUST_PANE, TRUST_PANE, READY_PANE]

        def fake_answer(key):
            order.append("trust")
            return panes.pop(0) == TRUST_PANE if panes else False

        def fake_health(key, agent="claude"):
            order.append("health")
            return {"alive": True, "agent_running": True}

        monkeypatch.setattr(work_launch.terminal, "answer_codex_trust", fake_answer)
        monkeypatch.setattr(work_launch.terminal, "session_healthy", fake_health)
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        work_launch._kickoff("work-1", 1, "codex")
        assert order[0] == "trust"
        assert "health" not in order[:1]

    def test_kickoff_asks_the_claude_question_not_the_codex_one(self, monkeypatch):
        codex_answer = MagicMock()
        claude_answer = MagicMock(return_value=False)
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        monkeypatch.setattr(work_launch.terminal, "answer_codex_trust", codex_answer)
        monkeypatch.setattr(work_launch.terminal, "answer_claude_trust", claude_answer)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": True})
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        work_launch._kickoff("work-1", 1, "claude")
        codex_answer.assert_not_called()
        assert claude_answer.call_count >= 1

    def test_kickoff_sends_no_prompt_while_the_claude_question_shows(self, monkeypatch):
        """Claude preselects `No, exit`, so a prompt sent into the question
        quits Claude. WB-209, WB-283 and LSC-51 each died that way."""
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        order = []

        def fake_answer(key):
            order.append("trust")
            return order.count("trust") == 1

        def fake_health(key, agent="claude"):
            order.append("health")
            return {"alive": True, "agent_running": True}

        monkeypatch.setattr(work_launch.terminal, "answer_claude_trust", fake_answer)
        monkeypatch.setattr(work_launch.terminal, "session_healthy", fake_health)
        sender = MagicMock(return_value=True)
        monkeypatch.setattr(work_store, "tmux_send", sender)
        work_launch._kickoff("work-1", 1, "claude")
        assert order == ["trust", "health"]
        sender.assert_called_once()

    def test_a_question_answered_on_the_last_pass_still_gets_the_prompt(self, monkeypatch):
        """Codex can take ten seconds to render the question, longer than one
        pass of the loop. A pass spent answering must not be the pass that
        would have delivered the prompt."""
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        passes = []

        def fake_health(key, agent="claude"):
            passes.append(1)
            return {"alive": True, "agent_running": len(passes) >= 30}

        answers = [False] * 29 + [True]
        monkeypatch.setattr(work_launch.terminal, "answer_claude_trust",
                            lambda k: answers.pop(0) if answers else False)
        monkeypatch.setattr(work_launch.terminal, "session_healthy", fake_health)
        sender = MagicMock(return_value=True)
        failed = MagicMock()
        monkeypatch.setattr(work_store, "tmux_send", sender)
        monkeypatch.setattr(work_store, "mark_launch_failed", failed)
        work_launch._kickoff("work-1", 1, "claude")
        sender.assert_called_once()
        failed.assert_not_called()

    def test_codex_question_is_polled_before_the_readiness_check(self, monkeypatch):
        """The codex process is up while the question shows, so the readiness
        check alone returns with the question on screen."""
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        order = []

        def fake_answer(key):
            order.append("trust")
            return order.count("trust") == 5

        monkeypatch.setattr(work_launch.terminal, "answer_codex_trust", fake_answer)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="codex": order.append("health") or
                            {"alive": True, "agent_running": True})
        monkeypatch.setattr(work_store, "tmux_send", MagicMock(return_value=True))
        work_launch._kickoff("work-1", 1, "codex")
        assert order[:5] == ["trust"] * 5
        assert order.count("trust") == 5

    def test_a_pane_that_always_reads_as_the_question_still_gets_the_prompt(self, monkeypatch):
        """The question's lines stay on screen after it is answered, and an
        agent can print them itself. Taking every pass of the loop would keep
        the readiness check from ever running and fail a working launch."""
        monkeypatch.setattr(work_launch.time, "sleep", lambda s: None)
        monkeypatch.setattr(work_launch.terminal, "answer_claude_trust", lambda k: True)
        monkeypatch.setattr(work_launch.terminal, "session_healthy",
                            lambda k, agent="claude": {"alive": True, "agent_running": True})
        sender = MagicMock(return_value=True)
        failed = MagicMock()
        monkeypatch.setattr(work_store, "tmux_send", sender)
        monkeypatch.setattr(work_store, "mark_launch_failed", failed)
        work_launch._kickoff("work-1", 1, "claude")
        sender.assert_called_once()
        failed.assert_not_called()
