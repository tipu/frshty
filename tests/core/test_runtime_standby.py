import threading
from pathlib import Path

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

import core.llm as llm
import core.runtime as runtime
from web.middleware import StandbyGuard

MIGRATIONS = Path(__file__).resolve().parents[2] / "migrations"


@pytest.fixture
def fresh_runtime(monkeypatch):
    monkeypatch.setattr(runtime, "_started", False)
    for name in ("_instances", "_pool", "_dispatcher", "_beat"):
        monkeypatch.setattr(runtime, name, None)
    monkeypatch.setattr(runtime, "_enforce_git_identity", lambda configs: set())
    yield
    runtime.stop_events()


def cron_threads():
    return [t for t in threading.enumerate() if t.name == "cron-ticker" and t.is_alive()]


def test_standby_starts_no_worker_dispatcher_beat_or_cron(tmp_path, monkeypatch, fresh_runtime):
    monkeypatch.setenv("FRSHTY_STANDBY", "1")
    before = len(cron_threads())
    runtime.start_events([], db_path=tmp_path / "frshty.db", migrations_dir=MIGRATIONS,
                         worker_count=2, cron_interval=240, beat_interval=60)
    assert runtime.standby()
    assert runtime.instances() is not None
    assert runtime.pool() is None
    assert runtime._dispatcher is None
    assert runtime._beat is None
    assert len(cron_threads()) == before


def test_without_standby_the_worker_pool_starts(tmp_path, monkeypatch, fresh_runtime):
    monkeypatch.delenv("FRSHTY_STANDBY", raising=False)
    runtime.start_events([], db_path=tmp_path / "frshty.db", migrations_dir=MIGRATIONS,
                         worker_count=1, cron_interval=0, beat_interval=0)
    assert not runtime.standby()
    assert runtime.pool() is not None
    assert runtime._dispatcher is not None


def guarded_app():
    app = FastAPI()

    @app.get("/board")
    def board():
        return {"ok": True}

    @app.post("/run")
    def run_work():
        return {"ran": True}

    @app.websocket("/term")
    async def term(ws: WebSocket):
        await ws.accept()
        await ws.send_text("hi")
        await ws.close()

    @app.websocket("/ws/vnc/{display}")
    async def vnc(ws: WebSocket, display: str):
        await ws.accept()
        await ws.send_text(display)
        await ws.close()

    app.add_middleware(StandbyGuard)
    return app


def test_standby_serves_reads_and_refuses_writes_and_websockets(monkeypatch):
    monkeypatch.setenv("FRSHTY_STANDBY", "1")
    client = TestClient(guarded_app())
    assert client.get("/board").status_code == 200
    assert client.post("/run").status_code == 503
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/term") as ws:
            ws.receive_text()


def test_without_standby_writes_and_websockets_pass(monkeypatch):

    monkeypatch.delenv("FRSHTY_STANDBY", raising=False)
    client = TestClient(guarded_app())
    assert client.post("/run").json() == {"ran": True}
    with client.websocket_connect("/term") as ws:
        assert ws.receive_text() == "hi"


def test_standby_runs_no_model(monkeypatch):
    monkeypatch.setenv("FRSHTY_STANDBY", "1")
    monkeypatch.setattr(llm, "_get_provider", lambda: pytest.fail("a model ran in standby"))
    monkeypatch.setattr(llm.subprocess, "run", lambda *a, **k: pytest.fail("a model CLI ran in standby"))
    monkeypatch.setattr(llm.subprocess, "Popen", lambda *a, **k: pytest.fail("a model CLI ran in standby"))
    assert llm.run_fast("p") is None
    assert llm.run_balanced("p") is None
    assert llm.run_thinking("p") is None
    assert llm.run_agentic("p", cwd=Path(".")) is None
    assert llm.run_external_model(["codex"], fn_name="f", model="m", prompt="p") == (None, None)


def test_standby_serves_the_vnc_websocket(monkeypatch):
    monkeypatch.setenv("FRSHTY_STANDBY", "1")
    client = TestClient(guarded_app())
    with client.websocket_connect("/ws/vnc/:64", headers={"origin": "http://testserver"}) as ws:
        assert ws.receive_text() == ":64"


@pytest.mark.parametrize("headers", [{}, {"origin": "https://evil.example"}, {"origin": "null"}])
def test_standby_refuses_the_vnc_websocket_from_another_origin(monkeypatch, headers):
    monkeypatch.setenv("FRSHTY_STANDBY", "1")
    client = TestClient(guarded_app())
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/ws/vnc/:64", headers=headers) as ws:
            ws.receive_text()
