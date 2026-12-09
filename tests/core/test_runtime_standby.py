import threading
from pathlib import Path

import pytest

import core.runtime as runtime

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
