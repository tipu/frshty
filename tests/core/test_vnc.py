import os
import secrets
import shutil
import struct
import subprocess
import sys
import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

import core.vnc as vnc
import web.vnc as web_vnc

FAKE_SERVER = """
import os, sys, time
open(sys.argv[1], "w").write(str(os.getpid()))
os.write(1, b"RFB 003.008\\n")
while True:
    data = os.read(0, 4096)
    if not data:
        break
    os.write(1, data.upper())
time.sleep(60)
"""


def _running(pid: int) -> bool:
    """A zombie has exited and only waits to be reaped, so it does not count."""
    try:
        status = Path(f"/proc/{pid}/status").read_text()
    except FileNotFoundError:
        return False
    return "\nState:\tZ" not in status


@pytest.fixture()
def x11_dir(tmp_path, monkeypatch):
    d = tmp_path / "x11"
    d.mkdir()
    monkeypatch.setattr(vnc, "X11_SOCKET_DIR", d)
    return d


@pytest.fixture()
def client():
    app = FastAPI()
    app.include_router(web_vnc.router)
    return TestClient(app)


@pytest.fixture()
def fake_x11vnc(tmp_path, monkeypatch):
    pid_file = tmp_path / "pid"
    monkeypatch.setattr(vnc, "find_auth", lambda display: None)
    monkeypatch.setattr(vnc, "x11vnc_bin", lambda: sys.executable)
    monkeypatch.setattr(vnc, "x11vnc_cmd",
                        lambda display, auth=None: [sys.executable, "-c", FAKE_SERVER, str(pid_file)])
    return pid_file


class TestParseDisplay:
    @pytest.mark.parametrize("value,expected", [
        (":1", ":1"), ("1", ":1"), (":07", ":7"), (" :99 ", ":99"),
        ("", None), (":", None), (":1.0", None), ("../X1", None), ("host:1", None),
        (":\u0665", None), (":1\n2", None),
    ])
    def test_only_a_local_display_number_parses(self, value, expected):
        assert vnc.parse_display(value) == expected


class TestDisplays:
    def test_lists_display_sockets_in_number_order(self, x11_dir):
        for name in ("X10", "X2", "Xfoo", "other", "X\u00b2", "X\u0665", "X3\n"):
            (x11_dir / name).touch()
        assert vnc.displays() == [":2", ":10"]

    def test_a_missing_socket_dir_lists_nothing(self, tmp_path, monkeypatch):
        monkeypatch.setattr(vnc, "X11_SOCKET_DIR", tmp_path / "absent")
        assert vnc.displays() == []

    def test_the_api_reports_displays_and_x11vnc(self, x11_dir, client, monkeypatch):
        (x11_dir / "X3").touch()
        monkeypatch.setattr(vnc, "x11vnc_bin", lambda: None)
        assert client.get("/api/vnc/displays").json() == {"displays": [":3"], "x11vnc": False}


class TestRelay:
    def test_bytes_flow_both_ways(self, x11_dir, client, fake_x11vnc):
        (x11_dir / "X5").touch()
        with client.websocket_connect("/ws/vnc/:5") as ws:
            assert ws.receive_bytes() == b"RFB 003.008\n"
            ws.send_bytes(b"hello")
            assert ws.receive_bytes() == b"HELLO"

    def test_closing_the_websocket_ends_the_server(self, x11_dir, client, fake_x11vnc):
        (x11_dir / "X5").touch()
        with client.websocket_connect("/ws/vnc/5") as ws:
            ws.receive_bytes()
            pid = int(fake_x11vnc.read_text())
        deadline = time.time() + 5
        while time.time() < deadline:
            if not _running(pid):
                break
            time.sleep(0.05)
        else:
            pytest.fail(f"server {pid} still runs after the websocket closed")

    def test_an_unknown_display_is_refused(self, x11_dir, client, fake_x11vnc):
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1008
        assert not fake_x11vnc.exists()

    def test_a_missing_x11vnc_is_refused(self, x11_dir, client, monkeypatch):
        (x11_dir / "X5").touch()
        monkeypatch.setattr(vnc, "x11vnc_bin", lambda: None)
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1011

    def test_an_opaque_origin_is_refused(self, x11_dir, client, fake_x11vnc):
        (x11_dir / "X5").touch()
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5", headers={"origin": "null"}) as ws:
                ws.receive_bytes()
        assert e.value.code == 1008

    def test_a_disabled_instance_host_is_refused(self, x11_dir, client, fake_x11vnc, monkeypatch):
        (x11_dir / "X5").touch()
        monkeypatch.setattr(web_vnc, "host_is_disabled", lambda host: True)
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1011
        assert not fake_x11vnc.exists()


def _cookie_file(path, cookie: bytes):
    fields = b"".join(struct.pack(">H", len(f)) + f for f in (b"", b"", vnc.COOKIE_NAME, cookie))
    path.write_bytes(struct.pack(">H", 0xFFFF) + fields)
    return path


@pytest.fixture()
def xvfb(tmp_path):
    """An Xvfb that accepts only the cookie in tmp_path/auth/good."""
    binary = shutil.which("Xvfb")
    if binary is None:
        pytest.skip("Xvfb is not installed")
    auth_dir = tmp_path / "auth"
    auth_dir.mkdir()
    good = _cookie_file(auth_dir / "good", secrets.token_bytes(16))
    read_fd, write_fd = os.pipe()
    proc = subprocess.Popen([binary, "-displayfd", str(write_fd), "-auth", str(good),
                             "-nolisten", "tcp", "-screen", "0", "64x64x24"],
                            pass_fds=(write_fd,), stdout=subprocess.DEVNULL,
                            stderr=subprocess.DEVNULL)
    os.close(write_fd)
    with os.fdopen(read_fd) as f:
        number = f.readline().strip()
    try:
        yield f":{number}", auth_dir, good
    finally:
        proc.kill()
        proc.wait()


class TestFindAuth:
    def test_a_cookie_protected_display_gets_the_file_whose_cookie_it_accepts(
            self, xvfb, monkeypatch):
        display, auth_dir, good = xvfb
        _cookie_file(auth_dir / "a-wrong", secrets.token_bytes(16))
        (auth_dir / "b-garbage").write_bytes(b"\x01")
        monkeypatch.setattr(vnc, "XAUTH_DIR", auth_dir)
        assert vnc.x_accepts(display, None) is False
        assert vnc.find_auth(display) == str(good)

    def test_no_matching_cookie_gives_no_file(self, xvfb, monkeypatch, tmp_path):
        display, _, _ = xvfb
        other = tmp_path / "other"
        other.mkdir()
        _cookie_file(other / "wrong", secrets.token_bytes(16))
        monkeypatch.setattr(vnc, "XAUTH_DIR", other)
        assert vnc.find_auth(display) is None

    def test_the_relay_passes_the_found_file_to_x11vnc(self, x11_dir, client, monkeypatch):
        (x11_dir / "X5").touch()
        seen = []
        monkeypatch.setattr(vnc, "find_auth", lambda display: "/auth/file")
        monkeypatch.setattr(vnc, "x11vnc_bin", lambda: sys.executable)
        real_cmd = vnc.x11vnc_cmd
        def fake_cmd(display, auth=None):
            seen.append(real_cmd(display, auth))
            return [sys.executable, "-c", "import os; os.write(1, b'RFB 003.008\\n')"]
        monkeypatch.setattr(vnc, "x11vnc_cmd", fake_cmd)
        with client.websocket_connect("/ws/vnc/:5") as ws:
            assert ws.receive_bytes() == b"RFB 003.008\n"
        assert seen and seen[0][seen[0].index("-auth") + 1] == "/auth/file"
