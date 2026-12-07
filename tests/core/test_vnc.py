import os
import secrets
import shutil
import socket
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
import web.state as web_state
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
    monkeypatch.setattr(vnc, "ABSTRACT_PREFIX", f"@/frshty-test-{secrets.token_hex(8)}/X")
    return d


@pytest.fixture()
def listen_abstract(x11_dir):
    """Open a listening abstract socket for display `number`, as an X server
    of the host does, with no socket file in x11_dir."""
    socks = []
    def open_socket(number):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(b"\0" + vnc.ABSTRACT_PREFIX[1:].encode() + str(number).encode())
        sock.listen()
        socks.append(sock)
        return sock
    yield open_socket
    for sock in socks:
        sock.close()


@pytest.fixture()
def listen(x11_dir):
    """Open a listening socket named `name` in x11_dir, as a live X server does."""
    socks = []
    def open_socket(name):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(x11_dir / name))
        sock.listen()
        socks.append(sock)
        return sock
    yield open_socket
    for sock in socks:
        sock.close()


@pytest.fixture()
def client():
    app = FastAPI()
    app.include_router(web_vnc.router)
    return TestClient(app)


@pytest.fixture()
def fake_x11vnc(tmp_path, monkeypatch):
    pid_file = tmp_path / "pid"
    monkeypatch.setattr(vnc, "find_auth", lambda display, extra=(): None)
    monkeypatch.setattr(vnc, "x11vnc_bin", lambda: sys.executable)
    monkeypatch.setattr(vnc, "x11vnc_cmd",
                        lambda display, auth=None: [sys.executable, "-c", FAKE_SERVER, str(pid_file)])
    return pid_file


GREETING = [sys.executable, "-c", "import os; os.write(1, b'RFB 003.008\\n')"]


@pytest.fixture()
def greeting_x11vnc(monkeypatch):
    """An x11vnc that sends the RFB greeting and exits, so the relay closes
    the websocket by itself and the test leaves after the app has ended."""
    monkeypatch.setattr(vnc, "find_auth", lambda display, extra=(): None)
    monkeypatch.setattr(vnc, "x11vnc_bin", lambda: sys.executable)
    monkeypatch.setattr(vnc, "x11vnc_cmd", lambda display, auth=None: GREETING)


def _greeting_then_close(ws):
    assert ws.receive_bytes() == b"RFB 003.008\n"
    assert ws.receive()["type"] == "websocket.close"


class TestParseDisplay:
    @pytest.mark.parametrize("value,expected", [
        (":1", ":1"), ("1", ":1"), (":07", ":7"), (" :99 ", ":99"),
        ("", None), (":", None), (":1.0", None), ("../X1", None), ("host:1", None),
        (":\u0665", None), (":1\n2", None),
    ])
    def test_only_a_local_display_number_parses(self, value, expected):
        assert vnc.parse_display(value) == expected


class TestDisplays:
    def test_lists_display_sockets_in_number_order(self, x11_dir, listen):
        for name in ("X10", "X2", "Xfoo", "other", "X\u00b2", "X\u0665", "X3\n"):
            listen(name)
        assert vnc.displays() == [":2", ":10"]

    def test_a_socket_nobody_listens_on_is_not_listed(self, x11_dir, listen):
        listen("X2")
        listen("X7").close()
        (x11_dir / "X8").touch()
        assert (x11_dir / "X7").exists()
        assert vnc.displays() == [":2"]

    def test_listing_opens_no_connection_to_a_display(self, listen):
        sock = listen("X4")
        assert vnc.displays() == [":4"]
        assert vnc.display_exists(":4")
        sock.setblocking(False)
        with pytest.raises(BlockingIOError):
            sock.accept()

    def test_an_unreadable_socket_table_lists_every_socket_file(self, x11_dir, tmp_path,
                                                                monkeypatch):
        monkeypatch.setattr(vnc, "PROC_NET_UNIX", str(tmp_path / "absent"))
        (x11_dir / "X8").touch()
        assert vnc.displays() == [":8"]

    def test_odd_socket_names_in_the_table_do_not_break_the_list(self, listen):
        listen("X4")
        odd = [socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) for _ in range(2)]
        try:
            odd[0].bind(b"\0frshty-test-\xff")
            odd[1].bind(b"\0frshty-test\nx y zz q 01 2 /tmp/.X11-unix/X9")
            for sock in odd:
                sock.listen()
            assert vnc.displays() == [":4"]
        finally:
            for sock in odd:
                sock.close()

    def test_a_listener_without_its_socket_file_is_not_a_display(self, x11_dir, listen):
        listen("X4")
        (x11_dir / "X4").unlink()
        assert not vnc.display_exists(":4")
        assert vnc.displays() == []

    def test_a_missing_socket_dir_lists_nothing(self, x11_dir, tmp_path, monkeypatch):
        monkeypatch.setattr(vnc, "X11_SOCKET_DIR", tmp_path / "absent")
        assert vnc.displays() == []

    def test_an_abstract_display_an_xauth_file_names_is_a_display(
            self, x11_dir, listen, listen_abstract, tmp_path):
        listen("X4")
        listen_abstract(64)
        auth = [_cookie_file(tmp_path / "xauth", b"c", b"64")]
        assert vnc.display_exists(":64", auth)
        assert vnc.displays(auth) == [":4", ":64"]

    def test_an_abstract_display_no_xauth_file_names_is_not_a_display(
            self, x11_dir, listen_abstract, tmp_path):
        listen_abstract(0)
        listen_abstract(73)
        auth = [_cookie_file(tmp_path / "xauth", b"c", b"64")]
        assert not vnc.display_exists(":0", auth)
        assert not vnc.display_exists(":73")
        assert vnc.displays(auth) == []
        assert vnc.displays() == []

    def test_an_xauth_file_without_a_live_server_is_not_a_display(self, x11_dir, tmp_path):
        auth = [_cookie_file(tmp_path / "xauth", b"c", b"64")]
        assert vnc.displays(auth) == []

    def test_a_display_with_a_file_and_an_abstract_socket_is_listed_once(
            self, x11_dir, listen, listen_abstract, tmp_path):
        listen("X4")
        listen_abstract(4)
        assert vnc.displays([_cookie_file(tmp_path / "xauth", b"c", b"4")]) == [":4"]

    def test_the_api_reports_displays_and_x11vnc(self, listen, client, monkeypatch):
        listen("X3")
        monkeypatch.setattr(vnc, "x11vnc_bin", lambda: None)
        assert client.get("/api/vnc/displays").json() == {"displays": [":3"], "x11vnc": False}

    def test_the_api_lists_the_host_displays_of_the_state_dir(
            self, listen_abstract, client, monkeypatch, tmp_path):
        listen_abstract(64)
        listen_abstract(73)
        (tmp_path / "state" / "app").mkdir(parents=True)
        _cookie_file(tmp_path / "state" / "app" / "xauth", b"c", b"64")
        monkeypatch.setattr(web_vnc, "active_config", lambda: {"_state_dir": tmp_path / "state" / "personal"})
        assert client.get("/api/vnc/displays").json()["displays"] == [":64"]


class TestRelay:
    def test_bytes_flow_both_ways(self, listen, client, fake_x11vnc):
        listen("X5")
        with client.websocket_connect("/ws/vnc/:5") as ws:
            assert ws.receive_bytes() == b"RFB 003.008\n"
            ws.send_bytes(b"hello")
            assert ws.receive_bytes() == b"HELLO"

    def test_closing_the_websocket_ends_the_server(self, listen, client, fake_x11vnc):
        listen("X5")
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

    def test_an_abstract_display_of_the_state_dir_is_relayed(
            self, listen_abstract, client, greeting_x11vnc, monkeypatch, tmp_path):
        listen_abstract(64)
        (tmp_path / "state" / "app").mkdir(parents=True)
        _cookie_file(tmp_path / "state" / "app" / "xauth", b"c", b"64")
        monkeypatch.setattr(web_vnc, "active_config", lambda: {"_state_dir": tmp_path / "state" / "personal"})
        with client.websocket_connect("/ws/vnc/:64") as ws:
            _greeting_then_close(ws)

    def test_an_abstract_display_no_xauth_file_names_is_refused(
            self, listen_abstract, client, fake_x11vnc):
        listen_abstract(0)
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:0") as ws:
                ws.receive_bytes()
        assert e.value.code == 1008
        assert not fake_x11vnc.exists()

    def test_the_relay_offers_the_xauth_files_of_the_state_dir(
            self, listen_abstract, client, greeting_x11vnc, monkeypatch, tmp_path):
        listen_abstract(64)
        for name in ("b-app", "a-app"):
            (tmp_path / "state" / name).mkdir(parents=True)
            _cookie_file(tmp_path / "state" / name / "xauth", b"c", b"64")
        monkeypatch.setattr(web_vnc, "active_config", lambda: {"_state_dir": str(tmp_path / "state" / "personal")})
        seen = []
        monkeypatch.setattr(vnc, "find_auth", lambda display, extra=(): seen.append(list(extra)))
        with client.websocket_connect("/ws/vnc/:64") as ws:
            _greeting_then_close(ws)
        assert seen == [[tmp_path / "state" / "a-app" / "xauth", tmp_path / "state" / "b-app" / "xauth"]]

    def test_the_relay_uses_the_state_dir_of_the_instance_the_host_names(
            self, listen_abstract, client, greeting_x11vnc, monkeypatch, tmp_path):
        listen_abstract(64)
        for key in ("a", "b"):
            (tmp_path / key / "app").mkdir(parents=True)
            _cookie_file(tmp_path / key / "app" / "xauth", b"c", b"64")
        monkeypatch.setattr(web_state, "_primary_config", {"_state_dir": tmp_path / "a" / "a"})
        monkeypatch.setattr(web_state, "_configs_by_host", {
            "b.example": {"_state_dir": tmp_path / "b" / "b", "job": {"key": "b"}}})
        seen = []
        monkeypatch.setattr(vnc, "find_auth", lambda display, extra=(): seen.append(list(extra)))
        with client.websocket_connect("/ws/vnc/:64", headers={"host": "b.example"}) as ws:
            _greeting_then_close(ws)
        assert seen == [[tmp_path / "b" / "app" / "xauth"]]

    def test_an_unknown_display_is_refused(self, x11_dir, client, fake_x11vnc):
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1008
        assert not fake_x11vnc.exists()

    def test_a_display_nobody_listens_on_is_refused(self, listen, client, fake_x11vnc):
        listen("X5").close()
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1008
        assert not fake_x11vnc.exists()

    def test_a_missing_x11vnc_is_refused(self, listen, client, monkeypatch):
        listen("X5")
        monkeypatch.setattr(vnc, "x11vnc_bin", lambda: None)
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1011

    def test_an_opaque_origin_is_refused(self, listen, client, fake_x11vnc):
        listen("X5")
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5", headers={"origin": "null"}) as ws:
                ws.receive_bytes()
        assert e.value.code == 1008

    def test_a_disabled_instance_host_is_refused(self, listen, client, fake_x11vnc, monkeypatch):
        listen("X5")
        monkeypatch.setattr(web_vnc, "host_is_disabled", lambda host: True)
        with pytest.raises(WebSocketDisconnect) as e:
            with client.websocket_connect("/ws/vnc/:5") as ws:
                ws.receive_bytes()
        assert e.value.code == 1011
        assert not fake_x11vnc.exists()


def _cookie_file(path, cookie: bytes, number: bytes = b""):
    fields = b"".join(struct.pack(">H", len(f)) + f for f in (b"", number, vnc.COOKIE_NAME, cookie))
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

    def test_an_extra_file_is_tried_after_the_task_cookies(self, xvfb, monkeypatch, tmp_path):
        display, auth_dir, good = xvfb
        empty = tmp_path / "empty"
        empty.mkdir()
        monkeypatch.setattr(vnc, "XAUTH_DIR", empty)
        assert vnc.find_auth(display) is None
        assert vnc.find_auth(display, [auth_dir / "missing", good]) == str(good)

    def test_the_relay_passes_the_found_file_to_x11vnc(self, listen, client, monkeypatch):
        listen("X5")
        seen = []
        monkeypatch.setattr(vnc, "find_auth", lambda display, extra=(): "/auth/file")
        monkeypatch.setattr(vnc, "x11vnc_bin", lambda: sys.executable)
        real_cmd = vnc.x11vnc_cmd
        def fake_cmd(display, auth=None):
            seen.append(real_cmd(display, auth))
            return GREETING
        monkeypatch.setattr(vnc, "x11vnc_cmd", fake_cmd)
        with client.websocket_connect("/ws/vnc/:5") as ws:
            _greeting_then_close(ws)
        assert seen and seen[0][seen[0].index("-auth") + 1] == "/auth/file"
