"""Relay a browser VNC viewer to an X display on this machine.

Each websocket gets its own x11vnc process in -inetd mode. x11vnc then speaks
RFB on one end of a socketpair and the relay copies bytes between that socket
and the websocket. No VNC port is opened, so nothing but the relay can reach
the display, and the process ends with the connection.
"""
import asyncio
import os
import re
import shutil
import socket
import struct
from pathlib import Path

from starlette.websockets import WebSocket, WebSocketDisconnect, WebSocketState

X11_SOCKET_DIR = Path("/tmp/.X11-unix")
ABSTRACT_PREFIX = "@/tmp/.X11-unix/X"
XAUTH_DIR = Path("/tmp/frshty-xauth")
PROC_NET_UNIX = "/proc/net/unix"
_SO_ACCEPTCON = 0x10000
_HEX_RE = re.compile(rb"[0-9A-Fa-f]{1,16}")
COOKIE_NAME = b"MIT-MAGIC-COOKIE-1"
_PROBE_TIMEOUT = 15
_DISPLAY_RE = re.compile(r":?([0-9]{1,5})")
_SOCKET_RE = re.compile(r"X([0-9]{1,5})")
_CHUNK = 64 * 1024


def parse_display(value: str) -> str | None:
    """The canonical ":N" form of a display name, None when it is not one."""
    m = _DISPLAY_RE.fullmatch((value or "").strip())
    return f":{int(m.group(1))}" if m else None


def _listening_paths() -> set[str] | None:
    """The paths of the listening unix sockets in /proc/net/unix, None when it
    cannot be read.

    A connect to a task display wakes its watcher and starts an Xvfb, so the
    check reads the socket table and opens no connection."""
    try:
        lines = Path(PROC_NET_UNIX).read_bytes().split(b"\n")[1:]
    except OSError:
        return None
    paths = set()
    for line in lines:
        fields = line.split(None, 7)
        if len(fields) == 8 and _HEX_RE.fullmatch(fields[3]) and int(fields[3], 16) & _SO_ACCEPTCON:
            paths.add(os.fsdecode(fields[7]))
    return paths


def _is_live(path: Path, listening: set[str] | None) -> bool:
    """An X server that dies without cleanup leaves its socket file behind,
    and no process listens on that file."""
    return path.exists() and (listening is None or str(path) in listening)


def _abstract_numbers(listening: set[str] | None, auth_files: list[Path]) -> set[int]:
    """The display numbers of the X servers that listen on an abstract socket
    and that one of `auth_files` names.

    The instance containers share the host network, so the abstract sockets
    include every X server of the host and of the other containers. Only a
    display whose Xauthority file this instance holds belongs to it."""
    owned = {n for path in auth_files if (n := _auth_number(path)) is not None}
    numbers = set()
    for name in listening or ():
        if name.startswith(ABSTRACT_PREFIX) and (m := _SOCKET_RE.fullmatch("X" + name[len(ABSTRACT_PREFIX):])):
            numbers.add(int(m.group(1)))
    return numbers & owned


def display_exists(display: str, auth_files: list[Path] = ()) -> bool:
    listening = _listening_paths()
    return (_is_live(X11_SOCKET_DIR / f"X{display[1:]}", listening)
            or int(display[1:]) in _abstract_numbers(listening, list(auth_files)))


def displays(auth_files: list[Path] = ()) -> list[str]:
    """The X displays that listen on a socket under /tmp/.X11-unix, and the
    ones on an abstract X socket that `auth_files` names, in number order."""
    listening = _listening_paths()
    nums = _abstract_numbers(listening, list(auth_files))
    if X11_SOCKET_DIR.is_dir():
        nums.update(int(m.group(1)) for p in X11_SOCKET_DIR.iterdir()
                    if (m := _SOCKET_RE.fullmatch(p.name)) and _is_live(p, listening))
    return [f":{n}" for n in sorted(nums)]


def x11vnc_bin() -> str | None:
    return shutil.which("x11vnc")


def _first_entry(path: Path) -> list[bytes] | None:
    """The address, number, name and data fields of the first entry of an
    Xauthority file."""
    try:
        data = path.read_bytes()
    except OSError:
        return None
    fields, pos = [], 2
    for _ in range(4):
        if pos + 2 > len(data):
            return None
        size = struct.unpack(">H", data[pos:pos + 2])[0]
        fields.append(data[pos + 2:pos + 2 + size])
        pos += 2 + size
    return fields


def _read_cookie(path: Path) -> bytes | None:
    """The MIT-MAGIC-COOKIE-1 data of the first entry of an Xauthority file."""
    fields = _first_entry(path)
    return fields[3] if fields and fields[2] == COOKIE_NAME and fields[3] else None


def _auth_number(path: Path) -> int | None:
    """The display number the first entry of an Xauthority file names."""
    fields = _first_entry(path)
    return int(fields[1]) if fields and fields[1].isdigit() else None


def _connect(display: str) -> socket.socket | None:
    number = display[1:].encode()
    for address in (b"\0" + ABSTRACT_PREFIX[1:].encode() + number, str(X11_SOCKET_DIR / f"X{display[1:]}")):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(_PROBE_TIMEOUT)
        try:
            sock.connect(address)
            return sock
        except OSError:
            sock.close()
    return None


def _pad(data: bytes) -> bytes:
    return data + b"\0" * (-len(data) % 4)


def x_accepts(display: str, cookie: bytes | None) -> bool:
    """Whether the X server of `display` accepts a client with `cookie`.

    The check sends the X11 connection setup request and reads the status
    byte of the reply: 1 means the server accepted the client."""
    sock = _connect(display)
    if sock is None:
        return False
    name = COOKIE_NAME if cookie else b""
    data = cookie or b""
    request = (b"l\0" + struct.pack("<HHHH", 11, 0, len(name), len(data)) + b"\0\0"
               + _pad(name) + _pad(data))
    try:
        sock.sendall(request)
        return sock.recv(1) == b"\x01"
    except OSError:
        return False
    finally:
        sock.close()


def find_auth(display: str, extra: list[Path] = ()) -> str | None:
    """The Xauthority file x11vnc needs for `display`, None when it needs none.

    scripts/task_display.py guards each task display with a cookie file in
    XAUTH_DIR and does not record which display a file belongs to, so each
    file is tried until the server accepts its cookie. The files in `extra`
    are tried after them, for X servers that other scripts start. A display
    that accepts no cookie and no file returns None as well, and x11vnc then
    reports the refusal by closing the connection."""
    if x_accepts(display, None):
        return None
    paths = sorted(XAUTH_DIR.iterdir()) if XAUTH_DIR.is_dir() else []
    for path in paths + list(extra):
        cookie = _read_cookie(path)
        if cookie and x_accepts(display, cookie):
            return str(path)
    return None


def x11vnc_cmd(display: str, auth: str | None = None) -> list[str]:
    """The x11vnc command that serves one display over stdin and stdout.

    -noshm keeps x11vnc working against an Xvfb in another container, where
    the MIT-SHM segment is not shared."""
    return ([x11vnc_bin() or "x11vnc", "-inetd", "-display", display]
            + (["-auth", auth] if auth else [])
            + ["-nopw", "-noshm", "-q"])


async def _pump_to_ws(reader: asyncio.StreamReader, websocket: WebSocket):
    while data := await reader.read(_CHUNK):
        await websocket.send_bytes(data)


async def _pump_to_vnc(websocket: WebSocket, writer: asyncio.StreamWriter):
    while True:
        msg = await websocket.receive()
        if msg["type"] == "websocket.disconnect":
            return
        data = msg.get("bytes")
        if data is None:
            data = (msg.get("text") or "").encode()
        writer.write(data)
        await writer.drain()


async def relay(websocket: WebSocket, display: str, extra_auth: list[Path] = ()):
    """Serve `display` to `websocket` until either side closes. `extra_auth`
    names the Xauthority files of the host displays this instance owns, as
    displays and find_auth describe."""
    canonical = parse_display(display)
    if canonical is None or not display_exists(canonical, list(extra_auth)):
        await websocket.close(code=1008, reason="no such display")
        return
    if x11vnc_bin() is None:
        await websocket.close(code=1011, reason="x11vnc is not installed")
        return
    auth = await asyncio.to_thread(find_auth, canonical, list(extra_auth))
    parent, child = socket.socketpair()
    try:
        proc = await asyncio.create_subprocess_exec(
            *x11vnc_cmd(canonical, auth), stdin=child.fileno(), stdout=child.fileno(),
            stderr=asyncio.subprocess.DEVNULL)
    except OSError:
        parent.close()
        child.close()
        await websocket.close(code=1011, reason="x11vnc did not start")
        return
    child.close()
    writer = None
    tasks = []
    try:
        reader, writer = await asyncio.open_connection(sock=parent)
        await websocket.accept()
        tasks = [asyncio.create_task(_pump_to_ws(reader, websocket)),
                 asyncio.create_task(_pump_to_vnc(websocket, writer))]
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks:
            t.cancel()
        if proc.returncode is None:
            proc.kill()
        if writer is None:
            parent.close()
        else:
            writer.close()
        if tasks:
            await asyncio.wait(tasks)
        for t in tasks:
            if not t.cancelled():
                t.exception()
        await proc.wait()
        if (websocket.application_state == WebSocketState.CONNECTED
                and websocket.client_state == WebSocketState.CONNECTED):
            try:
                await websocket.close()
            except (RuntimeError, WebSocketDisconnect):
                pass
