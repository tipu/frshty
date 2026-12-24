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
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from starlette.websockets import WebSocket, WebSocketDisconnect, WebSocketState

X11_SOCKET_DIR = Path("/tmp/.X11-unix")
ABSTRACT_PREFIX = "@/tmp/.X11-unix/X"
XAUTH_DIR = Path("/tmp/frshty-xauth")
PROC_NET_UNIX = "/proc/net/unix"
PROC_DIR = Path("/proc")
_SO_ACCEPTCON = 0x10000
_HEX_RE = re.compile(rb"[0-9A-Fa-f]{1,16}")
COOKIE_NAME = b"MIT-MAGIC-COOKIE-1"
_PROBE_TIMEOUT = 15
_DISPLAY_RE = re.compile(r":?([0-9]{1,5})")
_SOCKET_RE = re.compile(r"X([0-9]{1,5})")
_CHUNK = 64 * 1024
_QUERY_TREE = 15
_GET_WINDOW_ATTRIBUTES = 3
_GET_GEOMETRY = 14
_INPUT_OUTPUT = 1
_PROBE_WORKERS = 8
_MAP_VIEWABLE = 2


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


def _recv_exact(sock: socket.socket, size: int) -> bytes:
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("the X server closed the connection")
        data += chunk
    return data


def _open_x(display: str, cookie: bytes | None) -> tuple[socket.socket, bytes] | None:
    """A connection to the X server of `display` that accepted a client with
    `cookie`, and the body of its setup reply, or None when it refused.
    TimeoutError when the server does not answer.

    The connection sends the X11 connection setup request and reads the
    reply: status 1 means the server accepted the client."""
    sock = _connect(display)
    if sock is None:
        return None
    name = COOKIE_NAME if cookie else b""
    data = cookie or b""
    request = (b"l\0" + struct.pack("<HHHH", 11, 0, len(name), len(data)) + b"\0\0"
               + _pad(name) + _pad(data))
    try:
        sock.sendall(request)
        head = _recv_exact(sock, 8)
        if head[0] == 1:
            return sock, _recv_exact(sock, struct.unpack("<H", head[6:8])[0] * 4)
    except TimeoutError:
        sock.close()
        raise
    except OSError:
        pass
    sock.close()
    return None


def x_accepts(display: str, cookie: bytes | None) -> bool:
    """Whether the X server of `display` accepts a client with `cookie`."""
    try:
        opened = _open_x(display, cookie)
    except TimeoutError:
        return False
    if opened is None:
        return False
    opened[0].close()
    return True


def _reply(sock: socket.socket) -> bytes | None:
    """The next reply on `sock`, None when the server sent an error."""
    data = _recv_exact(sock, 32)
    if data[0] != 1:
        return None
    return data + _recv_exact(sock, struct.unpack("<I", data[4:8])[0] * 4)


def has_viewable_window(display: str, cookie: bytes | None) -> bool:
    """Whether a child of the root window of `display` is a viewable
    InputOutput window that lies at least in part on the screen.

    An X server whose root window has no such child shows only an empty
    screen. The check sends QueryTree for the root window, then
    GetWindowAttributes and GetGeometry for each child."""
    try:
        opened = _open_x(display, cookie)
    except TimeoutError:
        return False
    if opened is None:
        return False
    sock, setup = opened
    try:
        vendor_len = struct.unpack_from("<H", setup, 16)[0]
        screen = 32 + len(_pad(b"\0" * vendor_len)) + 8 * setup[21]
        root = struct.unpack_from("<I", setup, screen)[0]
        width, height = struct.unpack_from("<HH", setup, screen + 20)
        sock.sendall(struct.pack("<BBHI", _QUERY_TREE, 0, 2, root))
        tree = _reply(sock)
        if tree is None:
            return False
        children = struct.unpack_from(f"<{struct.unpack_from('<H', tree, 16)[0]}I", tree, 32)
        sock.sendall(b"".join(struct.pack("<BBHI", _GET_WINDOW_ATTRIBUTES, 0, 2, w)
                              + struct.pack("<BBHI", _GET_GEOMETRY, 0, 2, w) for w in children))
        for _ in children:
            attributes, geometry = _reply(sock), _reply(sock)
            if attributes is None or geometry is None:
                continue
            if attributes[26] != _MAP_VIEWABLE or struct.unpack_from("<H", attributes, 12)[0] != _INPUT_OUTPUT:
                continue
            x, y, w, h, border = struct.unpack_from("<hhHHH", geometry, 12)
            if x + w + 2 * border > 0 and y + h + 2 * border > 0 and x < width and y < height:
                return True
        return False
    except (OSError, struct.error, IndexError):
        return False
    finally:
        sock.close()


def _accepted_auth(display: str, extra: list[Path]) -> tuple[str | None, bytes | None] | None:
    """The Xauthority file and cookie the X server of `display` accepts,
    (None, None) when it accepts a client without a cookie, and None when it
    accepts none of them or does not answer."""
    try:
        paths = sorted(XAUTH_DIR.iterdir())
    except OSError:
        paths = []
    try:
        opened = _open_x(display, None)
        if opened is not None:
            opened[0].close()
            return None, None
        for path in paths + list(extra):
            cookie = _read_cookie(path)
            if cookie and (opened := _open_x(display, cookie)) is not None:
                opened[0].close()
                return str(path), cookie
    except TimeoutError:
        pass
    return None


def find_auth(display: str, extra: list[Path] = ()) -> str | None:
    """The Xauthority file x11vnc needs for `display`, None when it needs none.

    scripts/task_display.py guards each task display with a cookie file in
    XAUTH_DIR and does not record which display a file belongs to, so each
    file is tried until the server accepts its cookie. The files in `extra`
    are tried after them, for X servers that other scripts start. A display
    that accepts no cookie and no file returns None as well, and x11vnc then
    reports the refusal by closing the connection."""
    accepted = _accepted_auth(display, list(extra))
    return accepted[0] if accepted else None


def _task_display_numbers() -> set[int] | None:
    """The display numbers that the watchers of scripts/task_display.py
    listen on, None when /proc/net/unix cannot be read.

    A watcher is the process that still runs task_display.py. A connect to
    a watcher starts an Xvfb, so the check matches the socket inodes the
    watcher holds against /proc/net/unix and opens no connection. The
    watcher relays to that Xvfb, which has a display number of its own and
    is listed under that number."""
    inodes = set()
    for proc in (PROC_DIR.iterdir() if PROC_DIR.is_dir() else []):
        if not proc.name.isdigit():
            continue
        try:
            argv = (proc / "cmdline").read_bytes().split(b"\0")
            fds = list((proc / "fd").iterdir())
        except OSError:
            continue
        if not any(os.path.basename(os.fsdecode(arg)) == "task_display.py" for arg in argv):
            continue
        for fd in fds:
            try:
                link = os.readlink(fd)
            except OSError:
                continue
            if link.startswith("socket:[") and link.endswith("]"):
                inodes.add(link[8:-1])
    try:
        lines = Path(PROC_NET_UNIX).read_bytes().split(b"\n")[1:]
    except OSError:
        return None
    numbers = set()
    for line in lines:
        fields = line.split(None, 7)
        if len(fields) != 8 or os.fsdecode(fields[6]) not in inodes:
            continue
        name = os.fsdecode(fields[7])
        for prefix in (ABSTRACT_PREFIX, f"{X11_SOCKET_DIR}/X"):
            if name.startswith(prefix) and (m := _SOCKET_RE.fullmatch("X" + name[len(prefix):])):
                numbers.add(int(m.group(1)))
    return numbers


def x11vnc_greets(display: str, auth: str | None) -> bool:
    """Whether x11vnc opens `display` with `auth` and sends the RFB greeting.

    x11vnc reads the Xauthority file through Xlib, which matches the host
    name and the display number of each entry, so a cookie the X server
    accepts can still fail in x11vnc."""
    if x11vnc_bin() is None:
        return False
    parent, child = socket.socketpair()
    try:
        proc = subprocess.Popen(x11vnc_cmd(display, auth), stdin=child.fileno(), stdout=child.fileno(),
                                stderr=subprocess.DEVNULL)
    except OSError:
        parent.close()
        child.close()
        return False
    child.close()
    parent.settimeout(_PROBE_TIMEOUT)
    try:
        return _recv_exact(parent, 4) == b"RFB "
    except OSError:
        return False
    finally:
        parent.close()
        proc.kill()
        proc.wait()


def _can_show(display: str, auth_files: list[Path]) -> bool:
    accepted = _accepted_auth(display, auth_files)
    return (accepted is not None and has_viewable_window(display, accepted[1])
            and x11vnc_greets(display, accepted[0]))


def viewable_displays(auth_files: list[Path] = ()) -> list[str]:
    """The displays of `displays` that the /vnc page can show: the X server
    accepts a cookie that /vnc holds, or no cookie, it shows a window, and
    x11vnc opens it. A task watcher is left out, because its Xvfb is listed
    under its own number and a connect to the watcher starts an Xvfb that
    shows nothing. The list is empty when the watchers cannot be found. The
    displays are read before the watchers, so a task that starts between
    the two reads is not a candidate."""
    found = displays(auth_files)
    watchers = _task_display_numbers()
    if watchers is None:
        return []
    candidates = [d for d in found if int(d[1:]) not in watchers]
    if not candidates:
        return []
    with ThreadPoolExecutor(max_workers=_PROBE_WORKERS) as pool:
        shown = list(pool.map(lambda d: _can_show(d, list(auth_files)), candidates))
    return [d for d, ok in zip(candidates, shown) if ok]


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
