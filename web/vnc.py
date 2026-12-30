import asyncio
from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse
from starlette.websockets import WebSocket

import core.vnc as vnc
from web.pages import _template
from web.sandbox import origin_is_opaque
from web.state import active_config, host_is_disabled, multi_apply_host, multi_reset

router = APIRouter()


def _state_auth_files() -> list[Path]:
    state_dir = active_config().get("_state_dir")
    return sorted(Path(state_dir).parent.glob("*/xauth")) if state_dir else []


@router.get("/vnc", response_class=HTMLResponse)
def vnc_page():
    return _template("vnc.html")


@router.get("/api/vnc/displays")
async def api_vnc_displays():
    shown = await asyncio.to_thread(vnc.viewable_displays, _state_auth_files())
    return {"displays": shown, "x11vnc": vnc.x11vnc_bin() is not None}


@router.websocket("/ws/vnc/{display}")
async def ws_vnc(websocket: WebSocket, display: str):
    if origin_is_opaque(websocket.headers.get("origin", "")):
        await websocket.close(code=1008, reason="opaque origin")
        return
    if host_is_disabled(websocket.headers.get("host")):
        await websocket.close(code=1011, reason="instance disabled")
        return
    tokens = multi_apply_host(websocket.headers.get("host"))
    try:
        extra_auth = _state_auth_files()
    finally:
        multi_reset(tokens)
    await vnc.relay(websocket, display, extra_auth)
