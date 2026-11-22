"""任务板 WebSocket 注册表（和 ai/ops WS 隔离，避免事件串流）。"""
from __future__ import annotations

import asyncio

from fastapi import WebSocket
from fastapi.encoders import jsonable_encoder

from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)

_task_connections: dict[str, set[WebSocket]] = {}
_task_locks: dict[str, asyncio.Lock] = {}


def _lock_for(user_id: str) -> asyncio.Lock:
    return _task_locks.setdefault(str(user_id), asyncio.Lock())


async def register_task_ws(user_id: str, websocket: WebSocket) -> None:
    async with _lock_for(user_id):
        _task_connections.setdefault(str(user_id), set()).add(websocket)


async def unregister_task_ws(user_id: str, websocket: WebSocket) -> None:
    async with _lock_for(user_id):
        sockets = _task_connections.get(str(user_id))
        if sockets is None:
            return
        sockets.discard(websocket)
        if not sockets:
            _task_connections.pop(str(user_id), None)


async def send_task_event(user_id: str, payload: dict) -> None:
    try:
        encoded = jsonable_encoder(payload)
        async with _lock_for(user_id):
            sockets = list(_task_connections.get(str(user_id), ()))
        for websocket in sockets:
            try:
                await websocket.send_json(encoded)
            except Exception:  # noqa: BLE001
                await unregister_task_ws(user_id, websocket)
    except Exception as exc:  # noqa: BLE001
        logger.warning("推送任务事件失败：%s: %s", type(exc).__name__, exc)
