"""worker 取消标志：supervisor 写 run.progress，worker 中间件在安全点检查。"""
from __future__ import annotations

import asyncio

from sqlalchemy import select

from SPO.work_model import WorkRun
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


async def is_cancel_requested(thread_id: str) -> bool:
    if not thread_id or not thread_id.startswith("task:"):
        return False
    try:
        async with AsyncSessionLocal() as session:
            run = await session.scalar(select(WorkRun).where(
                WorkRun.thread_id == thread_id,
                WorkRun.status == "running",
            ))
            if run is None:
                return False
            return bool((run.progress or {}).get("cancel_requested"))
    except Exception as exc:  # noqa: BLE001
        logger.warning("查询取消标志失败：%s: %s", type(exc).__name__, exc)
        return False


async def raise_if_cancelled(thread_id: str) -> None:
    """在模型/工具调用边界抛 CancelledError；不打断正在执行的工具。"""
    if await is_cancel_requested(thread_id):
        raise asyncio.CancelledError("worker_cancel_requested")
