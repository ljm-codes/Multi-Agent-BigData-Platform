"""worker 工具步进度：只对 task:<id>:run:<id> 线程更新 run.last_step_at / progress。"""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import select, and_

from SPO.work_model import WorkRun
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


async def touch_run_tool(thread_id: str, tool_name: str) -> None:
    if not thread_id or not thread_id.startswith("task:"):
        return
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                run = await session.scalar(select(WorkRun).where(
                    and_(
                        WorkRun.thread_id == thread_id,
                        WorkRun.status == "running",
                    )
                ))
                if run is None:
                    return
                now = _now()
                run.last_step_at = now
                progress = dict(run.progress or {})
                progress["last_tool"] = str(tool_name or "")[:128]
                progress["step"] = int(progress.get("step") or 0) + 1
                run.progress = progress
    except Exception as exc:  # noqa: BLE001
        logger.warning("更新 run 工具进度失败：%s: %s", type(exc).__name__, exc)
