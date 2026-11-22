"""worker 提交幂等：operation_key 状态存 run.progress。"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select

from SPO.work_model import WorkRun
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _jsonable(value: Any) -> Any:
    try:
        return json.loads(json.dumps(value, ensure_ascii=False, default=str))
    except Exception:  # noqa: BLE001
        return str(value)


async def get_submit_state(
        run_id: str, operation_key: str,
) -> dict[str, Any] | None:
    if not run_id or not operation_key:
        return None
    try:
        async with AsyncSessionLocal() as session:
            run = await session.scalar(select(WorkRun).where(
                WorkRun.run_id == run_id))
            if run is None:
                return None
            progress = dict(run.progress or {})
            if progress.get("submit_operation_key") != operation_key:
                return None
            return {
                "state": progress.get("submit_state") or "",
                "result": progress.get("submit_result"),
                "updated_at": progress.get("submit_updated_at"),
            }
    except Exception as exc:  # noqa: BLE001
        logger.warning("读取提交状态失败：%s: %s", type(exc).__name__, exc)
        return None


async def mark_submit_started(run_id: str, operation_key: str) -> None:
    await _update_progress(run_id, operation_key, {
        "submit_state": "started",
        "submit_started_at": _now(),
        "submit_result": None,
    })


async def mark_submit_result(
        run_id: str, operation_key: str, result: Any,
) -> None:
    await _update_progress(run_id, operation_key, {
        "submit_state": "done",
        "submit_result": _jsonable(result),
        "submit_updated_at": _now(),
    })


async def mark_submit_failed(
        run_id: str, operation_key: str, error: Any,
) -> None:
    await _update_progress(run_id, operation_key, {
        "submit_state": "failed",
        "submit_result": _jsonable(error),
        "submit_updated_at": _now(),
    })


async def _update_progress(
        run_id: str, operation_key: str, values: dict[str, Any],
) -> None:
    if not run_id or not operation_key:
        return
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                run = await session.scalar(select(WorkRun).where(
                    WorkRun.run_id == run_id))
                if run is None:
                    return
                progress = dict(run.progress or {})
                progress.update({
                    "submit_operation_key": operation_key,
                    **values,
                })
                run.progress = progress
    except Exception as exc:  # noqa: BLE001
        logger.warning("写提交状态失败：%s: %s", type(exc).__name__, exc)
