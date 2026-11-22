"""work.submit 提交记录：CVA run-submit 与 submit-only 共用。

只负责落审计记录，不改 task/run 状态；写失败只记日志，不影响提交结果。
"""
from __future__ import annotations

import json
import uuid
from typing import Any

from sqlalchemy import select

from SPO.work_model import WorkGate, WorkRun, WorkSubmit
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)

_SUBMIT_MODES = {
    "run",
    "standalone_unverified",
    "standalone_unreviewed",
    "standalone_reviewed",
}


def _jsonable(value: Any) -> dict:
    try:
        data = json.loads(json.dumps(value, ensure_ascii=False, default=str))
    except Exception:  # noqa: BLE001
        return {"raw": str(value)}
    return data if isinstance(data, dict) else {"value": data}


def _admin_id(value: Any) -> int | None:
    try:
        admin_id = int(value or 0)
    except (TypeError, ValueError):
        return None
    return admin_id or None


async def record_submit(
        *,
        task_id: str,
        workspace_id: str,
        app_type: str,
        app_name: str,
        admin_id: int | None = None,
        submit_mode: str = "",
        run_id: str | None = None,
        operation_key: str | None = None,
        command: str = "",
        verified: bool = False,
        warned: bool = False,
        gate_id: str | None = None,
        submitted_by: int | None = None,
        result: Any = None,
) -> str | None:
    """写一条提交记录；同 operation_key 已存在时直接返回已有 submit_id。"""
    task_id = str(task_id or "")
    workspace_id = str(workspace_id or "")
    app_type = str(app_type or "").lower()
    owner_id = _admin_id(admin_id)
    if (not task_id or not workspace_id or not owner_id
            or app_type not in ("spark", "flink")
            or submit_mode not in _SUBMIT_MODES):
        return None
    op_key = str(operation_key or "").strip() or None
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                if op_key:
                    existing = await session.scalar(select(WorkSubmit).where(
                        WorkSubmit.operation_key == op_key))
                    if existing is not None:
                        return existing.submit_id
                if not gate_id and run_id:
                    run = await session.scalar(select(WorkRun).where(
                        WorkRun.run_id == run_id))
                    gate_id = run.gate_id if run is not None else None
                if not submitted_by and gate_id:
                    gate = await session.scalar(select(WorkGate).where(
                        WorkGate.gate_id == gate_id))
                    submitted_by = gate.answered_by if gate is not None else None
                row = WorkSubmit(
                    submit_id=str(uuid.uuid4()),
                    task_id=task_id,
                    workspace_id=workspace_id,
                    run_id=str(run_id or "") or None,
                    admin_id=owner_id,
                    app_type=app_type,
                    app_name=str(app_name or "")[:255],
                    submit_mode=submit_mode,
                    operation_key=op_key,
                    command=str(command or ""),
                    verified=bool(verified),
                    warned=bool(warned),
                    gate_id=str(gate_id or "") or None,
                    submitted_by=_admin_id(submitted_by) or owner_id,
                    result=_jsonable(result),
                )
                session.add(row)
                await session.flush()
                return row.submit_id
    except Exception as exc:  # noqa: BLE001
        logger.warning("写提交记录失败：%s: %s", type(exc).__name__, exc)
        return None
