"""work schema 读写层：workspace / task / turn。

对外仍以 project_id 作为 workspace_id 的别名，方便旧调用方迁移；
新代码应逐步改用 workspace_id/task_id。
"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import and_, or_, select
from sqlalchemy.exc import IntegrityError

from SPO.work_model import WorkTask, WorkTurn, WorkWorkspace
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting
from load_config.config import config

logger = LogSetting.create(__name__)


def architecture_enabled() -> bool:
    """新 supervisor 总开关；Phase 1 只做全局默认，workspace.settings 覆盖后续再接。"""
    return bool((config.get("task_architecture") or {}).get("enabled", False))


_ops_checker_owner = False


def set_ops_checker_owner(value: bool) -> None:
    """ops 接管 checker 建 task 后，supervisor 的 checker 扫描不再抢跑。"""
    global _ops_checker_owner
    _ops_checker_owner = bool(value)


def ops_checker_owner() -> bool:
    return _ops_checker_owner


_MAX_TITLE = 128
_MAX_SUMMARY = 1500
_MAX_LIMIT = 20

_VERIFY_STATUS = {"unknown", "passed", "failed", "error", "stale"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _clip(value: Any, limit: int) -> str:
    return str(value or "").strip()[:limit]


def _text(value: Any) -> str:
    """TEXT 字段不做长度截断；只去首尾空白。任务目标/验收/约束走这里。"""
    return str(value or "").strip()


def _ws_dict(row: WorkWorkspace) -> dict[str, Any]:
    return {
        "id": row.id,
        "workspace_id": row.workspace_id,
        "admin_id": int(row.admin_id),
        "app_type": row.app_type,
        "project_date": row.project_date,
        "project_name": row.project_name,
        "title": row.title,
        "description": row.description or "",
        "status": row.status,
        "verify_status": row.verify_status,
        "summary": row.summary or "",
        "settings": row.settings or {},
        "created_at": row.created_at,
        "updated_at": row.updated_at,
        "archived_at": row.archived_at,
    }


def _task_dict(row: WorkTask) -> dict[str, Any]:
    return {
        "task_id": row.task_id,
        "workspace_id": row.workspace_id,
        "admin_id": int(row.admin_id),
        "title": row.title,
        "goal": row.goal or "",
        "constraints": row.constraints or "",
        "acceptance": row.acceptance or "",
        "status": row.status,
        "status_reason": row.status_reason or "",
        "headline": row.headline or "",
        "attempt": int(row.attempt or 0),
        "max_attempts": int(row.max_attempts or 3),
        "source": row.source,
        "source_ref": row.source_ref or {},
        "origin_thread_id": row.origin_thread_id,
        "current_run_id": row.current_run_id,
        "legacy": row.legacy or {},
        "created_at": row.created_at,
        "updated_at": row.updated_at,
        "finished_at": row.finished_at,
        "archived_at": row.archived_at,
    }


def project_status_of(workspace_status: str, task_status: str | None) -> str:
    """把 workspace + 最新 task 映射成旧项目列表的 status。"""
    if workspace_status in ("archived", "missing"):
        return workspace_status
    if task_status == "completed":
        return "completed"
    if task_status in ("failed", "cancelled"):
        return "failed"
    return "active"


class WorkRegistry:
    """workspace/task/turn 的异步读写。"""

    @staticmethod
    async def create_workspace_and_task(
            *,
            admin_id: int,
            app_type: str,
            title: str,
            description: str,
            thread_id: str | None = None,
            goal: str | None = None,
            acceptance: str = "",
            constraints: str = "",
            source: str = "human",
            priority: int = 0,
            max_attempts: int = 3,
            source_ref: dict | None = None,
    ) -> dict[str, Any] | None:
        """新项目 + 首个任务（旧 create_project / 新 submit_task 的等价物）。"""
        if app_type not in ("spark", "flink") or not admin_id:
            return None
        workspace_id = str(uuid.uuid4())
        task_id = str(uuid.uuid4())
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                workspace = WorkWorkspace(
                    workspace_id=workspace_id,
                    admin_id=int(admin_id),
                    app_type=app_type,
                    title=_clip(title, _MAX_TITLE) or "未命名项目",
                    description=_text(description),
                    status="active",
                    verify_status="unknown",
                    summary="",
                    settings={},
                    created_at=now,
                    updated_at=now,
                )
                task = WorkTask(
                    task_id=task_id,
                    workspace_id=workspace_id,
                    admin_id=int(admin_id),
                    title=workspace.title,
                    goal=_text(goal if goal is not None else workspace.description),
                    constraints=_text(constraints),
                    acceptance=_text(acceptance),
                    status="active",
                    status_reason="",
                    headline="",
                    attempt=0,
                    max_attempts=max(1, int(max_attempts or 3)),
                    priority=int(priority or 0),
                    pin_next=False,
                    source=source if source in ("human", "checker", "ops") else "human",
                    source_ref=source_ref or {},
                    origin_thread_id=str(thread_id) if thread_id else None,
                    enqueued_at=now,
                    created_at=now,
                    updated_at=now,
                )
                # 无 ORM relationship 时 UoW 不保证父表先插；显式 flush workspace
                session.add(workspace)
                await session.flush()
                session.add(task)
                await session.commit()
                await session.refresh(workspace)
                await session.refresh(task)
                return {"workspace": _ws_dict(workspace), "task": _task_dict(task)}
        except Exception as exc:  # noqa: BLE001
            logger.warning("创建 workspace/task 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def create_task(
            *,
            workspace_id: str,
            admin_id: int,
            title: str,
            goal: str = "",
            source: str = "human",
            source_ref: dict | None = None,
            origin_thread_id: str | None = None,
            status: str = "active",
            acceptance: str = "",
            constraints: str = "",
            priority: int = 0,
            max_attempts: int = 3,
    ) -> dict[str, Any] | None:
        if not workspace_id or not admin_id:
            return None
        try:
            async with AsyncSessionLocal() as session:
                workspace = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if workspace is None:
                    return None
                now = _now()
                task = WorkTask(
                    task_id=str(uuid.uuid4()),
                    workspace_id=workspace_id,
                    admin_id=int(admin_id),
                    title=_clip(title, _MAX_TITLE) or "未命名任务",
                    goal=_text(goal),
                    constraints=_text(constraints),
                    acceptance=_text(acceptance),
                    status=status,
                    status_reason="",
                    headline="",
                    attempt=0,
                    max_attempts=max(1, int(max_attempts or 3)),
                    priority=int(priority or 0),
                    pin_next=False,
                    source=source if source in ("human", "checker", "ops") else "human",
                    source_ref=source_ref or {},
                    origin_thread_id=str(origin_thread_id) if origin_thread_id else None,
                    enqueued_at=now,
                    created_at=now,
                    updated_at=now,
                )
                session.add(task)
                workspace.updated_at = now
                await session.commit()
                await session.refresh(task)
                return _task_dict(task)
        except Exception as exc:  # noqa: BLE001
            logger.warning("创建 task 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def find_turn_task(thread_id: str, human_message_id: str) -> str | None:
        """幂等键：同一条 human message 已经归属过哪个 task。"""
        if not thread_id or not human_message_id:
            return None
        try:
            async with AsyncSessionLocal() as session:
                return await session.scalar(
                    select(WorkTurn.task_id).where(and_(
                        WorkTurn.thread_id == thread_id,
                        WorkTurn.human_message_id == human_message_id,
                    ))
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 turn 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def record_pending_turn(
            *, task_id: str, admin_id: int, thread_id: str,
            human_message_id: str, text: str = "", assigned_by: str = "router",
    ) -> str | None:
        """写一条待消费 turn（inbox）；已存在则返回原 task_id。"""
        if not task_id or not admin_id or not thread_id or not human_message_id:
            return None
        assigned = assigned_by if assigned_by in ("router", "focus", "human") else "router"
        try:
            async with AsyncSessionLocal() as session:
                existing = await session.scalar(select(WorkTurn).where(and_(
                    WorkTurn.thread_id == thread_id,
                    WorkTurn.human_message_id == human_message_id,
                )))
                if existing is not None:
                    return existing.task_id
                session.add(WorkTurn(
                    admin_id=int(admin_id),
                    thread_id=thread_id,
                    human_message_id=human_message_id,
                    task_id=task_id,
                    assigned_by=assigned,
                    meta={"text": str(text or "")[:4000]},
                    consumed_at=None,
                    created_at=_now(),
                ))
                await session.commit()
                return task_id
        except IntegrityError:
            return await WorkRegistry.find_turn_task(thread_id, human_message_id)
        except Exception as exc:  # noqa: BLE001
            logger.warning("写待消费 turn 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def get_workspace(workspace_id: str, admin_id: int) -> dict[str, Any] | None:
        if not workspace_id or not admin_id:
            return None
        try:
            async with AsyncSessionLocal() as session:
                row = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                return _ws_dict(row) if row is not None else None
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 workspace 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def get_latest_task(workspace_id: str, admin_id: int | None = None) -> dict[str, Any] | None:
        if not workspace_id:
            return None
        try:
            async with AsyncSessionLocal() as session:
                stmt = select(WorkTask).where(WorkTask.workspace_id == workspace_id)
                if admin_id:
                    stmt = stmt.where(WorkTask.admin_id == int(admin_id))
                row = await session.scalar(
                    stmt.order_by(WorkTask.updated_at.desc(), WorkTask.id.desc()).limit(1)
                )
                return _task_dict(row) if row is not None else None
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询最新 task 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def list_workspaces(
            admin_id: int, *, keyword: str = "", limit: int = 20,
    ) -> list[dict[str, Any]]:
        if not admin_id:
            return []
        size = max(1, min(int(limit or 20), _MAX_LIMIT))
        try:
            async with AsyncSessionLocal() as session:
                stmt = select(WorkWorkspace).where(WorkWorkspace.admin_id == int(admin_id))
                keyword = str(keyword or "").strip()
                if keyword:
                    like = f"%{keyword}%"
                    stmt = stmt.where(or_(
                        WorkWorkspace.title.ilike(like),
                        WorkWorkspace.project_name.ilike(like),
                        WorkWorkspace.description.ilike(like),
                    ))
                stmt = stmt.order_by(WorkWorkspace.updated_at.desc(),
                                     WorkWorkspace.id.desc()).limit(size)
                rows = (await session.scalars(stmt)).all()
                return [_ws_dict(row) for row in rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 workspace 列表失败：%s: %s", type(exc).__name__, exc)
            return []

    @staticmethod
    async def set_coordinates(
            workspace_id: str, *, admin_id: int, app_type: str,
            project_date: str, project_name: str,
    ) -> bool:
        if not workspace_id or not admin_id or app_type not in ("spark", "flink"):
            return False
        try:
            async with AsyncSessionLocal() as session:
                row = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if row is None:
                    return False
                row.app_type = app_type
                row.project_date = str(project_date or "")
                row.project_name = str(project_name or "")
                row.updated_at = _now()
                await session.commit()
                return True
        except IntegrityError:
            logger.warning("workspace 坐标已存在，跳过回填：%s %s/%s/%s",
                           workspace_id, app_type, project_date, project_name)
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("回填 workspace 坐标失败：%s: %s", type(exc).__name__, exc)
            return False

    @staticmethod
    async def update_meta(
            workspace_id: str, *, admin_id: int,
            title: str | None = None,
            description: str | None = None,
            summary: str | None = None,
    ) -> bool:
        if not workspace_id or not admin_id:
            return False
        try:
            async with AsyncSessionLocal() as session:
                row = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if row is None:
                    return False
                if title is not None and title.strip():
                    row.title = _clip(title, _MAX_TITLE)
                if description is not None and description.strip():
                    row.description = _text(description)
                if summary is not None and summary.strip():
                    row.summary = _clip(summary, _MAX_SUMMARY)
                row.updated_at = _now()
                await session.commit()
                return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("更新 workspace 元信息失败：%s: %s", type(exc).__name__, exc)
            return False

    @staticmethod
    async def update_verification(
            workspace_id: str, *, admin_id: int,
            verify_status: str,
            status: str | None = None,
            write_task_status: bool = True,
    ) -> bool:
        """CVA 收尾更新项目验证状态；flag 下只写 workspace，不碰 task.status。"""
        if not workspace_id or not admin_id:
            return False
        try:
            async with AsyncSessionLocal() as session:
                workspace = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if workspace is None:
                    return False
                now = _now()
                if verify_status in _VERIFY_STATUS:
                    workspace.verify_status = verify_status
                if status == "missing":
                    workspace.status = "missing"
                elif status == "archived":
                    workspace.status = "archived"
                    workspace.archived_at = now
                elif status in ("active", "completed", "failed"):
                    workspace.status = "active"
                    workspace.archived_at = None

                task = None
                if write_task_status:
                    task = await session.scalar(
                        select(WorkTask)
                        .where(WorkTask.workspace_id == workspace_id)
                        .order_by(WorkTask.updated_at.desc(), WorkTask.id.desc())
                        .limit(1)
                    )
                if task is not None:
                    if status in ("completed", "failed"):
                        task.status = status
                        task.finished_at = now
                        task.updated_at = now
                    elif status == "active":
                        task.status = "active"
                        task.finished_at = None
                        task.updated_at = now
                    elif status == "missing":
                        task.status = "blocked"
                        task.status_reason = "workspace_missing"
                        task.updated_at = now
                workspace.updated_at = now
                await session.commit()
                return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("更新 workspace 验证状态失败：%s: %s", type(exc).__name__, exc)
            return False

    @staticmethod
    async def append_turn(
            workspace_id: str, *, admin_id: int,
            thread_id: str, start_message_id: str,
            create_task_if_missing: bool = True,
    ) -> bool:
        """旧对话区间起点 → work.turn；flag 下不再自动建 task。"""
        if not workspace_id or not thread_id or not start_message_id or not admin_id:
            return False
        try:
            async with AsyncSessionLocal() as session:
                stmt = select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == workspace_id
                )
                if admin_id:
                    stmt = stmt.where(WorkWorkspace.admin_id == int(admin_id))
                workspace = await session.scalar(stmt)
                if workspace is None:
                    return False
                admin_id = int(admin_id or workspace.admin_id)
                task = await session.scalar(
                    select(WorkTask).where(WorkTask.workspace_id == workspace_id)
                    .order_by(WorkTask.updated_at.desc(), WorkTask.id.desc()).limit(1)
                )
                now = _now()
                if task is None:
                    if not create_task_if_missing:
                        return False
                    task = WorkTask(
                        task_id=str(uuid.uuid4()), workspace_id=workspace_id,
                        admin_id=int(admin_id), title=workspace.title,
                        goal=workspace.description, constraints="", acceptance="",
                        status="active", status_reason="", headline="",
                        attempt=0, max_attempts=3, priority=0, pin_next=False,
                        source="human", source_ref={},
                        origin_thread_id=str(thread_id),
                        enqueued_at=now, created_at=now, updated_at=now,
                    )
                    session.add(task)
                    await session.flush()
                turn = await session.scalar(select(WorkTurn).where(and_(
                    WorkTurn.thread_id == thread_id,
                    WorkTurn.human_message_id == start_message_id,
                )))
                if turn is None:
                    session.add(WorkTurn(
                        admin_id=int(admin_id), thread_id=thread_id,
                        human_message_id=start_message_id, task_id=task.task_id,
                        assigned_by="human", meta={}, consumed_at=now,
                        created_at=now,
                    ))
                else:
                    turn.consumed_at = now
                workspace.updated_at = now
                await session.commit()
                return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("记录 workspace 对话区间失败：%s: %s", type(exc).__name__, exc)
            return False

    @staticmethod
    async def finalize_turn(
            *, workspace_id: str, admin_id: int, thread_id: str,
            start_message_id: str, end_message_id: str | None,
            summary: str = "", status: str | None = None,
            verify_status: str | None = None,
            write_task_status: bool = True,
            create_task_if_missing: bool = True,
    ) -> bool:
        """一轮收尾：flag 下只写 workspace 摘要/验证 + turn 终点，不写 task.status。"""
        if not workspace_id or not admin_id:
            return False
        try:
            async with AsyncSessionLocal() as session:
                workspace = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if workspace is None:
                    return False
                now = _now()
                if summary.strip():
                    workspace.summary = _clip(summary, _MAX_SUMMARY)
                if verify_status in _VERIFY_STATUS:
                    workspace.verify_status = verify_status
                task = await session.scalar(
                    select(WorkTask).where(WorkTask.workspace_id == workspace_id)
                    .order_by(WorkTask.updated_at.desc(), WorkTask.id.desc()).limit(1)
                )
                if task is not None and write_task_status:
                    if status in ("completed", "failed"):
                        task.status = status
                        task.finished_at = now
                    elif status == "cancelled":
                        task.status = "cancelled"
                        task.finished_at = now
                    elif status == "active":
                        task.status = "active"
                        task.finished_at = None
                    task.updated_at = now
                if thread_id and start_message_id:
                    turn = await session.scalar(select(WorkTurn).where(and_(
                        WorkTurn.thread_id == thread_id,
                        WorkTurn.human_message_id == start_message_id,
                    )))
                    if turn is None and create_task_if_missing:
                        if task is None:
                            task = WorkTask(
                                task_id=str(uuid.uuid4()), workspace_id=workspace_id,
                                admin_id=int(admin_id), title=workspace.title,
                                goal=workspace.description, constraints="", acceptance="",
                                status="active", status_reason="", headline="",
                                attempt=0, max_attempts=3, priority=0, pin_next=False,
                                source="human", source_ref={},
                                origin_thread_id=str(thread_id),
                                enqueued_at=now, created_at=now, updated_at=now,
                            )
                            session.add(task)
                            await session.flush()
                        turn = WorkTurn(
                            admin_id=int(admin_id), thread_id=thread_id,
                            human_message_id=start_message_id, task_id=task.task_id,
                            assigned_by="human", meta={}, consumed_at=now,
                            created_at=now,
                        )
                        session.add(turn)
                    if turn is not None:
                        turn.meta = {**(turn.meta or {}),
                                     **({"end_message_id": end_message_id} if end_message_id else {})}
                        turn.consumed_at = now
                workspace.updated_at = now
                await session.commit()
                return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("workspace 收尾落库失败：%s: %s", type(exc).__name__, exc)
            return False

    @staticmethod
    async def mark_missing(
            workspace_id: str, admin_id: int, *, write_task_status: bool = True,
    ) -> None:
        try:
            async with AsyncSessionLocal() as session:
                workspace = await session.scalar(select(WorkWorkspace).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if workspace is None:
                    return
                now = _now()
                workspace.status = "missing"
                workspace.updated_at = now
                task = None
                if write_task_status:
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.workspace_id == workspace_id)
                        .order_by(WorkTask.updated_at.desc(), WorkTask.id.desc()).limit(1)
                    )
                if task is not None:
                    task.status = "blocked"
                    task.status_reason = "workspace_missing"
                    task.updated_at = now
                await session.commit()
        except Exception as exc:  # noqa: BLE001
            logger.warning("标记 workspace 缺失失败：%s: %s", type(exc).__name__, exc)

    @staticmethod
    async def turn_bounds(task_id: str) -> tuple[str, str]:
        """返回任务首条 turn 的 start 与末条 turn 的 end；不回退到 legacy。"""
        if not task_id:
            return "", ""
        try:
            async with AsyncSessionLocal() as session:
                rows = (await session.scalars(
                    select(WorkTurn).where(WorkTurn.task_id == task_id)
                    .order_by(WorkTurn.created_at.asc(), WorkTurn.id.asc())
                )).all()
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 turn 区间失败：%s: %s", type(exc).__name__, exc)
            return "", ""
        if not rows:
            return "", ""
        start = rows[0].human_message_id or ""
        end = str((rows[-1].meta or {}).get("end_message_id") or "")
        return start, end

    @staticmethod
    async def conversations(workspace_id: str, admin_id: int) -> list[dict[str, Any]]:
        if not workspace_id or not admin_id:
            return []
        try:
            async with AsyncSessionLocal() as session:
                owned = await session.scalar(select(WorkWorkspace.id).where(and_(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                )))
                if owned is None:
                    return []
                task_ids = [r for r in (await session.scalars(
                    select(WorkTask.task_id).where(WorkTask.workspace_id == workspace_id)
                )).all()]
                if not task_ids:
                    return []
                rows = (await session.scalars(
                    select(WorkTurn).where(WorkTurn.task_id.in_(task_ids))
                    .order_by(WorkTurn.created_at.asc(), WorkTurn.id.asc())
                )).all()
                return [{
                    "thread_id": row.thread_id,
                    "start_message_id": row.human_message_id,
                    "end_message_id": (row.meta or {}).get("end_message_id"),
                    "created_at": row.created_at.isoformat() if row.created_at else None,
                } for row in rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 workspace 对话区间失败：%s: %s", type(exc).__name__, exc)
            return []

    @staticmethod
    async def handle_thread_delete(thread_id: str, admin_id: int) -> dict[str, Any]:
        """删 router 会话不删 task/turn；只返回仍属于该用户的 workspace。"""
        if not thread_id or not admin_id:
            return {"archived": [], "kept": [], "segments": 0}
        try:
            async with AsyncSessionLocal() as session:
                task_ids = [r for r in (await session.scalars(
                    select(WorkTurn.task_id).where(WorkTurn.thread_id == thread_id)
                )).all()]
                segments = len(task_ids)
                workspace_ids = set()
                if task_ids:
                    workspace_ids.update((await session.scalars(
                        select(WorkTask.workspace_id).where(and_(
                            WorkTask.task_id.in_(task_ids),
                            WorkTask.admin_id == int(admin_id),
                        ))
                    )).all())
                else:
                    workspace_ids.update((await session.scalars(
                        select(WorkTask.workspace_id).where(and_(
                            WorkTask.origin_thread_id == thread_id,
                            WorkTask.admin_id == int(admin_id),
                        ))
                    )).all())
                return {"archived": [], "kept": sorted(workspace_ids), "segments": segments}
        except Exception as exc:  # noqa: BLE001
            logger.warning("删除会话时处理 workspace 失败：%s: %s", type(exc).__name__, exc)
            return {"archived": [], "kept": [], "segments": 0,
                    "error": f"{type(exc).__name__}: {exc}"}


work_registry = WorkRegistry()
