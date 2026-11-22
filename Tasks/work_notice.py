"""work.notice 读写：Supervisor 写，router 尾部中间件/任务板读。"""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any, List

from sqlalchemy import and_, select, update

from SPO.work_model import WorkGate, WorkNotice, WorkTask
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)

_KINDS = {"completed", "failed", "gate", "reminder", "info"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def add_notice(
        session, *, task_id: str, admin_id: int, headline: str,
        kind: str = "info", event_thread_id: str | None = None,
) -> WorkNotice:
    """在调用方事务里 add 一条 notice；不 commit。"""
    notice = WorkNotice(
        notice_id=str(uuid.uuid4()),
        task_id=task_id,
        admin_id=int(admin_id),
        event_thread_id=event_thread_id,
        kind=kind if kind in _KINDS else "info",
        headline=str(headline or "")[:500],
        status="pending",
        created_at=_now(),
    )
    session.add(notice)
    return notice


class NoticeService:
    @staticmethod
    async def list(
            admin_id: int, *, status: str = "pending", limit: int = 20,
    ) -> List[dict[str, Any]]:
        """status=pending 供 router 注入；任务板可用 pending/presented/read/all。"""
        try:
            async with AsyncSessionLocal() as session:
                stmt = select(WorkNotice).where(WorkNotice.admin_id == int(admin_id))
                if status and status != "all":
                    stmt = stmt.where(WorkNotice.status == status)
                rows = (await session.scalars(
                    stmt.order_by(WorkNotice.created_at.desc(), WorkNotice.id.desc())
                    .limit(max(1, min(int(limit or 20), 50)))
                )).all()
                return [{
                    "notice_id": row.notice_id,
                    "task_id": row.task_id,
                    "kind": row.kind,
                    "headline": row.headline,
                    "status": row.status,
                    "event_thread_id": row.event_thread_id,
                    "created_at": row.created_at.isoformat() if row.created_at else None,
                    "presented_at": row.presented_at.isoformat() if row.presented_at else None,
                    "read_at": row.read_at.isoformat() if row.read_at else None,
                } for row in rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 notice 失败：%s: %s", type(exc).__name__, exc)
            return []

    @staticmethod
    async def mark_presented(notice_ids: List[str]) -> int:
        ids = [str(item) for item in (notice_ids or []) if item]
        if not ids:
            return 0
        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(
                    update(WorkNotice)
                    .where(and_(WorkNotice.notice_id.in_(ids),
                                WorkNotice.status == "pending"))
                    .values(status="presented", presented_at=_now())
                )
                await session.commit()
                return int(result.rowcount or 0)
        except Exception as exc:  # noqa: BLE001
            logger.warning("标记 notice presented 失败：%s: %s",
                           type(exc).__name__, exc)
            return 0

    @staticmethod
    async def filter_actionable(notices: List[dict[str, Any]]) -> List[dict[str, Any]]:
        """注入前过滤：去重、已答 gate、已归档/不存在的任务；被丢弃的标 read。"""
        if not notices:
            return []
        keep: List[dict[str, Any]] = []
        seen: set[tuple[str, str, str]] = set()
        dropped: List[str] = []
        for notice in notices:
            key = (str(notice.get("task_id") or ""),
                   str(notice.get("kind") or ""),
                   str(notice.get("headline") or ""))
            if key in seen:
                dropped.append(notice["notice_id"])
                continue
            seen.add(key)
            keep.append(notice)
        task_ids = list({str(item.get("task_id") or "") for item in keep} - {""})
        if not task_ids:
            return keep
        try:
            async with AsyncSessionLocal() as session:
                tasks = (await session.scalars(
                    select(WorkTask).where(WorkTask.task_id.in_(task_ids))
                )).all()
                task_map = {task.task_id: task for task in tasks}
                gates = (await session.scalars(
                    select(WorkGate).where(
                        WorkGate.task_id.in_(task_ids),
                        WorkGate.status == "open",
                    )
                )).all()
                open_tasks = {gate.task_id for gate in gates}
                for notice in keep:
                    task = task_map.get(str(notice.get("task_id") or ""))
                    if task is None or task.archived_at is not None:
                        dropped.append(notice["notice_id"])
                        continue
                    if (notice.get("kind") in ("gate", "reminder")
                            and task.task_id not in open_tasks):
                        dropped.append(notice["notice_id"])
                if dropped:
                    await session.execute(
                        update(WorkNotice)
                        .where(WorkNotice.notice_id.in_(dropped))
                        .values(status="read", read_at=_now())
                    )
                    await session.commit()
        except Exception as exc:  # noqa: BLE001
            logger.warning("过滤 notice 失败：%s: %s", type(exc).__name__, exc)
            return keep
        drop_set = set(dropped)
        return [item for item in keep if item["notice_id"] not in drop_set]

    @staticmethod
    async def resolve_gate_notices(task_id: str) -> int:
        """gate 已答复/任务已终态：把该任务残留的 gate notice 全部标 read。"""
        if not task_id:
            return 0
        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(
                    update(WorkNotice)
                    .where(and_(WorkNotice.task_id == str(task_id),
                                WorkNotice.kind == "gate",
                                WorkNotice.status.in_(("pending", "presented"))))
                    .values(status="read", read_at=_now())
                )
                await session.commit()
                return int(result.rowcount or 0)
        except Exception as exc:  # noqa: BLE001
            logger.warning("收口 gate notice 失败：%s: %s", type(exc).__name__, exc)
            return 0

    @staticmethod
    async def mark_read(notice_id: str, admin_id: int) -> bool:
        try:
            async with AsyncSessionLocal() as session:
                result = await session.execute(
                    update(WorkNotice)
                    .where(and_(WorkNotice.notice_id == notice_id,
                                WorkNotice.admin_id == int(admin_id)))
                    .values(status="read", read_at=_now())
                )
                await session.commit()
                return bool(result.rowcount)
        except Exception as exc:  # noqa: BLE001
            logger.warning("标记 notice 已读失败：%s: %s", type(exc).__name__, exc)
            return False


notice_service = NoticeService()
