"""checker → workspace 解析、提案/分配、检查项回写。"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from sqlalchemy import and_, select, update

from SPO.postgresql_model import AppFileIndex, CheckLog
from SPO.work_model import WorkGate, WorkSubmit, WorkTask, WorkWorkspace
from Tasks.work_notice import add_notice
from Tasks.work_registry import ops_checker_owner
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting
from load_config.config import config

logger = LogSetting.create(__name__)
connect_to_cluster = bool(config.get("app", {}).get("connect_to_cluster"))

_CHECK_DONE = "DONE"
_CHECK_ESCALATED = "ESCALATED"


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _cfg(name: str, default: Any) -> Any:
    return (config.get("task_architecture") or {}).get(name, default)


def _yarn_app_name(app_id: str) -> str:
    manager = str(((config.get("hadoop") or {}).get("yarn") or {}).get("manager") or "")
    if not manager:
        return ""
    base = manager.rstrip("/")
    if "://" not in base:
        base = f"http://{base}"
    try:
        resp = requests.get(f"{base}/ws/v1/cluster/apps/{app_id}", timeout=10)
        resp.raise_for_status()
        return str((((resp.json() or {}).get("app") or {}).get("name")) or "")
    except Exception as exc:  # noqa: BLE001
        logger.warning("查询 app_name 失败 %s: %s: %s",
                       app_id, type(exc).__name__, exc)
        return ""


async def resolve_workspace(check: CheckLog) -> tuple[WorkWorkspace | None, str]:
    """app_id → YARN app_name → code.app_file_idx → workspace。"""
    app_name = await asyncio.to_thread(_yarn_app_name, check.app_id)
    if not app_name:
        return None, ""
    try:
        async with AsyncSessionLocal() as session:
            idx = await session.scalar(
                select(AppFileIndex).where(and_(
                    AppFileIndex.app_type == str(check.app_type or "").upper(),
                    AppFileIndex.app_name == app_name,
                )).order_by(AppFileIndex.update_time.desc()).limit(1)
            )
            if idx is None or not idx.project_id:
                return None, app_name
            workspace = await session.scalar(select(WorkWorkspace).where(
                WorkWorkspace.workspace_id == idx.project_id))
            if workspace is None or workspace.status != "active":
                return None, app_name
            return workspace, app_name
    except Exception as exc:  # noqa: BLE001
        logger.warning("解析 checker workspace 失败：%s: %s",
                       type(exc).__name__, exc)
        return None, app_name


def _creation_policy(workspace: WorkWorkspace) -> str:
    override = str((workspace.settings or {}).get("creation_policy") or "")
    policy = override or str(_cfg("creation_policy", "ask_first"))
    return policy if policy in ("auto", "ask_first") else "ask_first"


_FALLBACK_SUGGEST = ("按检查证据修复现有项目；先读项目根 README.md / submit.sh "
                     "和源码，再决定方案；不要先新建 Hive 作业。")


async def _source_ref_for(
        session, check: CheckLog, app_name: str, workspace: WorkWorkspace,
        diagnosis: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """把 checker 字段和 ops 的真实 HandoverMsgModel 一次性交给 worker/DAA。"""
    diag = diagnosis or {}
    diag_error = str(diag.get("error_describe") or "").strip()
    diag_suggest = str(diag.get("suggest") or "").strip()
    diag_tasks = [str(item).strip() for item in (diag.get("task_list") or [])
                  if str(item).strip()]
    error_describe = diag_error or check.check_describe or check.error_type or ""
    ref: dict[str, Any] = {
        "checker_log_id": check.id,
        "app_id": check.app_id,
        "app_name": app_name,
        "check_type": check.check_type,
        "error_type": check.error_type,
        "check_describe": check.check_describe or "",
        "check_data": check.check_data or {},
        "checker_error": check.checker_error or "",
        "repeat_count": int(check.repeat_count or 1),
        "error_describe": error_describe,
        "suggest": diag_suggest or _FALLBACK_SUGGEST,
        "task_list": diag_tasks or [
            f"修复 {check.check_type}: {error_describe}",
            "核对项目源码/提交命令/输出，定位问题文件与方法",
            "修复后重新验证并提交",
        ],
        "project_name": workspace.project_name or "",
        "project_date": workspace.project_date or "",
    }
    if diagnosis is not None:
        ref["ops_diagnosis"] = diagnosis
        ref["ops_decision"] = str(diag.get("decision") or "handover")
    if app_name:
        idx = await session.scalar(
            select(AppFileIndex).where(and_(
                AppFileIndex.app_type == str(check.app_type or "").upper(),
                AppFileIndex.app_name == app_name,
            )).order_by(AppFileIndex.update_time.desc()).limit(1))
        if idx is not None:
            ref["source_type"] = idx.source_type
            ref["source_dir"] = idx.source_dir
            ref["commit_cmd"] = idx.commit_cmd
    return ref


def _task_fields(
        check: CheckLog, app_name: str, workspace: WorkWorkspace,
) -> tuple[str, str, str]:
    title = f"{check.check_type}: {app_name or check.app_id}"[:128]
    goal = (check.check_describe or check.error_type or
            f"处理应用 {check.app_id} 的 {check.check_type} 异常")
    project_name = str(getattr(workspace, "project_name", "") or "")
    project_date = str(getattr(workspace, "project_date", "") or "")
    if project_name:
        goal = (f"{goal}\n现有项目：{project_name}（{project_date or '日期未知'}）。"
                "先读项目根 README.md / submit.sh 和现有代码，再决定数据源；"
                "不要先新建 Hive 作业。")
    acceptance = (f"修复后 {check.check_type} 不再报错；"
                  "修复版提交成功后才算完成")
    return title, str(goal)[:1000], acceptance


async def _create_task_for_check(
        check_id: int, workspace_id: str, *, active: bool, app_name: str,
) -> dict[str, Any] | None:
    """同一事务里建 task + 回填 checker_log；ask_first 同时开 proposal gate。"""
    now = _now()
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                check = await session.scalar(
                    select(CheckLog).where(
                        and_(
                            CheckLog.id == check_id,
                            CheckLog.status == "PENDING",
                            CheckLog.is_solved.is_(False),
                            CheckLog.workspace_id.is_(None),
                        )
                    ).with_for_update(skip_locked=True)
                )
                if check is None:
                    return None
                workspace = await session.scalar(select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == workspace_id))
                if workspace is None or workspace.status != "active":
                    return None
                title, goal, acceptance = _task_fields(check, app_name, workspace)
                status = "active" if active else "proposed"
                task = WorkTask(
                    task_id=str(uuid.uuid4()),
                    workspace_id=workspace.workspace_id,
                    admin_id=int(workspace.admin_id),
                    title=title,
                    goal=goal,
                    constraints="",
                    acceptance=acceptance,
                    status=status,
                    status_reason="",
                    headline="",
                    attempt=0,
                    max_attempts=int(_cfg("max_attempts", 3)),
                    priority=0,
                    pin_next=False,
                    source="checker",
                    source_ref=await _source_ref_for(
                        session, check, app_name, workspace),
                    origin_thread_id=None,
                    enqueued_at=now,
                    created_at=now,
                    updated_at=now,
                )
                session.add(task)
                await session.flush()
                check.workspace_id = workspace.workspace_id
                check.assigned_at = now
                check.assigned_by = None
                if not active:
                    gate_id = str(uuid.uuid4())
                    session.add(WorkGate(
                        gate_id=gate_id,
                        task_id=task.task_id,
                        run_id=None,
                        kind="proposal",
                        question=(f"应用 {app_name or check.app_id} 属于项目 "
                                  f"{workspace.title or workspace.workspace_id}，"
                                  f"是否开始处理 {check.check_type}？"),
                        payload={
                            "checker_log_id": check.id,
                            "app_id": check.app_id,
                            "check_type": check.check_type,
                            "error_type": check.error_type,
                            "check_describe": check.check_describe,
                        },
                        options=["开始", "拒绝"],
                        status="open",
                        priority=0,
                        remind_policy={"intervals_s": _cfg(
                            "reminder_intervals_s", [600, 3600, 14400, 86400])},
                        remind_count=0,
                        next_remind_at=now + timedelta(minutes=10),
                        created_at=now,
                    ))
                    add_notice(
                        session, task_id=task.task_id,
                        admin_id=int(workspace.admin_id), kind="gate",
                        headline=f"checker 提案：{check.check_type}，待确认",
                    )
                else:
                    add_notice(
                        session, task_id=task.task_id,
                        admin_id=int(workspace.admin_id), kind="info",
                        headline=f"checker 任务已入队：{check.check_type}",
                    )
                await session.flush()
                return {"task_id": task.task_id,
                        "workspace_id": workspace.workspace_id,
                        "admin_id": int(workspace.admin_id),
                        "status": status}
    except Exception as exc:  # noqa: BLE001
        logger.warning("建 checker task 失败 check=%s: %s: %s",
                       check_id, type(exc).__name__, exc)
        return None


async def create_task_from_handover(
        *, app_id: str, app_type: str, app_name: str,
        handover: dict[str, Any],
) -> dict[str, Any] | None:
    """ops-Agent 的 HandoverMsgModel -> work.task；不搬源码、不启动旧 dev 线程。"""
    workspace_id = ""
    try:
        async with AsyncSessionLocal() as session:
            first = await session.scalar(
                select(CheckLog).where(and_(
                    CheckLog.app_id == app_id,
                    CheckLog.status == "PENDING",
                    CheckLog.is_solved.is_(False),
                    CheckLog.workspace_id.is_(None),
                )).order_by(CheckLog.check_time.asc(), CheckLog.id.asc()).limit(1)
            )
            if first is None:
                return None
            workspace, resolved_name = await resolve_workspace(first)
            if workspace is None:
                return None
            workspace_id = workspace.workspace_id
            app_name = resolved_name or app_name
    except Exception as exc:  # noqa: BLE001
        logger.warning("ops 转交解析 workspace 失败 app=%s: %s: %s",
                       app_id, type(exc).__name__, exc)
        return None

    now = _now()
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                rows = (await session.scalars(
                    select(CheckLog).where(and_(
                        CheckLog.app_id == app_id,
                        CheckLog.status == "PENDING",
                        CheckLog.is_solved.is_(False),
                        CheckLog.workspace_id.is_(None),
                    )).with_for_update(skip_locked=True)
                    .order_by(CheckLog.check_time.asc(), CheckLog.id.asc())
                )).all()
                if not rows:
                    return None
                workspace = await session.scalar(select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == workspace_id))
                if workspace is None or workspace.status != "active":
                    return None
                primary = rows[0]
                ref = await _source_ref_for(
                    session, primary, app_name, workspace, diagnosis=handover)
                ref["checker_log_ids"] = [int(row.id) for row in rows]
                title, goal, acceptance = _task_fields(primary, app_name, workspace)
                active = _creation_policy(workspace) == "auto"
                status = "active" if active else "proposed"
                task = WorkTask(
                    task_id=str(uuid.uuid4()),
                    workspace_id=workspace.workspace_id,
                    admin_id=int(workspace.admin_id),
                    title=title, goal=goal, constraints="", acceptance=acceptance,
                    status=status, status_reason="", headline="",
                    attempt=0, max_attempts=int(_cfg("max_attempts", 3)),
                    priority=0, pin_next=False, source="checker",
                    source_ref=ref, origin_thread_id=None,
                    enqueued_at=now, created_at=now, updated_at=now,
                )
                session.add(task)
                await session.flush()
                for row in rows:
                    row.workspace_id = workspace.workspace_id
                    row.assigned_at = now
                    row.assigned_by = None
                if not active:
                    session.add(WorkGate(
                        gate_id=str(uuid.uuid4()),
                        task_id=task.task_id, run_id=None,
                        kind="proposal",
                        question=(f"应用 {app_name or app_id} 属于项目 "
                                  f"{workspace.title or workspace.workspace_id}，"
                                  f"是否开始处理 {primary.check_type}？"),
                        payload={
                            "checker_log_id": primary.id,
                            "checker_log_ids": ref["checker_log_ids"],
                            "app_id": app_id,
                            "check_type": primary.check_type,
                            "error_type": primary.error_type,
                            "check_describe": primary.check_describe,
                            "error_describe": ref["error_describe"],
                            "suggest": ref["suggest"],
                            "task_list": ref["task_list"],
                        },
                        options=["开始", "拒绝"],
                        status="open", priority=0,
                        remind_policy={"intervals_s": _cfg(
                            "reminder_intervals_s", [600, 3600, 14400, 86400])},
                        remind_count=0,
                        next_remind_at=now + timedelta(minutes=10),
                        created_at=now,
                    ))
                    add_notice(
                        session, task_id=task.task_id,
                        admin_id=int(workspace.admin_id), kind="gate",
                        headline=f"ops 转交：{primary.check_type}，待确认",
                    )
                else:
                    add_notice(
                        session, task_id=task.task_id,
                        admin_id=int(workspace.admin_id), kind="info",
                        headline=f"ops 转交任务已入队：{primary.check_type}",
                    )
                await session.flush()
                return {"task_id": task.task_id,
                        "workspace_id": workspace.workspace_id,
                        "admin_id": int(workspace.admin_id),
                        "project_name": workspace.project_name or "",
                        "status": status}
    except Exception as exc:  # noqa: BLE001
        logger.warning("ops 转交建 task 失败 app=%s: %s: %s",
                       app_id, type(exc).__name__, exc)
        return None


async def scan_checker_proposals(
        limit: int = 20, *, check_ids: list[int] | None = None,
) -> list[dict[str, Any]]:
    """扫未归属 PENDING；能解析 workspace 就按 creation_policy 建卡。"""
    if ops_checker_owner():
        # checker 行由 operations_main -> app_handover -> create_task_from_handover 负责
        return []
    try:
        async with AsyncSessionLocal() as session:
            stmt = select(CheckLog).where(
                and_(
                    CheckLog.status == "PENDING",
                    CheckLog.is_solved.is_(False),
                    CheckLog.workspace_id.is_(None),
                )
            )
            if check_ids:
                stmt = stmt.where(CheckLog.id.in_(check_ids))
            rows = (await session.scalars(
                stmt.order_by(CheckLog.check_time.asc(), CheckLog.id.asc())
                .limit(limit)
            )).all()
    except Exception as exc:  # noqa: BLE001
        logger.warning("读取 checker pending 失败：%s: %s",
                       type(exc).__name__, exc)
        return []
    created: list[dict[str, Any]] = []
    for check in rows:
        if not connect_to_cluster:
            # 防止出现当配置了不连接集群时，进行频繁进行http集群请求失败的日志噪声
            continue
        workspace, app_name = await resolve_workspace(check)
        if workspace is None:
            continue
        policy = _creation_policy(workspace)
        result = await _create_task_for_check(
            check.id, workspace.workspace_id,
            active=policy == "auto", app_name=app_name)
        if result is not None:
            created.append(result)
    return created


async def assign_check(
        check_id: int, operator_admin_id: int, *,
        workspace_id: str = "", workspace_title: str = "",
        workspace_description: str = "",
) -> dict[str, Any]:
    """人在视图中确认归属：已有 workspace 或新建占位；分配动作即确认，直接 active。"""
    now = _now()
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                check = await session.scalar(
                    select(CheckLog).where(
                        and_(
                            CheckLog.id == check_id,
                            CheckLog.status == "PENDING",
                            CheckLog.is_solved.is_(False),
                            CheckLog.workspace_id.is_(None),
                        )
                    ).with_for_update(skip_locked=True)
                )
                if check is None:
                    return {"ok": False, "reason": "check_not_pending"}
                if workspace_id:
                    workspace = await session.scalar(select(WorkWorkspace).where(
                        WorkWorkspace.workspace_id == workspace_id))
                    if workspace is None:
                        return {"ok": False, "reason": "workspace_not_found"}
                else:
                    app_type = str(check.app_type or "flink").lower()
                    workspace = WorkWorkspace(
                        workspace_id=str(uuid.uuid4()),
                        admin_id=int(operator_admin_id),
                        app_type=app_type if app_type in ("spark", "flink") else "flink",
                        title=str(workspace_title or f"checker {check.app_id}")[:128],
                        description=str(workspace_description or "")[:1000],
                        status="active",
                        verify_status="unknown",
                        summary="",
                        settings={},
                        created_at=now,
                        updated_at=now,
                    )
                    session.add(workspace)
                    await session.flush()
                app_name = await asyncio.to_thread(_yarn_app_name, check.app_id)
                title, goal, acceptance = _task_fields(check, app_name, workspace)
                task = WorkTask(
                    task_id=str(uuid.uuid4()),
                    workspace_id=workspace.workspace_id,
                    admin_id=int(workspace.admin_id),
                    title=title, goal=goal, constraints="", acceptance=acceptance,
                    status="active", status_reason="", headline="",
                    attempt=0, max_attempts=int(_cfg("max_attempts", 3)),
                    priority=0, pin_next=False, source="checker",
                    source_ref=await _source_ref_for(
                        session, check, app_name, workspace),
                    origin_thread_id=None,
                    enqueued_at=now, created_at=now, updated_at=now,
                )
                session.add(task)
                await session.flush()
                check.workspace_id = workspace.workspace_id
                check.assigned_at = now
                check.assigned_by = int(operator_admin_id)
                add_notice(
                    session, task_id=task.task_id,
                    admin_id=int(workspace.admin_id), kind="info",
                    headline=f"checker 任务已分配：{check.check_type}",
                )
                await session.flush()
                result = {"ok": True, "task_id": task.task_id,
                          "workspace_id": workspace.workspace_id,
                          "admin_id": int(workspace.admin_id)}
        from Tasks.work_supervisor import work_supervisor
        work_supervisor.wake()
        return result
    except Exception as exc:  # noqa: BLE001
        logger.warning("分配 checker 失败：%s: %s", type(exc).__name__, exc)
        return {"ok": False, "reason": "assign_failed"}


def _submit_ok(result: Any) -> bool:
    """提交结果是否成功；空结果/error 都不算。"""
    if not isinstance(result, dict) or not result:
        return False
    return str(result.get("type") or "").lower() != "error"


async def _has_successful_submit(session, workspace_id: str) -> bool:
    """该工作区是否已有成功提交记录。"""
    rows = (await session.scalars(
        select(WorkSubmit).where(WorkSubmit.workspace_id == workspace_id)
        .order_by(WorkSubmit.created_at.desc()).limit(20)
    )).all()
    return any(_submit_ok(row.result) for row in rows)


async def mark_checks_done_for_submit(session, workspace_id: str) -> int:
    """提交成功后，把该工作区仍 PENDING 的 checker 标 DONE。"""
    result = await session.execute(
        update(CheckLog).where(and_(
            CheckLog.workspace_id == workspace_id,
            CheckLog.status == "PENDING",
            CheckLog.is_solved.is_(False),
        )).values(
            status=_CHECK_DONE,
            is_solved=True,
            update_time=_now(),
        )
    )
    return int(result.rowcount or 0)


async def write_back_task(session, task: WorkTask) -> None:
    """任务终态回写 checker_log。

    完成不等于已修复：completed 还要该工作区有成功提交，才标 DONE；
    没有提交就保留 PENDING，等 submit 成功后再由 mark_checks_done_for_submit 收口。
    失败/取消仍标 ESCALATED。
    """
    if task.source != "checker":
        return
    ref = task.source_ref or {}
    raw_ids = ref.get("checker_log_ids") or [ref.get("checker_log_id")]
    check_ids = [int(item) for item in raw_ids if item is not None]
    if not check_ids:
        return
    if task.status == "completed":
        if not await _has_successful_submit(session, task.workspace_id):
            return
        done = True
    else:
        done = False
    await session.execute(
        update(CheckLog).where(CheckLog.id.in_(check_ids)).values(
            status=_CHECK_DONE if done else _CHECK_ESCALATED,
            is_solved=done,
            update_time=_now(),
        )
    )


async def pending_checker_groups(limit: int = 50) -> list[dict[str, Any]]:
    """未归属 checker 提醒的分组投影。"""
    try:
        async with AsyncSessionLocal() as session:
            rows = (await session.scalars(
                select(CheckLog).where(
                    and_(
                        CheckLog.status == "PENDING",
                        CheckLog.is_solved.is_(False),
                        CheckLog.workspace_id.is_(None),
                    )
                ).order_by(CheckLog.check_time.asc()).limit(limit)
            )).all()
    except Exception:  # noqa: BLE001
        return []
    grouped: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        key = (row.app_id, row.check_type)
        item = grouped.setdefault(key, {
            "app_id": row.app_id,
            "app_type": row.app_type,
            "check_type": row.check_type,
            "error_type": row.error_type,
            "check_describe": row.check_describe,
            "ids": [],
            "repeat_count": 0,
        })
        item["ids"].append(row.id)
        item["repeat_count"] = max(item["repeat_count"], int(row.repeat_count or 1))
    return list(grouped.values())
