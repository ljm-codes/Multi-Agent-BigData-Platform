"""submit-only 动作：复用 CVA 的打包/提交函数，不经过任何模型。"""
from __future__ import annotations

import asyncio
import shlex
from datetime import datetime, timedelta, timezone
from typing import Any
from urllib.parse import urlparse

from sqlalchemy import and_, select
from sqlalchemy.exc import IntegrityError

from SPO.postgresql_model import AppFileIndex
from SPO.work_model import WorkLease
from Tasks.work_submit import (
    get_submit_state, mark_submit_failed, mark_submit_result, mark_submit_started,
)
from Tasks.work_submit_record import record_submit
from Tools import node_ssh
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting
from Tools.share_check_tool import redis_con
from load_config.config import ROOT_BASE_DIR_PATH, config

logger = LogSetting.create(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


async def _acquire_submit_lease(
        run_id: str, task_id: str, app_type: str, app_name: str,
) -> bool:
    key = f"app:{app_type}:{app_name}:submit"
    now = _now()
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                lease = await session.scalar(select(WorkLease).where(
                    and_(
                        WorkLease.lease_key == key,
                        WorkLease.released_at.is_(None),
                    )
                ))
                if lease is not None:
                    if lease.owner_run_id != run_id:
                        return False
                    lease.heartbeat_at = now
                    lease.expires_at = now + timedelta(seconds=120)
                    return True
                session.add(WorkLease(
                    lease_key=key, owner_run_id=run_id, task_id=task_id,
                    acquired_at=now, heartbeat_at=now,
                    expires_at=now + timedelta(seconds=120),
                ))
                return True
    except IntegrityError:
        return False
    except Exception as exc:  # noqa: BLE001
        logger.warning("提交租约失败：%s: %s", type(exc).__name__, exc)
        return False


def _run_stored_submit_command(command: str, app_type: str) -> dict[str, Any]:
    """执行 code.app_file_idx 里已登记好的最终命令（Redis 注册信息已删）。"""
    manager = str(((config.get("hadoop") or {}).get("yarn") or {}).get("manager") or "")
    base = manager.rstrip("/")
    host = urlparse(base).hostname if "://" in base else base.split(":")[0]
    if not host:
        return {"type": "error", "msg": "无法从 hadoop.yarn.manager 解析提交主机",
                "app_type": app_type}
    shell = f"{command} 2>&1 | tail -n 40"
    res = node_ssh.run(host, f"bash -o pipefail -c {shlex.quote(shell)}", timeout=120)
    if not res.ok:
        return {"type": "error", "msg": f"SSH 执行失败：{res.message}",
                "command": command, "app_type": app_type}
    return {"type": "info", "msg": "已按登记命令提交", "command": command,
            "app_type": app_type, "output": (res.stdout or "")[-2000:]}


async def submit_existing_project(
        task: dict[str, Any], workspace: dict[str, Any], run_id: str,
        attempt_no: int,
) -> dict[str, Any]:
    """调用原 CVA 的 _package_submit_*；不读/不写任务状态。"""
    app_type = str(workspace.get("app_type") or "").lower()
    date = str(workspace.get("project_date") or "")
    project_name = str(workspace.get("project_name") or "")
    project_id = str(workspace.get("workspace_id") or task.get("workspace_id") or "")
    if app_type not in ("flink", "spark") or not date or not project_name:
        return {"type": "error",
                "msg": "项目坐标未回填，无法提交；请先完成项目初始化。"}
    prefix = "DDA" if app_type == "flink" else "DAA"
    redis_key = f"{prefix}:{project_name}"
    raw_command = redis_con.hget(redis_key, "submit_command")
    raw_name = redis_con.hget(redis_key, "app_name")
    if isinstance(raw_command, bytes):
        raw_command = raw_command.decode("utf-8")
    if isinstance(raw_name, bytes):
        raw_name = raw_name.decode("utf-8")
    # 登记完成后 Redis 注册信息会被删掉；后续提交从 Postgres 的
    # code.app_file_idx.commit_cmd 回退，不再依赖 Redis。
    stored_command = ""
    if not raw_command or not raw_name:
        try:
            async with AsyncSessionLocal() as session:
                row = await session.scalar(
                    select(AppFileIndex).where(and_(
                        AppFileIndex.project_id == project_id,
                        AppFileIndex.app_type == app_type.upper(),
                    )).order_by(AppFileIndex.update_time.desc()).limit(1)
                )
            if row is not None:
                raw_name = raw_name or str(row.app_name or "")
                if not raw_command:
                    stored_command = str(row.commit_cmd or "").strip()
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取 code.app_file_idx 提交命令失败：%s: %s",
                           type(exc).__name__, exc)
    if (not raw_command and not stored_command) or not raw_name:
        return {"type": "error",
                "msg": (f"未找到提交注册信息（{redis_key} / code.app_file_idx），"
                        "请先完成提交信息登记。")}
    operation_key = f"{task.get('task_id')}:{attempt_no}:submit"

    existing = await get_submit_state(run_id, operation_key)
    if existing:
        if existing.get("state") == "done":
            return {"type": "info", "idempotent": True,
                    "msg": "已提交（operation_key 幂等命中，未重复提交）",
                    "result": existing.get("result")}
        if existing.get("state") == "started":
            return {"type": "error",
                    "msg": ("上次提交在未知状态中断，请人工确认是否已提交；"
                            "系统不会自动重试，避免重复提交")}

    if not await _acquire_submit_lease(
            run_id, str(task.get("task_id") or ""), app_type, str(raw_name)):
        return {"type": "error", "msg": "另一个 run 正在提交同一个应用，稍后再试。"}

    await mark_submit_started(run_id, operation_key)
    app_path = ROOT_BASE_DIR_PATH / "tmp_code" / app_type / date / project_name
    try:
        if stored_command:
            result = await asyncio.to_thread(
                _run_stored_submit_command, stored_command, app_type)
        elif app_type == "flink":
            from agent.code_verify_agent import _package_submit_f_command
            result = await asyncio.to_thread(
                _package_submit_f_command,
                app_path, raw_command, str(raw_name), app_type, project_id,
            )
        else:
            from agent.code_verify_agent import _package_submit_s_command
            result = await asyncio.to_thread(
                _package_submit_s_command,
                app_path, raw_command, app_name=str(raw_name),
                app_type=app_type, project_id=project_id,
            )
    except Exception as exc:  # noqa: BLE001
        result = {"type": "error",
                  "msg": f"提交执行异常：{type(exc).__name__}: {exc}"}
    if not isinstance(result, dict):
        result = {"type": "error", "msg": "提交返回了非法结果"}
    message = str(result.get("msg") or "")
    forbidden = "集群被明令禁止启用" in message
    if result.get("type") == "error" or forbidden:
        await mark_submit_failed(run_id, operation_key, result)
    else:
        await mark_submit_result(run_id, operation_key, result)
    source_ref = task.get("source_ref") or {}
    submit_mode = str(source_ref.get("submit_mode") or "")
    if not submit_mode:
        if source_ref.get("verified"):
            submit_mode = ("standalone_reviewed"
                           if source_ref.get("reviewed")
                           else "standalone_unreviewed")
        else:
            submit_mode = "standalone_unverified"
    submit_id = await record_submit(
        task_id=str(task.get("task_id") or ""),
        workspace_id=project_id,
        run_id=run_id,
        admin_id=task.get("admin_id"),
        submit_mode=submit_mode,
        app_type=app_type,
        app_name=str(raw_name),
        operation_key=operation_key,
        command=str(result.get("command") or ""),
        verified=bool(source_ref.get("verified")),
        warned=bool(source_ref.get("warned")),
        gate_id=source_ref.get("warning_gate_id"),
        submitted_by=source_ref.get("warning_answered_by"),
        result=result,
    )
    if str(result.get("type") or "").lower() != "error":
        from Tasks.work_checker import mark_checks_done_for_submit
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    await mark_checks_done_for_submit(session, project_id)
        except Exception as exc:  # noqa: BLE001
            logger.warning("提交成功但回写 checker 失败：%s: %s",
                           type(exc).__name__, exc)
        if submit_id:
            # 命令返回成功不等于应用成功：后台盯 YARN 最终状态
            from Tasks.work_runtime_monitor import start_runtime_monitor
            try:
                start_runtime_monitor(
                    submit_id=str(submit_id),
                    task_id=str(task.get("task_id") or ""),
                    admin_id=int(task.get("admin_id") or 0),
                    app_type=app_type,
                    app_name=str(raw_name),
                    result=result,
                )
            except Exception as exc:  # noqa: BLE001
                logger.warning("启动运行时监控失败：%s: %s",
                               type(exc).__name__, exc)
    return result
