"""提交后的运行时监控：命令返回成功不等于应用成功。

后台轮询 YARN RM，把 app_id/state/finalStatus/diagnostics 写进
work.submit.result["runtime"]；失败/超时加 work.notice。
"""
from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import datetime, timezone
from typing import Any

import requests
from sqlalchemy import select

from SPO.work_model import WorkSubmit
from Tasks.work_notice import add_notice
from Tools.db import AsyncSessionLocal
from Tools.log_settings import LogSetting
from load_config.config import config

logger = LogSetting.create(__name__)

_APP_ID = re.compile(r"application_\d+_\d+")
_TERMINAL = {"FINISHED", "FAILED", "KILLED"}
_monitor_tasks: set[asyncio.Task] = set()


def _cfg(name: str, default: Any) -> Any:
    return (config.get("task_architecture") or {}).get(name, default)


def _manager() -> str:
    base = str(((config.get("hadoop") or {}).get("yarn") or {}).get("manager") or "").strip()
    if not base:
        return ""
    base = base.rstrip("/")
    return base if "://" in base else f"http://{base}"


def parse_app_id(result: Any) -> str:
    match = _APP_ID.search(json.dumps(result, ensure_ascii=False, default=str))
    return match.group(0) if match else ""


def _get_app(app_id: str) -> dict[str, Any] | None:
    base = _manager()
    if not base or not app_id:
        return None
    try:
        resp = requests.get(f"{base}/ws/v1/cluster/apps/{app_id}", timeout=10)
        resp.raise_for_status()
        return (resp.json() or {}).get("app") or None
    except Exception as exc:  # noqa: BLE001
        logger.warning("查询应用运行状态失败 %s: %s: %s",
                       app_id, type(exc).__name__, exc)
        return None


def _find_app(app_name: str, since_ms: int) -> dict[str, Any] | None:
    """拿不到 app_id 时按应用名 + 启动时间找最新一个。"""
    base = _manager()
    if not base or not app_name:
        return None
    try:
        resp = requests.get(f"{base}/ws/v1/cluster/apps",
                            params={"limit": 100}, timeout=10)
        resp.raise_for_status()
        apps = (resp.json().get("apps") or {}).get("app") or []
        matched = [
            a for a in apps
            if str(a.get("name") or "") == app_name
            and int(a.get("startedTime") or 0) >= since_ms - 120_000
        ]
        return max(matched, key=lambda a: int(a.get("startedTime") or 0)) if matched else None
    except Exception as exc:  # noqa: BLE001
        logger.warning("按应用名查询 YARN 失败 %s: %s: %s",
                       app_name, type(exc).__name__, exc)
        return None


def _runtime(app: dict[str, Any], outcome: str) -> dict[str, Any]:
    return {
        "app_id": str(app.get("id") or ""),
        "state": str(app.get("state") or ""),
        "final_status": str(app.get("finalStatus") or ""),
        "diagnostics": str(app.get("diagnostics") or "")[:2000],
        "outcome": outcome,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


async def _save(submit_id: str, runtime: dict[str, Any]) -> None:
    """把 runtime 合进 submit.result；失败不影响主流程。"""
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                row = await session.scalar(select(WorkSubmit).where(
                    WorkSubmit.submit_id == submit_id))
                if row is None:
                    return
                result = dict(row.result or {})
                result["runtime"] = runtime
                row.result = result
    except Exception as exc:  # noqa: BLE001
        logger.warning("写提交运行时状态失败 %s: %s: %s",
                       submit_id, type(exc).__name__, exc)


async def _notice(task_id: str, admin_id: int, *, kind: str, headline: str) -> None:
    try:
        async with AsyncSessionLocal() as session:
            async with session.begin():
                add_notice(session, task_id=task_id, admin_id=int(admin_id),
                           kind=kind, headline=headline)
    except Exception as exc:  # noqa: BLE001
        logger.warning("写运行时 notice 失败 %s: %s: %s",
                       task_id, type(exc).__name__, exc)


async def _watch(*, submit_id: str, task_id: str, admin_id: int,
                 app_type: str, app_name: str, result: Any) -> None:
    interval = max(2, int(_cfg("runtime_monitor_interval_s", 5)))
    timeout_s = max(interval, int(_cfg("runtime_monitor_timeout_s", 600)))
    grace_s = max(0, int(_cfg("runtime_monitor_running_grace_s", 30)))
    deadline = time.monotonic() + timeout_s
    started_ms = int(time.time() * 1000)
    app_id = parse_app_id(result)
    app: dict[str, Any] | None = None
    running_since: float | None = None
    final_runtime: dict[str, Any] | None = None

    while time.monotonic() < deadline:
        app = await asyncio.to_thread(_get_app, app_id) if app_id else None
        if app is None:
            app = await asyncio.to_thread(_find_app, app_name, started_ms)
            if app is not None:
                app_id = str(app.get("id") or "")
        if app is not None:
            state = str(app.get("state") or "")
            final_status = str(app.get("finalStatus") or "")
            if state == "RUNNING":
                if running_since is None:
                    running_since = time.monotonic()
                if app_type == "flink" and time.monotonic() - running_since >= grace_s:
                    final_runtime = _runtime(app, "running")
                    break
            if state in _TERMINAL:
                ok = final_status == "SUCCEEDED"
                final_runtime = _runtime(app, "succeeded" if ok else "failed")
                break
        await asyncio.sleep(interval)
    else:
        final_runtime = _runtime(app or {}, "timeout")

    if final_runtime is None:
        final_runtime = _runtime(app or {}, "timeout")
    await _save(submit_id, final_runtime)
    outcome = final_runtime.get("outcome")
    if outcome in ("succeeded", "running"):
        await _notice(task_id, admin_id, kind="info",
                      headline=(f"应用 {app_name} 已 {final_runtime.get('state')}"
                                f"（{final_runtime.get('app_id') or '-'}）"))
    else:
        await _notice(task_id, admin_id, kind="failed",
                      headline=(f"应用 {app_name} 运行{ '超时' if outcome == 'timeout' else '失败' }："
                                f"{final_runtime.get('final_status') or final_runtime.get('state') or '-'}"
                                f"（{final_runtime.get('app_id') or '-'}）"))
    logger.info("运行时监控结束 %s: %s", submit_id, final_runtime.get("outcome"))


def start_runtime_monitor(*, submit_id: str, task_id: str, admin_id: int,
                          app_type: str, app_name: str, result: Any) -> None:
    """提交成功后调用；后台任务不阻塞提交节点。"""
    if not submit_id or not task_id:
        return
    task = asyncio.create_task(
        _watch(submit_id=submit_id, task_id=task_id, admin_id=int(admin_id or 0),
               app_type=app_type, app_name=app_name, result=result),
        name=f"RuntimeMonitor:{submit_id}",
    )
    _monitor_tasks.add(task)

    def _done(t: asyncio.Task) -> None:
        _monitor_tasks.discard(t)
        if not t.cancelled() and t.exception() is not None:
            logger.error("运行时监控异常: %s", t.exception())

    task.add_done_callback(_done)
