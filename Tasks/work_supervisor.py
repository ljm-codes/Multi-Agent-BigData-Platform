"""work supervisor：队列、租约、run 生命周期与恢复。

约定：
    - `work.task.status` 只在这里写；router 只 `submit_task`，worker 只交信封。
    - run 在领任务时创建；`attempt_no` 与 `task.attempt` 同事务 +1。
    - worker 由 `asyncio.create_task` 调私有图，和 router 不共享 invocation/thread。
    - 进程内事件只是快路径；权威队列是 `work.task where status='active'`。
"""
from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

from sqlalchemy import delete, select, and_, func
from sqlalchemy.exc import IntegrityError

from SPO.main_agent_state_model import MainStateContext
from SPO.postgresql_model import ToolTraceInfo
from SPO.work_model import (
    WorkDigest, WorkGate, WorkLease, WorkMemory, WorkReport, WorkRun,
    WorkSubmit, WorkTask, WorkTurn, WorkWorkspace, WorkNotice,
)
from Tasks.work_checker import (
    pending_checker_groups, scan_checker_proposals, write_back_task,
)
from Tasks.work_notice import add_notice, notice_service
from Tasks.work_retry import WorkerStageError
from Tasks.work_threads import (
    analysis_thread_id, dev_thread_id, parse_worker_thread_id,
    summary_thread_id, verify_thread_id,
)
from Tasks.work_watchdog import detect_cycle, trace_signature
from Tools.alarm_sender import send_feishu_text
from Tools.db import AsyncSessionLocal
from Tools.task_ws import send_task_event
from Tools.ws_registry import send_json_to_all
from Tools.log_settings import LogSetting
from load_config.config import config

logger = LogSetting.create(__name__)

Runner = Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]

_TERMINAL = {"completed", "failed", "cancelled"}
_RETRYABLE = {"failed"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _digest_headline(content_md: str, fallback: str = "") -> str:
    """digest 一行头：优先信封 headline，其次 summary 第一行非空文本。"""
    text = str(fallback or "").strip()
    if text:
        return text[:200]
    for line in str(content_md or "").splitlines():
        line = line.strip().lstrip("#>-*• ").strip()
        if line:
            return line[:200]
    return ""


def _cfg(name: str, default: Any) -> Any:
    return (config.get("task_architecture") or {}).get(name, default)


def _reminder_intervals() -> list[int]:
    raw = _cfg("reminder_intervals_s", [600, 3600, 14400, 86400])
    try:
        values = [int(item) for item in (raw or []) if int(item) > 0]
    except (TypeError, ValueError):
        values = []
    return values or [600, 3600, 14400, 86400]


def _loop_window() -> int:
    return max(4, int(_cfg("loop_window", 50)))


def _loop_threshold() -> int:
    return max(1, int(_cfg("identical_cycle_threshold", 3)))


def _hang_timeout() -> int:
    return max(30, int(_cfg("hang_timeout_s", 1800)))


def _watchdog_interval() -> int:
    return max(2, int(_cfg("scan_interval_s", 15)))


def _cancel_grace() -> int:
    return max(1, int(_cfg("cancel_grace_s", 60)))


def next_task_status(
        envelope_status: str, attempt: int, max_attempts: int, *,
        action: str = "run", failed_stage: str = "", retry_stage: str = "",
) -> str:
    """信封结果 → task.status；失败且未超限回落 active，等待下一次 claim。

    - submit 失败不自动重试，避免重复提交；
    - verify-only 的 CVA 重试只走一次，失败即止；
    - summary 失败不重跑 dev。
    """
    status = str(envelope_status or "failed")
    if status == "succeeded":
        return "completed"
    if status == "needs_human":
        return "waiting_human"
    if status == "cancelled":
        return "cancelled"
    if action == "submit":
        return "failed"
    if retry_stage == "verify":
        return "failed"
    if failed_stage == "summary":
        return "failed"
    return "active" if attempt < max_attempts else "failed"


def run_result_status(envelope_status: str) -> tuple[str, str]:
    """信封结果 → (work.run.status, work.run.outcome)。"""
    status = str(envelope_status or "failed")
    if status == "succeeded":
        return "ended", "succeeded"
    if status == "needs_human":
        return "ended", "needs_human"
    if status == "cancelled":
        return "cancelled", "cancelled"
    return "failed", "failed"


def _interrupt_values(result: Any) -> list[dict[str, Any]]:
    """从 ainvoke 结果提取 __interrupt__；兼容 Interrupt 对象和 dict。"""
    if not isinstance(result, dict):
        return []
    raw = result.get("__interrupt__")
    if not raw:
        return []
    items = raw if isinstance(raw, (list, tuple)) else [raw]
    values: list[dict[str, Any]] = []
    for item in items:
        if isinstance(item, dict):
            values.append({"value": item.get("value", item), "id": item.get("id")})
        else:
            values.append({"value": getattr(item, "value", item),
                           "id": getattr(item, "id", None)})
    return values


_GATE_KINDS = {"info", "submit", "verify_manual", "retry", "loop_escalation", "proposal"}


def _gate_meta(interrupts: list[dict[str, Any]]) -> tuple[str, str, dict[str, Any]]:
    """interrupt payload → (gate.kind, gate.question, gate.payload)。"""
    value = interrupts[0].get("value") if interrupts else ""
    if isinstance(value, dict):
        if isinstance(value.get("info_inquiry"), list):
            kind = "info"
        else:
            kind = str(value.get("gate_kind") or value.get("kind") or "verify_manual")
        question = str(value.get("question") or value.get("desc") or "")
        if not question and kind == "info":
            question = str(value.get("title") or value.get("description") or "需要补充信息")
        if not question:
            question = ("深层验证前的浅层验证已完成，请确认是否继续"
                        if kind == "verify_manual" else "需要人工确认")
        # 原文完整保留给前端/任务板；question 只给 router/notice 做短摘要
        payload = json.loads(json.dumps(value, ensure_ascii=False, default=str))
    else:
        question = str(value or "")
        kind = "submit" if "提交" in question else "info"
        payload = {"text": question}
    if kind not in _GATE_KINDS:
        kind = "info"
    return kind, question[:8000], payload


def _task_payload(task: WorkTask, workspace: WorkWorkspace | None) -> dict[str, Any]:
    return {
        "task_id": task.task_id,
        "workspace_id": task.workspace_id,
        "admin_id": int(task.admin_id),
        "title": task.title or "",
        "goal": task.goal or "",
        "constraints": task.constraints or "",
        "acceptance": task.acceptance or "",
        "status": task.status,
        "attempt": int(task.attempt or 0),
        "max_attempts": int(task.max_attempts or 3),
        "source": task.source,
        "source_ref": task.source_ref or {},
        "origin_thread_id": task.origin_thread_id,
        "workspace": ({
                          "workspace_id": workspace.workspace_id,
                          "app_type": workspace.app_type,
                          "project_date": workspace.project_date,
                          "project_name": workspace.project_name,
                          "title": workspace.title or "",
                          "settings": workspace.settings or {},
                      } if workspace is not None else {}),
    }


class WorkSupervisor:
    """单进程 supervisor；多进程靠 task 行锁 + lease 唯一索引。"""

    def __init__(self, runner: Runner | None = None):
        self._runner = runner
        self._driver: asyncio.Task | None = None
        self._workers: set[asyncio.Task] = set()
        self._worker_by_run: dict[str, asyncio.Task] = {}
        # 取消 grace / 其它短任务必须留强引用，否则可能被 GC
        self._timers: set[asyncio.Task] = set()
        self._started: dict[str, asyncio.Future] = {}
        # run_id -> {"heartbeat", "lease_key"}；paused 期间仍持工作区写锁
        self._paused: dict[str, dict[str, Any]] = {}
        # (app_id, check_type) -> {"count", "last"}
        self._checker_reminders: dict[tuple[str, str], dict[str, Any]] = {}
        self._wake = asyncio.Event()
        self._concurrency = max(1, int(_cfg("concurrency_global", 1)))
        self._lease_ttl = max(30, int(_cfg("lease_ttl_seconds", 120)))
        self._poll_interval = max(1.0, float(_cfg("poll_interval_seconds", 2)))

    @property
    def running(self) -> bool:
        return self._driver is not None and not self._driver.done()

    def set_runner(self, runner: Runner) -> None:
        self._runner = runner

    def wake(self) -> None:
        self._wake.set()

    async def start(self, *, recover_on_start: bool = True) -> bool:
        if self.running:
            return True
        if self._runner is None:
            logger.warning("WorkSupervisor 启动时没有 worker runner；任务会快速失败")
        if recover_on_start:
            try:
                counts = await self.recover()
                logger.info("WorkSupervisor 恢复完成：%s", counts)
            except Exception as exc:  # noqa: BLE001
                logger.error("WorkSupervisor 恢复失败：%s: %s", type(exc).__name__, exc)
        self._driver = asyncio.create_task(self._loop(), name="WorkSupervisor")
        return True

    async def stop(self) -> None:
        driver, self._driver = self._driver, None
        if driver is not None:
            driver.cancel()
            try:
                await driver
            except asyncio.CancelledError:
                pass
        workers = list(self._workers)
        for worker in workers:
            worker.cancel()
        if workers:
            await asyncio.gather(*workers, return_exceptions=True)
        self._workers.clear()
        self._worker_by_run.clear()
        timers = list(self._timers)
        for timer in timers:
            timer.cancel()
        if timers:
            await asyncio.gather(*timers, return_exceptions=True)
        self._timers.clear()
        self._started.clear()

        paused = list(self._paused.values())
        self._paused.clear()
        for info in paused:
            heartbeat = info.get("heartbeat")
            if heartbeat is not None:
                heartbeat.cancel()
            lease_key = info.get("lease_key")
            run_id = info.get("run_id")
            if lease_key and run_id:
                await self._release_lease(lease_key, run_id)
        logger.info("WorkSupervisor 已停止")

    async def submit_task(self, task_id: str, *, wait_started: float = 0.0) -> dict[str, Any]:
        """router 的兼容入口：accepted 以 DB 行为准，wait_started 只是快路径。"""
        if not self.running:
            return {"accepted": False, "task_id": task_id, "status": "degraded",
                    "reason": "supervisor_not_running"}
        row = await self._get_task(task_id)
        if row is None:
            return {"accepted": False, "task_id": task_id, "status": "rejected",
                    "reason": "task_not_found"}
        status = row["status"]
        if status in _TERMINAL:
            return {"accepted": False, "task_id": task_id, "status": "rejected",
                    "reason": f"task_{status}"}
        if status == "proposed":
            return {"accepted": False, "task_id": task_id, "status": "rejected",
                    "reason": "awaiting_proposal"}
        if status == "running":
            return {"accepted": True, "task_id": task_id, "workspace_id": row["workspace_id"],
                    "status": "running", "queue_pos": None, "reason": None,
                    "run_id": row["current_run_id"]}
        if status in ("waiting_human", "blocked"):
            return {"accepted": False, "task_id": task_id, "status": "rejected",
                    "reason": f"task_{status}"}

        self.wake()
        if wait_started > 0:
            loop = asyncio.get_running_loop()
            fut = loop.create_future()
            self._started[task_id] = fut
            try:
                await asyncio.wait_for(fut, wait_started)
            except asyncio.TimeoutError:
                pass
            finally:
                self._started.pop(task_id, None)

        row = await self._get_task(task_id) or row
        running = row["status"] == "running"
        return {
            "accepted": True,
            "task_id": task_id,
            "workspace_id": row["workspace_id"],
            "status": "running" if running else "queued",
            "queue_pos": None if running else await self._queue_pos(task_id),
            "reason": None,
            "run_id": row["current_run_id"],
        }

    @staticmethod
    async def _workspace_verify_state(
            workspace_id: str, admin_id: int,
    ) -> tuple[bool, bool]:
        """返回 (有可用验证, 最新验证报告是否已读)。"""
        try:
            async with AsyncSessionLocal() as session:
                workspace = await session.scalar(select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                ))
                if workspace is None or workspace.verify_status != "passed":
                    return False, False
                report = await session.scalar(
                    select(WorkReport)
                    .join(WorkTask, WorkTask.task_id == WorkReport.task_id)
                    .where(
                        WorkTask.workspace_id == workspace_id,
                        WorkReport.kind == "verify",
                    )
                    .order_by(WorkReport.created_at.desc(), WorkReport.id.desc())
                    .limit(1)
                )
                if report is None:
                    return False, False
                return True, report.viewed_at is not None
        except Exception as exc:  # noqa: BLE001
            logger.warning("检查 workspace 验证结果失败：%s: %s",
                           type(exc).__name__, exc)
            return False, False

    @staticmethod
    def _touch_report(
            report: WorkReport, admin_id: int, via: str, read_ms: int = 0,
    ) -> None:
        report.viewed_at = _now()
        report.viewed_by = int(admin_id)
        report.viewed_via = via
        report.read_ms = int(read_ms or 0)

    async def _mark_latest_verify_viewed(
            self, task_id: str, admin_id: int, *,
            via: str, read_ms: int = 0,
    ) -> bool:
        """ask_task 路径：把该任务最新 verify report 标为已查看。"""
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == task_id,
                        WorkTask.admin_id == int(admin_id),
                    ))
                    if task is None:
                        return False
                    report = await session.scalar(
                        select(WorkReport).where(
                            WorkReport.task_id == task_id,
                            WorkReport.kind == "verify",
                        ).order_by(
                            WorkReport.created_at.desc(), WorkReport.id.desc()
                        ).limit(1)
                    )
                    if report is None:
                        return False
                    self._touch_report(report, int(admin_id), via, read_ms)
                    return True
        except Exception as exc:  # noqa: BLE001
            logger.warning("标记验证报告已读失败：%s: %s",
                           type(exc).__name__, exc)
            return False

    async def record_report_view(
            self, report_id: str, admin_id: int, *,
            read_to_end: bool, dwell_ms: int,
    ) -> dict[str, Any]:
        """任务板长文本查看：滚到底后停留 >=5s，才允许标记已读。"""
        if not read_to_end:
            return {"ok": False, "reason": "not_read_to_end"}
        if int(dwell_ms or 0) < 5000:
            return {"ok": False, "reason": "read_too_short"}
        try:
            async with AsyncSessionLocal() as session:
                report = await session.scalar(select(WorkReport).where(
                    WorkReport.report_id == report_id))
                if report is None:
                    return {"ok": False, "reason": "report_not_found"}
                task = await session.scalar(select(WorkTask).where(
                    WorkTask.task_id == report.task_id,
                    WorkTask.admin_id == int(admin_id),
                ))
                if task is None:
                    return {"ok": False, "reason": "not_report_owner"}
                kind = report.kind
                task_id = report.task_id
                content = report.content_md or ""
                covers = (report.meta or {}).get("covers_verify")
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取报告失败：%s: %s", type(exc).__name__, exc)
            return {"ok": False, "reason": "report_query_failed"}

        if kind == "summary" and covers is None:
            # 老 summary 没有 covers_verify：按内容补判一次
            from agent.work_summary_agent import answer_includes_verification
            covers = await answer_includes_verification(content)
        reviewed = kind == "verify" or (kind == "summary" and bool(covers))
        if kind not in ("summary", "verify"):
            return {"ok": False, "reason": "unsupported_report_kind"}

        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    report = await session.scalar(select(WorkReport).where(
                        WorkReport.report_id == report_id))
                    if report is None:
                        return {"ok": False, "reason": "report_not_found"}
                    if kind == "summary" and covers is not None:
                        meta = dict(report.meta or {})
                        if "covers_verify" not in meta:
                            meta["covers_verify"] = bool(covers)
                            report.meta = meta
                    self._touch_report(
                        report, int(admin_id), "task_board", int(dwell_ms))
                    if reviewed and kind == "summary":
                        verify = await session.scalar(
                            select(WorkReport).where(
                                WorkReport.task_id == task_id,
                                WorkReport.kind == "verify",
                            ).order_by(
                                WorkReport.created_at.desc(),
                                WorkReport.id.desc(),
                            ).limit(1)
                        )
                        if verify is not None:
                            self._touch_report(
                                verify, int(admin_id), "task_board",
                                int(dwell_ms))
        except Exception as exc:  # noqa: BLE001
            logger.warning("写报告已读失败：%s: %s", type(exc).__name__, exc)
            return {"ok": False, "reason": "report_view_failed"}
        return {"ok": True, "report_id": report_id,
                "reviewed": reviewed, "read_ms": int(dwell_ms)}

    async def request_action(
            self, *, workspace_id: str, admin_id: int,
            action: str, title: str = "", goal: str = "",
            origin_thread_id: str | None = None,
    ) -> dict[str, Any]:
        """verify-only / submit-only 的建卡入口；不跑 dev。"""
        action = action if action in ("verify", "submit") else ""
        if not action:
            return {"ok": False, "reason": "bad_action"}
        pending = await self.find_open_gate(
            admin_id, workspace_id=workspace_id, thread_id=origin_thread_id)
        if pending is not None:
            return {
                "ok": False, "reason": "gate_pending", **pending,
                "message": "当前工作区有未答复的确认项，请先处理现有 gate，不要新建任务。",
            }
        verified = reviewed = False
        submit_mode = ""
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    workspace = await session.scalar(select(WorkWorkspace).where(
                        WorkWorkspace.workspace_id == workspace_id,
                        WorkWorkspace.admin_id == int(admin_id),
                    ))
                    if workspace is None:
                        return {"ok": False, "reason": "workspace_not_found"}
                    if workspace.status != "active":
                        return {"ok": False, "reason": "workspace_not_active"}
                    if not workspace.project_date or not workspace.project_name:
                        return {"ok": False, "reason": "project_not_initialized"}
                    if action == "submit":
                        verified, reviewed = await self._workspace_verify_state(
                            workspace_id, admin_id)
                        if not verified:
                            submit_mode = "standalone_unverified"
                        elif reviewed:
                            submit_mode = "standalone_reviewed"
                        else:
                            submit_mode = "standalone_unreviewed"
                    needs_warning = action == "submit" and not (
                            verified and reviewed)
                    source_ref = {"action": action,
                                  "verified": verified,
                                  "reviewed": reviewed}
                    if submit_mode:
                        source_ref["submit_mode"] = submit_mode
                    task = WorkTask(
                        task_id=str(uuid.uuid4()),
                        workspace_id=workspace_id,
                        admin_id=int(admin_id),
                        title=(str(title or "").strip() or
                               f"{workspace.title or workspace_id} - "
                               f"{'提交' if action == 'submit' else '验证'}")[:128],
                        goal=str(goal or "").strip() or (
                            "提交现有已通过验证的项目。"
                            if action == "submit" else "仅验证现有项目。"),
                        constraints="", acceptance="",
                        status=("waiting_human" if needs_warning else "active"),
                        status_reason=("gate_open" if needs_warning else ""),
                        headline="",
                        attempt=0, max_attempts=int(_cfg("max_attempts", 3)),
                        priority=0, pin_next=False, source="human",
                        source_ref=source_ref,
                        origin_thread_id=origin_thread_id,
                        enqueued_at=now, created_at=now, updated_at=now,
                    )
                    session.add(task)
                    await session.flush()
                    task_id = task.task_id
        except Exception as exc:  # noqa: BLE001
            logger.warning("创建 action task 失败：%s: %s", type(exc).__name__, exc)
            return {"ok": False, "reason": "task_create_failed"}

        gate_id = None
        if action == "submit" and not (verified and reviewed):
            if verified:
                question = ("当前项目有验证结果，但你尚未完整查看；"
                            "提交前建议先在任务板看完，或通过对话查看验证结果。"
                            "确定要提交吗？")
                warning = "unreviewed_submit"
            else:
                question = ("当前项目没有可用的通过验证结果，提交可能有风险"
                            "（代码/配置未经验证）。确定要提交吗？")
                warning = "unverified_submit"
            gate = await self.open_gate(
                task_id=task_id, admin_id=int(admin_id), kind="submit",
                question=question,
                payload={"verified": verified, "reviewed": reviewed,
                         "submit_mode": submit_mode, "warning": warning},
                options=["提交", "取消"],
            )
            if not gate.get("ok"):
                await self.cancel_task(task_id, admin_id)
                return {"ok": False, "reason": "submit_gate_failed"}
            gate_id = gate.get("gate_id")
            return {"ok": True, "task_id": task_id,
                    "status": "waiting_human", "gate_id": gate_id,
                    "verified": verified, "reviewed": reviewed,
                    "submit_mode": submit_mode}
        self.wake()
        return {"ok": True, "task_id": task_id, "status": "active",
                "gate_id": gate_id, "verified": verified,
                "reviewed": reviewed, "submit_mode": submit_mode}

    @staticmethod
    async def open_gate(
            *, task_id: str, admin_id: int, kind: str, question: str,
            payload: dict[str, Any] | None = None,
            options: list[Any] | None = None,
            run_id: str | None = None,
            remind_policy: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """通用开 gate：proposal/retry/loop/info；不改 run 状态，run 的暂停由调用方负责。"""
        kind = kind if kind in _GATE_KINDS else "info"
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(select(WorkTask).where(
                        and_(
                            WorkTask.task_id == task_id,
                            WorkTask.admin_id == int(admin_id),
                        )
                    ))
                    if task is None:
                        return {"ok": False, "reason": "task_not_found"}
                    gate = await session.scalar(select(WorkGate).where(
                        and_(
                            WorkGate.task_id == task_id,
                            WorkGate.status == "open",
                        )
                    ))
                    if gate is None:
                        gate = WorkGate(
                            gate_id=str(uuid.uuid4()),
                            task_id=task_id,
                            run_id=run_id,
                            kind=kind,
                            question=str(question or "")[:8000],
                            payload=payload or {},
                            options=options or [],
                            status="open",
                            priority=0,
                            remind_policy=remind_policy or {
                                "intervals_s": _reminder_intervals()},
                            remind_count=0,
                            next_remind_at=now + timedelta(
                                seconds=_reminder_intervals()[0]),
                            created_at=now,
                        )
                        session.add(gate)
                    else:
                        gate.kind = kind
                        gate.question = str(question or "")[:8000]
                        gate.payload = payload or {}
                        gate.options = options or []
                        gate.run_id = run_id or gate.run_id
                    if kind == "proposal":
                        task.status = "proposed"
                        task.status_reason = "awaiting_proposal"
                    else:
                        task.status = "waiting_human"
                        task.status_reason = "gate_open"
                    task.finished_at = None
                    task.updated_at = now
                    add_notice(
                        session, task_id=task_id, admin_id=int(admin_id),
                        kind="gate", headline=f"等待确认：{str(question or '')[:500]}",
                        event_thread_id=task.origin_thread_id,
                    )
                    await session.flush()
                    return {"ok": True, "gate_id": gate.gate_id,
                            "task_id": task_id, "kind": gate.kind,
                            "status": task.status}
        except Exception as exc:  # noqa: BLE001
            logger.warning("开 gate 失败：%s: %s", type(exc).__name__, exc)
            return {"ok": False, "reason": "gate_create_failed"}

    async def resume_run(
            self, run_id: str, answer: Any, *, answered_by: int | None = None,
    ) -> dict[str, Any]:
        """前端/任务板答复 gate 后恢复同一个 worker thread。"""
        if not self.running:
            return {"accepted": False, "run_id": run_id, "status": "degraded",
                    "reason": "supervisor_not_running"}
        paused = self._paused.pop(run_id, None)
        claim = await self._resume_claim(run_id, answer, answered_by)
        if claim is None:
            if paused is not None:
                self._paused[run_id] = paused
            return {"accepted": False, "run_id": run_id, "status": "rejected",
                    "reason": "run_not_paused"}
        heartbeat = paused.get("heartbeat") if paused is not None else None
        if heartbeat is not None:
            heartbeat.cancel()
            try:
                await asyncio.gather(heartbeat, return_exceptions=True)
            except asyncio.CancelledError:
                pass
        worker = asyncio.create_task(
            self._run_worker(claim, resume=True, resume_answer=answer),
            name=f"WorkResume:{run_id}",
        )
        self._workers.add(worker)
        worker.add_done_callback(self._workers.discard)
        return {"accepted": True, "run_id": run_id,
                "task_id": claim["task"]["task_id"], "status": "running",
                "reason": None}

    async def _resume_claim(
            self, run_id: str, answer: Any, answered_by: int | None,
    ) -> dict[str, Any] | None:
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    run = await session.scalar(
                        select(WorkRun).where(WorkRun.run_id == run_id)
                        .with_for_update()
                    )
                    if run is None or run.status != "paused":
                        return None
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.task_id == run.task_id)
                        .with_for_update()
                    )
                    if task is None:
                        return None
                    gate = await session.scalar(
                        select(WorkGate).where(
                            and_(
                                WorkGate.task_id == task.task_id,
                                WorkGate.status == "open",
                            )
                        )
                    )
                    if gate is None:
                        return None
                    gate.status = "answered"
                    gate.answer = answer
                    gate.answered_at = now
                    gate.answered_by = answered_by

                    lease_key = f"workspace:{task.workspace_id}:writer"
                    lease = await session.scalar(
                        select(WorkLease).where(
                            and_(
                                WorkLease.lease_key == lease_key,
                                WorkLease.released_at.is_(None),
                            )
                        )
                    )
                    if lease is not None and lease.owner_run_id != run_id:
                        return None
                    if lease is None:
                        session.add(WorkLease(
                            lease_key=lease_key,
                            owner_run_id=run_id,
                            task_id=task.task_id,
                            acquired_at=now,
                            heartbeat_at=now,
                            expires_at=now + timedelta(seconds=self._lease_ttl),
                        ))
                    else:
                        lease.heartbeat_at = now
                        lease.expires_at = now + timedelta(seconds=self._lease_ttl)

                    run.status = "running"
                    run.heartbeat_at = now
                    run.last_step_at = now
                    run.progress = {**(run.progress or {}), "phase": "resumed"}
                    task.status = "running"
                    task.status_reason = ""
                    task.finished_at = None
                    task.updated_at = now
                    workspace = await session.scalar(
                        select(WorkWorkspace).where(
                            WorkWorkspace.workspace_id == task.workspace_id
                        )
                    )
                    task_payload = _task_payload(task, workspace)
                    run_payload = {
                        "run_id": run.run_id,
                        "task_id": task.task_id,
                        "attempt_no": int(run.attempt_no),
                        "thread_id": run.thread_id,
                        "status": "running",
                        "lease_key": lease_key,
                    }
                    await session.flush()
                    return {"task": task_payload, "run": run_payload,
                            "lease_key": lease_key}
        except Exception as exc:  # noqa: BLE001
            logger.warning("恢复 run 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def list_tasks(
            admin_id: int, *, workspace_id: str | None = None,
            status: str | None = None, limit: int = 20,
    ) -> list[dict[str, Any]]:
        """router/任务板读取：不含报告原文，只给卡片字段。"""
        try:
            async with AsyncSessionLocal() as session:
                stmt = select(WorkTask).where(WorkTask.admin_id == int(admin_id))
                if workspace_id:
                    stmt = stmt.where(WorkTask.workspace_id == workspace_id)
                if status:
                    stmt = stmt.where(WorkTask.status == status)
                rows = (await session.scalars(
                    stmt.order_by(WorkTask.updated_at.desc(), WorkTask.id.desc())
                    .limit(max(1, min(int(limit or 20), 50)))
                )).all()
                return [{
                    "task_id": row.task_id,
                    "workspace_id": row.workspace_id,
                    "title": row.title or "",
                    "status": row.status,
                    "status_reason": row.status_reason or "",
                    "headline": row.headline or "",
                    "attempt": int(row.attempt or 0),
                    "max_attempts": int(row.max_attempts or 3),
                    "current_run_id": row.current_run_id,
                    "archived_at": (row.archived_at.isoformat()
                                    if row.archived_at else None),
                    "updated_at": row.updated_at.isoformat() if row.updated_at else None,
                } for row in rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询任务板失败：%s: %s", type(exc).__name__, exc)
            return []

    @staticmethod
    async def get_task(task_id: str, admin_id: int) -> dict[str, Any] | None:
        """router 的 get_task：卡片 + current run + open gate + 最新 summary。"""
        try:
            async with AsyncSessionLocal() as session:
                task = await session.scalar(select(WorkTask).where(
                    and_(
                        WorkTask.task_id == task_id,
                        WorkTask.admin_id == int(admin_id),
                    )
                ))
                if task is None:
                    return None
                workspace = await session.scalar(select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == task.workspace_id))
                run = None
                if task.current_run_id:
                    run = await session.scalar(select(WorkRun).where(
                        WorkRun.run_id == task.current_run_id))
                if run is None:
                    run = await session.scalar(
                        select(WorkRun).where(WorkRun.task_id == task_id)
                        .order_by(WorkRun.attempt_no.desc()).limit(1)
                    )
                gate = await session.scalar(select(WorkGate).where(
                    and_(
                        WorkGate.task_id == task_id,
                        WorkGate.status == "open",
                    )
                ))
                summary = await session.scalar(
                    select(WorkReport).where(
                        and_(
                            WorkReport.task_id == task_id,
                            WorkReport.kind == "summary",
                        )
                    ).order_by(WorkReport.created_at.desc(), WorkReport.id.desc())
                    .limit(1)
                )
                return {
                    "task": {
                        "task_id": task.task_id,
                        "workspace_id": task.workspace_id,
                        "title": task.title or "",
                        "goal": task.goal or "",
                        "acceptance": task.acceptance or "",
                        "status": task.status,
                        "status_reason": task.status_reason or "",
                        "headline": task.headline or "",
                        "attempt": int(task.attempt or 0),
                        "max_attempts": int(task.max_attempts or 3),
                        "current_run_id": task.current_run_id,
                        "archived_at": (task.archived_at.isoformat()
                                        if task.archived_at else None),
                    },
                    "workspace": ({
                                      "workspace_id": workspace.workspace_id,
                                      "app_type": workspace.app_type,
                                      "project_date": workspace.project_date,
                                      "project_name": workspace.project_name,
                                      "title": workspace.title or "",
                                  } if workspace is not None else None),
                    "run": ({
                                "run_id": run.run_id,
                                "attempt_no": int(run.attempt_no),
                                "thread_id": run.thread_id,
                                "status": run.status,
                                "outcome": run.outcome,
                                "heartbeat_at": (run.heartbeat_at.isoformat()
                                                 if run.heartbeat_at else None),
                                "progress": run.progress or {},
                            } if run is not None else None),
                    "gate": ({
                                 "gate_id": gate.gate_id,
                                 "kind": gate.kind,
                                 "question": gate.question,
                                 "payload": gate.payload or {},
                                 "options": gate.options or [],
                             } if gate is not None else None),
                    "latest_summary": ({
                                           "report_id": summary.report_id,
                                           "content_md": summary.content_md,
                                           "covers_verify": bool(
                                               (summary.meta or {}).get(
                                                   "covers_verify")),
                                           "viewed_at": (summary.viewed_at.isoformat()
                                                         if summary.viewed_at else None),
                                           "created_at": (summary.created_at.isoformat()
                                                          if summary.created_at else None),
                                       } if summary is not None else None),
                }
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询任务失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def find_open_gate(
            admin_id: int, *, workspace_id: str | None = None,
            thread_id: str | None = None,
    ) -> dict[str, Any] | None:
        """找当前作用域的 open gate：worker thread 前缀优先，其次 workspace，再其次 origin thread。"""
        worker = parse_worker_thread_id(str(thread_id or ""))
        if worker is None and not workspace_id and not thread_id:
            return None
        try:
            async with AsyncSessionLocal() as session:
                stmt = (select(WorkGate, WorkTask)
                        .join(WorkTask, WorkTask.task_id == WorkGate.task_id)
                        .where(WorkGate.status == "open",
                               WorkTask.admin_id == int(admin_id)))
                if worker is not None:
                    stmt = stmt.where(WorkTask.task_id == worker[0])
                elif workspace_id:
                    stmt = stmt.where(WorkTask.workspace_id == workspace_id)
                else:
                    stmt = stmt.where(WorkTask.origin_thread_id == str(thread_id))
                row = (await session.execute(
                    stmt.order_by(WorkGate.created_at.desc()).limit(1)
                )).first()
                if row is None:
                    return None
                gate, task = row
                run_id = gate.run_id or task.current_run_id
                run = (await session.scalar(
                    select(WorkRun).where(WorkRun.run_id == run_id)
                )) if run_id else None
                return {
                    "task_id": task.task_id,
                    "gate_id": gate.gate_id,
                    "kind": gate.kind,
                    "question": gate.question or "",
                    "run_id": run_id,
                    "task_status": task.status,
                    "run_status": run.status if run is not None else None,
                    "worker_thread": worker is not None,
                }
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 open gate 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def get_gate_state(gate_id: str, admin_id: int) -> dict[str, Any] | None:
        """只读：供 router 的 answer_gate 工具确认 gate/run/task 状态，不写答复。"""
        try:
            async with AsyncSessionLocal() as session:
                gate = await session.scalar(select(WorkGate).where(
                    WorkGate.gate_id == gate_id))
                if gate is None:
                    return None
                task = await session.scalar(select(WorkTask).where(and_(
                    WorkTask.task_id == gate.task_id,
                    WorkTask.admin_id == int(admin_id),
                )))
                if task is None:
                    return None
                run_id = gate.run_id or task.current_run_id
                run = (await session.scalar(select(WorkRun).where(
                    WorkRun.run_id == run_id))) if run_id else None
                handled = gate.status != "open"
                task_moved = task.status not in ("waiting_human", "blocked")
                run_moving = run is not None and run.status in ("running", "ended")
                return {
                    "gate_id": gate.gate_id,
                    "task_id": gate.task_id,
                    "kind": gate.kind,
                    "question": gate.question or "",
                    "payload": gate.payload or {},
                    "options": gate.options or [],
                    "gate_status": gate.status,
                    "gate_answer": gate.answer,
                    "answered_at": (gate.answered_at.isoformat()
                                    if gate.answered_at else None),
                    "run": ({
                                "run_id": run.run_id,
                                "status": run.status,
                                "outcome": run.outcome,
                                "attempt_no": int(run.attempt_no),
                                "heartbeat_at": (run.heartbeat_at.isoformat()
                                                 if run.heartbeat_at else None),
                            } if run is not None else None),
                    "task": {
                        "title": task.title or "",
                        "status": task.status,
                        "status_reason": task.status_reason or "",
                        "headline": task.headline or "",
                        "current_run_id": task.current_run_id,
                    },
                    # 已答复且 run 已重新跑起来/结束（或任务已越过 waiting_human）
                    "resumed": bool(handled and (run_moving or task_moved)),
                }
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 gate 状态失败：%s: %s", type(exc).__name__, exc)
            return None

    async def ask_task(
            self, task_id: str, admin_id: int, question: str = "",
            target: str = "auto",
    ) -> dict[str, Any]:
        """router 的 ask_task：summary 优先；细节可指定 dev/analysis/verify 报告。"""
        detail = await self.get_task(task_id, admin_id)
        if detail is None:
            return {"ok": False, "reason": "task_not_found", "task_id": task_id}
        task = detail["task"]
        workspace = detail.get("workspace") or {}
        summary = detail.get("latest_summary")
        answer = ""
        source = "summary_report"
        run = detail.get("run") or {}

        target = (target if target in ("auto", "summary", "dev", "analysis", "verify")
                  else "auto")
        if target in ("dev", "analysis", "verify"):
            try:
                async with AsyncSessionLocal() as session:
                    report = await session.scalar(
                        select(WorkReport).where(
                            WorkReport.task_id == task_id,
                            WorkReport.kind == target,
                        ).order_by(WorkReport.created_at.desc()).limit(1)
                    )
                    answer = report.content_md if report is not None else ""
                    source = f"{target}_report"
            except Exception as exc:  # noqa: BLE001
                logger.warning("读取 %s 报告失败：%s: %s",
                               target, type(exc).__name__, exc)
            if (target == "dev" and question.strip()
                    and run.get("run_id")
                    and run.get("status") not in ("running", "paused")):
                from agent.data_develop_agent import ask_dev_consult
                consult = await ask_dev_consult(
                    task_id=task_id,
                    run_id=str(run["run_id"]),
                    question=question,
                    context=MainStateContext(
                        thread_id=str(run.get("thread_id") or ""),
                        user_id=str(admin_id),
                        app_type=workspace.get("app_type"),
                        date=workspace.get("project_date"),
                    ),
                )
                if consult:
                    answer = consult
                    source = "dev_consult"
            if (target == "analysis" and question.strip()
                    and run.get("run_id")
                    and run.get("status") not in ("running", "paused")):
                from agent.data_analysis_agent import ask_analysis_consult
                consult = await ask_analysis_consult(
                    task_id=task_id,
                    run_id=str(run["run_id"]),
                    question=question,
                    context=MainStateContext(
                        thread_id=str(run.get("thread_id") or ""),
                        user_id=str(admin_id),
                        app_type="spark",
                        date=workspace.get("project_date"),
                    ),
                )
                if consult:
                    answer = consult
                    source = "analysis_consult"
            if (target == "verify" and question.strip()
                    and run.get("run_id")
                    and run.get("status") not in ("running", "paused")):
                from agent import code_verify_agent
                agent = code_verify_agent.work_verify_agent
                if agent is not None:
                    try:
                        result = await agent.ainvoke(
                            {
                                "source": "data_develop_agent",
                                "source_msg": "",
                                "app_type": workspace.get("app_type") or "flink",
                                "project_name": workspace.get("project_name") or "",
                                "date": workspace.get("project_date") or "",
                                "original_task_list": [],
                                "is_worker": True,
                                "task_id": task_id,
                                "run_id": str(run["run_id"]),
                                "attempt_no": run.get("attempt_no"),
                                "is_consult": True,
                                "consult_question": question,
                            },
                            config={
                                "configurable": {
                                    "thread_id": verify_thread_id(
                                        task_id, str(run["run_id"])),
                                },
                                "tags": ["agent:code_verify_consult"],
                            },
                            context=MainStateContext(
                                thread_id=str(run.get("thread_id") or ""),
                                user_id=str(admin_id),
                                app_type=workspace.get("app_type"),
                                date=workspace.get("project_date"),
                            ),
                        )
                        consult = str((result or {}).get("desc") or "").strip()
                        if consult:
                            answer = consult
                            source = "verify_consult"
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("verify consult 失败：%s: %s",
                                       type(exc).__name__, exc)
            reviewed = False
            if target == "verify" and answer:
                reviewed = await self._mark_latest_verify_viewed(
                    task_id, admin_id, via="ask_task")
            return {
                "ok": True, "task_id": task_id, "question": question,
                "answer": answer, "source": source,
                "reviewed": reviewed,
                "task_status": task.get("status"),
            }

        if question.strip() and run.get("run_id"):
            from agent.work_summary_agent import ask_summary, summary_thread_id
            thread_id = summary_thread_id(task_id, str(run["run_id"]))
            answer = await ask_summary(
                thread_id, question,
                MainStateContext(
                    thread_id=thread_id,
                    user_id=str(admin_id),
                    app_type=workspace.get("app_type"),
                    date=workspace.get("project_date"),
                ),
            )
            if answer:
                source = "summary_agent"
        if not answer and summary is not None:
            answer = summary.get("content_md") or ""
        reviewed = False
        if answer:
            from agent.work_summary_agent import answer_includes_verification
            if await answer_includes_verification(answer):
                reviewed = await self._mark_latest_verify_viewed(
                    task_id, admin_id, via="ask_task")
        return {
            "ok": True,
            "task_id": task_id,
            "question": question,
            "answer": answer,
            "source": source,
            "reviewed": reviewed,
            "task_status": task.get("status"),
        }

    @staticmethod
    def _approve_answer(answer: Any) -> bool | None:
        if isinstance(answer, dict):
            answer = answer.get("approve", answer.get("pass", answer.get("answer")))
        if isinstance(answer, bool):
            return answer
        text = str(answer or "").strip().lower()
        if text in {"yes", "y", "true", "approve", "start", "开始", "批准",
                    "通过", "提交"}:
            return True
        if text in {"no", "n", "false", "reject", "stop", "拒绝", "停止", "取消"}:
            return False
        return None

    @staticmethod
    def _retry_answer(answer: Any) -> bool | None:
        if isinstance(answer, dict):
            answer = answer.get("retry", answer.get("action", answer.get("answer")))
        text = str(answer or "").strip().lower()
        if text in {"retry", "换方案重试", "继续", "重试", "yes", "y", "true", "开始"}:
            return True
        if text in {"stop", "停止", "拒绝", "no", "n", "false"}:
            return False
        return None

    async def answer_gate(
            self, gate_id: str, answer: Any, *, answered_by: int | None = None,
    ) -> dict[str, Any]:
        """router/任务板答复 gate：paused → resume；run 已结束/proposal → 改 task 状态。"""
        paused_run_id = ""
        paused_gate_kind = ""
        paused_gate_payload: dict[str, Any] = {}
        paused_task_id = ""
        ended_run_id = ""
        ended_task_id = ""
        ended_task_status = "active"
        workspace_id = ""
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    gate = await session.scalar(select(WorkGate).where(
                        and_(
                            WorkGate.gate_id == gate_id,
                            WorkGate.status == "open",
                        )
                    ))
                    if gate is None:
                        return {"accepted": False, "gate_id": gate_id,
                                "status": "rejected", "reason": "gate_not_open"}
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == gate.task_id))
                    if task is None:
                        return {"accepted": False, "gate_id": gate_id,
                                "status": "rejected", "reason": "task_not_found"}
                    if answered_by is not None and int(task.admin_id) != int(answered_by):
                        return {"accepted": False, "gate_id": gate_id,
                                "status": "rejected", "reason": "not_task_owner"}
                    run_id = gate.run_id or task.current_run_id
                    run = await session.scalar(select(WorkRun).where(
                        WorkRun.run_id == run_id)) if run_id else None
                    if run is not None and run.status == "running":
                        return {"accepted": False, "gate_id": gate_id,
                                "status": "rejected", "reason": "gate_while_running"}

                    if run is not None and run.status == "paused":
                        paused_run_id = run.run_id
                        paused_gate_kind = gate.kind
                        paused_gate_payload = dict(gate.payload or {})
                        paused_task_id = task.task_id
                        # 交给 resume_run 写 answer/open→answered
                    else:
                        now = _now()
                        gate.status = "answered"
                        gate.answer = answer
                        gate.answered_at = now
                        gate.answered_by = answered_by
                        if gate.kind == "proposal":
                            approve = self._approve_answer(answer)
                            if approve is None:
                                return {"accepted": False, "gate_id": gate_id,
                                        "status": "rejected", "reason": "bad_proposal_answer"}
                            task.status = "active" if approve else "cancelled"
                            task.status_reason = ("proposal_approved" if approve
                                                  else "proposal_rejected")
                            task.finished_at = None if approve else now
                            if not approve:
                                await write_back_task(session, task)
                        elif gate.kind == "submit":
                            submit = self._approve_answer(answer)
                            if submit is None:
                                return {"accepted": False, "gate_id": gate_id,
                                        "status": "rejected",
                                        "reason": "bad_submit_answer"}
                            if submit:
                                task.status = "active"
                                task.status_reason = "submit_approved"
                                task.finished_at = None
                                source_ref = dict(task.source_ref or {})
                                if (source_ref.get("action") == "submit"
                                        and (gate.payload or {}).get(
                                            "warning") in {
                                                "unverified_submit",
                                                "unreviewed_submit"}):
                                    source_ref["warned"] = True
                                    source_ref["warning_gate_id"] = gate.gate_id
                                    source_ref["warning_answered_by"] = answered_by
                                    task.source_ref = source_ref
                            else:
                                task.status = "cancelled"
                                task.status_reason = "submit_cancelled"
                                task.finished_at = now
                        elif gate.kind in ("retry", "loop_escalation"):
                            retry = self._retry_answer(answer)
                            if retry is None:
                                return {"accepted": False, "gate_id": gate_id,
                                        "status": "rejected",
                                        "reason": "bad_retry_answer"}
                            if retry:
                                task.status = "active"
                                task.status_reason = "manual_retry"
                                # 人工选择重试：允许再跑一次，不重置 attempt
                                task.max_attempts = max(
                                    int(task.max_attempts or 3),
                                    int(task.attempt or 0) + 1)
                                task.finished_at = None
                            else:
                                task.status = "failed"
                                task.status_reason = f"{gate.kind}_stopped"
                                task.finished_at = now
                                await write_back_task(session, task)
                        else:
                            # T15：run 已结束 → 回 active，下次调度起新 run
                            task.status = "active"
                            task.status_reason = "gate_answered"
                            task.finished_at = None
                        ended_task_status = task.status
                        ended_task_id = task.task_id
                        task.updated_at = now
                        workspace_id = task.workspace_id
                        ended_run_id = run_id or ""
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 gate 失败：%s: %s", type(exc).__name__, exc)
            return {"accepted": False, "gate_id": gate_id,
                    "status": "rejected", "reason": "gate_query_failed"}

        if paused_run_id:
            resume_answer = answer
            if paused_gate_kind == "submit":
                acquired = await self._acquire_submit_lease(
                    paused_run_id, paused_task_id, paused_gate_payload)
                if not acquired:
                    return {"accepted": False, "gate_id": gate_id,
                            "status": "rejected", "reason": "submit_lease_busy"}
                approved = self._approve_answer(answer)
                if approved is not None:
                    # CVA 的 ver_submit 只认 yes/no
                    resume_answer = "yes" if approved else "no"
            result = await self.resume_run(
                paused_run_id, resume_answer, answered_by=answered_by)
            if not result.get("accepted"):
                await self._release_submit_lease(paused_run_id)
            else:
                await notice_service.resolve_gate_notices(paused_task_id)
            result["gate_id"] = gate_id
            return result
        if ended_run_id and workspace_id:
            await self._release_lease(
                f"workspace:{workspace_id}:writer", ended_run_id)
        await notice_service.resolve_gate_notices(ended_task_id)
        self.wake()
        return {"accepted": True, "gate_id": gate_id,
                "status": ended_task_status, "reason": None}

    async def cancel_task(self, task_id: str, admin_id: int) -> dict[str, Any]:
        """取消排队/待人工任务；running 走 asyncio 取消并落 cancelled。"""
        now = _now()
        release: tuple[str, str] | None = None
        running_run_id = ""
        has_worker = False
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(select(WorkTask).where(
                        and_(
                            WorkTask.task_id == task_id,
                            WorkTask.admin_id == int(admin_id),
                        )
                    ))
                    if task is None:
                        return {"accepted": False, "status": "rejected",
                                "reason": "task_not_found"}
                    if task.status in _TERMINAL:
                        return {"accepted": False, "status": "rejected",
                                "reason": f"task_{task.status}"}
                    if task.status == "running":
                        running_run_id = str(task.current_run_id or "")
                        if not running_run_id:
                            return {"accepted": False, "status": "rejected",
                                    "reason": "run_not_found"}
                        has_worker = running_run_id in self._worker_by_run
                        if has_worker:
                            run = await session.scalar(select(WorkRun).where(
                                WorkRun.run_id == running_run_id))
                            if run is not None:
                                run.progress = {
                                    **(run.progress or {}),
                                    "cancel_requested": True,
                                }
                            task.status_reason = "cancel_requested"
                            task.updated_at = now
                        gate = None
                    else:
                        gate = await session.scalar(select(WorkGate).where(
                            and_(
                                WorkGate.task_id == task_id,
                                WorkGate.status == "open",
                            )
                        ))
                    if gate is not None:
                        gate.status = "cancelled"
                    if not running_run_id:
                        if task.current_run_id:
                            run = await session.scalar(select(WorkRun).where(
                                WorkRun.run_id == task.current_run_id))
                            if run is not None and run.status == "paused":
                                run.status = "cancelled"
                                run.outcome = "cancelled"
                                run.ended_at = now
                                release = (f"workspace:{task.workspace_id}:writer",
                                           run.run_id)
                        task.status = "cancelled"
                        task.status_reason = "cancelled_by_user"
                        task.finished_at = now
                        task.updated_at = now
                        add_notice(
                            session, task_id=task_id, admin_id=int(admin_id),
                            kind="info", headline=f"任务已取消：{task.title}",
                            event_thread_id=task.origin_thread_id,
                        )
                        await write_back_task(session, task)
        except Exception as exc:  # noqa: BLE001
            logger.warning("取消任务失败：%s: %s", type(exc).__name__, exc)
            return {"accepted": False, "status": "rejected",
                    "reason": "cancel_failed"}
        if running_run_id:
            if has_worker:
                # 协作取消：等 worker 在下一个模型/工具边界自己抛 CancelledError
                timer = asyncio.create_task(
                    self._cancel_after(running_run_id, _cancel_grace()),
                    name=f"CancelGrace:{running_run_id}",
                )
                self._timers.add(timer)
                timer.add_done_callback(self._timers.discard)
                await notice_service.resolve_gate_notices(task_id)
                return {"accepted": True, "task_id": task_id,
                        "run_id": running_run_id, "status": "cancelling",
                        "reason": None}
            await self._abort_run(
                running_run_id, reason="cancel_requested",
                task_status="cancelled", run_status="cancelled")
            await notice_service.resolve_gate_notices(task_id)
            return {"accepted": True, "task_id": task_id,
                    "run_id": running_run_id, "status": "cancelled",
                    "reason": None}
        if release is not None:
            await self._release_lease(*release)
        await notice_service.resolve_gate_notices(task_id)
        await send_task_event(str(admin_id), {
            "type": "task", "task_id": task_id, "status": "cancelled",
        })
        self.wake()
        return {"accepted": True, "task_id": task_id,
                "status": "cancelled", "reason": None}

    async def reopen_task(self, task_id: str, admin_id: int) -> dict[str, Any]:
        """T18：人显式重开终态任务；attempt 归零，旧 run 保留。"""
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == task_id,
                        WorkTask.admin_id == int(admin_id),
                    ))
                    if task is None:
                        return {"accepted": False, "reason": "task_not_found"}
                    if task.status not in _TERMINAL:
                        return {"accepted": False, "reason": "task_not_terminal"}
                    task.status = "active"
                    task.status_reason = "reopened"
                    task.attempt = 0
                    task.finished_at = None
                    task.archived_at = None
                    task.source_ref = {
                        key: value
                        for key, value in (task.source_ref or {}).items()
                        if key not in ("retry_stage", "verify_retry_count")
                    }
                    task.updated_at = now
                    add_notice(
                        session, task_id=task_id, admin_id=int(admin_id),
                        kind="info", headline=f"任务已重开：{task.title}",
                        event_thread_id=task.origin_thread_id,
                    )
        except Exception as exc:  # noqa: BLE001
            logger.warning("重开任务失败：%s: %s", type(exc).__name__, exc)
            return {"accepted": False, "reason": "reopen_failed"}
        await send_task_event(str(admin_id), {
            "type": "task", "task_id": task_id, "status": "active",
        })
        self.wake()
        return {"accepted": True, "task_id": task_id, "status": "active"}

    @staticmethod
    async def archive_task(task_id: str, admin_id: int) -> dict[str, Any]:
        """T19：归档终态任务；只加 archived_at，不改 status。"""
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == task_id,
                        WorkTask.admin_id == int(admin_id),
                    ))
                    if task is None:
                        return {"accepted": False, "reason": "task_not_found"}
                    if task.status not in _TERMINAL:
                        return {"accepted": False, "reason": "task_not_terminal"}
                    task.archived_at = now
                    task.updated_at = now
        except Exception as exc:  # noqa: BLE001
            logger.warning("归档任务失败：%s: %s", type(exc).__name__, exc)
            return {"accepted": False, "reason": "archive_failed"}
        await notice_service.resolve_gate_notices(task_id)
        return {"accepted": True, "task_id": task_id,
                "archived_at": now.isoformat()}

    @staticmethod
    async def unbind_task(
            task_id: str, admin_id: int, *, checkpointer=None,
    ) -> dict[str, Any]:
        """C §1.8：删 gate/report/digest/notice/memory/submit/run + worker thread，留精简卡。"""
        thread_ids: list[str] = []
        now = _now()
        counts = {"reports": 0, "gates": 0, "notices": 0,
                  "digests": 0, "memories": 0, "submits": 0, "runs": 0}
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == task_id,
                        WorkTask.admin_id == int(admin_id),
                    ))
                    if task is None:
                        return {"ok": False, "reason": "task_not_found"}
                    if task.status == "running":
                        return {"ok": False, "reason": "task_running"}
                    runs = (await session.scalars(select(WorkRun).where(
                        WorkRun.task_id == task_id))).all()
                    thread_ids = [run.thread_id for run in runs if run.thread_id]
                    for run in runs:
                        if not run.thread_id:
                            continue
                        thread_ids.append(dev_thread_id(task_id, run.run_id))
                        thread_ids.append(verify_thread_id(task_id, run.run_id))
                        thread_ids.append(analysis_thread_id(task_id, run.run_id))
                        thread_ids.append(summary_thread_id(task_id, run.run_id))
                    for model, key in (
                            (WorkReport, "reports"), (WorkGate, "gates"),
                            (WorkNotice, "notices"), (WorkDigest, "digests"),
                            (WorkMemory, "memories"), (WorkSubmit, "submits"),
                            (WorkLease, None), (WorkRun, "runs")):
                        if key is None:
                            await session.execute(delete(model).where(
                                model.task_id == task_id))
                            continue
                        result = await session.execute(delete(model).where(
                            model.task_id == task_id))
                        counts[key] = int(result.rowcount or 0)
                    task.archived_at = now
                    task.current_run_id = None
                    task.goal = ""
                    task.constraints = ""
                    task.acceptance = ""
                    task.headline = ""
                    task.source_ref = {}
                    if task.status not in _TERMINAL:
                        task.status = "cancelled"
                        task.status_reason = "unbound"
                        task.finished_at = now
                    task.updated_at = now
        except Exception as exc:  # noqa: BLE001
            logger.warning("解绑任务失败：%s: %s", type(exc).__name__, exc)
            return {"ok": False, "reason": "unbind_failed"}

        deleted_threads = 0
        if checkpointer is not None:
            for thread_id in thread_ids:
                try:
                    await checkpointer.adelete_thread(thread_id)
                    deleted_threads += 1
                except Exception as exc:  # noqa: BLE001
                    logger.warning("删除 worker thread 失败 %s: %s",
                                   thread_id, type(exc).__name__)
        return {"ok": True, "task_id": task_id,
                "threads_deleted": deleted_threads, "deleted": counts}

    async def unbind_workspace(
            self, workspace_id: str, admin_id: int, *, checkpointer=None,
    ) -> dict[str, Any]:
        """C §1.8：逐任务解绑，workspace 行保留为精简记录。"""
        try:
            async with AsyncSessionLocal() as session:
                workspace = await session.scalar(select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == workspace_id,
                    WorkWorkspace.admin_id == int(admin_id),
                ))
                if workspace is None:
                    return {"ok": False, "reason": "workspace_not_found"}
                task_ids = [row for row in (await session.scalars(
                    select(WorkTask.task_id).where(
                        WorkTask.workspace_id == workspace_id)
                )).all()]
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取解绑工作区失败：%s: %s", type(exc).__name__, exc)
            return {"ok": False, "reason": "unbind_failed"}

        results = []
        for task_id in task_ids:
            result = await self.unbind_task(
                task_id, admin_id, checkpointer=checkpointer)
            results.append({"task_id": task_id, **result})
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    workspace = await session.scalar(select(WorkWorkspace).where(
                        WorkWorkspace.workspace_id == workspace_id,
                        WorkWorkspace.admin_id == int(admin_id),
                    ))
                    if workspace is not None:
                        workspace.status = "archived"
                        workspace.archived_at = now
                        workspace.updated_at = now
        except Exception as exc:  # noqa: BLE001
            logger.warning("归档工作区失败：%s: %s", type(exc).__name__, exc)
        return {"ok": True, "workspace_id": workspace_id, "tasks": results}

    @staticmethod
    async def _get_task(task_id: str) -> dict[str, Any] | None:
        try:
            async with AsyncSessionLocal() as session:
                task = await session.scalar(
                    select(WorkTask).where(WorkTask.task_id == task_id)
                )
                if task is None:
                    return None
                return {
                    "task_id": task.task_id,
                    "workspace_id": task.workspace_id,
                    "status": task.status,
                    "current_run_id": task.current_run_id,
                }
        except Exception as exc:  # noqa: BLE001
            logger.warning("查询 task 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def _queue_pos(task_id: str) -> int | None:
        try:
            async with AsyncSessionLocal() as session:
                rows = (await session.scalars(
                    select(WorkTask.task_id)
                    .where(WorkTask.status == "active")
                    .order_by(WorkTask.pin_next.desc(), WorkTask.priority.desc(),
                              WorkTask.enqueued_at.asc(), WorkTask.task_id.asc())
                )).all()
                return rows.index(task_id) + 1 if task_id in rows else None
        except Exception:  # noqa: BLE001
            return None

    async def _loop(self) -> None:
        logger.info("WorkSupervisor driver 已启动")
        last_recover = 0.0
        last_remind = 0.0
        last_checker_scan = 0.0
        last_watchdog = 0.0
        try:
            while True:
                loop_now = asyncio.get_running_loop().time()
                if loop_now - last_recover >= 30:
                    try:
                        await self.recover()
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("周期恢复失败：%s: %s", type(exc).__name__, exc)
                    last_recover = loop_now
                if loop_now - last_remind >= 30:
                    try:
                        await self._remind_gates()
                        await self._remind_checker()
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("提醒扫描失败：%s: %s", type(exc).__name__, exc)
                    last_remind = loop_now
                if loop_now - last_checker_scan >= 60:
                    try:
                        created = await scan_checker_proposals()
                        if created:
                            self.wake()
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("checker 提案扫描失败：%s: %s",
                                       type(exc).__name__, exc)
                    last_checker_scan = loop_now
                if loop_now - last_watchdog >= _watchdog_interval():
                    try:
                        await self._watchdog_once()
                    except Exception as exc:  # noqa: BLE001
                        logger.warning("watchdog 扫描失败：%s: %s",
                                       type(exc).__name__, exc)
                    last_watchdog = loop_now
                try:
                    await self._schedule_once()
                except Exception as exc:  # noqa: BLE001
                    logger.warning("队列扫描失败：%s: %s", type(exc).__name__, exc)
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    pass
                self._wake.clear()
        except asyncio.CancelledError:
            raise
        finally:
            logger.info("WorkSupervisor driver 已停止")

    async def _schedule_once(self) -> int:
        if not self.running:
            return 0
        try:
            async with AsyncSessionLocal() as session:
                task_ids = (await session.scalars(
                    select(WorkTask.task_id)
                    .where(WorkTask.status == "active")
                    .order_by(WorkTask.pin_next.desc(), WorkTask.priority.desc(),
                              WorkTask.enqueued_at.asc(), WorkTask.task_id.asc())
                    .limit(20)
                )).all()
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取 active 队列失败：%s: %s", type(exc).__name__, exc)
            return 0

        started = 0
        for task_id in task_ids:
            if len(self._workers) >= self._concurrency:
                break
            claim = await self._claim(task_id)
            if claim is None:
                continue
            fut = self._started.pop(task_id, None)
            if fut is not None and not fut.done():
                fut.set_result(claim["run"]["run_id"])
            run_id = claim["run"]["run_id"]
            worker = asyncio.create_task(
                self._run_worker(claim), name=f"WorkRun:{run_id}"
            )
            self._workers.add(worker)
            self._worker_by_run[run_id] = worker

            def _worker_done(_task, _run_id=run_id, _worker=worker):
                self._workers.discard(_worker)
                if self._worker_by_run.get(_run_id) is _worker:
                    self._worker_by_run.pop(_run_id, None)

            worker.add_done_callback(_worker_done)
            started += 1
        return started

    async def _claim(self, task_id: str) -> dict[str, Any] | None:
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.task_id == task_id)
                        .with_for_update(skip_locked=True)
                    )
                    if task is None or task.status != "active":
                        return None
                    active_run = await session.scalar(
                        select(WorkRun.id).where(
                            and_(
                                WorkRun.task_id == task_id,
                                WorkRun.status.in_(("running", "paused")),
                            )
                        )
                    )
                    if active_run is not None:
                        return None
                    lease_key = f"workspace:{task.workspace_id}:writer"
                    lease = await session.scalar(
                        select(WorkLease.id).where(
                            and_(
                                WorkLease.lease_key == lease_key,
                                WorkLease.released_at.is_(None),
                            )
                        )
                    )
                    if lease is not None:
                        return None
                    if int(task.attempt or 0) >= int(task.max_attempts or 3):
                        task.status = "failed"
                        task.status_reason = "max_attempts_exhausted"
                        task.finished_at = now
                        task.updated_at = now
                        return None

                    run_id = str(uuid.uuid4())
                    attempt_no = int(task.attempt or 0) + 1
                    run = WorkRun(
                        run_id=run_id,
                        task_id=task_id,
                        attempt_no=attempt_no,
                        thread_id=f"task:{task_id}:run:{run_id}",
                        status="running",
                        started_at=now,
                        heartbeat_at=now,
                        last_step_at=now,
                        progress={},
                        usage={},
                        env={},
                        created_at=now,
                    )
                    session.add(run)
                    task.attempt = attempt_no
                    task.status = "running"
                    task.status_reason = ""
                    task.current_run_id = run_id
                    task.started_at = now
                    task.updated_at = now
                    session.add(WorkLease(
                        lease_key=lease_key,
                        owner_run_id=run_id,
                        task_id=task_id,
                        acquired_at=now,
                        heartbeat_at=now,
                        expires_at=now + timedelta(seconds=self._lease_ttl),
                    ))
                    workspace = await session.scalar(
                        select(WorkWorkspace).where(
                            WorkWorkspace.workspace_id == task.workspace_id
                        )
                    )
                    task_payload = _task_payload(task, workspace)
                    await session.flush()
                    run_payload = {
                        "run_id": run_id,
                        "task_id": task_id,
                        "attempt_no": attempt_no,
                        "thread_id": run.thread_id,
                        "status": "running",
                        "started_at": now.isoformat(),
                        "lease_key": lease_key,
                    }
        except IntegrityError as exc:
            logger.info("领任务冲突，跳过：%s", exc)
            return None
        except Exception as exc:  # noqa: BLE001
            logger.warning("领任务失败：%s: %s", type(exc).__name__, exc)
            return None
        return {"task": task_payload, "run": run_payload, "lease_key": lease_key}

    async def _run_worker(
            self,
            claim: dict[str, Any],
            *,
            resume: bool = False,
            resume_answer: Any = None,
    ) -> None:
        task = claim["task"]
        run = claim["run"]
        lease_key = claim["lease_key"]
        heartbeat = asyncio.create_task(
            self._lease_heartbeat(lease_key, run["run_id"]),
            name=f"LeaseHeartbeat:{run['run_id']}",
        )
        paused = False
        try:
            try:
                payload = await self._build_input(task, run)
                payload["thread_id"] = run["thread_id"]
                if resume:
                    payload["mode"] = "resume"
                    payload["answer"] = resume_answer
                if self._runner is None:
                    result: Any = {
                        "status": "failed",
                        "error": {"reason": "worker_runner_not_configured"},
                    }
                else:
                    result = await self._runner(payload)
                    if not isinstance(result, dict):
                        result = {"status": "failed", "error": {
                            "reason": f"invalid_envelope:{type(result).__name__}"}}

                interrupts = _interrupt_values(result)
                if interrupts:
                    gate_id = await self._pause(claim, interrupts)
                    if gate_id is not None:
                        paused = True
                        # pause 期间保留工作区写锁；heartbeat 交给 _paused 管理
                        self._paused[run["run_id"]] = {
                            "heartbeat": heartbeat,
                            "lease_key": lease_key,
                            "run_id": run["run_id"],
                        }
                        await send_task_event(task["admin_id"], {
                            "type": "gate", "task_id": task["task_id"],
                            "gate_id": gate_id, "status": "open",
                        })
                    else:
                        await self._finalize(claim, {
                            "status": "failed",
                            "error": {"reason": "gate_create_failed"},
                        })
                else:
                    envelope = result
                    if "status" not in envelope:
                        envelope = {"status": "failed", "error": {
                            "reason": "envelope_missing_status"}}
                    await self._finalize(claim, envelope)
            except asyncio.CancelledError:
                if await self._cancel_requested(run["run_id"]):
                    # 用户取消在安全点生效：正常收尾为 cancelled
                    await self._finalize(claim, {
                        "status": "cancelled",
                        "error": {"reason": "cancel_requested"},
                    })
                # 其它取消（停机）留给下次启动的 recover 标 interrupted
                raise
            except WorkerStageError as exc:
                logger.warning("worker 节点失败 stage=%s type=%s",
                               exc.stage, exc.cause_type)
                if await self._cancel_requested(run["run_id"]):
                    # 用户取消在工具里以 CancelledError 冒出：按取消收尾，不能失败重试
                    await self._finalize(claim, {
                        "status": "cancelled",
                        "error": {"reason": "cancel_requested"},
                    })
                else:
                    await self._finalize(claim, {"status": "failed", "error": {
                        "reason": f"{exc.cause_type}: {exc.cause}"[:2000],
                        "stage": exc.stage,
                        "exception_type": exc.cause_type,
                        "transient": exc.transient,
                    }})
            except Exception as exc:  # noqa: BLE001
                if await self._cancel_requested(run["run_id"]):
                    await self._finalize(claim, {
                        "status": "cancelled",
                        "error": {"reason": "cancel_requested"},
                    })
                else:
                    await self._finalize(claim, {"status": "failed", "error": {
                        "reason": f"{type(exc).__name__}: {exc}"}})
        finally:
            if not paused:
                heartbeat.cancel()
                try:
                    await asyncio.gather(heartbeat, return_exceptions=True)
                except asyncio.CancelledError:
                    pass
                try:
                    await self._release_lease(lease_key, run["run_id"])
                    await self._release_submit_lease(run["run_id"])
                except asyncio.CancelledError:
                    pass
            self.wake()

    async def _build_input(self, task: dict[str, Any], run: dict[str, Any]) -> dict[str, Any]:
        inbox: list[dict[str, Any]] = []
        reports: dict[str, str] = {}
        try:
            async with AsyncSessionLocal() as session:
                turns = (await session.scalars(
                    select(WorkTurn)
                    .where(WorkTurn.task_id == task["task_id"],
                           WorkTurn.consumed_at.is_(None))
                    .order_by(WorkTurn.created_at.asc(), WorkTurn.id.asc())
                )).all()
                for turn in turns:
                    text = str((turn.meta or {}).get("text") or "").strip()
                    if text:
                        inbox.append({
                            "kind": "user_followup",
                            "text": text,
                            "message_id": turn.human_message_id,
                        })
                rows = (await session.scalars(
                    select(WorkReport)
                    .where(WorkReport.task_id == task["task_id"])
                    .order_by(WorkReport.created_at.desc(), WorkReport.id.desc())
                )).all()
                for row in rows:
                    reports.setdefault(row.kind, row.report_id)
        except Exception as exc:  # noqa: BLE001
            logger.warning("组装 run 输入失败：%s: %s", type(exc).__name__, exc)

        app_type = str((task.get("workspace") or {}).get("app_type") or "")
        source_ref = task.get("source_ref") or {}
        action = str(source_ref.get("action") or "run")
        retry_stage = str(source_ref.get("retry_stage") or "")
        if retry_stage == "verify":
            pipeline = ["verify"]
        elif action == "verify":
            pipeline = ["verify"]
        elif action == "submit":
            pipeline = ["submit"]
        else:
            pipeline = (["analysis", "verify"] if app_type == "spark"
                        else ["dev", "verify"])
        failure_brief = await self._failure_brief(str(task["task_id"]))
        payload = {
            "mode": "attempt",
            "pipeline": pipeline,
            "task": task,
            "run_id": run["run_id"],
            "inbox": inbox,
            "reports": reports,
            "failure_brief": failure_brief,
            "budgets": {
                "wall_s": int(_cfg("budget_wall_seconds", 1800)),
                "tool_calls": int(_cfg("budget_tool_calls", 200)),
            },
        }
        if retry_stage == "verify":
            payload["retry_stage"] = "verify"
            payload["retry_hint"] = (
                failure_brief
                or "上一次验证阶段因系统异常中断，代码未修改，请重新验证现有项目。"
            )
        return payload

    @staticmethod
    async def _pause(claim: dict[str, Any], interrupts: list[dict[str, Any]]) -> str | None:
        """worker 中断 → run paused + task waiting_human + 开 gate + notice；保留租约。"""
        task_id = claim["task"]["task_id"]
        run_id = claim["run"]["run_id"]
        kind, question, payload = _gate_meta(interrupts)
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    run = await session.scalar(
                        select(WorkRun).where(WorkRun.run_id == run_id)
                    )
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.task_id == task_id)
                    )
                    if run is None or task is None:
                        return None
                    gate = await session.scalar(
                        select(WorkGate).where(
                            and_(
                                WorkGate.task_id == task_id,
                                WorkGate.status == "open",
                            )
                        )
                    )
                    if gate is None:
                        gate = WorkGate(
                            gate_id=str(uuid.uuid4()),
                            task_id=task_id,
                            run_id=run_id,
                            kind=kind,
                            question=question,
                            payload=payload,
                            options=[],
                            status="open",
                            priority=0,
                            remind_policy={"intervals_s": _reminder_intervals()},
                            remind_count=0,
                            next_remind_at=now + timedelta(
                                seconds=_reminder_intervals()[0]),
                            created_at=now,
                        )
                        session.add(gate)
                    else:
                        gate.run_id = run_id
                        gate.kind = kind
                        gate.question = question
                        gate.payload = payload
                    gate_id = gate.gate_id
                    run.status = "paused"
                    run.gate_id = gate_id
                    run.heartbeat_at = now
                    run.progress = {**(run.progress or {}), "phase": "paused"}
                    task.status = "waiting_human"
                    task.status_reason = "gate_open"
                    task.updated_at = now
                    add_notice(
                        session, task_id=task_id, admin_id=int(task.admin_id),
                        kind="gate", headline=f"等待确认：{question[:500]}",
                        event_thread_id=task.origin_thread_id,
                    )
                    await session.flush()
                    return gate_id
        except IntegrityError as exc:
            logger.info("gate 唯一冲突，复用已有 gate：%s", exc)
            try:
                async with AsyncSessionLocal() as session:
                    gate = await session.scalar(
                        select(WorkGate).where(
                            and_(
                                WorkGate.task_id == task_id,
                                WorkGate.status == "open",
                            )
                        )
                    )
                    return gate.gate_id if gate is not None else None
            except Exception:  # noqa: BLE001
                return None
        except Exception as exc:  # noqa: BLE001
            logger.warning("pause 落库失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def _failure_brief(task_id: str) -> str | None:
        """上一次失败的简报；代码生成，不解析报告结论。"""
        try:
            async with AsyncSessionLocal() as session:
                run = await session.scalar(
                    select(WorkRun).where(
                        and_(
                            WorkRun.task_id == task_id,
                            WorkRun.status.in_(("failed", "cancelled", "interrupted")),
                        )
                    ).order_by(WorkRun.attempt_no.desc()).limit(1)
                )
                if run is None:
                    return None
                reports = (await session.scalars(
                    select(WorkReport).where(WorkReport.run_id == run.run_id)
                    .order_by(WorkReport.created_at)
                )).all()
                error = run.error if isinstance(run.error, dict) else {}
                reason = str(error.get("reason") or error.get("message") or "未知失败")
                lines = [
                    f"[上次尝试] attempt {run.attempt_no}",
                    f"失败：{reason}",
                ]
                if error.get("stage"):
                    lines.append(f"失败阶段：{error['stage']}")
                if error.get("exception_type"):
                    lines.append(f"异常类型：{error['exception_type']}")
                for report in reports:
                    if report.kind in ("dev", "analysis", "verify"):
                        text = str(report.content_md or "").strip()
                        if text:
                            lines.append(f"{report.kind} 报告摘要：{text[:800]}")
                lines.append("本次要求：不要重复上次已经失败的做法。")
                return "\n".join(lines)[:4000]
        except Exception as exc:  # noqa: BLE001
            logger.warning("生成 failure brief 失败：%s: %s", type(exc).__name__, exc)
            return None

    @staticmethod
    async def _finalize(claim: dict[str, Any], envelope: dict[str, Any]) -> None:
        task_id = claim["task"]["task_id"]
        run_id = claim["run"]["run_id"]
        attempt = int(claim["run"]["attempt_no"])
        max_attempts = int(claim["task"]["max_attempts"])
        envelope_status = str(envelope.get("status") or "failed")
        run_status, outcome = run_result_status(envelope_status)
        error = envelope.get("error") if isinstance(envelope.get("error"), dict) else None
        source_ref = claim["task"].get("source_ref") or {}
        action = str(source_ref.get("action") or "run")
        current_retry_stage = str(source_ref.get("retry_stage") or "")
        failed_stage = str((error or {}).get("stage") or "")
        task_status = next_task_status(
            envelope_status, attempt, max_attempts,
            action=action, failed_stage=failed_stage,
            retry_stage=current_retry_stage,
        )
        next_retry_stage = "verify" if (
            task_status == "active"
            and failed_stage == "verify"
            and action == "run"
            and current_retry_stage != "verify"
        ) else ""
        reason = ""
        if error:
            reason = str(error.get("reason") or error.get("message") or "run_failed")
        elif task_status == "active":
            reason = "retry_after_failure"
        now = _now()
        ok = False
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    run = await session.scalar(
                        select(WorkRun).where(WorkRun.run_id == run_id)
                    )
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.task_id == task_id)
                    )
                    if run is None or task is None:
                        return
                    # watchdog/cancel 已经收尾过：worker 的迟到 finalize 不能覆盖
                    if run.status not in ("running", "paused"):
                        return
                    run.status = run_status
                    run.outcome = outcome
                    run.ended_at = now
                    run.heartbeat_at = now
                    run.last_step_at = now
                    run.usage = envelope.get("usage") or {}
                    run.error = error or (
                        {"reason": reason or "run_failed"}
                        if outcome == "failed" else None)
                    run.progress = {
                        **(run.progress or {}),
                        "phase": "finalized",
                        "failure_stage": failed_stage,
                    }
                    task.status = task_status
                    task.status_reason = reason
                    ref = dict(task.source_ref or {})
                    if next_retry_stage:
                        ref["retry_stage"] = next_retry_stage
                        ref["verify_retry_count"] = int(
                            ref.get("verify_retry_count") or 0) + 1
                        task.status_reason = "verify_retry_scheduled"
                    else:
                        ref.pop("retry_stage", None)
                        ref.pop("verify_retry_count", None)
                    task.source_ref = ref
                    task.updated_at = now
                    if envelope.get("headline"):
                        task.headline = str(envelope["headline"])[:2000]
                    task.finished_at = now if task_status in _TERMINAL else None
                    if task_status in _TERMINAL:
                        # 完成/失败信号：前端 WS / router 尾部 notice 都从这里读
                        add_notice(
                            session, task_id=task_id, admin_id=int(task.admin_id),
                            kind="completed" if task_status == "completed" else "failed",
                            headline=f"{task.title}：{task.headline or task_status}",
                            event_thread_id=task.origin_thread_id,
                        )
                        await write_back_task(session, task)

                    persisted: list[dict[str, str]] = []
                    for report in envelope.get("reports") or []:
                        if not isinstance(report, dict):
                            continue
                        report_id = str(report.get("report_id") or uuid.uuid4())
                        exists = await session.scalar(
                            select(WorkReport.id).where(WorkReport.report_id == report_id)
                        )
                        if exists is not None:
                            continue
                        kind = str(report.get("kind") or "summary")
                        content_md = str(report.get("content_md") or "")
                        session.add(WorkReport(
                            report_id=report_id,
                            task_id=task_id,
                            run_id=run_id,
                            kind=kind,
                            content_md=content_md,
                            meta=report.get("meta") or {},
                            created_at=now,
                        ))
                        persisted.append({
                            "report_id": report_id,
                            "kind": kind,
                            "content_md": content_md,
                        })
                    summary_report = next(
                        (item for item in persisted if item["kind"] == "summary"),
                        None,
                    )
                    if summary_report is not None:
                        # digest 只是 summary 的任务级投影；投影失败不能影响 run/report 收尾。
                        digest = None
                        try:
                            async with session.begin_nested():
                                latest = await session.scalar(
                                    select(func.max(WorkDigest.version)).where(
                                        WorkDigest.task_id == task_id)
                                )
                                digest = WorkDigest(
                                    task_id=task_id,
                                    version=int(latest or 0) + 1,
                                    input_reports=[item["report_id"] for item in persisted],
                                    headline=_digest_headline(
                                        summary_report["content_md"],
                                        str(envelope.get("headline") or ""),
                                    ),
                                    content_md=summary_report["content_md"],
                                    created_at=now,
                                )
                                session.add(digest)
                        except Exception as exc:  # noqa: BLE001
                            if digest is not None:
                                try:
                                    session.expunge(digest)
                                except Exception:  # noqa: BLE001
                                    pass
                            logger.warning("写 digest 投影失败：%s: %s",
                                           type(exc).__name__, exc)
            ok = True
        except Exception as exc:  # noqa: BLE001
            logger.error("写 run/task 收尾失败：%s: %s", type(exc).__name__, exc)
        if ok and task_status in _TERMINAL:
            await send_task_event(claim["task"]["admin_id"], {
                "type": "task", "task_id": task_id, "status": task_status,
                "headline": envelope.get("headline") or "",
            })

    async def _watchdog_once(self, *, run_ids: list[str] | None = None) -> None:
        """心跳超时 + 滑窗环检测；只扫 running run。"""
        now = _now()
        window_size = _loop_window()
        threshold = _loop_threshold()
        try:
            async with AsyncSessionLocal() as session:
                stmt = select(WorkRun).where(WorkRun.status == "running")
                if run_ids:
                    stmt = stmt.where(WorkRun.run_id.in_(run_ids))
                runs = (await session.scalars(
                    stmt.order_by(WorkRun.id.asc()).limit(50)
                )).all()
                snapshots = []
                for run in runs:
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == run.task_id))
                    if task is None:
                        continue
                    snapshots.append({
                        "run_id": run.run_id,
                        "task_id": run.task_id,
                        "thread_id": run.thread_id,
                        "attempt_no": int(run.attempt_no or 0),
                        "max_attempts": int(task.max_attempts or 3),
                        "admin_id": int(task.admin_id),
                        "task_title": task.title or "",
                        "last_step_at": run.last_step_at or run.started_at,
                        "progress": dict(run.progress or {}),
                    })
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取 watchdog run 失败：%s: %s", type(exc).__name__, exc)
            return

        for snap in snapshots:
            progress = snap.get("progress", {})
            if progress.get("loop_triggered"):
                continue
            last_step = snap["last_step_at"]
            if last_step is not None and (
                    now - last_step).total_seconds() > _hang_timeout():
                await self._abort_run(
                    snap["run_id"], reason="heartbeat_timeout")
                continue

            window = list(progress.get("loop_window") or [])
            processed = int(progress.get("processed_trace_seq") or 0)
            try:
                async with AsyncSessionLocal() as session:
                    if not window and not processed:
                        recent = (await session.scalars(
                            select(ToolTraceInfo).where(
                                ToolTraceInfo.thread_id == snap["thread_id"]
                            ).order_by(ToolTraceInfo.id.desc())
                            .limit(window_size)
                        )).all()
                        for trace in reversed(recent):
                            window.append({
                                "step": int(trace.id),
                                "sig": trace_signature(trace),
                            })
                        if recent:
                            processed = int(recent[0].id)
                    traces = (await session.scalars(
                        select(ToolTraceInfo).where(
                            ToolTraceInfo.thread_id == snap["thread_id"],
                            ToolTraceInfo.id > processed,
                        ).order_by(ToolTraceInfo.id.asc()).limit(200)
                    )).all()
            except Exception as exc:  # noqa: BLE001
                logger.warning("读取 tool_trace 失败：%s: %s",
                               type(exc).__name__, exc)
                continue

            last_cycle_end = int(progress.get("last_cycle_end_step") or 0)
            loop_hash = str(progress.get("loop_last_hash") or "")
            repeat = int(progress.get("loop_repeat") or 0)
            triggered = False
            cycle: dict[str, Any] | None = None
            for trace in traces:
                if str(trace.status or "") == "running":
                    # 工具还没结束：先不消费，下一轮读最终输出
                    break
                window.append({
                    "step": int(trace.id),
                    "sig": trace_signature(trace),
                })
                if len(window) > window_size:
                    window = window[-window_size:]
                processed = int(trace.id)
                found = detect_cycle(window, max_period=window_size // 2)
                if found is None or found["end_step"] <= last_cycle_end:
                    continue
                last_cycle_end = found["end_step"]
                if found["cycle_hash"] == loop_hash:
                    repeat += 1
                else:
                    loop_hash = found["cycle_hash"]
                    repeat = 1
                if repeat >= threshold:
                    triggered = True
                    cycle = found
                    break

            new_progress = {
                **progress,
                "processed_trace_seq": processed,
                "loop_window": window,
                "loop_last_hash": loop_hash,
                "loop_repeat": repeat,
                "last_cycle_end_step": last_cycle_end,
                "loop_triggered": bool(progress.get("loop_triggered") or triggered),
            }
            try:
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        run = await session.scalar(select(WorkRun).where(
                            WorkRun.run_id == snap["run_id"],
                            WorkRun.status == "running",
                        ))
                        if run is not None:
                            run.progress = new_progress
            except Exception as exc:  # noqa: BLE001
                logger.warning("写 loop progress 失败：%s: %s",
                               type(exc).__name__, exc)
            if triggered:
                await self._abort_run(
                    snap["run_id"], reason="loop_detected", cycle=cycle)

    async def _abort_run(
            self, run_id: str, *, reason: str,
            cycle: dict[str, Any] | None = None,
            task_status: str | None = None,
            run_status: str = "failed",
    ) -> None:
        """取消 worker、落 run/task 状态、按 attempt 升级 loop gate。"""
        worker = self._worker_by_run.pop(run_id, None)
        if worker is not None:
            worker.cancel()
        now = _now()
        admin_id = 0
        workspace_id = ""
        task_id = ""
        final_task_status = task_status
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    run = await session.scalar(select(WorkRun).where(
                        WorkRun.run_id == run_id))
                    if run is None or run.status not in ("running", "paused"):
                        return
                    task = await session.scalar(select(WorkTask).where(
                        WorkTask.task_id == run.task_id))
                    if task is None:
                        return
                    admin_id = int(task.admin_id)
                    workspace_id = task.workspace_id
                    task_id = task.task_id
                    attempt = int(run.attempt_no or task.attempt or 0)
                    max_attempts = int(task.max_attempts or 3)
                    if final_task_status is None:
                        if attempt < max_attempts:
                            final_task_status = "active"
                        elif reason == "loop_detected":
                            final_task_status = "waiting_human"
                        else:
                            final_task_status = "failed"
                    run.status = run_status
                    run.outcome = ("cancelled" if run_status == "cancelled"
                                   else ("failed" if run_status == "failed"
                                         else "needs_human"))
                    run.ended_at = now
                    run.heartbeat_at = now
                    run.error = {
                        "reason": reason,
                        **({"cycle": cycle} if cycle else {}),
                    }
                    run.progress = {
                        **(run.progress or {}),
                        "phase": "aborted",
                        "abort_reason": reason,
                        **({"loop_triggered": True} if reason == "loop_detected" else {}),
                    }
                    task.status = final_task_status
                    task.status_reason = reason
                    task.updated_at = now
                    task.finished_at = (now if final_task_status in _TERMINAL
                                        else None)
                    if reason == "loop_detected" and attempt >= max_attempts:
                        gate_id = str(uuid.uuid4())
                        session.add(WorkGate(
                            gate_id=gate_id,
                            task_id=task_id,
                            run_id=run_id,
                            kind="loop_escalation",
                            question="检测到重复环且重试次数已用尽，是否换方案重试？",
                            payload={"cycle": cycle or {},
                                     "attempt": attempt,
                                     "reason": reason},
                            options=["换方案重试", "停止"],
                            status="open",
                            priority=0,
                            remind_policy={"intervals_s": _reminder_intervals()},
                            remind_count=0,
                            next_remind_at=now + timedelta(
                                seconds=_reminder_intervals()[0]),
                            created_at=now,
                        ))
                    add_notice(
                        session, task_id=task_id, admin_id=admin_id,
                        kind=("failed" if final_task_status in ("failed", "cancelled")
                              else "info"),
                        headline=f"任务中断（{reason}）：{task.title}"[:500],
                        event_thread_id=task.origin_thread_id,
                    )
                    await write_back_task(session, task)
        except Exception as exc:  # noqa: BLE001
            logger.warning("中止 run 失败：%s: %s", type(exc).__name__, exc)
            return
        if workspace_id:
            await self._release_lease(
                f"workspace:{workspace_id}:writer", run_id)
        await self._release_submit_lease(run_id)
        if admin_id:
            await send_task_event(str(admin_id), {
                "type": "task", "task_id": task_id,
                "status": final_task_status or "failed",
                "reason": reason,
            })
        self.wake()

    @staticmethod
    async def _cancel_requested(run_id: str) -> bool:
        try:
            async with AsyncSessionLocal() as session:
                run = await session.scalar(select(WorkRun).where(
                    WorkRun.run_id == run_id))
                return bool(run is not None
                            and (run.progress or {}).get("cancel_requested"))
        except Exception:  # noqa: BLE001
            return False

    async def _cancel_after(self, run_id: str, grace: int) -> None:
        """协作取消的超时兜底：worker 一直不经过安全点时强制 abort。"""
        try:
            await asyncio.sleep(grace)
            if await self._cancel_requested(run_id):
                await self._abort_run(
                    run_id, reason="cancel_requested",
                    task_status="cancelled", run_status="cancelled")
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.warning("取消兜底失败：%s: %s", type(exc).__name__, exc)

    @staticmethod
    async def _remind_gates() -> None:
        now = _now()
        rows: list[dict[str, Any]] = []
        try:
            async with AsyncSessionLocal() as session:
                gates = (await session.scalars(
                    select(WorkGate).where(
                        WorkGate.status == "open",
                        WorkGate.next_remind_at.is_not(None),
                        WorkGate.next_remind_at <= now,
                    ).limit(50)
                )).all()
                task_ids = [gate.task_id for gate in gates]
                tasks = (await session.scalars(
                    select(WorkTask).where(WorkTask.task_id.in_(task_ids))
                )).all() if task_ids else []
                task_map = {task.task_id: task for task in tasks}
                for gate in gates:
                    task = task_map.get(gate.task_id)
                    if task is None:
                        continue
                    rows.append({
                        "gate_id": gate.gate_id,
                        "task_id": gate.task_id,
                        "admin_id": int(task.admin_id),
                        "task_title": task.title or task.task_id,
                        "question": gate.question or "",
                        "remind_count": int(gate.remind_count or 0),
                        "remind_policy": gate.remind_policy or {},
                    })
        except Exception as exc:  # noqa: BLE001
            logger.warning("读取待提醒 gate 失败：%s: %s", type(exc).__name__, exc)
            return
        feishu_uri = str((config.get("feishu") or {}).get("uri") or "")
        for row in rows:
            raw = row["remind_policy"].get("intervals_s") or _reminder_intervals()
            try:
                intervals = [int(item) for item in raw if int(item) > 0]
            except (TypeError, ValueError):
                intervals = _reminder_intervals()
            if not intervals:
                intervals = _reminder_intervals()
            count = row["remind_count"]
            next_at = now + timedelta(
                seconds=intervals[min(count, len(intervals) - 1)])
            headline = f"提醒：{row['question'][:200]}"
            await send_task_event(row["admin_id"], {
                "type": "reminder", "task_id": row["task_id"],
                "gate_id": row["gate_id"], "headline": headline,
            })
            if feishu_uri:
                await asyncio.to_thread(
                    send_feishu_text,
                    f"[任务提醒] {row['task_title']} 等待确认："
                    f"{row['question'][:300]}")
            try:
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        gate = await session.scalar(select(WorkGate).where(
                            WorkGate.gate_id == row["gate_id"],
                            WorkGate.status == "open",
                        ))
                        if gate is None:
                            continue
                        gate.remind_count = count + 1
                        gate.next_remind_at = next_at
                        add_notice(
                            session, task_id=row["task_id"],
                            admin_id=row["admin_id"], kind="reminder",
                            headline=headline)
            except Exception as exc:  # noqa: BLE001
                logger.warning("写 gate 提醒失败：%s: %s",
                               type(exc).__name__, exc)

    async def _remind_checker(self) -> None:
        groups = await pending_checker_groups()
        if not groups:
            return
        now_ts = _now().timestamp()
        feishu_uri = str((config.get("feishu") or {}).get("uri") or "")
        raw = _cfg("checker_intervals_s", [3600, 14400, 86400])
        try:
            intervals = [int(item) for item in (raw or []) if int(item) > 0]
        except (TypeError, ValueError):
            intervals = [3600, 14400, 86400]
        if not intervals:
            intervals = [3600, 14400, 86400]
        for group in groups:
            key = (str(group["app_id"]), str(group["check_type"]))
            state = self._checker_reminders.setdefault(
                key, {"count": 0, "last": 0.0})
            idx = min(int(state["count"]), len(intervals) - 1)
            if state["last"] and now_ts - float(state["last"]) < intervals[idx]:
                continue
            text = (f"[checker] {group['app_id']} {group.get('app_type') or ''} "
                    f"{group['check_type']}: "
                    f"{str(group.get('check_describe') or '')[:300]}"
                    f"（repeat={group.get('repeat_count')}，请在任务板分配工作区）")
            if feishu_uri:
                await asyncio.to_thread(send_feishu_text, text)
            await send_json_to_all({
                "type": "checker.pending",
                "app_id": group["app_id"],
                "app_type": group.get("app_type"),
                "check_type": group["check_type"],
                "error_type": group.get("error_type"),
                "check_describe": group.get("check_describe"),
                "repeat_count": group.get("repeat_count"),
            }, min_permission=1)
            state["count"] = int(state["count"]) + 1
            state["last"] = now_ts
            self._checker_reminders[key] = state

    @staticmethod
    def _submit_lease_key(payload: dict[str, Any]) -> str:
        app_type = str((payload or {}).get("app_type") or "").lower()
        app_name = str((payload or {}).get("app_name") or "").strip()
        if not app_type or not app_name:
            return ""
        return f"app:{app_type}:{app_name}:submit"

    async def _acquire_submit_lease(
            self, run_id: str, task_id: str, payload: dict[str, Any],
    ) -> bool:
        lease_key = self._submit_lease_key(payload)
        if not lease_key:
            return True
        now = _now()
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    lease = await session.scalar(select(WorkLease).where(
                        WorkLease.lease_key == lease_key,
                        WorkLease.released_at.is_(None),
                    ))
                    if lease is not None:
                        if lease.owner_run_id != run_id:
                            return False
                        lease.heartbeat_at = now
                        lease.expires_at = now + timedelta(
                            seconds=self._lease_ttl)
                        return True
                    session.add(WorkLease(
                        lease_key=lease_key,
                        owner_run_id=run_id,
                        task_id=task_id,
                        acquired_at=now,
                        heartbeat_at=now,
                        expires_at=now + timedelta(seconds=self._lease_ttl),
                    ))
                    return True
        except IntegrityError:
            return False
        except Exception as exc:  # noqa: BLE001
            logger.warning("获取提交租约失败：%s: %s", type(exc).__name__, exc)
            return False

    @staticmethod
    async def _release_submit_lease(run_id: str) -> None:
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    leases = (await session.scalars(select(WorkLease).where(
                        WorkLease.owner_run_id == run_id,
                        WorkLease.lease_key.like("app:%:submit"),
                        WorkLease.released_at.is_(None),
                    ))).all()
                    for lease in leases:
                        lease.released_at = _now()
        except Exception as exc:  # noqa: BLE001
            logger.warning("释放提交租约失败：%s: %s", type(exc).__name__, exc)

    async def _lease_heartbeat(self, lease_key: str, run_id: str) -> None:
        interval = max(5, self._lease_ttl // 3)
        while True:
            await asyncio.sleep(interval)
            now = _now()
            try:
                async with AsyncSessionLocal() as session:
                    async with session.begin():
                        lease = await session.scalar(
                            select(WorkLease).where(
                                and_(
                                    WorkLease.lease_key == lease_key,
                                    WorkLease.owner_run_id == run_id,
                                    WorkLease.released_at.is_(None),
                                )
                            )
                        )
                        if lease is None:
                            return
                        lease.heartbeat_at = now
                        lease.expires_at = now + timedelta(seconds=self._lease_ttl)
                        submit_leases = (await session.scalars(
                            select(WorkLease).where(
                                WorkLease.owner_run_id == run_id,
                                WorkLease.lease_key.like("app:%:submit"),
                                WorkLease.released_at.is_(None),
                            )
                        )).all()
                        for submit_lease in submit_leases:
                            submit_lease.heartbeat_at = now
                            submit_lease.expires_at = now + timedelta(
                                seconds=self._lease_ttl)
                        run = await session.scalar(
                            select(WorkRun).where(WorkRun.run_id == run_id)
                        )
                        if run is not None and run.status == "running":
                            # last_step_at 只由工具/模型步更新；续租不能掩盖 worker 卡死
                            run.heartbeat_at = now
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("续租失败：%s: %s", type(exc).__name__, exc)

    @staticmethod
    async def _release_lease(lease_key: str, run_id: str) -> None:
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    lease = await session.scalar(
                        select(WorkLease).where(
                            and_(
                                WorkLease.lease_key == lease_key,
                                WorkLease.owner_run_id == run_id,
                                WorkLease.released_at.is_(None),
                            )
                        )
                    )
                    if lease is not None:
                        lease.released_at = _now()
        except Exception as exc:  # noqa: BLE001
            logger.warning("释放租约失败：%s: %s", type(exc).__name__, exc)

    @staticmethod
    async def recover(*, task_ids: list[str] | None = None) -> dict[str, int]:
        """启动恢复：回收过期租约、孤儿 run 标 interrupted、对应 task 回 active。

        `task_ids` 只用于测试/局部恢复；生产不传，扫描所有 run。
        """
        now = _now()
        released = interrupted = requeued = 0
        try:
            async with AsyncSessionLocal() as session:
                async with session.begin():
                    leases = (await session.scalars(
                        select(WorkLease).where(
                            WorkLease.released_at.is_(None),
                            WorkLease.expires_at < now,
                        )
                    )).all()
                    for lease in leases:
                        lease.released_at = now
                        released += 1

                    run_stmt = select(WorkRun).where(
                        WorkRun.status.in_(("running", "paused"))
                    )
                    if task_ids:
                        run_stmt = run_stmt.where(WorkRun.task_id.in_(task_ids))
                    runs = (await session.scalars(run_stmt)).all()
                    for run in runs:
                        # 有未过期租约 = 另一个进程还活着，不能抢
                        live = await session.scalar(
                            select(WorkLease.id).where(
                                WorkLease.owner_run_id == run.run_id,
                                WorkLease.released_at.is_(None),
                                WorkLease.expires_at > now,
                            )
                        )
                        if live is not None:
                            continue
                        if run.status == "paused":
                            # 保留 gate/checkpoint，等 resume_run；过期租约已在上一步释放
                            continue
                        run.status = "interrupted"
                        run.ended_at = now
                        run.error = {"reason": "orphaned"}
                        interrupted += 1
                        lease = await session.scalar(
                            select(WorkLease).where(
                                WorkLease.owner_run_id == run.run_id,
                                WorkLease.released_at.is_(None),
                            )
                        )
                        if lease is not None:
                            lease.released_at = now
                        task = await session.scalar(
                            select(WorkTask).where(WorkTask.task_id == run.task_id)
                        )
                        if (task is not None and task.status == "running"
                                and task.current_run_id == run.run_id):
                            task.status = "active"
                            task.status_reason = "interrupted"
                            task.updated_at = now
                            requeued += 1
        except Exception as exc:  # noqa: BLE001
            logger.error("WorkSupervisor 恢复异常：%s: %s", type(exc).__name__, exc)
        return {"leases_released": released, "runs_interrupted": interrupted,
                "tasks_requeued": requeued}


work_supervisor = WorkSupervisor()
