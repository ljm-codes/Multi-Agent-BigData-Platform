"""Watchdog：滑窗环检测、心跳超时、running 取消的离线回归。"""
import asyncio
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from sqlalchemy import delete, select

from SPO.postgresql_model import ToolTraceInfo
from SPO.work_model import (
    WorkGate, WorkLease, WorkNotice, WorkReport, WorkRun, WorkTask, WorkTurn,
    WorkWorkspace,
)
from Tasks.work_cancel import raise_if_cancelled
from Tasks.work_supervisor import WorkSupervisor
from Tasks.work_watchdog import detect_cycle
from Tools.db import AsyncSessionLocal, async_engine
from load_config.config import config


def _now():
    return datetime.now(timezone.utc)


class WorkWatchdogTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await async_engine.dispose()
        self.workspace_id = str(uuid.uuid4())
        self.task_id = str(uuid.uuid4())
        self.run_id = str(uuid.uuid4())
        self.thread_id = f"task:{self.task_id}:run:{self.run_id}"
        async with AsyncSessionLocal() as session:
            session.add(WorkWorkspace(
                workspace_id=self.workspace_id, admin_id=1, app_type="flink",
                project_date=None, project_name=None, title="watchdog",
                description="", status="active", verify_status="unknown",
                summary="", settings={},
            ))
            await session.flush()
            session.add(WorkTask(
                task_id=self.task_id, workspace_id=self.workspace_id,
                admin_id=1, title="watchdog task", goal="g", constraints="",
                acceptance="", status="running", status_reason="", headline="",
                attempt=1, max_attempts=3, priority=0, pin_next=False,
                source="human", source_ref={}, origin_thread_id="watchdog-test",
                current_run_id=self.run_id,
            ))
            await session.flush()
            session.add(WorkRun(
                run_id=self.run_id, task_id=self.task_id, attempt_no=1,
                thread_id=self.thread_id, status="running",
                started_at=_now(), heartbeat_at=_now(), last_step_at=_now(),
                progress={}, usage={}, env={},
            ))
            await session.commit()

    async def asyncTearDown(self):
        async with AsyncSessionLocal() as session:
            await session.execute(delete(ToolTraceInfo).where(
                ToolTraceInfo.thread_id == self.thread_id))
            await session.execute(delete(WorkNotice).where(
                WorkNotice.task_id == self.task_id))
            await session.execute(delete(WorkGate).where(
                WorkGate.task_id == self.task_id))
            await session.execute(delete(WorkReport).where(
                WorkReport.task_id == self.task_id))
            await session.execute(delete(WorkLease).where(
                WorkLease.task_id == self.task_id))
            await session.execute(delete(WorkRun).where(
                WorkRun.task_id == self.task_id))
            await session.execute(delete(WorkTurn).where(
                WorkTurn.task_id == self.task_id))
            await session.execute(delete(WorkTask).where(
                WorkTask.task_id == self.task_id))
            await session.execute(delete(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))
            await session.commit()
        await async_engine.dispose()

    async def _add_trace(self, tool, output, trace_id=None):
        async with AsyncSessionLocal() as session:
            session.add(ToolTraceInfo(
                trace_id=trace_id or str(uuid.uuid4()),
                thread_id=self.thread_id, agent="test", tool=tool,
                args={"path": "same"}, output=output, status="success",
                output_truncated=False,
            ))
            await session.commit()

    async def _run_row(self):
        async with AsyncSessionLocal() as session:
            return await session.scalar(select(WorkRun).where(
                WorkRun.run_id == self.run_id))

    async def _task_status(self):
        async with AsyncSessionLocal() as session:
            return await session.scalar(select(WorkTask.status).where(
                WorkTask.task_id == self.task_id))

    def test_detect_cycle_pure(self):
        window = [{"step": i, "sig": "A"} for i in range(1, 7)]
        found = detect_cycle(window, max_period=3)
        self.assertIsNotNone(found)
        self.assertEqual(found["period"], 1)
        self.assertEqual(found["end_step"], 6)

    async def test_loop_detected_requeues_active(self):
        await self._add_trace("seed", "seed")
        sup = WorkSupervisor()
        await sup._watchdog_once(run_ids=[self.run_id])
        for _ in range(6):
            await self._add_trace("same_tool", "same_result")
        await sup._watchdog_once(run_ids=[self.run_id])
        run = await self._run_row()
        self.assertEqual(run.status, "failed")
        self.assertEqual((run.error or {}).get("reason"), "loop_detected")
        self.assertEqual(await self._task_status(), "active")

    async def test_heartbeat_timeout_requeues_active(self):
        old = _now() - timedelta(hours=2)
        async with AsyncSessionLocal() as session:
            run = await session.scalar(select(WorkRun).where(
                WorkRun.run_id == self.run_id))
            run.last_step_at = old
            await session.commit()
        await WorkSupervisor()._watchdog_once(run_ids=[self.run_id])
        run = await self._run_row()
        self.assertEqual(run.status, "failed")
        self.assertEqual((run.error or {}).get("reason"), "heartbeat_timeout")
        self.assertEqual(await self._task_status(), "active")

    async def test_cancel_running_sets_cancelled(self):
        result = await WorkSupervisor().cancel_task(self.task_id, 1)
        self.assertTrue(result.get("accepted"), result)
        run = await self._run_row()
        self.assertEqual(run.status, "cancelled")
        self.assertEqual(await self._task_status(), "cancelled")

    async def test_cancel_running_cooperative_then_grace(self):
        sup = WorkSupervisor()
        dummy = asyncio.create_task(asyncio.sleep(30))
        sup._worker_by_run[self.run_id] = dummy
        try:
            with patch.dict(config, {"task_architecture": {
                    "cancel_grace_s": 0.2}}, clear=False):
                result = await sup.cancel_task(self.task_id, 1)
            self.assertEqual(result.get("status"), "cancelling", result)
            self.assertEqual(await self._task_status(), "running")
            run = await self._run_row()
            self.assertTrue((run.progress or {}).get("cancel_requested"))
            run = None
            for _ in range(40):
                run = await self._run_row()
                if run.status == "cancelled":
                    break
                await asyncio.sleep(0.1)
            self.assertEqual(run.status, "cancelled")
            self.assertEqual(await self._task_status(), "cancelled")
        finally:
            if not dummy.done():
                dummy.cancel()
            try:
                await dummy
            except asyncio.CancelledError:
                pass

    async def test_cancel_middleware_raises_on_flag(self):
        async with AsyncSessionLocal() as session:
            run = await session.scalar(select(WorkRun).where(
                WorkRun.run_id == self.run_id))
            run.progress = {**(run.progress or {}), "cancel_requested": True}
            await session.commit()
        with self.assertRaises(asyncio.CancelledError):
            await raise_if_cancelled(self.thread_id)
        # router thread 不查库、不触发
        await raise_if_cancelled("router-thread")


if __name__ == "__main__":
    unittest.main()
