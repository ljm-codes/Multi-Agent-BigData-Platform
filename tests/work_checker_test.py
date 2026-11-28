"""checker 提案/分配/回写 + gate 提醒的离线回归。"""
import asyncio
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import delete, select

from SPO.postgresql_model import CheckLog
from SPO.work_model import (
    WorkGate, WorkLease, WorkNotice, WorkReport, WorkRun, WorkSubmit, WorkTask,
    WorkTurn, WorkWorkspace,
)
from Tasks import work_checker
from Tasks.work_checker import (
    assign_check, mark_checks_done_for_submit, scan_checker_proposals,
    write_back_task,
)
from Tasks.work_supervisor import WorkSupervisor
from Tools.db import AsyncSessionLocal, async_engine
from load_config.config import config


def _now():
    return datetime.now(timezone.utc)


def _check_id():
    return 10**12 + int(uuid.uuid4().int % 10**8)


class WorkCheckerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await async_engine.dispose()
        self.workspace_id = str(uuid.uuid4())
        self.task_id = str(uuid.uuid4())
        self.check_ids: list[int] = []
        async with AsyncSessionLocal() as session:
            session.add(WorkWorkspace(
                workspace_id=self.workspace_id, admin_id=1, app_type="flink",
                project_date=None, project_name=None, title="checker test",
                description="", status="active", verify_status="unknown",
                summary="", settings={"creation_policy": "ask_first"},
            ))
            await session.flush()
            session.add(WorkTask(
                task_id=self.task_id, workspace_id=self.workspace_id,
                admin_id=1, title="base task", goal="g", constraints="",
                acceptance="", status="active", status_reason="", headline="",
                attempt=0, max_attempts=3, priority=0, pin_next=False,
                source="human", source_ref={}, origin_thread_id="checker-test",
            ))
            await session.commit()

    async def asyncTearDown(self):
        async with AsyncSessionLocal() as session:
            if self.check_ids:
                await session.execute(delete(CheckLog).where(
                    CheckLog.id.in_(self.check_ids)))
            # 清掉本测试工作区/由 checker 建到该工作区的 task
            task_rows = (await session.scalars(select(WorkTask).where(
                WorkTask.workspace_id == self.workspace_id))).all()
            workspaces = {self.workspace_id}
            for row in task_rows:
                if row.source == "checker":
                    workspaces.add(row.workspace_id)
            for row in task_rows:
                await session.execute(delete(WorkNotice).where(
                    WorkNotice.task_id == row.task_id))
                await session.execute(delete(WorkGate).where(
                    WorkGate.task_id == row.task_id))
                await session.execute(delete(WorkReport).where(
                    WorkReport.task_id == row.task_id))
                await session.execute(delete(WorkLease).where(
                    WorkLease.task_id == row.task_id))
                await session.execute(delete(WorkRun).where(
                    WorkRun.task_id == row.task_id))
                await session.execute(delete(WorkTurn).where(
                    WorkTurn.task_id == row.task_id))
                await session.execute(delete(WorkTask).where(
                    WorkTask.task_id == row.task_id))
            for wid in workspaces:
                await session.execute(delete(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == wid))
            await session.commit()
        await async_engine.dispose()

    async def _add_check(self, check_type="OOM"):
        check_id = _check_id()
        self.check_ids.append(check_id)
        async with AsyncSessionLocal() as session:
            session.add(CheckLog(
                id=check_id, app_id="application_test", app_type="FLINK",
                dedup_key=f"test-{uuid.uuid4()}", status="PENDING",
                checker_error="", is_solved=False, check_type=check_type,
                error_type="检查异常", check_describe="应用 OOM，需要修复",
                check_data={}, repeat_count=1, check_time=_now(),
                create_time=_now(), update_time=_now(),
            ))
            await session.commit()
        return check_id

    def test_task_fields_carry_project_context(self):
        check = SimpleNamespace(
            check_type="数据倾斜", app_id="application_test",
            check_describe="出现数据倾斜, 阶段 2", error_type="error")
        workspace = SimpleNamespace(
            project_name="spark-skew-test", project_date="2026-11-27")
        title, goal, acceptance = work_checker._task_fields(
            check, "app-test", workspace)
        self.assertIn("spark-skew-test", goal)
        self.assertIn("README.md", goal)
        self.assertIn("不要先新建 Hive 作业", goal)
        self.assertIn("提交成功", acceptance)

    async def test_source_ref_uses_ops_handover(self):
        check = SimpleNamespace(
            id=20, app_id="application_test", check_type="数据倾斜",
            error_type="error", check_describe="出现数据倾斜",
            check_data={"skew_ratio": 40.0}, checker_error="",
            repeat_count=2)
        workspace = SimpleNamespace(project_name="p", project_date="2026-11-28")
        handover = {
            "decision": "handover",
            "error_describe": "stage 2 hot key",
            "suggest": "改 spark_skew_job.py",
            "task_list": ["改 spark_skew_job.py:42 的 groupBy"],
        }
        ref = await work_checker._source_ref_for(
            None, check, "", workspace, handover)
        self.assertEqual(ref["error_describe"], "stage 2 hot key")
        self.assertEqual(ref["suggest"], "改 spark_skew_job.py")
        self.assertEqual(ref["task_list"], ["改 spark_skew_job.py:42 的 groupBy"])
        self.assertEqual(ref["repeat_count"], 2)
        self.assertEqual(ref["ops_decision"], "handover")

    async def test_scan_skipped_when_ops_owns_checker_tasks(self):
        from Tasks import work_registry
        work_registry.set_ops_checker_owner(True)
        try:
            created = await scan_checker_proposals(limit=1)
        finally:
            work_registry.set_ops_checker_owner(False)
        self.assertEqual(created, [])

    async def test_create_task_from_handover(self):
        check_id = await self._add_check()
        workspace = SimpleNamespace(
            workspace_id=self.workspace_id, status="active")

        async def fake_resolve(check):
            return workspace, "app-test"

        handover = {
            "decision": "handover",
            "error_describe": "ops err",
            "suggest": "ops sug",
            "task_list": ["改 a.py"],
        }
        with patch.object(work_checker, "resolve_workspace", fake_resolve):
            created = await work_checker.create_task_from_handover(
                app_id="application_test", app_type="FLINK",
                app_name="app-test", handover=handover)
        self.assertIsNotNone(created, created)
        async with AsyncSessionLocal() as session:
            check = await session.scalar(select(CheckLog).where(
                CheckLog.id == check_id))
            task = await session.scalar(select(WorkTask).where(
                WorkTask.task_id == created["task_id"]))
            gate = await session.scalar(select(WorkGate).where(
                WorkGate.task_id == task.task_id,
                WorkGate.kind == "proposal"))
        self.assertEqual(check.workspace_id, self.workspace_id)
        self.assertEqual(task.source_ref["suggest"], "ops sug")
        self.assertEqual(task.source_ref["task_list"], ["改 a.py"])
        self.assertEqual(task.source_ref["repeat_count"], 1)
        self.assertIn("suggest", gate.payload)
        self.assertEqual(gate.payload["suggest"], "ops sug")

    async def test_scan_checker_creates_proposal(self):
        check_id = await self._add_check()
        workspace = SimpleNamespace(
            workspace_id=self.workspace_id,
            settings={"creation_policy": "ask_first"})

        async def fake_resolve(check):
            return workspace, "app-test"

        # connect_to_cluster=false 时 scan_checker_proposals 会直接跳过，测试里放开
        with patch.object(work_checker, "resolve_workspace", fake_resolve), \
                patch.object(work_checker, "connect_to_cluster", True), \
                patch.dict(config, {"task_architecture": {
                    "creation_policy": "ask_first"}}, clear=False):
            created = await scan_checker_proposals(check_ids=[check_id])
        self.assertTrue(any(item["task_id"] for item in created), created)
        async with AsyncSessionLocal() as session:
            check = await session.scalar(select(CheckLog).where(
                CheckLog.id == check_id))
            task = await session.scalar(select(WorkTask).where(
                WorkTask.workspace_id == self.workspace_id,
                WorkTask.source == "checker",
            ).order_by(WorkTask.updated_at.desc()).limit(1))
            gate = await session.scalar(select(WorkGate).where(
                WorkGate.task_id == task.task_id, WorkGate.kind == "proposal"))
        self.assertIsNotNone(check.workspace_id)
        self.assertEqual(task.status, "proposed")
        self.assertIsNotNone(gate)

    async def test_assign_and_write_back(self):
        check_id = await self._add_check(check_type="数据倾斜")
        result = await assign_check(
            check_id, operator_admin_id=1,
            workspace_id=self.workspace_id)
        self.assertTrue(result.get("ok"), result)
        task_id = result["task_id"]
        async with AsyncSessionLocal() as session:
            check = await session.scalar(select(CheckLog).where(
                CheckLog.id == check_id))
            task = await session.scalar(select(WorkTask).where(
                WorkTask.task_id == task_id))
        self.assertIsNotNone(check.workspace_id)
        self.assertEqual(check.assigned_by, 1)
        self.assertEqual(task.status, "active")
        # 模拟 run 成功收尾：没有提交时不能标 DONE
        async with AsyncSessionLocal() as session:
            async with session.begin():
                task = await session.scalar(select(WorkTask).where(
                    WorkTask.task_id == task_id))
                task.status = "completed"
                await write_back_task(session, task)
        async with AsyncSessionLocal() as session:
            check = await session.scalar(select(CheckLog).where(
                CheckLog.id == check_id))
        self.assertEqual(check.status, "PENDING")
        self.assertFalse(check.is_solved)

        # 提交成功后收口
        async with AsyncSessionLocal() as session:
            session.add(WorkSubmit(
                submit_id=str(uuid.uuid4()), task_id=task_id,
                workspace_id=self.workspace_id, run_id=None, admin_id=1,
                app_type="flink", app_name="app-test",
                submit_mode="standalone_reviewed",
                operation_key="test-%s" % uuid.uuid4(), command="true",
                verified=True, warned=False,
                result={"type": "info", "msg": "ok"},
            ))
            await session.commit()
        async with AsyncSessionLocal() as session:
            async with session.begin():
                await mark_checks_done_for_submit(session, self.workspace_id)
        async with AsyncSessionLocal() as session:
            check = await session.scalar(select(CheckLog).where(
                CheckLog.id == check_id))
        self.assertEqual(check.status, "DONE")
        self.assertTrue(check.is_solved)

    async def _workspace(self):
        async with AsyncSessionLocal() as session:
            return await session.scalar(select(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))

    async def test_gate_reminder_advances_count(self):
        gate_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkGate(
                gate_id=gate_id, task_id=self.task_id, run_id=None,
                kind="info", question="请确认", payload={}, options=[],
                status="open", priority=0,
                remind_policy={"intervals_s": [1]}, remind_count=0,
                next_remind_at=_now() - timedelta(seconds=5),
            ))
            await session.commit()
        def fake_feishu(text):
            return True, "ok"

        with patch("Tasks.work_supervisor.send_feishu_text", fake_feishu):
            await WorkSupervisor()._remind_gates()
        async with AsyncSessionLocal() as session:
            gate = await session.scalar(select(WorkGate).where(
                WorkGate.gate_id == gate_id))
            notice = await session.scalar(select(WorkNotice).where(
                WorkNotice.task_id == self.task_id,
                WorkNotice.kind == "reminder"))
        self.assertEqual(gate.remind_count, 1)
        self.assertIsNotNone(gate.next_remind_at)
        self.assertIsNotNone(notice)


if __name__ == "__main__":
    unittest.main()
