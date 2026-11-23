"""router work 工具：submit_task → task/workspace/turn → supervisor 的回归。"""
import asyncio
import unittest
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from langchain_core.messages import HumanMessage
from sqlalchemy import delete, select

from SPO.work_model import (
    WorkDigest, WorkGate, WorkLease, WorkNotice, WorkReport, WorkRun, WorkTask,
    WorkTurn, WorkWorkspace,
)
from Tasks.work_supervisor import WorkSupervisor
from Tools.db import AsyncSessionLocal, async_engine
from Tools.work_tools import (
    answer_gate, ask_task, get_task, get_task_progress, list_tasks, submit_task,
)


class WorkToolsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await async_engine.dispose()
        # 离线测试：checker/reminder 会查 node1 YARN，集群不可达时会把首轮
        # schedule 拖 20s+，这里只验证 submit_task/supervisor 的落库语义。
        self._cluster_patchers = [
            patch("Tasks.work_supervisor.scan_checker_proposals",
                  new=AsyncMock(return_value=0)),
            patch.object(WorkSupervisor, "_remind_checker",
                         new=AsyncMock(return_value=None)),
        ]
        for patcher in self._cluster_patchers:
            patcher.start()
        self.thread_id = f"tool-test-{uuid.uuid4()}"
        self.runtime = SimpleNamespace(
            state={"messages": [HumanMessage(content="写一个 Flink 作业", id="msg-1")]},
            context=SimpleNamespace(
                user_id="1", thread_id=self.thread_id,
                app_type="flink", date="2026-11-21",
            ),
        )
        self.runner_calls = []

        async def runner(payload):
            self.runner_calls.append(payload)
            await asyncio.sleep(0.1)
            return {
                "status": "succeeded",
                "headline": "测试任务完成",
                "reports": [{"kind": "summary", "content_md": "summary ok"}],
                "usage": {"tool_calls": 1},
            }

        self.sup = WorkSupervisor(runner=runner)
        self.assertTrue(await self.sup.start(recover_on_start=False))

    async def asyncTearDown(self):
        await self.sup.stop()
        for patcher in getattr(self, "_cluster_patchers", []):
            patcher.stop()
        async with AsyncSessionLocal() as session:
            task_rows = (await session.scalars(
                select(WorkTask).where(WorkTask.origin_thread_id == self.thread_id)
            )).all()
            task_ids = [row.task_id for row in task_rows]
            workspace_ids = [row.workspace_id for row in task_rows]
            if task_ids:
                await session.execute(delete(WorkNotice).where(
                    WorkNotice.task_id.in_(task_ids)))
                await session.execute(delete(WorkDigest).where(
                    WorkDigest.task_id.in_(task_ids)))
                await session.execute(delete(WorkGate).where(
                    WorkGate.task_id.in_(task_ids)))
                await session.execute(delete(WorkReport).where(
                    WorkReport.task_id.in_(task_ids)))
                await session.execute(delete(WorkLease).where(
                    WorkLease.task_id.in_(task_ids)))
                await session.execute(delete(WorkRun).where(
                    WorkRun.task_id.in_(task_ids)))
                await session.execute(delete(WorkTurn).where(
                    WorkTurn.task_id.in_(task_ids)))
                await session.execute(delete(WorkTask).where(
                    WorkTask.task_id.in_(task_ids)))
            if workspace_ids:
                await session.execute(delete(WorkWorkspace).where(
                    WorkWorkspace.workspace_id.in_(workspace_ids)))
            await session.commit()
        await async_engine.dispose()

    async def test_submit_task_creates_card_and_is_idempotent(self):
        with patch("Tools.work_tools.architecture_enabled", return_value=True), \
                patch("Tools.work_tools.work_supervisor", self.sup):
            result = await submit_task.coroutine(
                self.runtime,
                task_title="Flink 测试任务",
                task_goal="写一个 Flink 作业",
                workspace_title="测试工作区",
                acceptance="能跑通",
            )
            self.assertTrue(result, result)
            import json
            ack = json.loads(result)
            self.assertTrue(ack.get("ok"), ack)
            task_id = ack["task_id"]
            workspace_id = ack["workspace_id"]

            for _ in range(50):
                async with AsyncSessionLocal() as session:
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.task_id == task_id))
                if task is not None and task.status == "completed":
                    break
                await asyncio.sleep(0.1)

            async with AsyncSessionLocal() as session:
                task = await session.scalar(
                    select(WorkTask).where(WorkTask.task_id == task_id))
                workspace = await session.scalar(
                    select(WorkWorkspace).where(
                        WorkWorkspace.workspace_id == workspace_id))
                turn = await session.scalar(
                    select(WorkTurn).where(WorkTurn.task_id == task_id))
                report = await session.scalar(
                    select(WorkReport).where(WorkReport.task_id == task_id,
                                             WorkReport.kind == "summary"))
                digest = await session.scalar(
                    select(WorkDigest).where(WorkDigest.task_id == task_id))
            self.assertEqual(task.status, "completed")
            self.assertEqual(task.goal, "写一个 Flink 作业")
            self.assertEqual(task.acceptance, "能跑通")
            self.assertEqual(workspace.title, "测试工作区")
            self.assertIsNotNone(turn)
            self.assertEqual((turn.meta or {}).get("text"), "写一个 Flink 作业")
            self.assertIsNotNone(report)
            self.assertIsNotNone(digest)
            self.assertEqual(digest.version, 1)
            self.assertEqual(digest.input_reports, [report.report_id])
            self.assertEqual(digest.content_md, "summary ok")
            self.assertEqual(digest.headline, "测试任务完成")
            self.assertEqual(self.runner_calls[0]["task"]["task_id"], task_id)

            # 同一条 human message 再提交：返回同一个 task，不新建
            again = json.loads(await submit_task.coroutine(
                self.runtime, task_title="重复", task_goal="重复"))
            self.assertTrue(again.get("existing"))
            self.assertEqual(again.get("task_id"), task_id)
            async with AsyncSessionLocal() as session:
                count = len((await session.scalars(
                    select(WorkTask).where(
                        WorkTask.origin_thread_id == self.thread_id))).all())
            self.assertEqual(count, 1)

            listed = json.loads(await list_tasks.coroutine(self.runtime))
            self.assertTrue(listed.get("ok"))
            self.assertEqual(listed["tasks"][0]["task_id"], task_id)

            detail = json.loads(await get_task.coroutine(self.runtime, task_id=task_id))
            self.assertTrue(detail.get("ok"))
            self.assertEqual(detail["task"]["task_id"], task_id)
            self.assertIsNotNone(detail.get("latest_summary"))
            progress = json.loads(await get_task_progress.coroutine(
                self.runtime, task_id=task_id))
            self.assertTrue(progress.get("ok"))
            self.assertEqual(progress["task_status"], "completed")
            self.assertEqual(progress["run"]["status"], "ended")
            self.assertEqual(progress["run"]["progress"].get("phase"), "finalized")

            with patch("agent.work_summary_agent.answer_includes_verification",
                       AsyncMock(return_value=False)):
                asked = json.loads(await ask_task.coroutine(
                    self.runtime, task_id=task_id))
            self.assertTrue(asked.get("ok"))
            self.assertIn("summary ok", asked.get("answer") or "")

    async def test_spark_task_is_accepted_and_uses_analysis_pipeline(self):
        import json
        with patch("Tools.work_tools.architecture_enabled", return_value=True), \
                patch("Tools.work_tools.work_supervisor", self.sup):
            ack = json.loads(await submit_task.coroutine(
                self.runtime,
                task_title="Spark 分析任务",
                task_goal="分析一份数据",
                app_type="spark",
                workspace_title="Spark 工作区",
            ))
            self.assertTrue(ack.get("ok"), ack)
            task_id = ack["task_id"]
            for _ in range(50):
                async with AsyncSessionLocal() as session:
                    task = await session.scalar(
                        select(WorkTask).where(WorkTask.task_id == task_id))
                if task is not None and task.status in (
                        "completed", "failed", "cancelled"):
                    break
                await asyncio.sleep(0.1)
            async with AsyncSessionLocal() as session:
                task = await session.scalar(
                    select(WorkTask).where(WorkTask.task_id == task_id))
                workspace = await session.scalar(select(WorkWorkspace).where(
                    WorkWorkspace.workspace_id == task.workspace_id))
            self.assertEqual(task.status, "completed")
            self.assertEqual(workspace.app_type, "spark")
            self.assertEqual(self.runner_calls[0]["pipeline"],
                             ["analysis", "verify"])

    async def test_submit_blocked_when_workspace_has_open_gate(self):
        import json
        with patch("Tools.work_tools.architecture_enabled", return_value=True), \
                patch("Tools.work_tools.work_supervisor", self.sup):
            ack = json.loads(await submit_task.coroutine(
                self.runtime, task_title="gate guard",
                task_goal="写一个 Flink 作业",
                workspace_title="gate guard ws"))
            task_id = ack["task_id"]
            workspace_id = ack["workspace_id"]
            gate_id = str(uuid.uuid4())
            async with AsyncSessionLocal() as session:
                session.add(WorkGate(
                    gate_id=gate_id, task_id=task_id, kind="verify_manual",
                    question="确认继续？", payload={"msg": "shallow"},
                    options=[], status="open",
                ))
                await session.commit()
            self.runtime.state["messages"] = [
                HumanMessage(content="再开一个新任务", id="msg-guard-2")]
            blocked = json.loads(await submit_task.coroutine(
                self.runtime, task_title="should not create",
                task_goal="新任务", workspace_id=workspace_id))
            self.assertFalse(blocked.get("ok"), blocked)
            self.assertEqual(blocked.get("reason"), "gate_pending")
            self.assertEqual(blocked.get("gate_id"), gate_id)
            async with AsyncSessionLocal() as session:
                count = len((await session.scalars(
                    select(WorkTask).where(
                        WorkTask.workspace_id == workspace_id))).all())
            self.assertEqual(count, 1)

    async def test_answer_gate_is_read_only_and_system_event_submit_blocked(self):
        import json
        with patch("Tools.work_tools.architecture_enabled", return_value=True), \
                patch("Tools.work_tools.work_supervisor", self.sup):
            ack = json.loads(await submit_task.coroutine(
                self.runtime, task_title="gate 测试", task_goal="写一个 Flink 作业"))
            task_id = ack["task_id"]
            gate_id = str(uuid.uuid4())
            async with AsyncSessionLocal() as session:
                session.add(WorkGate(
                    gate_id=gate_id, task_id=task_id, kind="submit",
                    question="确认提交？", payload={"warning": "unverified_submit"},
                    options=["提交", "取消"], status="open",
                ))
                await session.commit()

            result = json.loads(await answer_gate.coroutine(
                self.runtime, gate_id=gate_id, answer="提交"))
            self.assertFalse(result.get("accepted"), result)
            self.assertEqual(result.get("gate_status"), "open")
            async with AsyncSessionLocal() as session:
                gate = await session.scalar(select(WorkGate).where(
                    WorkGate.gate_id == gate_id))
            self.assertEqual(gate.status, "open")
            self.assertIsNone(gate.answer)

            self.runtime.state["is_system_event"] = True
            try:
                blocked = json.loads(await submit_task.coroutine(
                    self.runtime, task_title="系统事件", task_goal="不应该创建"))
            finally:
                self.runtime.state["is_system_event"] = False
            self.assertEqual(blocked.get("reason"), "system_event")


if __name__ == "__main__":
    unittest.main()
