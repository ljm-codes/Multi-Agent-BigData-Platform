"""NoticeService / Gate answer 分支 / router 尾部注入的离线回归。"""
import asyncio
import unittest
import uuid
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from langchain.agents.middleware import ModelRequest, ModelResponse
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from sqlalchemy import delete, select

from SPO.work_model import (
    WorkGate, WorkLease, WorkNotice, WorkReport, WorkRun, WorkSubmit, WorkTask,
    WorkTurn, WorkWorkspace,
)
from Tasks.work_notice import add_notice, notice_service
from Tasks.work_submit import (
    get_submit_state, mark_submit_failed, mark_submit_result,
    mark_submit_started,
)
from Tasks.work_submit_action import submit_existing_project
from Tasks.work_supervisor import WorkSupervisor
from agent.code_verify_agent import _verify_submit
from Tools.db import AsyncSessionLocal, async_engine
from middleware.task_event_tail import TaskEventTailMiddleware


class WorkEventsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await async_engine.dispose()
        self.workspace_id = str(uuid.uuid4())
        self.task_id = str(uuid.uuid4())
        self.thread_id = f"events-test-{uuid.uuid4()}"
        async with AsyncSessionLocal() as session:
            session.add(WorkWorkspace(
                workspace_id=self.workspace_id, admin_id=1, app_type="flink",
                project_date=None, project_name=None, title="events",
                description="", status="active", verify_status="unknown",
                summary="", settings={},
            ))
            await session.flush()
            session.add(WorkTask(
                task_id=self.task_id, workspace_id=self.workspace_id,
                admin_id=1, title="events task", goal="g", constraints="",
                acceptance="", status="active", status_reason="", headline="",
                attempt=1, max_attempts=3, priority=0, pin_next=False,
                source="human", source_ref={}, origin_thread_id=self.thread_id,
            ))
            await session.commit()

    async def asyncTearDown(self):
        async with AsyncSessionLocal() as session:
            task_ids = (await session.scalars(select(WorkTask.task_id).where(
                WorkTask.workspace_id == self.workspace_id))).all()
            if task_ids:
                for model in (WorkNotice, WorkGate, WorkReport, WorkLease,
                              WorkSubmit, WorkRun, WorkTurn):
                    await session.execute(delete(model).where(
                        model.task_id.in_(task_ids)))
                await session.execute(delete(WorkTask).where(
                    WorkTask.task_id.in_(task_ids)))
            await session.execute(delete(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))
            await session.commit()
        await async_engine.dispose()

    async def _set_task(self, **values):
        async with AsyncSessionLocal() as session:
            task = await session.scalar(select(WorkTask).where(
                WorkTask.task_id == self.task_id))
            for key, value in values.items():
                setattr(task, key, value)
            await session.commit()

    async def _task_status(self):
        async with AsyncSessionLocal() as session:
            return await session.scalar(select(WorkTask.status).where(
                WorkTask.task_id == self.task_id))

    async def _set_workspace(self, **values):
        async with AsyncSessionLocal() as session:
            workspace = await session.scalar(select(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))
            for key, value in values.items():
                setattr(workspace, key, value)
            await session.commit()

    async def _status_of(self, task_id: str):
        async with AsyncSessionLocal() as session:
            return await session.scalar(select(WorkTask.status).where(
                WorkTask.task_id == task_id))

    async def test_request_verify_action_creates_verify_task(self):
        await self._set_workspace(project_date="2030-01-01",
                                  project_name=f"p-{self.workspace_id[:8]}")
        result = await WorkSupervisor().request_action(
            workspace_id=self.workspace_id, admin_id=1, action="verify")
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result.get("status"), "active")
        self.assertEqual(await self._status_of(result["task_id"]), "active")

    async def test_submit_unverified_warning_gate(self):
        await self._set_workspace(project_date="2030-01-01",
                                  project_name=f"p-{self.workspace_id[:8]}")
        sup = WorkSupervisor()
        result = await sup.request_action(
            workspace_id=self.workspace_id, admin_id=1, action="submit")
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result.get("status"), "waiting_human")
        self.assertFalse(result.get("verified"))
        self.assertFalse(result.get("reviewed"))
        self.assertEqual(result.get("submit_mode"), "standalone_unverified")
        declined = await sup.answer_gate(
            result["gate_id"], "取消", answered_by=1)
        self.assertTrue(declined["accepted"], declined)
        self.assertEqual(await self._status_of(result["task_id"]), "cancelled")

        result = await sup.request_action(
            workspace_id=self.workspace_id, admin_id=1, action="submit")
        accepted = await sup.answer_gate(
            result["gate_id"], "提交", answered_by=1)
        self.assertTrue(accepted["accepted"], accepted)
        self.assertEqual(await self._status_of(result["task_id"]), "active")
        async with AsyncSessionLocal() as session:
            source_ref = await session.scalar(select(WorkTask.source_ref).where(
                WorkTask.task_id == result["task_id"]))
        self.assertTrue(source_ref.get("warned"))
        self.assertEqual(source_ref.get("warning_gate_id"), result["gate_id"])

    async def test_submit_verified_direct(self):
        await self._set_workspace(project_date="2030-01-01",
                                  project_name=f"p-{self.workspace_id[:8]}",
                                  verify_status="passed")
        run_id = await self._add_ended_run()
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=str(uuid.uuid4()), task_id=self.task_id,
                run_id=run_id, kind="verify", content_md="passed",
                meta={}, viewed_at=datetime.now(timezone.utc),
            ))
            await session.commit()
        result = await WorkSupervisor().request_action(
            workspace_id=self.workspace_id, admin_id=1, action="submit")
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result.get("status"), "active")
        self.assertTrue(result.get("verified"))
        self.assertTrue(result.get("reviewed"))
        self.assertEqual(result.get("submit_mode"), "standalone_reviewed")

    async def test_submit_verified_unreviewed_warning_gate(self):
        await self._set_workspace(project_date="2030-01-01",
                                  project_name=f"p-{self.workspace_id[:8]}",
                                  verify_status="passed")
        run_id = await self._add_ended_run()
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=str(uuid.uuid4()), task_id=self.task_id,
                run_id=run_id, kind="verify", content_md="passed",
                meta={},
            ))
            await session.commit()
        sup = WorkSupervisor()
        result = await sup.request_action(
            workspace_id=self.workspace_id, admin_id=1, action="submit")
        self.assertTrue(result.get("ok"), result)
        self.assertEqual(result.get("status"), "waiting_human")
        self.assertTrue(result.get("verified"))
        self.assertFalse(result.get("reviewed"))
        self.assertEqual(result.get("submit_mode"), "standalone_unreviewed")
        accepted = await sup.answer_gate(
            result["gate_id"], "提交", answered_by=1)
        self.assertTrue(accepted["accepted"], accepted)
        self.assertEqual(await self._status_of(result["task_id"]), "active")
        async with AsyncSessionLocal() as session:
            source_ref = await session.scalar(select(WorkTask.source_ref).where(
                WorkTask.task_id == result["task_id"]))
        self.assertTrue(source_ref.get("warned"))
        self.assertEqual(source_ref.get("submit_mode"),
                         "standalone_unreviewed")

    async def _add_gate(self, *, kind="info", run_id=None, question="确认？"):
        gate_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkGate(
                gate_id=gate_id, task_id=self.task_id, run_id=run_id,
                kind=kind, question=question, payload={"sample": "raw"},
                options=[], status="open", priority=0, remind_policy={},
                remind_count=0,
            ))
            await session.commit()
        return gate_id

    async def _add_ended_run(self, *, status="ended"):
        run_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkRun(
                run_id=run_id, task_id=self.task_id, attempt_no=1,
                thread_id=f"task:{self.task_id}:run:{run_id}",
                status=status, outcome="needs_human", progress={},
                usage={}, env={},
            ))
            await session.commit()
        return run_id

    async def test_notice_pending_presented_read(self):
        async with AsyncSessionLocal() as session:
            add_notice(session, task_id=self.task_id, admin_id=1,
                       kind="completed", headline="任务完成",
                       event_thread_id=self.thread_id)
            await session.commit()
        pending = await notice_service.list(1, status="pending")
        notice = next(item for item in pending if item["task_id"] == self.task_id)
        self.assertEqual(notice["headline"], "任务完成")
        self.assertEqual(await notice_service.mark_presented([notice["notice_id"]]), 1)
        self.assertFalse(any(item["notice_id"] == notice["notice_id"]
                             for item in await notice_service.list(1, status="pending")))
        self.assertTrue(any(item["notice_id"] == notice["notice_id"]
                            for item in await notice_service.list(1, status="presented")))
        self.assertTrue(await notice_service.mark_read(notice["notice_id"], 1))
        self.assertTrue(any(item["notice_id"] == notice["notice_id"]
                            for item in await notice_service.list(1, status="read")))

    async def test_answer_gate_ended_run_requeues_active(self):
        run_id = await self._add_ended_run()
        gate_id = await self._add_gate(kind="info", run_id=run_id)
        await self._set_task(status="waiting_human", current_run_id=run_id)
        result = await WorkSupervisor().answer_gate(
            gate_id, "继续", answered_by=1)
        self.assertTrue(result["accepted"], result)
        self.assertEqual(await self._task_status(), "active")
        async with AsyncSessionLocal() as session:
            gate = await session.scalar(select(WorkGate).where(
                WorkGate.gate_id == gate_id))
        self.assertEqual(gate.status, "answered")

    async def test_answer_proposal_gate(self):
        gate_id = await self._add_gate(kind="proposal")
        await self._set_task(status="proposed")
        result = await WorkSupervisor().answer_gate(
            gate_id, {"approve": True}, answered_by=1)
        self.assertTrue(result["accepted"], result)
        self.assertEqual(await self._task_status(), "active")

    async def test_submit_lease_conflict(self):
        payload = {"app_type": "flink", "app_name": "app1"}
        sup = WorkSupervisor()
        self.assertTrue(await sup._acquire_submit_lease(
            "run-1", self.task_id, payload))
        self.assertFalse(await sup._acquire_submit_lease(
            "run-2", self.task_id, payload))
        self.assertTrue(await sup._acquire_submit_lease(
            "run-1", self.task_id, payload))
        await sup._release_submit_lease("run-1")
        self.assertTrue(await sup._acquire_submit_lease(
            "run-2", self.task_id, payload))
        await sup._release_submit_lease("run-2")

    async def test_retry_gate_stop_and_retry(self):
        run_id = await self._add_ended_run()
        await self._set_task(status="waiting_human", attempt=3, max_attempts=3,
                             current_run_id=run_id)
        gate_id = await self._add_gate(kind="retry", run_id=run_id)
        result = await WorkSupervisor().answer_gate(
            gate_id, "停止", answered_by=1)
        self.assertTrue(result["accepted"], result)
        self.assertEqual(await self._task_status(), "failed")

        await self._set_task(status="waiting_human", attempt=3, max_attempts=3,
                             current_run_id=run_id, finished_at=None)
        gate_id = await self._add_gate(kind="retry", run_id=run_id)
        result = await WorkSupervisor().answer_gate(
            gate_id, "换方案重试", answered_by=1)
        self.assertTrue(result["accepted"], result)
        self.assertEqual(await self._task_status(), "active")
        async with AsyncSessionLocal() as session:
            max_attempts = await session.scalar(select(WorkTask.max_attempts).where(
                WorkTask.task_id == self.task_id))
        self.assertGreaterEqual(max_attempts, 4)

    async def test_submit_operation_state(self):
        run_id = await self._add_ended_run()
        key = f"{self.task_id}:1:submit"
        await mark_submit_started(run_id, key)
        state = await get_submit_state(run_id, key)
        self.assertEqual(state["state"], "started")
        await mark_submit_result(run_id, key, {"type": "info", "msg": "ok"})
        state = await get_submit_state(run_id, key)
        self.assertEqual(state["state"], "done")
        await mark_submit_failed(run_id, key, {"msg": "boom"})
        state = await get_submit_state(run_id, key)
        self.assertEqual(state["state"], "failed")

    async def test_submit_only_records_submission(self):
        run_id = await self._add_ended_run()

        def hget(key, field):
            return b"{}" if field == "submit_command" else b"submit-demo"

        task = {
            "task_id": self.task_id,
            "workspace_id": self.workspace_id,
            "admin_id": 1,
            "source_ref": {"action": "submit", "verified": True,
                           "reviewed": True,
                           "submit_mode": "standalone_reviewed"},
        }
        workspace = {
            "workspace_id": self.workspace_id,
            "app_type": "flink",
            "project_date": "2030-01-01",
            "project_name": "submit-demo",
        }
        command = "flink run-application -t yarn-application app.jar"
        with patch("Tasks.work_submit_action.redis_con",
                   SimpleNamespace(hget=hget)), \
                patch("Tasks.work_submit_action._acquire_submit_lease",
                      AsyncMock(return_value=True)), \
                patch("Tasks.work_submit_action.get_submit_state",
                      AsyncMock(return_value=None)), \
                patch("Tasks.work_submit_action.mark_submit_started",
                      AsyncMock(return_value=None)), \
                patch("Tasks.work_submit_action.mark_submit_result",
                      AsyncMock(return_value=None)), \
                patch("Tasks.work_submit_action.mark_submit_failed",
                      AsyncMock(return_value=None)), \
                patch("agent.code_verify_agent._package_submit_f_command",
                      lambda *args, **kwargs: {
                          "type": "info", "msg": "ok", "app_type": "flink",
                          "command": command,
                      }):
            result = await submit_existing_project(
                task, workspace, run_id, 1)
        self.assertEqual(result["type"], "info")
        async with AsyncSessionLocal() as session:
            row = await session.scalar(select(WorkSubmit).where(
                WorkSubmit.task_id == self.task_id))
        self.assertIsNotNone(row)
        self.assertEqual(row.admin_id, 1)
        self.assertEqual(row.app_name, "submit-demo")
        self.assertEqual(row.submit_mode, "standalone_reviewed")
        self.assertTrue(row.verified)
        self.assertFalse(row.warned)
        self.assertEqual(row.run_id, run_id)
        self.assertEqual(row.submitted_by, 1)
        self.assertEqual(row.command, command)
        self.assertEqual(row.result.get("type"), "info")

    async def test_cva_submit_records_submission(self):
        run_id = await self._add_ended_run()
        app_name = "cva-submit-demo"

        def hget(key, field):
            return b"{}" if field == "submit_command" else app_name.encode()

        state = {
            "task_id": self.task_id,
            "run_id": run_id,
            "attempt_no": 1,
            "date": "2030-01-01",
            "project_name": "cva-submit-demo",
            "app_type": "flink",
            "project_id": self.workspace_id,
            "id": "verify-id",
            "verify_end_msg": "验证通过",
            "usage_metadata": {},
            "response_metadata": {},
        }
        runtime = SimpleNamespace(
            context=SimpleNamespace(user_id="1", thread_id=self.thread_id))
        with patch("agent.code_verify_agent.redis_con",
                   SimpleNamespace(hget=hget, delete=lambda *args: None)), \
                patch("agent.code_verify_agent.interrupt",
                      lambda payload: "yes"), \
                patch("agent.code_verify_agent._register_reference_command",
                      AsyncMock(return_value=(True, False, ""))), \
                patch("agent.code_verify_agent.get_submit_state",
                      AsyncMock(return_value=None)), \
                patch("agent.code_verify_agent.mark_submit_started",
                      AsyncMock(return_value=None)), \
                patch("agent.code_verify_agent.mark_submit_result",
                      AsyncMock(return_value=None)), \
                patch("agent.code_verify_agent.mark_submit_failed",
                      AsyncMock(return_value=None)), \
                patch("agent.code_verify_agent._package_submit_f_command",
                      lambda *args, **kwargs: {
                          "type": "info", "msg": "ok", "app_type": "flink",
                          "command": "flink run-application app.jar",
                      }):
            command = await _verify_submit(state, runtime)
        self.assertEqual(command.goto, "ver_end")
        async with AsyncSessionLocal() as session:
            row = await session.scalar(select(WorkSubmit).where(
                WorkSubmit.task_id == self.task_id))
        self.assertIsNotNone(row)
        self.assertEqual(row.admin_id, 1)
        self.assertEqual(row.app_name, app_name)
        self.assertEqual(row.submit_mode, "run")
        self.assertTrue(row.verified)
        self.assertFalse(row.warned)
        self.assertEqual(row.operation_key, f"{self.task_id}:1:submit")
        self.assertEqual(row.submitted_by, 1)
        self.assertEqual(row.run_id, run_id)

    async def test_task_board_summary_view_marks_verify(self):
        run_id = await self._add_ended_run()
        verify_id = str(uuid.uuid4())
        summary_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=verify_id, task_id=self.task_id, run_id=run_id,
                kind="verify", content_md="验证通过", meta={},
            ))
            session.add(WorkReport(
                report_id=summary_id, task_id=self.task_id, run_id=run_id,
                kind="summary", content_md="总结：验证通过",
                meta={"covers_verify": True},
            ))
            await session.commit()
        sup = WorkSupervisor()
        too_short = await sup.record_report_view(
            summary_id, 1, read_to_end=True, dwell_ms=4999)
        self.assertFalse(too_short["ok"])
        self.assertEqual(too_short["reason"], "read_too_short")
        not_end = await sup.record_report_view(
            summary_id, 1, read_to_end=False, dwell_ms=6000)
        self.assertFalse(not_end["ok"])
        self.assertEqual(not_end["reason"], "not_read_to_end")
        result = await sup.record_report_view(
            summary_id, 1, read_to_end=True, dwell_ms=5000)
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["reviewed"])
        async with AsyncSessionLocal() as session:
            verify = await session.scalar(select(WorkReport).where(
                WorkReport.report_id == verify_id))
            summary = await session.scalar(select(WorkReport).where(
                WorkReport.report_id == summary_id))
        self.assertIsNotNone(verify.viewed_at)
        self.assertEqual(verify.viewed_via, "task_board")
        self.assertEqual(verify.read_ms, 5000)
        self.assertIsNotNone(summary.viewed_at)

    async def test_ask_task_verify_marks_viewed(self):
        run_id = await self._add_ended_run()
        verify_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=verify_id, task_id=self.task_id, run_id=run_id,
                kind="verify", content_md="验证通过", meta={},
            ))
            await session.commit()
        result = await WorkSupervisor().ask_task(
            self.task_id, 1, target="verify")
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["reviewed"])
        async with AsyncSessionLocal() as session:
            verify = await session.scalar(select(WorkReport).where(
                WorkReport.report_id == verify_id))
        self.assertIsNotNone(verify.viewed_at)
        self.assertEqual(verify.viewed_via, "ask_task")

    async def test_ask_task_dev_consult(self):
        run_id = await self._add_ended_run()
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=str(uuid.uuid4()), task_id=self.task_id,
                run_id=run_id, kind="dev", content_md="开发报告",
                meta={},
            ))
            await session.commit()
        with patch("agent.data_develop_agent.ask_dev_consult",
                   AsyncMock(return_value="当时选择 DataStream 是为了低延迟。")):
            result = await WorkSupervisor().ask_task(
                self.task_id, 1, question="为什么用这个算子", target="dev")
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["source"], "dev_consult")
        self.assertIn("DataStream", result["answer"])
        self.assertFalse(result["reviewed"])

    async def test_ask_task_verify_consult(self):
        run_id = await self._add_ended_run()
        verify_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=verify_id, task_id=self.task_id, run_id=run_id,
                kind="verify", content_md="验证通过", meta={},
            ))
            await session.commit()

        class FakeVerifyAgent:
            async def ainvoke(self, inputs, config=None, context=None):
                self.inputs = inputs
                return {"desc": "验证通过，失败项已修复。"}

        fake = FakeVerifyAgent()
        with patch("agent.code_verify_agent.work_verify_agent", fake):
            result = await WorkSupervisor().ask_task(
                self.task_id, 1, question="深层验证失败项修了吗",
                target="verify")
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["source"], "verify_consult")
        self.assertIn("已修复", result["answer"])
        self.assertTrue(result["reviewed"])
        self.assertTrue(fake.inputs["is_consult"])
        async with AsyncSessionLocal() as session:
            verify = await session.scalar(select(WorkReport).where(
                WorkReport.report_id == verify_id))
        self.assertIsNotNone(verify.viewed_at)
        self.assertEqual(verify.viewed_via, "ask_task")

    async def test_ask_task_summary_classifier_marks_viewed(self):
        run_id = await self._add_ended_run()
        verify_id = str(uuid.uuid4())
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=verify_id, task_id=self.task_id, run_id=run_id,
                kind="verify", content_md="验证通过", meta={},
            ))
            session.add(WorkReport(
                report_id=str(uuid.uuid4()), task_id=self.task_id,
                run_id=run_id, kind="summary",
                content_md="总结：验证通过，无遗留问题。",
                meta={"covers_verify": True},
            ))
            await session.commit()
        with patch("agent.work_summary_agent.ask_summary",
                   AsyncMock(return_value="")), \
                patch("agent.work_summary_agent.answer_includes_verification",
                      AsyncMock(return_value=True)):
            result = await WorkSupervisor().ask_task(
                self.task_id, 1, question="结果如何", target="auto")
        self.assertTrue(result["ok"], result)
        self.assertTrue(result["reviewed"])
        async with AsyncSessionLocal() as session:
            verify = await session.scalar(select(WorkReport).where(
                WorkReport.report_id == verify_id))
        self.assertIsNotNone(verify.viewed_at)
        self.assertEqual(verify.viewed_via, "ask_task")

    async def test_unbind_task_keeps_slim_card(self):
        run_id = await self._add_ended_run()
        gate_id = await self._add_gate(kind="info", run_id=run_id)
        async with AsyncSessionLocal() as session:
            session.add(WorkReport(
                report_id=str(uuid.uuid4()), task_id=self.task_id,
                run_id=run_id, kind="summary", content_md="x", meta={},
            ))
            add_notice(session, task_id=self.task_id, admin_id=1,
                       kind="info", headline="x")
            session.add(WorkSubmit(
                submit_id=str(uuid.uuid4()), task_id=self.task_id,
                workspace_id=self.workspace_id, run_id=run_id,
                admin_id=1, app_type="flink", app_name="app",
                submit_mode="run",
                operation_key=f"{self.task_id}:1:submit",
                command="", verified=True, warned=False,
                result={"type": "info"},
            ))
            await session.commit()
        await self._set_task(status="completed", current_run_id=run_id)
        fake_checkpointer = SimpleNamespace(adelete_thread=AsyncMock())
        result = await WorkSupervisor().unbind_task(
            self.task_id, 1, checkpointer=fake_checkpointer)
        self.assertTrue(result.get("ok"), result)
        deleted = [call.args[0]
                   for call in fake_checkpointer.adelete_thread.await_args_list]
        self.assertIn(f"task:{self.task_id}:run:{run_id}", deleted)
        self.assertIn(f"task:{self.task_id}:run:{run_id}:dev", deleted)
        self.assertIn(f"task:{self.task_id}:run:{run_id}:verify", deleted)
        self.assertIn(f"task:{self.task_id}:run:{run_id}:summary", deleted)
        async with AsyncSessionLocal() as session:
            task = await session.scalar(select(WorkTask).where(
                WorkTask.task_id == self.task_id))
            gate = await session.scalar(select(WorkGate).where(
                WorkGate.gate_id == gate_id))
            report_count = len((await session.scalars(select(WorkReport).where(
                WorkReport.task_id == self.task_id))).all())
            run_count = len((await session.scalars(select(WorkRun).where(
                WorkRun.task_id == self.task_id))).all())
            notice_count = len((await session.scalars(select(WorkNotice).where(
                WorkNotice.task_id == self.task_id))).all())
            submit_count = len((await session.scalars(select(WorkSubmit).where(
                WorkSubmit.task_id == self.task_id))).all())
        self.assertIsNotNone(task)
        self.assertIsNotNone(task.archived_at)
        self.assertEqual(task.status, "completed")
        self.assertEqual(task.goal, "")
        self.assertEqual(task.current_run_id, None)
        self.assertIsNone(gate)
        self.assertEqual(report_count, 0)
        self.assertEqual(run_count, 0)
        self.assertEqual(notice_count, 0)
        self.assertEqual(submit_count, 0)

    async def test_reopen_and_archive(self):
        await self._set_task(status="completed")
        sup = WorkSupervisor()
        opened = await sup.reopen_task(self.task_id, 1)
        self.assertTrue(opened["accepted"], opened)
        self.assertEqual(await self._task_status(), "active")
        await self._set_task(status="completed")
        archived = await sup.archive_task(self.task_id, 1)
        self.assertTrue(archived["accepted"], archived)
        async with AsyncSessionLocal() as session:
            archived_at = await session.scalar(select(WorkTask.archived_at).where(
                WorkTask.task_id == self.task_id))
        self.assertIsNotNone(archived_at)

    async def test_task_event_tail_injects_and_marks_presented(self):
        async with AsyncSessionLocal() as session:
            add_notice(session, task_id=self.task_id, admin_id=1,
                       kind="completed", headline="后台任务完成",
                       event_thread_id=self.thread_id)
            await session.commit()

        captured = {}

        async def handler(request):
            captured["messages"] = list(request.messages)
            return ModelResponse(result=[AIMessage(content="ok")])

        request = ModelRequest(
            model=None,
            messages=[HumanMessage(content="当前问题")],
            system_message=SystemMessage(content="system"),
            tools=[],
            state={},
            runtime=SimpleNamespace(
                context=SimpleNamespace(user_id="1", thread_id="router-thread")),
        )
        response = await TaskEventTailMiddleware().awrap_model_call(
            request, handler)
        self.assertIsInstance(response, ModelResponse)
        tail = captured["messages"][-1]
        self.assertIsInstance(tail, SystemMessage)
        self.assertIn("后台任务完成", tail.content)
        self.assertIn("保持当前主题不变", tail.content)
        notices = await notice_service.list(1, status="pending")
        self.assertFalse(any(item["task_id"] == self.task_id for item in notices))

    async def test_notice_filter_drops_stale_and_duplicate_gate(self):
        async with AsyncSessionLocal() as session:
            add_notice(session, task_id=self.task_id, admin_id=1,
                       kind="gate", headline="等待确认：A")
            await session.commit()

        notices = [
            item for item in await notice_service.list(
                1, status="pending", limit=50)
            if item["task_id"] == self.task_id
        ]
        kept = await notice_service.filter_actionable(notices)
        self.assertFalse(kept)
        async with AsyncSessionLocal() as session:
            rows = (await session.scalars(select(WorkNotice).where(
                WorkNotice.task_id == self.task_id))).all()
        self.assertTrue(all(row.status == "read" for row in rows))

        gate_id = str(uuid.uuid4())
        now = datetime.now(timezone.utc)
        async with AsyncSessionLocal() as session:
            session.add(WorkGate(
                gate_id=gate_id, task_id=self.task_id, kind="submit",
                question="确认提交？", payload={}, options=[], status="open",
            ))
            for _ in range(2):
                session.add(WorkNotice(
                    notice_id=str(uuid.uuid4()), task_id=self.task_id,
                    admin_id=1, kind="gate", headline="等待确认：Q",
                    status="pending", created_at=now,
                ))
            await session.commit()

        notices = [
            item for item in await notice_service.list(
                1, status="pending", limit=50)
            if item["task_id"] == self.task_id
        ]
        kept = await notice_service.filter_actionable(notices)
        self.assertEqual(len(kept), 1, kept)
        resolved = await notice_service.resolve_gate_notices(self.task_id)
        self.assertGreaterEqual(resolved, 1)
        async with AsyncSessionLocal() as session:
            rows = (await session.scalars(select(WorkNotice).where(
                WorkNotice.task_id == self.task_id))).all()
        self.assertTrue(all(row.status == "read" for row in rows))

    def test_gate_meta_recognizes_info_inquiry(self):
        from Tasks.work_supervisor import _gate_meta
        kind, question, payload = _gate_meta([{
            "value": {
                "title": "补充配置",
                "description": "需要 Kafka topic",
                "info_inquiry": [{"question": "topic 名称"}],
            },
        }])
        self.assertEqual(kind, "info")
        self.assertIn("补充配置", question)
        self.assertEqual(payload["info_inquiry"][0]["question"], "topic 名称")


if __name__ == "__main__":
    unittest.main()
