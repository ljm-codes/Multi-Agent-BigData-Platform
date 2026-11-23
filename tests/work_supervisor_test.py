"""WorkSupervisor 骨架回归（本地 Postgres；测试后清理）。"""
import asyncio
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from sqlalchemy import delete, select

from SPO.work_model import (
    WorkDigest, WorkGate, WorkLease, WorkNotice, WorkReport, WorkRun, WorkTask,
    WorkTurn, WorkWorkspace,
)
from Tasks.work_retry import WorkerStageError
from Tasks.work_supervisor import (
    WorkSupervisor, next_task_status, run_result_status,
)
from Tools.db import AsyncSessionLocal, async_engine


class WorkSupervisorTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # 每个用例是新 loop；先丢掉上个 loop 的 asyncpg 连接
        await async_engine.dispose()
        # 离线测试：checker/reminder 会查 node1 YARN，集群不可达时会把首轮
        # schedule 拖 20s+，这里只验证 supervisor 的队列/重试语义。
        self._cluster_patchers = [
            patch("Tasks.work_supervisor.scan_checker_proposals",
                  new=AsyncMock(return_value=0)),
            patch.object(WorkSupervisor, "_remind_checker",
                         new=AsyncMock(return_value=None)),
        ]
        for patcher in self._cluster_patchers:
            patcher.start()
        self.workspace_id = str(uuid.uuid4())
        self.task_id = str(uuid.uuid4())
        self.run_id = str(uuid.uuid4())
        self.runner_calls = []
        self.sup = None

        async with AsyncSessionLocal() as session:
            session.add(WorkWorkspace(
                workspace_id=self.workspace_id,
                admin_id=1,
                app_type="flink",
                project_date=None,
                project_name=None,
                title="supervisor-test",
                description="",
                status="active",
                verify_status="unknown",
                summary="",
                settings={},
            ))
            await session.flush()
            session.add(WorkTask(
                task_id=self.task_id,
                workspace_id=self.workspace_id,
                admin_id=1,
                title="test",
                goal="test",
                constraints="",
                acceptance="",
                status="active",
                status_reason="",
                headline="",
                attempt=0,
                max_attempts=1,
                priority=0,
                pin_next=False,
                source="human",
                source_ref={},
                origin_thread_id="supervisor-test",
            ))
            await session.commit()

    async def asyncTearDown(self):
        if self.sup is not None:
            await self.sup.stop()
        async with AsyncSessionLocal() as session:
            await session.execute(delete(WorkNotice).where(WorkNotice.task_id == self.task_id))
            await session.execute(delete(WorkGate).where(WorkGate.task_id == self.task_id))
            await session.execute(delete(WorkReport).where(WorkReport.task_id == self.task_id))
            await session.execute(delete(WorkDigest).where(WorkDigest.task_id == self.task_id))
            await session.execute(delete(WorkLease).where(WorkLease.task_id == self.task_id))
            await session.execute(delete(WorkRun).where(WorkRun.task_id == self.task_id))
            await session.execute(delete(WorkTurn).where(WorkTurn.task_id == self.task_id))
            await session.execute(delete(WorkTask).where(WorkTask.task_id == self.task_id))
            await session.execute(delete(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id
            ))
            await session.commit()
        # IsolatedAsyncioTestCase 每个用例换 loop；不 dispose 会复用上个 loop 的 asyncpg 连接
        await async_engine.dispose()
        for patcher in getattr(self, "_cluster_patchers", []):
            patcher.stop()

    def _supervisor(self) -> WorkSupervisor:
        async def runner(payload):
            self.runner_calls.append(payload)
            await asyncio.sleep(0.2)
            return {
                "status": "succeeded",
                "reports": [{"kind": "summary", "content_md": "ok"}],
                "usage": {"tool_calls": 1},
            }

        return WorkSupervisor(runner=runner)

    async def _task_row(self):
        async with AsyncSessionLocal() as session:
            return await session.scalar(
                select(WorkTask).where(WorkTask.task_id == self.task_id)
            )

    async def _run_row(self):
        async with AsyncSessionLocal() as session:
            return await session.scalar(
                select(WorkRun).where(WorkRun.task_id == self.task_id)
                .order_by(WorkRun.attempt_no.desc()).limit(1)
            )

    async def test_submit_ack_and_complete(self):
        sup = self._supervisor()
        self.sup = sup
        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id, wait_started=2.0)
        self.assertTrue(ack["accepted"], ack)
        self.assertIn(ack["status"], ("running", "queued"), ack)

        for _ in range(50):
            task = await self._task_row()
            if task is not None and task.status in (
                    "completed", "failed", "cancelled"):
                break
            await asyncio.sleep(0.1)

        self.assertTrue(self.runner_calls, "worker runner 未被调用")
        self.assertEqual(self.runner_calls[0]["pipeline"], ["dev", "verify"])
        async with AsyncSessionLocal() as session:
            digest = await session.scalar(select(WorkDigest).where(
                WorkDigest.task_id == self.task_id))
            report = await session.scalar(select(WorkReport).where(
                WorkReport.task_id == self.task_id,
                WorkReport.kind == "summary"))
        self.assertIsNotNone(digest)
        self.assertEqual(digest.version, 1)
        self.assertEqual(digest.input_reports, [report.report_id])
        self.assertEqual(digest.content_md, "ok")

        task = await self._task_row()
        run = await self._run_row()
        self.assertIsNotNone(task)
        self.assertIsNotNone(run)
        self.assertEqual(task.status, "completed")
        self.assertEqual(task.attempt, 1)
        self.assertEqual(run.status, "ended")
        self.assertEqual(run.outcome, "succeeded")

        async with AsyncSessionLocal() as session:
            report = await session.scalar(
                select(WorkReport).where(WorkReport.task_id == self.task_id)
            )
            lease = await session.scalar(
                select(WorkLease).where(WorkLease.task_id == self.task_id)
            )
        self.assertIsNotNone(report)
        self.assertIsNotNone(lease)
        self.assertIsNotNone(lease.released_at)
        await sup.stop()

    async def test_submit_degraded_and_terminal(self):
        sup = self._supervisor()
        # 未启动 supervisor 才是 degraded；私图/核心不再依赖 architecture_enabled
        ack = await sup.submit_task(self.task_id)
        self.assertFalse(ack["accepted"])
        self.assertEqual(ack["status"], "degraded")

        async with AsyncSessionLocal() as session:
            task = await session.scalar(
                select(WorkTask).where(WorkTask.task_id == self.task_id)
            )
            task.status = "completed"
            await session.commit()

        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id)
        self.assertFalse(ack["accepted"])
        self.assertEqual(ack["status"], "rejected")
        await sup.stop()

    async def test_recover_orphan_run(self):
        now = datetime.now(timezone.utc)
        async with AsyncSessionLocal() as session:
            task = await session.scalar(
                select(WorkTask).where(WorkTask.task_id == self.task_id)
            )
            task.status = "running"
            task.attempt = 1
            task.current_run_id = self.run_id
            session.add(WorkRun(
                run_id=self.run_id,
                task_id=self.task_id,
                attempt_no=1,
                thread_id=f"task:{self.task_id}:run:{self.run_id}",
                status="running",
                started_at=now - timedelta(minutes=5),
                heartbeat_at=now - timedelta(minutes=5),
                progress={},
                usage={},
                env={},
            ))
            session.add(WorkLease(
                lease_key=f"workspace:{self.workspace_id}:writer",
                owner_run_id=self.run_id,
                task_id=self.task_id,
                acquired_at=now - timedelta(minutes=5),
                heartbeat_at=now - timedelta(minutes=5),
                expires_at=now - timedelta(minutes=1),
            ))
            await session.commit()

        sup = WorkSupervisor()
        counts = await sup.recover(task_ids=[self.task_id])

        self.assertGreaterEqual(counts["runs_interrupted"], 1, counts)
        task = await self._task_row()
        run = await self._run_row()
        self.assertEqual(task.status, "active")
        self.assertEqual(run.status, "interrupted")

        async with AsyncSessionLocal() as session:
            lease = await session.scalar(
                select(WorkLease).where(WorkLease.task_id == self.task_id)
            )
        self.assertIsNotNone(lease.released_at)

    async def test_interrupt_pauses_and_resume(self):
        calls = []

        async def runner(payload):
            calls.append(payload)
            if payload.get("mode") == "resume":
                return {"status": "succeeded",
                        "reports": [{"kind": "summary", "content_md": "done"}]}
            return {"__interrupt__": [{
                "value": {"gate_kind": "verify_manual", "question": "确认继续？"},
                "id": "interrupt-1",
            }]}

        sup = WorkSupervisor(runner=runner)
        self.sup = sup
        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id, wait_started=2.0)
        self.assertTrue(ack["accepted"], ack)

        for _ in range(50):
            task = await self._task_row()
            if task is not None and task.status == "waiting_human":
                break
            await asyncio.sleep(0.1)

        task = await self._task_row()
        run = await self._run_row()
        self.assertEqual(task.status, "waiting_human")
        self.assertEqual(run.status, "paused")
        async with AsyncSessionLocal() as session:
            gate = await session.scalar(
                select(WorkGate).where(
                    WorkGate.task_id == self.task_id,
                    WorkGate.status == "open",
                )
            )
            lease = await session.scalar(
                select(WorkLease).where(WorkLease.task_id == self.task_id)
            )
        self.assertIsNotNone(gate)
        self.assertEqual(gate.kind, "verify_manual")
        self.assertEqual(gate.payload.get("gate_kind"), "verify_manual")
        self.assertIsNone(lease.released_at)

        resumed = await sup.resume_run(run.run_id, "yes")
        self.assertTrue(resumed["accepted"], resumed)
        for _ in range(50):
            task = await self._task_row()
            if task is not None and task.status == "completed":
                break
            await asyncio.sleep(0.1)

        task = await self._task_row()
        run = await self._run_row()
        self.assertEqual(task.status, "completed")
        self.assertEqual(run.status, "ended")
        self.assertEqual(calls[0]["mode"], "attempt")
        self.assertEqual(calls[1]["mode"], "resume")
        self.assertEqual(calls[1]["answer"], "yes")
        async with AsyncSessionLocal() as session:
            gate = await session.scalar(
                select(WorkGate).where(WorkGate.task_id == self.task_id)
            )
            lease = await session.scalar(
                select(WorkLease).where(WorkLease.task_id == self.task_id)
            )
        self.assertEqual(gate.status, "answered")
        self.assertIsNotNone(lease.released_at)

    async def test_spark_run_pipeline(self):
        async with AsyncSessionLocal() as session:
            workspace = await session.scalar(select(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))
            workspace.app_type = "spark"
            workspace.project_date = "2030-01-01"
            workspace.project_name = "spark-pipeline-test"
            await session.commit()
        sup = self._supervisor()
        self.sup = sup
        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id, wait_started=2.0)
        self.assertTrue(ack["accepted"], ack)
        for _ in range(50):
            task = await self._task_row()
            if task is not None and task.status in (
                    "completed", "failed", "cancelled"):
                break
            await asyncio.sleep(0.1)
        self.assertTrue(self.runner_calls, "worker runner 未被调用")
        self.assertEqual(self.runner_calls[0]["pipeline"],
                         ["analysis", "verify"])

    async def test_request_action_blocked_by_open_gate(self):
        async with AsyncSessionLocal() as session:
            workspace = await session.scalar(select(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))
            workspace.project_date = "2030-01-01"
            workspace.project_name = "gate-guard"
            gate_id = str(uuid.uuid4())
            session.add(WorkGate(
                gate_id=gate_id, task_id=self.task_id, kind="verify_manual",
                question="确认继续？", payload={"msg": "shallow"},
                options=[], status="open",
            ))
            await session.commit()
        result = await WorkSupervisor().request_action(
            workspace_id=self.workspace_id, admin_id=1, action="verify")
        self.assertFalse(result.get("ok"), result)
        self.assertEqual(result.get("reason"), "gate_pending")
        self.assertEqual(result.get("gate_id"), gate_id)
        pending = await WorkSupervisor.find_open_gate(
            1, thread_id=f"task:{self.task_id}:run:{self.run_id}:analysis")
        self.assertIsNotNone(pending)
        self.assertTrue(pending["worker_thread"])
        self.assertEqual(pending["gate_id"], gate_id)
        async with AsyncSessionLocal() as session:
            count = len((await session.scalars(select(WorkTask).where(
                WorkTask.workspace_id == self.workspace_id))).all())
        self.assertEqual(count, 1)

    async def test_digest_projection_versions_and_no_summary(self):
        async def _make_run(attempt_no: int) -> str:
            run_id = str(uuid.uuid4())
            async with AsyncSessionLocal() as session:
                session.add(WorkRun(
                    run_id=run_id, task_id=self.task_id,
                    attempt_no=attempt_no, thread_id=f"digest-{run_id}",
                    status="running",
                ))
                await session.commit()
            return run_id

        claim_base = {
            "task": {"task_id": self.task_id, "admin_id": 1, "max_attempts": 3},
        }
        for attempt in (1, 2):
            run_id = await _make_run(attempt)
            await WorkSupervisor._finalize(
                {**claim_base, "run": {"run_id": run_id, "attempt_no": attempt}},
                {
                    "status": "succeeded",
                    "headline": f"headline-{attempt}",
                    "reports": [
                        {"kind": "dev", "content_md": f"dev-{attempt}"},
                        {"kind": "summary", "content_md": f"summary-{attempt}"},
                    ],
                },
            )
        async with AsyncSessionLocal() as session:
            digests = (await session.scalars(
                select(WorkDigest).where(WorkDigest.task_id == self.task_id)
                .order_by(WorkDigest.version)
            )).all()
        self.assertEqual([row.version for row in digests], [1, 2])
        self.assertEqual(digests[0].content_md, "summary-1")
        self.assertEqual(digests[0].headline, "headline-1")
        self.assertEqual(len(digests[0].input_reports), 2)

        run_id = await _make_run(3)
        await WorkSupervisor._finalize(
            {**claim_base, "run": {"run_id": run_id, "attempt_no": 3}},
            {
                "status": "succeeded",
                "reports": [{"kind": "verify", "content_md": "verify-only"}],
            },
        )
        async with AsyncSessionLocal() as session:
            count = len((await session.scalars(
                select(WorkDigest).where(WorkDigest.task_id == self.task_id))).all())
        self.assertEqual(count, 2)

    def test_transition_helpers(self):
        self.assertEqual(next_task_status("succeeded", 1, 3), "completed")
        self.assertEqual(next_task_status("needs_human", 1, 3), "waiting_human")
        self.assertEqual(next_task_status("cancelled", 1, 3), "cancelled")
        self.assertEqual(next_task_status("failed", 1, 3), "active")
        self.assertEqual(next_task_status("failed", 3, 3), "failed")
        # stage/action 语义
        self.assertEqual(next_task_status(
            "failed", 1, 3, failed_stage="dev"), "active")
        self.assertEqual(next_task_status(
            "failed", 1, 3, failed_stage="verify"), "active")
        self.assertEqual(next_task_status(
            "failed", 1, 3, failed_stage="summary"), "failed")
        self.assertEqual(next_task_status(
            "failed", 1, 3, action="submit"), "failed")
        self.assertEqual(next_task_status(
            "failed", 1, 3, retry_stage="verify"), "failed")
        self.assertEqual(run_result_status("succeeded"), ("ended", "succeeded"))
        self.assertEqual(run_result_status("needs_human"), ("ended", "needs_human"))
        self.assertEqual(run_result_status("cancelled"), ("cancelled", "cancelled"))
        self.assertEqual(run_result_status("failed"), ("failed", "failed"))

    async def _prepare_retry_task(self):
        async with AsyncSessionLocal() as session:
            task = await session.scalar(select(WorkTask).where(
                WorkTask.task_id == self.task_id))
            task.max_attempts = 3
            task.source_ref = {"action": "run"}
            workspace = await session.scalar(select(WorkWorkspace).where(
                WorkWorkspace.workspace_id == self.workspace_id))
            workspace.project_date = "2030-01-01"
            workspace.project_name = "retry-project"
            await session.commit()

    async def _wait_task(self, statuses: tuple[str, ...], timeout: float = 5.0):
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while loop.time() < deadline:
            task = await self._task_row()
            if task is not None and task.status in statuses:
                return task
            await asyncio.sleep(0.05)
        return await self._task_row()

    async def _runs(self):
        async with AsyncSessionLocal() as session:
            return (await session.scalars(
                select(WorkRun).where(WorkRun.task_id == self.task_id)
                .order_by(WorkRun.attempt_no)
            )).all()

    async def test_verify_stage_retries_only_cva_then_completes(self):
        await self._prepare_retry_task()
        calls: list[dict] = []

        async def runner(payload):
            calls.append(payload)
            if len(calls) == 1:
                raise WorkerStageError("verify", RuntimeError("400 bad request"))
            return {"status": "succeeded",
                    "reports": [{"kind": "summary", "content_md": "ok"}]}

        sup = WorkSupervisor(runner=runner)
        self.sup = sup
        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id, wait_started=2.0)
        self.assertTrue(ack["accepted"], ack)
        task = await self._wait_task(("completed", "failed"))
        self.assertEqual(task.status, "completed")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0]["pipeline"], ["dev", "verify"])
        self.assertEqual(calls[1]["pipeline"], ["verify"])
        self.assertEqual(calls[1]["retry_stage"], "verify")
        self.assertTrue(calls[1]["retry_hint"])
        self.assertNotIn("retry_stage", task.source_ref or {})
        runs = await self._runs()
        self.assertEqual(len(runs), 2)
        self.assertEqual(runs[0].outcome, "failed")
        self.assertEqual(runs[0].error.get("stage"), "verify")
        self.assertEqual(runs[1].outcome, "succeeded")

    async def test_verify_stage_retry_is_one_shot(self):
        await self._prepare_retry_task()
        calls: list[dict] = []

        async def runner(payload):
            calls.append(payload)
            if len(calls) == 1:
                raise WorkerStageError("verify", RuntimeError("400 bad request"))
            return {"status": "failed",
                    "error": {"reason": "verification_failed"}}

        sup = WorkSupervisor(runner=runner)
        self.sup = sup
        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id, wait_started=2.0)
        self.assertTrue(ack["accepted"], ack)
        task = await self._wait_task(("completed", "failed"))
        self.assertEqual(task.status, "failed")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1]["pipeline"], ["verify"])
        self.assertNotIn("retry_stage", task.source_ref or {})
        self.assertEqual(len(await self._runs()), 2)

    async def test_dev_stage_failure_restarts_full_pipeline(self):
        await self._prepare_retry_task()
        calls: list[dict] = []

        async def runner(payload):
            calls.append(payload)
            if len(calls) == 1:
                raise WorkerStageError("dev", RuntimeError("boom"))
            return {"status": "succeeded",
                    "reports": [{"kind": "summary", "content_md": "ok"}]}

        sup = WorkSupervisor(runner=runner)
        self.sup = sup
        self.assertTrue(await sup.start(recover_on_start=False))
        ack = await sup.submit_task(self.task_id, wait_started=2.0)
        self.assertTrue(ack["accepted"], ack)
        task = await self._wait_task(("completed", "failed"))
        self.assertEqual(task.status, "completed")
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[1]["pipeline"], ["dev", "verify"])
        self.assertNotIn("retry_stage", calls[1])
        self.assertNotIn("retry_stage", task.source_ref or {})


if __name__ == "__main__":
    unittest.main()
