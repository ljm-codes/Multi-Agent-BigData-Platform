"""Tasks.work_retry 的离线单测：异常分类、ContextVar 旁路、stage 包装。"""
import asyncio
import unittest
from types import SimpleNamespace

from langgraph.errors import GraphBubbleUp, NodeCancelledError

from Tasks.work_retry import (
    ANALYSIS_RETRY_POLICY, DEV_RETRY_POLICY, VERIFY_RETRY_POLICY,
    WorkerStageError, build_retry_hint, is_transient_error, node_attempt,
    pop_retry_error, retry_on_transient, stage_errors,
)


class _StatusError(Exception):
    def __init__(self, status_code: int):
        self.status_code = status_code
        super().__init__(f"status={status_code}")


class _TimeoutLike(Exception):
    pass


class WorkRetryTest(unittest.TestCase):
    def setUp(self):
        for name in ("dev", "analysis", "verify", "summary"):
            pop_retry_error(name)

    def test_transient_classification(self):
        self.assertTrue(is_transient_error(_StatusError(429)))
        self.assertTrue(is_transient_error(_StatusError(503)))
        self.assertFalse(is_transient_error(_StatusError(400)))
        self.assertFalse(is_transient_error(_StatusError(401)))
        self.assertFalse(is_transient_error(_StatusError(422)))
        self.assertFalse(is_transient_error(GraphBubbleUp("x")))
        self.assertFalse(is_transient_error(NodeCancelledError("node")))
        self.assertTrue(is_transient_error(TimeoutError("slow")))

    def test_worker_stage_error_unwraps_cause(self):
        wrapped = WorkerStageError("verify", _StatusError(503))
        self.assertEqual(wrapped.stage, "verify")
        self.assertEqual(wrapped.cause_type, "_StatusError")
        self.assertTrue(wrapped.transient)
        self.assertTrue(is_transient_error(wrapped))
        self.assertFalse(is_transient_error(WorkerStageError(
            "verify", _StatusError(400))))

    def test_retry_on_records_previous_exception(self):
        predicate = retry_on_transient("dev")
        self.assertTrue(predicate(_StatusError(503)))
        error = pop_retry_error("dev")
        self.assertIsNotNone(error)
        self.assertEqual(error["type"], "_StatusError")
        self.assertIn("503", error["message"])
        self.assertIsNone(pop_retry_error("dev"))

        self.assertFalse(predicate(_StatusError(400)))
        self.assertIsNone(pop_retry_error("dev"))

    def test_build_retry_hint(self):
        self.assertEqual(build_retry_hint("dev", 1), "")
        self.assertEqual(build_retry_hint("dev", 2), "")
        retry_on_transient("dev")(_StatusError(503))
        hint = build_retry_hint("dev", 2)
        self.assertIn("第 2 次执行", hint)
        self.assertIn("_StatusError", hint)
        self.assertIn("list_project_files", hint)
        # 读一次就清掉，避免下一轮尝试复用旧异常
        self.assertEqual(build_retry_hint("dev", 2), "")

        retry_on_transient("verify")(_StatusError(503))
        self.assertIn("get_project_list", build_retry_hint("verify", 2))

    def test_node_attempt(self):
        self.assertEqual(node_attempt(SimpleNamespace()), 1)
        runtime = SimpleNamespace(
            execution_info=SimpleNamespace(node_attempt=3))
        self.assertEqual(node_attempt(runtime), 3)

    def test_stage_errors_wraps_and_passes_through(self):
        async def _wrap(exc):
            with self.assertRaises(type(exc)):
                async with stage_errors("verify"):
                    raise exc

        async def _main():
            with self.assertRaises(WorkerStageError) as ctx:
                async with stage_errors("verify"):
                    raise ValueError("boom")
            self.assertEqual(ctx.exception.stage, "verify")
            self.assertEqual(ctx.exception.cause_type, "ValueError")
            await _wrap(GraphBubbleUp("interrupt"))
            await _wrap(NodeCancelledError("node"))

        asyncio.run(_main())

    def test_policies(self):
        for policy in (DEV_RETRY_POLICY, ANALYSIS_RETRY_POLICY,
                       VERIFY_RETRY_POLICY):
            self.assertEqual(policy.max_attempts, 3)
            self.assertTrue(policy.retry_on(_StatusError(503)))
        self.assertFalse(DEV_RETRY_POLICY.retry_on(_StatusError(400)))
        self.assertFalse(VERIFY_RETRY_POLICY.retry_on(_StatusError(400)))


if __name__ == "__main__":
    unittest.main()
