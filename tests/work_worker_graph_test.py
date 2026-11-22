"""worker 私图/总结节点的离线回归。"""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from langchain_core.messages import AIMessage
from langgraph.checkpoint.memory import InMemorySaver

from SPO.main_agent_state_model import MainStateContext
from agent import code_verify_agent
from agent import work_summary_agent
from agent import work_worker_graph as wwg

from agent.code_verify_agent import (
    _cva_no_tool_route, _parent_command, _verify_end,
)
from agent.work_worker_graph import (
    _verify_status, code_finish, compile_worker_graph, route_after_dev,
    route_after_start, route_after_verify, start_node, submit_node,
)


class WorkWorkerGraphTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        compile_worker_graph(None)

    def test_graph_is_flat_without_dis_chat(self):
        nodes = set(wwg.work_worker_graph.get_graph().nodes)
        self.assertNotIn("dis_chat", nodes)
        self.assertIn("verify", nodes)  # CVA 直接作为节点
        self.assertNotIn("ver_handler", nodes)  # 不是把 CVA 节点铺开
        self.assertIn("dev", nodes)
        self.assertIn("summary", nodes)
        # CVA 子图输出必须在父状态里有 channel
        self.assertIn("verification", wwg.work_worker_graph.channels)
        self.assertIn("desc", wwg.work_worker_graph.channels)

    def test_start_node_maps_task(self):
        state = start_node({
            "payload": {"run_id": "r1"},
            "task": {
                "title": "t", "goal": "写 Flink 作业", "acceptance": "能跑",
                "workspace": {"workspace_id": "w1", "app_type": "flink",
                              "project_date": None, "project_name": ""},
            },
        })
        self.assertTrue(state["is_worker"])
        self.assertEqual(state["app_type"], "flink")
        self.assertEqual(state["project_id"], "w1")
        self.assertIn("写 Flink 作业", state["original_task_list"][0])
        self.assertFalse(state["is_repair"])

    def test_verify_end_worker_returns_state(self):
        runtime = SimpleNamespace(
            context=MainStateContext(
                thread_id="t", user_id="1", app_type="flink", date="2026-11-21"),
        )
        state = {
            "is_worker": True,
            "app_type": "flink",
            "date": "2026-11-21",
            "project_name": "p",
            "verify_end_msg": "浅层通过",
            "shallow_metrics": {"failed": 0},
            "worker_repair": True,
        }
        result = asyncio.run(_verify_end(state, runtime))
        self.assertIsInstance(result, dict)
        self.assertIn("verification", result)
        self.assertIn("desc", result)
        self.assertTrue(result.get("worker_repair"))

    def test_parent_command_worker_routes_to_ver_end(self):
        runtime = SimpleNamespace(
            context=MainStateContext(thread_id="t", user_id="1"),
        )
        command = _parent_command(
            {"is_worker": True}, runtime,
            goto="dis_chat", update={"desc": "x"},
        )
        self.assertEqual(command.goto, "ver_end")

    def test_routing_and_status(self):
        self.assertEqual(route_after_dev({"dev_ok": True}), "verify")
        self.assertEqual(route_after_dev({"dev_ok": False}), "summary")
        self.assertEqual(_verify_status({"dev_ok": True, "verification": {
            "passed": True, "status": "completed"}}), "succeeded")
        self.assertEqual(_verify_status({"dev_ok": True, "verification": {
            "passed": False, "status": "completed"}}), "failed")
        self.assertEqual(_verify_status({"dev_ok": False}), "failed")

    def test_action_routing(self):
        base = {"project_name": "p", "date": "2026-11-21"}
        self.assertEqual(route_after_start({**base, "action": "run"}), "dev")
        self.assertEqual(route_after_start({**base, "action": "verify"}), "verify")
        self.assertEqual(route_after_start({**base, "action": "submit"}), "submit")
        self.assertEqual(route_after_start({"action": "verify"}), "code_finish")
        self.assertEqual(
            route_after_verify({"action": "verify", "worker_repair": True}),
            "code_finish")
        self.assertEqual(
            route_after_verify({"action": "run", "worker_repair": True}), "dev")

    def test_submit_code_finish(self):
        result = code_finish({
            "action": "submit", "project_name": "p", "date": "2026-11-21",
            "submit_ok": True, "submit_report": "submitted ok",
        })
        self.assertEqual(result["worker_status"], "succeeded")
        self.assertEqual(result["worker_reports"][0]["kind"], "summary")
        failed = code_finish({
            "action": "submit", "project_name": "p", "date": "2026-11-21",
            "submit_ok": False, "submit_report": "failed",
            "worker_error": {"reason": "boom"},
        })
        self.assertEqual(failed["worker_status"], "failed")

    def test_submit_node_calls_submit_action(self):
        async def fake_submit(task, workspace, run_id, attempt_no):
            return {"type": "info", "msg": "submitted application_1_1"}

        state = {
            "task": {"task_id": "t", "workspace": {"workspace_id": "w"}},
            "run_id": "r", "attempt_no": 1,
        }
        with patch("agent.work_worker_graph.submit_existing_project", fake_submit):
            result = asyncio.run(submit_node(state))
        self.assertTrue(result["submit_ok"])
        self.assertIn("submitted", result["submit_report"])

    def test_submit_requires_passed_verification(self):
        base = {
            "is_submit": True, "status": "deep",
            "date": "2026-11-21", "project_name": "p", "app_type": "flink",
            "id": "id", "project_id": "w",
            "usage_metadata": {}, "response_metadata": {},
        }
        failed = {
            **base,
            "shallow_result": {"status": "completed",
                               "result": [{"status": "passed"}]},
            "deep_result": {"status": "completed",
                            "result": [{"status": "failed"}]},
        }
        command = _cva_no_tool_route(failed, {}, AIMessage(content="done"), [])
        self.assertEqual(command.goto, "ver_end")
        self.assertEqual((command.update or {}).get("type"), "error")

        passed = {
            **base,
            "shallow_result": {"status": "completed",
                               "result": [{"status": "passed"}]},
            "deep_result": {"status": "completed",
                            "result": [{"status": "passed"}]},
        }
        command = _cva_no_tool_route(passed, {}, AIMessage(content="done"), [])
        self.assertEqual(command.goto, "ver_submit")

    def test_summary_fallback_without_model(self):
        class BrokenModel:
            async def ainvoke(self, *args, **kwargs):
                raise RuntimeError("offline")

        original = work_summary_agent._summary_model
        work_summary_agent._summary_model = BrokenModel()
        try:
            result = asyncio.run(work_summary_agent.summarize_worker_result({
                "task": {"title": "t", "goal": "g", "acceptance": "a"},
                "dev_report": "开发完成",
                "verify_report": "验证通过",
                "verification": {"passed": True, "status": "completed"},
            }))
        finally:
            work_summary_agent._summary_model = original
        self.assertIn("开发完成", result["summary_md"])
        self.assertEqual(result["summary_headline"], "开发完成")


class WorkerChildInterruptTest(unittest.IsolatedAsyncioTestCase):
    async def asyncTearDown(self):
        wwg.compile_worker_graph(None)

    async def test_dev_child_interrupt_pauses_parent_and_resumes_child(self):
        wwg.compile_worker_graph(InMemorySaver())
        calls = []

        async def fake_dev(state, runtime, *, resume=False, resume_answer=None):
            calls.append((resume, resume_answer))
            if not resume:
                return {"__interrupt__": [{"value": {"q": "need-info"}}]}
            return {
                "goto_": "work_end",
                "from_": "data_develop_agent",
                "desc": "dev failed after answer",
            }

        async def fake_summary(state, *, thread_id="", context=None):
            return {
                "summary_md": "summary",
                "summary_headline": "summary",
                "summary_thread_id": thread_id,
                "summary_covers_verify": False,
            }

        task = {
            "task_id": "t-interrupt",
            "admin_id": 1,
            "goal": "g",
            "title": "t",
            "workspace": {
                "workspace_id": "w-interrupt",
                "app_type": "flink",
                "project_date": "2030-01-01",
                "project_name": "p-interrupt",
            },
            "source_ref": {"action": "run"},
        }
        payload = {"mode": "attempt", "task": task, "run_id": "r-interrupt"}
        inputs = {
            "payload": payload, "task": task, "messages": [],
            "app_type": "flink", "date": "2030-01-01",
            "project_name": "p-interrupt", "status": "preliminary",
            "is_worker": True,
        }
        config = {"configurable": {"thread_id": "worker-interrupt-test"}}
        context = MainStateContext(
            thread_id="worker-interrupt-test", user_id="1",
            app_type="flink", date="2030-01-01")
        with patch("agent.work_worker_graph.big_data_develop_code_agent",
                   fake_dev), \
                patch("agent.work_worker_graph.summarize_worker_result",
                      fake_summary):
            first = await wwg.work_worker_graph.ainvoke(
                inputs, config=config, context=context)
            self.assertIn("__interrupt__", first)
            raw = first["__interrupt__"]
            item = (raw if isinstance(raw, list) else [raw])[0]
            value = item.get("value") if isinstance(item, dict) else item.value
            self.assertEqual(value, {"q": "need-info"})

            await wwg.work_worker_graph.ainvoke(
                wwg.Command(resume="answer"), config=config, context=context)
        self.assertEqual(calls[0], (False, None))
        self.assertEqual(calls[-1], (True, "answer"))

    async def test_child_interrupt_handles_multiple_gates(self):
        wwg.compile_worker_graph(InMemorySaver())
        calls = []

        async def fake_dev(state, runtime, *, resume=False, resume_answer=None):
            calls.append((resume, resume_answer))
            if not resume:
                return {"__interrupt__": [{"value": {"q": "first"}}]}
            if resume_answer == "a1":
                return {"__interrupt__": [{"value": {"q": "second"}}]}
            return {
                "goto_": "work_end",
                "from_": "data_develop_agent",
                "desc": "dev failed after answers",
            }

        async def fake_summary(state, *, thread_id="", context=None):
            return {
                "summary_md": "summary", "summary_headline": "summary",
                "summary_thread_id": thread_id,
                "summary_covers_verify": False,
            }

        task = {
            "task_id": "t-multi", "admin_id": 1, "goal": "g", "title": "t",
            "workspace": {
                "workspace_id": "w-multi", "app_type": "flink",
                "project_date": "2030-01-01", "project_name": "p-multi",
            },
            "source_ref": {"action": "run"},
        }
        payload = {"mode": "attempt", "task": task, "run_id": "r-multi"}
        inputs = {
            "payload": payload, "task": task, "messages": [],
            "app_type": "flink", "date": "2030-01-01",
            "project_name": "p-multi", "status": "preliminary",
            "is_worker": True,
        }
        config = {"configurable": {"thread_id": "worker-multi-interrupt-test"}}
        context = MainStateContext(
            thread_id="worker-multi-interrupt-test", user_id="1",
            app_type="flink", date="2030-01-01")
        with patch("agent.work_worker_graph.big_data_develop_code_agent",
                   fake_dev), \
                patch("agent.work_worker_graph.summarize_worker_result",
                      fake_summary):
            first = await wwg.work_worker_graph.ainvoke(
                inputs, config=config, context=context)
            self.assertIn("__interrupt__", first)
            second = await wwg.work_worker_graph.ainvoke(
                wwg.Command(resume="a1"), config=config, context=context)
            self.assertIn("__interrupt__", second)
            await wwg.work_worker_graph.ainvoke(
                wwg.Command(resume="a2"), config=config, context=context)
        self.assertEqual(calls, [(False, None), (True, "a1"), (True, "a2")])

    async def test_cva_consult_answers_on_original_thread(self):
        class FakeModel:
            async def ainvoke(self, messages, **kwargs):
                return AIMessage(content="深层失败的根因是超时。")

        graph = code_verify_agent.compile_work_verify_agent(InMemorySaver())
        context = MainStateContext(
            thread_id="cva-consult-worker", user_id="1",
            app_type="flink", date="2030-01-01")
        inputs = {
            "source": "data_develop_agent", "source_msg": "",
            "app_type": "flink", "project_name": "p",
            "date": "2030-01-01", "original_task_list": [],
            "is_worker": True, "is_consult": True,
            "consult_question": "深层为什么失败",
            "task_id": "t-cva-consult", "run_id": "r-cva-consult",
            "attempt_no": 1,
        }
        with patch("agent.code_verify_agent._verify_model", FakeModel()):
            result = await graph.ainvoke(
                inputs,
                config={"configurable": {"thread_id": "cva-consult"}},
                context=context)
        self.assertEqual(result.get("desc"), "深层失败的根因是超时。")
        self.assertNotIn("__interrupt__", result)

    async def test_verify_child_interrupt_pauses_parent_and_resumes_child(self):
        wwg.compile_worker_graph(InMemorySaver())
        calls = []

        class FakeVerifyAgent:
            async def ainvoke(self, inputs, config=None, context=None):
                calls.append(inputs)
                if not isinstance(inputs, wwg.Command):
                    return {"__interrupt__": [{"value": {"q": "verify-need"}}]}
                return {
                    "desc": "验证通过",
                    "verification": {"passed": True, "status": "completed"},
                }

        task = {
            "task_id": "t-verify-interrupt",
            "admin_id": 1,
            "goal": "verify",
            "title": "verify",
            "workspace": {
                "workspace_id": "w-verify-interrupt",
                "app_type": "flink",
                "project_date": "2030-01-01",
                "project_name": "p-verify-interrupt",
            },
            "source_ref": {"action": "verify"},
        }
        payload = {"mode": "attempt", "task": task, "run_id": "r-verify-interrupt"}
        inputs = {
            "payload": payload, "task": task, "messages": [],
            "app_type": "flink", "date": "2030-01-01",
            "project_name": "p-verify-interrupt", "status": "preliminary",
            "is_worker": True,
        }
        config = {"configurable": {"thread_id": "worker-verify-interrupt-test"}}
        context = MainStateContext(
            thread_id="worker-verify-interrupt-test", user_id="1",
            app_type="flink", date="2030-01-01")
        with patch("agent.code_verify_agent.work_verify_agent",
                   FakeVerifyAgent()):
            first = await wwg.work_worker_graph.ainvoke(
                inputs, config=config, context=context)
            self.assertIn("__interrupt__", first)
            await wwg.work_worker_graph.ainvoke(
                wwg.Command(resume="verify-answer"),
                config=config, context=context)
        self.assertNotIsInstance(calls[0], wwg.Command)
        self.assertIsInstance(calls[-1], wwg.Command)
        self.assertEqual(calls[-1].resume, "verify-answer")


if __name__ == "__main__":
    unittest.main()
