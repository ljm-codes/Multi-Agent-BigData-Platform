"""worker 私图/总结节点的离线回归。"""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from langchain.agents.middleware import ModelResponse
from langchain_core.messages import AIMessage, ToolMessage
from langgraph.checkpoint.memory import InMemorySaver

from SPO.main_agent_state_model import MainStateContext
from Tasks.work_retry import WorkerStageError, retry_on_transient
from agent import code_verify_agent
from agent import work_summary_agent
from agent import work_worker_graph as wwg
from middleware.compose import ComposedModelResult
from middleware.tool_call_guard import ToolCallHistoryGuard

from agent.code_verify_agent import (
    _cva_no_tool_route, _parent_command, _verify_end,
)
from agent.work_worker_graph import (
    _verify_status, code_finish, compile_worker_graph, dev_node,
    route_after_analysis, route_after_analysis_check, route_after_dev,
    route_after_start, route_after_verify, start_node, submit_node,
    verify_node,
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
        self.assertIn("analysis", nodes)
        self.assertIn("analysis_check", nodes)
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
        # 用例失败属于质量结论，流程走完就算成功，交给 router/人工审阅
        self.assertEqual(_verify_status({"dev_ok": True, "verification": {
            "passed": False, "status": "completed"}}), "succeeded")
        self.assertEqual(_verify_status({"dev_ok": False}), "failed")
        self.assertEqual(_verify_status({
            "app_type": "spark", "analysis_ok": True,
            "verification": {"passed": True, "status": "completed"},
        }), "succeeded")
        self.assertEqual(_verify_status({
            "app_type": "spark", "analysis_ok": False,
            "verification": {"passed": True, "status": "completed"},
        }), "failed")

    def test_action_routing(self):
        base = {"project_name": "p", "date": "2026-11-21"}
        self.assertEqual(route_after_start({**base, "action": "run"}), "dev")
        self.assertEqual(route_after_start({
            **base, "action": "run", "app_type": "spark"}), "analysis")
        self.assertEqual(route_after_start({
            **base, "action": "run", "app_type": "spark",
            "pipeline": ["analysis", "verify"]}), "analysis")
        self.assertEqual(route_after_start({**base, "action": "verify"}), "verify")
        self.assertEqual(route_after_start({**base, "action": "submit"}), "submit")
        self.assertEqual(route_after_start({"action": "verify"}), "code_finish")
        self.assertEqual(
            route_after_verify({"action": "verify", "worker_repair": True}),
            "code_finish")
        self.assertEqual(
            route_after_verify({"action": "run", "worker_repair": True}), "dev")
        self.assertEqual(route_after_verify({
            "action": "run", "worker_repair": True, "app_type": "spark"}),
            "analysis")
        self.assertEqual(route_after_analysis({"analysis_ok": True}),
                         "analysis_check")
        self.assertEqual(route_after_analysis({
            "analysis_ok": False, "analysis_error": "syntax",
            "repair_num": 1}), "analysis")
        self.assertEqual(route_after_analysis({
            "analysis_ok": False, "analysis_error": "syntax",
            "repair_num": 5}), "summary")
        self.assertEqual(route_after_analysis_check({"analysis_ok": True}),
                         "verify")
        self.assertEqual(route_after_analysis_check({
            "analysis_ok": False, "analysis_error": "syntax",
            "repair_num": 1}), "analysis")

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

    async def test_analysis_child_interrupt_pauses_parent_and_resumes_child(self):
        wwg.compile_worker_graph(InMemorySaver())
        calls = []

        async def fake_analysis(state, runtime, *, resume=False, resume_answer=None):
            calls.append((resume, resume_answer, state.get("task_id"),
                          state.get("run_id")))
            if not resume:
                return {"__interrupt__": [{"value": {"q": "need-spark-info"}}]}
            return {
                "goto_": "work_end",
                "from_": "data_analysis_agent",
                "desc": "analysis failed after answer",
            }

        async def fake_summary(state, *, thread_id="", context=None):
            return {
                "summary_md": "summary",
                "summary_headline": "summary",
                "summary_thread_id": thread_id,
                "summary_covers_verify": False,
            }

        task = {
            "task_id": "t-analysis-interrupt",
            "admin_id": 1,
            "goal": "g",
            "title": "t",
            "workspace": {
                "workspace_id": "w-analysis-interrupt",
                "app_type": "spark",
                "project_date": "2030-01-01",
                "project_name": "p-analysis-interrupt",
            },
            "source_ref": {"action": "run"},
        }
        payload = {"mode": "attempt", "task": task, "run_id": "r-analysis-interrupt"}
        inputs = {
            "payload": payload, "task": task, "messages": [],
            "app_type": "spark", "date": "2030-01-01",
            "project_name": "p-analysis-interrupt", "status": "preliminary",
            "is_worker": True,
        }
        config = {"configurable": {"thread_id": "worker-analysis-interrupt-test"}}
        context = MainStateContext(
            thread_id="worker-analysis-interrupt-test", user_id="1",
            app_type="spark", date="2030-01-01")
        with patch("agent.work_worker_graph.big_data_analysis_code_agent",
                   fake_analysis), \
                patch("agent.work_worker_graph.summarize_worker_result",
                      fake_summary):
            first = await wwg.work_worker_graph.ainvoke(
                inputs, config=config, context=context)
            self.assertIn("__interrupt__", first)
            raw = first["__interrupt__"]
            item = (raw if isinstance(raw, list) else [raw])[0]
            value = item.get("value") if isinstance(item, dict) else item.value
            self.assertEqual(value, {"q": "need-spark-info"})

            await wwg.work_worker_graph.ainvoke(
                wwg.Command(resume="spark answer"), config=config, context=context)
        self.assertTrue(calls[0][0] is False)
        self.assertEqual(calls[0][2], "t-analysis-interrupt")
        self.assertEqual(calls[-1][:2], (True, "spark answer"))

    async def test_spark_analysis_path_reaches_summary(self):
        wwg.compile_worker_graph(InMemorySaver())
        verify_inputs = []

        async def fake_analysis(state, runtime, *, resume=False, resume_answer=None):
            return {
                "source": "data_analysis_agent",
                "source_msg": "analysis done",
                "app_type": "spark",
                "project_name": "p-analysis",
                "date": "2030-01-01",
                "original_task_list": ["analyze"],
                "is_repair": True,
                "is_submit": False,
                "task_id": "t-analysis",
                "run_id": "r-analysis",
                "status": "preliminary",
            }

        class FakeVerify:
            async def ainvoke(self, inputs, config=None, context=None):
                verify_inputs.append(inputs)
                return {
                    "verification": {"passed": True, "status": "completed"},
                    "desc": "verify ok",
                    "verify_report": "verify ok",
                    "worker_repair": False,
                }

        async def fake_summary(state, *, thread_id="", context=None):
            return {
                "summary_md": "summary ok",
                "summary_headline": "summary ok",
                "summary_thread_id": thread_id,
                "summary_covers_verify": True,
            }

        task = {
            "task_id": "t-analysis",
            "admin_id": 1,
            "goal": "analyze",
            "title": "t",
            "workspace": {
                "workspace_id": "w-analysis",
                "app_type": "spark",
                "project_date": "2030-01-01",
                "project_name": "p-analysis",
            },
            "source_ref": {"action": "run"},
        }
        payload = {"mode": "attempt", "task": task, "run_id": "r-analysis",
                   "pipeline": ["analysis", "verify"]}
        inputs = {
            "payload": payload, "task": task, "messages": [],
            "app_type": "spark", "date": "2030-01-01",
            "project_name": "p-analysis", "status": "preliminary",
            "is_worker": True,
        }
        config = {"configurable": {"thread_id": "worker-analysis-happy-test"}}
        context = MainStateContext(
            thread_id="worker-analysis-happy-test", user_id="1",
            app_type="spark", date="2030-01-01")
        with patch("agent.work_worker_graph.big_data_analysis_code_agent",
                   fake_analysis), \
                patch("agent.work_worker_graph.check_analysis_project",
                      return_value={"registration_error": "", "errors": [],
                                    "py_files": 1}), \
                patch.object(code_verify_agent, "work_verify_agent", FakeVerify()), \
                patch("agent.work_worker_graph.summarize_worker_result",
                      fake_summary):
            result = await wwg.work_worker_graph.ainvoke(
                inputs, config=config, context=context)
        self.assertEqual(result["worker_status"], "succeeded")
        kinds = [item["kind"] for item in result["worker_reports"]]
        self.assertIn("analysis", kinds)
        self.assertIn("verify", kinds)
        self.assertIn("summary", kinds)
        self.assertEqual(verify_inputs[0]["source_msg"], "analysis done")
        self.assertEqual(verify_inputs[0]["task_id"], "t-analysis")
        self.assertEqual(verify_inputs[0]["run_id"], "r-analysis")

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


class WorkerRetryAndGuardTest(unittest.IsolatedAsyncioTestCase):
    """CVA Guard、节点重试提示、stage 标记与 verify-only 路由。"""

    @classmethod
    def setUpClass(cls):
        compile_worker_graph(None)

    def test_cva_middleware_has_guard(self):
        self.assertTrue(any(
            isinstance(item, ToolCallHistoryGuard)
            for item in code_verify_agent.verify_agent_middleware
        ))

    async def test_guard_clears_invalid_tool_calls(self):
        msg = AIMessage(
            content="",
            tool_calls=[],
            invalid_tool_calls=[{
                "type": "invalid_tool_call",
                "id": "call_bad",
                "name": "get_jar_by_maven",
                "args": '{"maven_list": {',
                "error": "json truncated",
            }],
        )

        async def handler(request):
            return ModelResponse(result=[msg])

        guard = ToolCallHistoryGuard("code_verify")
        response = await guard.awrap_model_call(SimpleNamespace(), handler)
        out = response.result[0]
        self.assertEqual(out.invalid_tool_calls, [])
        self.assertIn("[系统]", out.content)

    async def test_verify_chat_merge_keeps_repairs_before_response(self):
        repair = ToolMessage(content="repair", tool_call_id="call_repair")

        async def fake_before(*args, **kwargs):
            return {"messages": [repair]}

        async def fake_chain(request, handler):
            return ComposedModelResult(model_response=ModelResponse(
                result=[AIMessage(content="ok", id="new-ai")]))

        state = {"messages": [], "usage_metadata": None}
        runtime = SimpleNamespace(
            context=MainStateContext(thread_id="t", user_id="1"))
        with patch.object(code_verify_agent, "run_before_model", fake_before), \
                patch.object(code_verify_agent, "verify_agent_chain", fake_chain):
            commands = await code_verify_agent._verify_agent_chat(state, runtime)
        messages = commands[0].update["messages"]
        self.assertEqual(messages[0].content, "repair")
        self.assertEqual(messages[1].content, "ok")

    def test_start_node_auto_verify_retry(self):
        state = start_node({
            "payload": {
                "run_id": "r2",
                "retry_stage": "verify",
                "retry_hint": "上一轮异常：BadRequestError",
            },
            "task": {
                "task_id": "t",
                "goal": "写 Flink 作业",
                "acceptance": "能编译",
                "source_ref": {"action": "run", "is_submit": True},
                "workspace": {
                    "workspace_id": "w",
                    "app_type": "flink",
                    "project_date": "2030-01-01",
                    "project_name": "p",
                },
            },
        })
        self.assertEqual(state["action"], "verify")
        self.assertTrue(state["auto_verify_retry"])
        self.assertFalse(state["is_submit"])
        self.assertEqual(state["retry_hint"], "上一轮异常：BadRequestError")
        self.assertIn("本次仅重新验证现有项目",
                      "\n".join(state["original_task_list"]))
        self.assertIn("写 Flink 作业", "\n".join(state["original_task_list"]))

    def test_retry_routing(self):
        self.assertEqual(route_after_start({
            "retry_stage": "verify", "project_name": "p", "date": "d"}), "verify")
        self.assertEqual(route_after_start({"retry_stage": "verify"}),
                         "code_finish")
        self.assertEqual(route_after_verify({
            "action": "verify", "auto_verify_retry": True}), "summary")
        self.assertEqual(route_after_verify({"action": "verify"}),
                         "code_finish")

    def test_node_retry_policies(self):
        for name in ("dev", "analysis", "verify"):
            policy = wwg.worker_builder.nodes[name].retry_policy
            self.assertIsNotNone(policy)
            self.assertEqual(policy.max_attempts, 3)
        for name in ("submit", "child_interrupt", "summary"):
            self.assertIsNone(wwg.worker_builder.nodes[name].retry_policy)

    async def test_dev_node_injects_retry_hint(self):
        captured = {}

        async def fake_dev(state, runtime, *, resume=False, resume_answer=None):
            captured.update(state)
            return {
                "source_msg": "ok",
                "project_name": "p",
                "date": "d",
                "original_task_list": ["t"],
                "is_repair": True,
                "is_submit": False,
                "status": "preliminary",
            }

        retry_on_transient("dev")(TimeoutError("slow"))
        runtime = SimpleNamespace(
            execution_info=SimpleNamespace(node_attempt=2),
            context=MainStateContext(
                thread_id="t", user_id="1", app_type="flink", date="d"),
        )
        state = {
            "app_type": "flink",
            "original_task_list": ["t"],
            "is_repair": True,
            "project_name": "p",
            "date": "d",
            "is_submit": False,
            "task_id": "t",
            "run_id": "r",
            "attempt_no": 1,
        }
        with patch.object(wwg, "big_data_develop_code_agent", fake_dev):
            await dev_node(state, runtime)
        self.assertIn("retry_hint", captured)
        self.assertIn("第 2 次执行", captured["retry_hint"])
        self.assertIn("TimeoutError", captured["retry_hint"])

    async def test_dev_stage_tagging(self):
        async def fake_dev(*args, **kwargs):
            raise ValueError("boom")

        runtime = SimpleNamespace(
            execution_info=SimpleNamespace(node_attempt=1),
            context=MainStateContext(thread_id="t", user_id="1"),
        )
        state = {
            "app_type": "flink",
            "original_task_list": ["t"],
            "is_repair": True,
            "project_name": "p",
            "date": "d",
        }
        with patch.object(wwg, "big_data_develop_code_agent", fake_dev):
            with self.assertRaises(WorkerStageError) as ctx:
                await dev_node(state, runtime)
        self.assertEqual(ctx.exception.stage, "dev")

    async def test_verify_stage_tagging(self):
        class BrokenAgent:
            async def ainvoke(self, *args, **kwargs):
                raise RuntimeError("400")

        runtime = SimpleNamespace(
            execution_info=SimpleNamespace(node_attempt=1),
            context=MainStateContext(thread_id="t", user_id="1"),
        )
        state = {
            "task_id": "t",
            "run_id": "r",
            "app_type": "flink",
            "date": "d",
            "project_name": "p",
            "original_task_list": ["t"],
        }
        with patch.object(code_verify_agent, "work_verify_agent", BrokenAgent()):
            with self.assertRaises(WorkerStageError) as ctx:
                await verify_node(state, runtime)
        self.assertEqual(ctx.exception.stage, "verify")

    async def test_submit_stage_tagging(self):
        async def fake_submit(*args, **kwargs):
            raise RuntimeError("submit boom")

        state = {
            "task": {"task_id": "t", "workspace": {"workspace_id": "w"}},
            "run_id": "r",
            "attempt_no": 1,
        }
        with patch.object(wwg, "submit_existing_project", fake_submit):
            with self.assertRaises(WorkerStageError) as ctx:
                await submit_node(state)
        self.assertEqual(ctx.exception.stage, "submit")


class WorkerVerifyRetryIntegrationTest(unittest.IsolatedAsyncioTestCase):
    """真实 worker 图：第一次 CVA 异常，第二次 verify-only 不跑 dev。"""

    async def asyncSetUp(self):
        wwg.compile_worker_graph(InMemorySaver())

    async def asyncTearDown(self):
        wwg.compile_worker_graph(None)

    async def test_verify_retry_skips_dev_and_reaches_summary(self):
        dev_calls = []
        verify_calls = []

        async def fake_dev(state, runtime, *, resume=False, resume_answer=None):
            dev_calls.append(state)
            return {
                "source_msg": "dev ok",
                "project_name": "p-retry",
                "date": "2030-01-01",
                "original_task_list": ["t"],
                "is_repair": False,
                "is_submit": False,
                "status": "preliminary",
                "source": "data_develop_agent",
            }

        async def fake_verify(*args, **kwargs):
            verify_calls.append(1)
            if len(verify_calls) == 1:
                raise RuntimeError("400 bad request")
            return {
                "verification": {"passed": True, "status": "completed"},
                "desc": "verified",
                "type": "info",
            }

        async def fake_summary(state, *, thread_id="", context=None):
            return {
                "summary_md": "done",
                "summary_headline": "done",
                "summary_thread_id": thread_id,
                "summary_covers_verify": True,
            }

        def task(*, with_coords):
            return {
                "task_id": "t-retry",
                "admin_id": 1,
                "goal": "g",
                "title": "t",
                "source_ref": {"action": "run"},
                "workspace": {
                    "workspace_id": "w-retry",
                    "app_type": "flink",
                    "project_date": "2030-01-01",
                    "project_name": "p-retry" if with_coords else "",
                },
            }

        fake_agent = SimpleNamespace(ainvoke=fake_verify)
        with patch.object(wwg, "big_data_develop_code_agent", fake_dev), \
                patch.object(code_verify_agent, "work_verify_agent", fake_agent), \
                patch.object(wwg, "summarize_worker_result", fake_summary):
            with self.assertRaises(WorkerStageError) as ctx:
                await wwg.run_worker({
                    "mode": "attempt",
                    "pipeline": ["dev", "verify"],
                    "task": task(with_coords=False),
                    "run_id": "r-1",
                    "thread_id": "worker-retry-1",
                })
            self.assertEqual(ctx.exception.stage, "verify")
            self.assertEqual(len(dev_calls), 1)

            envelope = await wwg.run_worker({
                "mode": "attempt",
                "pipeline": ["verify"],
                "retry_stage": "verify",
                "retry_hint": "上一轮异常：RuntimeError: 400",
                "task": task(with_coords=True),
                "run_id": "r-2",
                "thread_id": "worker-retry-2",
            })

        self.assertEqual(envelope["status"], "succeeded")
        self.assertEqual(len(dev_calls), 1)  # verify-only 不再跑 dev
        self.assertEqual(len(verify_calls), 2)
        kinds = [item["kind"] for item in envelope["reports"]]
        self.assertIn("verify", kinds)
        self.assertIn("summary", kinds)

    async def test_verify_transient_error_retries_same_node(self):
        dev_calls = []
        verify_inputs = []

        async def fake_dev(state, runtime, *, resume=False, resume_answer=None):
            dev_calls.append(1)
            return {
                "source_msg": "dev ok",
                "project_name": "p-retry",
                "date": "2030-01-01",
                "original_task_list": ["t"],
                "is_repair": False,
                "is_submit": False,
                "status": "preliminary",
                "source": "data_develop_agent",
            }

        async def fake_verify(inputs, config=None, context=None):
            verify_inputs.append(inputs)
            if len(verify_inputs) == 1:
                raise TimeoutError("temporary network failure")
            return {
                "verification": {"passed": True, "status": "completed"},
                "desc": "verified",
                "type": "info",
            }

        async def fake_summary(state, *, thread_id="", context=None):
            return {
                "summary_md": "done",
                "summary_headline": "done",
                "summary_thread_id": thread_id,
                "summary_covers_verify": True,
            }

        fake_agent = SimpleNamespace(ainvoke=fake_verify)
        with patch.object(wwg, "big_data_develop_code_agent", fake_dev), \
                patch.object(code_verify_agent, "work_verify_agent", fake_agent), \
                patch.object(wwg, "summarize_worker_result", fake_summary):
            envelope = await wwg.run_worker({
                "mode": "attempt",
                "pipeline": ["dev", "verify"],
                "task": {
                    "task_id": "t-retry-transient",
                    "admin_id": 1,
                    "goal": "g",
                    "title": "t",
                    "source_ref": {"action": "run"},
                    "workspace": {
                        "workspace_id": "w-retry-transient",
                        "app_type": "flink",
                        "project_date": "2030-01-01",
                        "project_name": "",
                    },
                },
                "run_id": "r-transient",
                "thread_id": "worker-retry-transient",
            })

        self.assertEqual(envelope["status"], "succeeded")
        self.assertEqual(len(dev_calls), 1)
        self.assertEqual(len(verify_inputs), 2)
        self.assertIsInstance(verify_inputs[0], dict)
        self.assertNotIn("retry_hint", verify_inputs[0])
        self.assertIn("第 2 次执行", verify_inputs[1]["retry_hint"])
        self.assertIn("TimeoutError", verify_inputs[1]["retry_hint"])


if __name__ == "__main__":
    unittest.main()
