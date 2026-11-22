"""Spark analysis worker 化的离线回归：预检、id 透传、只读 consult。"""
import asyncio
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from langchain.agents.middleware import ModelResponse
from langchain_core.messages import AIMessage, HumanMessage

from SPO.main_agent_state_model import MainStateContext
from agent import data_analysis_agent as daa
from middleware.tool_call_guard import ToolCallHistoryGuard


class AnalysisCheckTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.app = Path(self.tmp.name) / "app"
        (self.app / "src" / "main" / "python").mkdir(parents=True)

    def tearDown(self):
        self.tmp.cleanup()

    def test_missing_code(self):
        check = daa.check_analysis_project(
            self.app, project_name="p", is_submit=False)
        self.assertTrue(check["errors"])

    def test_syntax_error(self):
        (self.app / "src" / "main" / "python" / "bad.py").write_text(
            "def broken(:\n", encoding="utf-8")
        check = daa.check_analysis_project(
            self.app, project_name="p", is_submit=False)
        self.assertTrue(any("bad.py" in item for item in check["errors"]))

    def test_clean_non_submit(self):
        (self.app / "src" / "main" / "python" / "ok.py").write_text(
            "print('ok')\n", encoding="utf-8")
        check = daa.check_analysis_project(
            self.app, project_name="p", is_submit=False)
        self.assertFalse(check["errors"])
        self.assertFalse(check["registration_error"])

    def test_submit_requires_registration(self):
        (self.app / "src" / "main" / "python" / "ok.py").write_text(
            "print('ok')\n", encoding="utf-8")
        check = daa.check_analysis_project(
            self.app, project_name=f"missing-{uuid.uuid4()}", is_submit=True)
        self.assertTrue(check["registration_error"])


class ToolCallGuardTest(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_tool_call_is_repaired_before_next_model_call(self):
        message = AIMessage(
            content="",
            invalid_tool_calls=[{
                "name": "verify_analysis_app_code",
                "args": "{'file_path': 'src/main/python/x.py'}",
                "id": "call-invalid-1",
                "type": "invalid_tool_call",
            }],
        )

        async def handler(_request):
            return ModelResponse(result=[message])

        request = SimpleNamespace(
            runtime=SimpleNamespace(
                context=SimpleNamespace(thread_id="guard-test")))
        response = await ToolCallHistoryGuard("data_analysis").awrap_model_call(
            request, handler)
        repaired = response.result[0]
        self.assertFalse(repaired.invalid_tool_calls)
        self.assertEqual(repaired.tool_calls[0]["name"],
                         "verify_analysis_app_code")
        self.assertEqual(repaired.tool_calls[0]["id"], "call-invalid-1")


class AnalysisWorkerTest(unittest.IsolatedAsyncioTestCase):
    async def asyncTearDown(self):
        daa.set_analysis_checkpointer(None)

    async def test_worker_ids_propagate_to_verify(self):
        class FakeAgent:
            async def aget_state(self, config):
                return SimpleNamespace(values={"messages": []})

            async def ainvoke(self, inputs, config=None, context=None):
                return {
                    "messages": [AIMessage(content="analysis done")],
                    "project_name": "p",
                }

        daa.set_analysis_checkpointer(object())
        runtime = SimpleNamespace(context=MainStateContext(
            thread_id="t", user_id="1", app_type="spark", date="2030-01-01"))
        with patch.object(daa, "_build_analysis_agent",
                          return_value=FakeAgent()), \
                patch.object(daa, "_has_python_code", return_value=True):
            result = await daa.big_data_analysis_code_agent({
                "task_list": ["analyze"],
                "task_num": 1,
                "app_type": "spark",
                "date": "2030-01-01",
                "project_name": "p",
                "is_repair": False,
                "is_submit": False,
                "task_id": "task-1",
                "run_id": "run-1",
                "attempt_no": 2,
            }, runtime)
        self.assertEqual(result["source_msg"], "analysis done")
        self.assertEqual(result["task_id"], "task-1")
        self.assertEqual(result["run_id"], "run-1")
        self.assertEqual(result["attempt_no"], 2)
        self.assertTrue(result["is_worker"])
        self.assertEqual(result["status"], "preliminary")

    async def test_consult_is_read_only(self):
        class FakeAgent:
            async def aget_state(self, config):
                return SimpleNamespace(values={
                    "messages": [HumanMessage(content="original task")]})

        class FakeModel:
            async def ainvoke(self, messages, config=None):
                return AIMessage(content="consult answer")

        daa.set_analysis_checkpointer(object())
        with patch.object(daa, "_build_analysis_agent",
                          return_value=FakeAgent()), \
                patch.object(daa, "data_analysis_model", FakeModel()):
            answer = await daa.ask_analysis_consult(
                task_id="task-1", run_id="run-1",
                question="why?",
                context=MainStateContext(
                    thread_id="t", user_id="1",
                    app_type="spark", date="2030-01-01"),
            )
        self.assertEqual(answer, "consult answer")


if __name__ == "__main__":
    unittest.main()
