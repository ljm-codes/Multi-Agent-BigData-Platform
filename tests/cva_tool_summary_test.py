"""CVA 工具摘要回归：state update 生效，模型只看到 content 摘要。"""
import json
import unittest

from langchain_core.messages import RemoveMessage, ToolMessage

from agent.code_verify_agent import _cva_action_updates
from Tools.code_verify_agent_tools import _outcome_text


class CvaToolSummaryTest(unittest.TestCase):
    def _state(self, content: str) -> dict:
        envelope = json.dumps({
            "update": {
                "shallow_result": {
                    "status": "completed",
                    "result": [
                        {"name": "a", "status": "passed"},
                        {"name": "b", "status": "failed", "message": "boom"},
                    ],
                },
                "status": "shallow",
            },
            "content": content,
            "parent": False,
        }, ensure_ascii=False)
        return {
            "messages": [ToolMessage(
                content=envelope, name="run_shallow",
                tool_call_id="call-1", id="old-1")],
            "processed_action_tool_ids": [],
        }

    def test_summary_replaces_tool_message(self):
        summary = "状态：completed；共 2，通过 1，失败 1\n✗ b：boom"
        update = _cva_action_updates(self._state(summary))
        self.assertEqual(update["status"], "shallow")
        self.assertEqual(update["shallow_result"]["result"][1]["name"], "b")
        self.assertEqual(update["processed_action_tool_ids"], ["call-1"])
        messages = update["messages"]
        self.assertIsInstance(messages[0], RemoveMessage)
        self.assertEqual(messages[0].id, "old-1")
        self.assertIsInstance(messages[1], ToolMessage)
        self.assertEqual(messages[1].content, summary)
        self.assertEqual(messages[1].tool_call_id, "call-1")
        self.assertEqual(messages[1].name, "run_shallow")

    def test_outcome_text_keeps_failures_only(self):
        text = _outcome_text({"status": "completed", "result": [
            {"name": "ok1", "status": "passed", "time": "0.1", "returncode": 0,
             "report": "TEST-x.xml", "test_file": "mvn ..."},
            {"name": "bad", "status": "failed", "message": "expected 1 but was 0",
             "time": "0.2", "returncode": 1, "report": "TEST-y.xml"},
        ]})
        self.assertIn("共 2，通过 1，失败 1", text)
        self.assertIn("✗ bad：expected 1 but was 0", text)
        self.assertNotIn("0.2", text)
        self.assertNotIn("returncode", text)
        self.assertNotIn("TEST-", text)


if __name__ == "__main__":
    unittest.main()
