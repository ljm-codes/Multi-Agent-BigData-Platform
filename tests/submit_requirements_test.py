"""submit_task 把本轮用户原话附加进 goal 的回归。"""
import unittest
from types import SimpleNamespace

from langchain_core.messages import AIMessage, HumanMessage, ToolMessage

from Tools.work_tools import _user_requirements


class UserRequirementsTest(unittest.TestCase):
    def test_only_messages_after_last_submit(self):
        runtime = SimpleNamespace(state={"messages": [
            HumanMessage(content="旧任务需求"),
            ToolMessage(content="{}", name="submit_task", tool_call_id="x"),
            HumanMessage(content="新任务需求 A"),
            AIMessage(content="ok"),
            HumanMessage(content="新任务需求 B"),
        ]})
        self.assertEqual(
            _user_requirements(runtime),
            ["新任务需求 A", "新任务需求 B"],
        )

    def test_dedup_and_skip_empty(self):
        runtime = SimpleNamespace(state={"messages": [
            HumanMessage(content="需求"),
            HumanMessage(content="需求"),
            HumanMessage(content="   "),
        ]})
        self.assertEqual(_user_requirements(runtime), ["需求"])


if __name__ == "__main__":
    unittest.main()
