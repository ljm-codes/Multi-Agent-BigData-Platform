"""router 系统事件通道回归：事件消费后必须清空，不能顶掉后续人类消息。"""
import unittest

from langchain_core.messages import HumanMessage, RemoveMessage, SystemMessage

from agent.develop_main_agent import develop_msg_handler


class RouterSystemEventTest(unittest.TestCase):
    def test_system_event_is_consumed_once(self):
        out = develop_msg_handler({
            "input_msg": "",
            "system_event": "【系统事件】gate_id=g1; task_id=t1; q -> a",
        })
        self.assertIsInstance(out["messages"][0], SystemMessage)
        self.assertTrue(out["is_system_event"])
        self.assertEqual(out["system_event"], "")

    def test_human_turn_is_not_hijacked(self):
        out = develop_msg_handler({
            "input_msg": "A方案，刚刚看错了",
            "system_event": "",
        })
        self.assertIsInstance(out["messages"][0], HumanMessage)
        self.assertEqual(out["messages"][0].content, "A方案，刚刚看错了")
        self.assertFalse(out["is_system_event"])
        self.assertEqual(out["system_event"], "")

    def test_stale_gate_events_are_removed(self):
        old = SystemMessage(content="【系统事件】gate_id=g1; old", id="old-event")
        out = develop_msg_handler({
            "messages": [old],
            "input_msg": "A方案，刚刚看错了",
            "system_event": "",
        })
        self.assertIsInstance(out["messages"][0], RemoveMessage)
        self.assertEqual(out["messages"][0].id, "old-event")
        self.assertIsInstance(out["messages"][1], HumanMessage)


if __name__ == "__main__":
    unittest.main()
