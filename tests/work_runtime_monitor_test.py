"""提交后运行时监控的纯函数回归。"""
import unittest

from Tasks.work_runtime_monitor import _runtime, parse_app_id


class RuntimeMonitorTest(unittest.TestCase):
    def test_parse_app_id(self):
        self.assertEqual(
            parse_app_id({"msg": "Submitted application application_1795829002943_0005"}),
            "application_1795829002943_0005",
        )
        self.assertEqual(parse_app_id({"msg": "no app here"}), "")

    def test_runtime_shape(self):
        app = {"id": "application_1_2", "state": "RUNNING",
               "finalStatus": "UNDEFINED", "diagnostics": "ok"}
        out = _runtime(app, "running")
        self.assertEqual(out["app_id"], "application_1_2")
        self.assertEqual(out["state"], "RUNNING")
        self.assertEqual(out["outcome"], "running")
        self.assertIn("checked_at", out)


if __name__ == "__main__":
    unittest.main()
