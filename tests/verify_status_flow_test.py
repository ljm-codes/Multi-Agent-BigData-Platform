"""worker 收尾判定：只看流程是否走完，用例通过率不决定任务成败。"""
import unittest

from agent.work_worker_graph import _verify_status


class VerifyStatusFlowTest(unittest.TestCase):
    def _state(self, **overrides):
        state = {
            "action": "run",
            "app_type": "flink",
            "dev_ok": True,
            "verification": {"status": "completed", "passed": False},
        }
        state.update(overrides)
        return state

    def test_completed_with_failed_cases_is_success(self):
        self.assertEqual(_verify_status(self._state()), "succeeded")

    def test_completed_with_passed_cases_is_success(self):
        self.assertEqual(
            _verify_status(self._state(verification={"status": "completed", "passed": True})),
            "succeeded",
        )

    def test_running_needs_human(self):
        self.assertEqual(
            _verify_status(self._state(verification={"status": "running"})),
            "needs_human",
        )

    def test_verify_process_failed_is_failed(self):
        self.assertEqual(
            _verify_status(self._state(verification={"status": "timeout"})),
            "failed",
        )

    def test_dev_not_done_is_failed(self):
        self.assertEqual(_verify_status(self._state(dev_ok=False)), "failed")


if __name__ == "__main__":
    unittest.main()
