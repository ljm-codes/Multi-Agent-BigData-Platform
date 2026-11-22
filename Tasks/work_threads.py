"""worker 各 Agent 的 thread id；同一 run 下每个 Agent 各自持久化。"""
from __future__ import annotations


def _base(task_id: str, run_id: str) -> str:
    return f"task:{task_id}:run:{run_id}"


def worker_thread_id(task_id: str, run_id: str) -> str:
    return _base(task_id, run_id)


def dev_thread_id(task_id: str, run_id: str) -> str:
    return f"{_base(task_id, run_id)}:dev"


def verify_thread_id(task_id: str, run_id: str) -> str:
    return f"{_base(task_id, run_id)}:verify"


def analysis_thread_id(task_id: str, run_id: str) -> str:
    return f"{_base(task_id, run_id)}:analysis"


def summary_thread_id(task_id: str, run_id: str) -> str:
    return f"{_base(task_id, run_id)}:summary"
