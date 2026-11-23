"""worker 节点级重试基础设施。

LangGraph 的 RetryPolicy 只在节点内暴露 `runtime.execution_info.node_attempt`，
不会把上一轮异常传给下一次尝试；这里用 `retry_on` 回调把异常类型/消息写进
ContextVar，节点在下一次尝试时读出来拼重试提示词。
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from contextvars import ContextVar
from typing import AsyncIterator, Callable

from langgraph.errors import GraphBubbleUp, NodeCancelledError
from langgraph.types import RetryPolicy

# RetryPolicy.max_attempts 是“总执行次数”（含首次），文档要求 2~3 次。
NODE_MAX_ATTEMPTS = 3

_TRANSIENT_STATUS = {408, 409, 425, 429}
_TRANSIENT_NAMES = {
    "APITimeoutError",
    "APIConnectionError",
    "RateLimitError",
    "InternalServerError",
    "ServiceUnavailableError",
    "ConnectTimeout",
    "ReadTimeout",
    "ConnectError",
    "RemoteDisconnected",
    "ConnectionResetError",
    "TTransportException",
}


class WorkerStageError(Exception):
    """节点异常按阶段带回 supervisor；未包装的异常仍按旧路径处理。"""

    def __init__(self, stage: str, cause: Exception):
        self.stage = stage
        self.cause = cause
        self.cause_type = type(cause).__name__
        self.transient = is_transient_error(cause)
        super().__init__(f"{stage}: {self.cause_type}: {cause}")


def is_transient_error(exc: Exception) -> bool:
    """只重试网络抖动/超时/限流；400/401/403/404/422 等参数类错误不重试。"""
    if isinstance(exc, WorkerStageError):
        exc = exc.cause
    if isinstance(exc, (GraphBubbleUp, NodeCancelledError, asyncio.CancelledError)):
        return False

    status = getattr(exc, "status_code", None)
    if status is None:
        status = getattr(getattr(exc, "response", None), "status_code", None)
    if isinstance(status, int):
        return status in _TRANSIENT_STATUS or 500 <= status < 600

    try:
        import openai

        if isinstance(exc, (
                openai.APIConnectionError, openai.APITimeoutError,
                openai.RateLimitError, openai.InternalServerError,
        )):
            return True
    except ImportError:
        pass

    try:
        import httpx

        if isinstance(exc, (httpx.TimeoutException, httpx.TransportError)):
            return True
    except ImportError:
        pass

    try:
        from thrift.transport.TTransport import TTransportException

        if isinstance(exc, TTransportException):
            return True
    except ImportError:
        pass

    if isinstance(exc, (ConnectionError, TimeoutError, asyncio.TimeoutError)):
        return True
    return type(exc).__name__ in _TRANSIENT_NAMES


_RETRY_ERRORS: ContextVar[dict[str, dict[str, str]] | None] = ContextVar(
    "worker_retry_errors", default=None)


def retry_on_transient(node_name: str) -> Callable[[Exception], bool]:
    """生成 RetryPolicy.retry_on；顺带把上一轮异常留给下一次节点尝试。"""

    def _retry(exc: Exception) -> bool:
        if not is_transient_error(exc):
            return False
        cause = exc.cause if isinstance(exc, WorkerStageError) else exc
        errors = dict(_RETRY_ERRORS.get() or {})
        errors[node_name] = {
            "type": type(cause).__name__,
            "message": str(cause)[:500],
        }
        _RETRY_ERRORS.set(errors)
        return True

    return _retry


def pop_retry_error(node_name: str) -> dict[str, str] | None:
    """读取并删除该节点的异常记录；attempt=1 时也用它清掉陈旧值。"""
    errors = _RETRY_ERRORS.get()
    if not errors or node_name not in errors:
        return None
    current = dict(errors)
    item = current.pop(node_name)
    _RETRY_ERRORS.set(current or None)
    return item


def node_attempt(runtime: object) -> int:
    info = getattr(runtime, "execution_info", None)
    return int(getattr(info, "node_attempt", 1) or 1)


_HINTS = {
    "dev": ("不要重新初始化项目；先调用 list_project_files 查看已有文件和主类，"
            "沿用现有包结构；禁止新建并行架构或第二个 main 类。"),
    "analysis": "基于现有 Python 文件结构继续修改，不要重写整套分析脚本。",
    "verify": "不要重写测试文件；先用 get_project_list 核对现有文件，再继续验证。",
    "summary": "直接基于现有报告重新汇总，不要重新验证。",
}


def build_retry_hint(node_name: str, attempt: int) -> str:
    """节点级自动重试时，把上一轮异常和操作要求拼进下一次的输入。"""
    error = pop_retry_error(node_name)
    if attempt <= 1 or not error:
        return ""
    guidance = _HINTS.get(node_name, "先检查现有项目状态，避免重复上一次的失败操作。")
    return (f"这是本节点第 {attempt} 次执行（自动重试）。"
            f"上一轮异常：{error['type']}: {error['message']}\n{guidance}")


@asynccontextmanager
async def stage_errors(stage: str) -> AsyncIterator[None]:
    """把节点内异常包成带 stage 的异常；中断/取消原样透传。"""
    try:
        yield
    except (GraphBubbleUp, NodeCancelledError):
        raise
    except WorkerStageError:
        raise
    except Exception as exc:  # noqa: BLE001
        raise WorkerStageError(stage, exc) from exc


def _policy(stage: str) -> RetryPolicy:
    return RetryPolicy(
        initial_interval=1.0,
        backoff_factor=2.0,
        max_interval=30.0,
        max_attempts=NODE_MAX_ATTEMPTS,
        jitter=True,
        retry_on=retry_on_transient(stage),
    )


DEV_RETRY_POLICY = _policy("dev")
ANALYSIS_RETRY_POLICY = _policy("analysis")
VERIFY_RETRY_POLICY = _policy("verify")
