"""R-single 实验用的重复工具调用守卫。

与生产 worker 的 loop_detected 对应：连续同一 (tool, args) 调用会先被阻止，
阻止多次仍不换方案就终止本轮。避免 68 工具单 Agent 把预算耗在重复探索上。
"""
from __future__ import annotations

import json
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import ToolMessage
from langgraph.prebuilt.tool_node import ToolCallRequest

from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


def _call_get(call: Any, key: str, default: Any = None) -> Any:
    if isinstance(call, dict):
        return call.get(key, default)
    return getattr(call, key, default)


class ToolLoopGuard(AgentMiddleware):
    def __init__(self, agent: str, *, threshold: int = 3, max_blocks: int = 2):
        super().__init__()
        self.agent = agent
        self.threshold = threshold
        self.max_blocks = max_blocks
        self._last: tuple[str, int] | None = None
        self._blocks = 0

    async def awrap_tool_call(self, request: ToolCallRequest, handler):
        call = getattr(request, "tool_call", None) or {}
        name = str(_call_get(call, "name", "") or "")
        args = _call_get(call, "args", None)
        sig = name + ":" + json.dumps(
            args, sort_keys=True, ensure_ascii=False, default=str)
        count = self._last[1] + 1 if self._last and self._last[0] == sig else 1
        self._last = (sig, count)
        if count <= self.threshold:
            self._blocks = 0
            return await handler(request)

        self._blocks += 1
        logger.warning("重复工具调用已阻止 agent=%s tool=%s count=%d block=%d",
                       self.agent, name, count, self._blocks)
        if self._blocks > self.max_blocks:
            raise RuntimeError(
                f"loop_detected: 连续重复工具调用 {name}，已阻止 {self._blocks} 次")
        return ToolMessage(
            content=(
                f"[系统] 检测到连续 {count} 次相同的工具调用（{name}），本次已阻止。"
                "不要重复同一调用；请换一种做法（例如直接写代码、改代码或换工具）。"
            ),
            name=name or None,
            tool_call_id=str(_call_get(call, "id", "") or ""),
            status="error",
        )
