"""工具执行异常兜底：把普通异常转成 ToolMessage，避免整轮 Agent 直接崩。

不吞 interrupt/取消等 LangGraph 控制流异常。
"""
from __future__ import annotations

from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langchain_core.messages import ToolMessage
from langgraph.errors import GraphBubbleUp
from langgraph.prebuilt.tool_node import ToolCallRequest

from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


def _call_get(call: Any, key: str, default: Any = None) -> Any:
    if isinstance(call, dict):
        return call.get(key, default)
    return getattr(call, key, default)


class ToolErrorMiddleware(AgentMiddleware):
    async def awrap_tool_call(self, request: ToolCallRequest, handler):
        try:
            return await handler(request)
        except GraphBubbleUp:
            # interrupt / graph control flow 必须继续向上抛
            raise
        except Exception as exc:  # noqa: BLE001
            call = getattr(request, "tool_call", None) or {}
            name = str(_call_get(call, "name", "") or "")
            tool_call_id = str(_call_get(call, "id", "") or "")
            logger.warning("工具执行异常已转为 ToolMessage：tool=%s %s: %s",
                           name, type(exc).__name__, exc)
            return ToolMessage(
                content=(
                    f"工具 {name or '(unknown)'} 执行失败：{type(exc).__name__}: {exc}。"
                    "如果是文件被 IDE/杀毒软件占用，请稍后重试；"
                    "修改文件也可以改用 write_big_data_app_code 整体重写。"
                ),
                name=name or None,
                tool_call_id=tool_call_id,
                status="error",
            )
