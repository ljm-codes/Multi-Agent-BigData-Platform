"""单 Agent 的 CVA 工具闸门。

生产 CVA 的 `_verify_tool_gateway` 是图节点；单 Agent 没有这个节点，
这里只保留对验证结论最关键的两条：

1. run_deep 必须在 run_shallow 之后（status=shallow / deep 重试）；
2. 第一次 deep 需要人工确认——单 Agent 没有真人，默认自动通过并打点。

run_deep 的 state 更新仍由 CvaUpdateGateway 统一回写。
"""
from __future__ import annotations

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


class CvaToolGateMiddleware(AgentMiddleware):
    def __init__(self, *, auto_approve_deep: bool = True):
        super().__init__()
        self.auto_approve_deep = auto_approve_deep

    async def awrap_tool_call(self, request: ToolCallRequest, handler):
        call = getattr(request, "tool_call", None) or {}
        name = str(_call_get(call, "name", "") or "")
        if name != "run_deep":
            return await handler(request)

        state = getattr(request, "state", None) or {}
        status = str(state.get("status") or "preliminary")
        tool_call_id = str(_call_get(call, "id", "") or "")

        if status not in ("shallow", "deep"):
            content = (
                f"深层验证必须在浅层完成之后进行；当前状态：{status}。"
                "请先写测试并调用 run_shallow，浅层有结果后再调用 run_deep。"
            )
            logger.warning("CVA 闸门拒绝 run_deep：status=%s", status)
            return ToolMessage(
                content=content, name="run_deep", tool_call_id=tool_call_id,
            )

        if status == "deep":
            logger.info("CVA 闸门允许 deep 重试（单 Agent 简化版）")
        elif self.auto_approve_deep:
            # 生产 CVA 会先转 ver_manual；单 Agent 没有真人，记一条打点后放行
            logger.info("CVA 闸门自动通过首次 run_deep（单 Agent 无人值守）")
            print("[cva-gate] run_deep auto-approved", flush=True)

        return await handler(request)
