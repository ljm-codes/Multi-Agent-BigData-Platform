"""模型调用前的工具调用历史守卫。

OpenAI 兼容接口要求：AIMessage 里的每个 tool_call 后面必须有对应
tool_call_id 的 ToolMessage。工具被取消/异常/没有进入 ToolNode 时，
消息历史会少一条，下一次模型调用就会 400：
"insufficient tool messages following tool_calls message"。

这里在每次模型调用前补齐缺失的 ToolMessage（内容标为 error），
并把缺失的 tool_call_id/工具名记录下来，避免整轮任务直接失败。
"""
from __future__ import annotations

from typing import Any

from langchain.agents.middleware import AgentMiddleware, ModelResponse
from langchain_core.messages import AIMessage, ToolMessage

from Tools.log_settings import LogSetting
from Tools.struct_analy import repair_invalid_tool_calls

logger = LogSetting.create(__name__)


def _call_id(call: Any) -> str:
    if isinstance(call, dict):
        return str(call.get("id") or "")
    return str(getattr(call, "id", "") or "")


def _call_name(call: Any) -> str:
    if isinstance(call, dict):
        return str(call.get("name") or "")
    return str(getattr(call, "name", "") or "")


def missing_tool_calls(messages: list[Any]) -> list[tuple[str, str]]:
    """返回 (tool_call_id, tool_name) 中没有任何 ToolMessage 回应的那些。"""
    answered: set[str] = set()
    for message in messages or []:
        if isinstance(message, ToolMessage):
            tool_call_id = str(getattr(message, "tool_call_id", "") or "")
            if tool_call_id:
                answered.add(tool_call_id)

    missing: list[tuple[str, str]] = []
    seen: set[str] = set()
    for message in messages or []:
        if not isinstance(message, AIMessage):
            continue
        for call in (getattr(message, "tool_calls", None) or []):
            tool_call_id = _call_id(call)
            if tool_call_id and tool_call_id not in answered and tool_call_id not in seen:
                seen.add(tool_call_id)
                missing.append((tool_call_id, _call_name(call)))
    return missing


def repair_missing_tool_messages(messages: list[Any]) -> list[ToolMessage]:
    """为缺失的 tool_call 补一条 error ToolMessage。"""
    return [
        ToolMessage(
            content=(f"工具 {name or '(unknown)'}（tool_call_id={tool_call_id}）"
                     f"没有返回 ToolMessage（可能被取消或异常）；这是系统补的错误结果，"
                     f"请重新调用该工具。"),
            tool_call_id=tool_call_id,
            status="error",
        )
        for tool_call_id, name in missing_tool_calls(messages)
    ]


def _record_missing(agent: str, thread_id: str, missing: list[tuple[str, str]]) -> None:
    logger.warning(
        "工具调用历史缺 ToolMessage agent=%s thread=%s missing=%s",
        agent, thread_id, missing,
    )


class ToolCallHistoryGuard(AgentMiddleware):
    """create_agent 中间件：abefore_model 时补齐缺失的 ToolMessage。"""

    def __init__(self, agent: str):
        super().__init__()
        self.agent = agent

    def _repair(self, state: Any, runtime: Any):
        messages = (state or {}).get("messages") or []
        repairs = repair_missing_tool_messages(messages)
        if not repairs:
            return None
        ctx = getattr(runtime, "context", None)
        thread_id = (
            str(ctx.get("thread_id") or "")
            if isinstance(ctx, dict)
            else str(getattr(ctx, "thread_id", "") or "")
        )
        _record_missing(self.agent, thread_id, missing_tool_calls(messages))
        return {"messages": repairs}

    def before_model(self, state: Any, runtime: Any):
        return self._repair(state, runtime)

    async def abefore_model(self, state: Any, runtime: Any):
        return self._repair(state, runtime)

    async def awrap_model_call(self, request, handler):
        """模型返回的 invalid_tool_calls 也在这里修：LangChain 不会执行它们，
        但下一轮仍会把 assistant.tool_calls 发给模型，导致 DeepSeek 400。
        """
        response = await handler(request)
        if not isinstance(response, ModelResponse):
            return response
        messages = list(response.result or [])
        changed = False
        for index, message in enumerate(messages):
            if not isinstance(message, AIMessage):
                continue
            invalid = getattr(message, "invalid_tool_calls", None) or []
            if not invalid:
                continue
            logger.warning(
                "模型返回 invalid_tool_calls agent=%s count=%d names=%s",
                self.agent, len(invalid),
                [call.get("name") for call in invalid if isinstance(call, dict)],
            )
            status, repaired = repair_invalid_tool_calls(message)
            if status == "ok" and repaired is not None:
                messages[index] = repaired
            else:
                content = message.content
                if not isinstance(content, str):
                    content = str(content or "")
                messages[index] = message.model_copy(update={
                    "invalid_tool_calls": [],
                    "content": content + (
                        "\n[系统] 上一次工具调用参数格式错误，未执行；请重新调用该工具。"),
                })
            changed = True
        if not changed:
            return response
        return ModelResponse(
            result=messages,
            structured_response=getattr(response, "structured_response", None),
        )
