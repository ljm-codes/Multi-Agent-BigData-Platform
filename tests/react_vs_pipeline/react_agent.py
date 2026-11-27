"""ReAct 单 Agent 实验。

与生产多智能体路径的区别只有两点：
1. 一个 create_agent 同时拿着 MA/DDA/DAA/CVA 的工具（排除 OM 运维工具）；
2. 系统提示词把 DDA/DAA/CVA 的职责合并到一个上下文里（可改业务代码）。

不碰 supervisor / work_tasks / 生产图；跑完只产出项目和 transcript。
"""
from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, NotRequired

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from langchain.agents import AgentState, create_agent
from langchain.agents.middleware import AgentMiddleware
from langchain.chat_models import init_chat_model
from langchain_core.callbacks import AsyncCallbackHandler
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_mcp_adapters.client import MultiServerMCPClient
from langgraph.checkpoint.memory import MemorySaver
from langgraph.types import Command

from SPO.main_agent_state_model import MainStateContext, content_text
from Tools.registry import get_tools
from load_config.config import config, get_model_params
from middleware.code_verify_agent_middleware import PerceptionBackground
from middleware.cva_tool_gate import CvaToolGateMiddleware
from middleware.resource_guard import ProjectResourceGuard
from middleware.resource_seed import ResourceSeedMiddleware
from middleware.tool_call_guard import ToolCallHistoryGuard
from middleware.tool_error_guard import ToolErrorMiddleware
from middleware.tool_trace_middleware import ToolTraceMiddleware

HERE = Path(__file__).resolve().parent
SYSTEM_PROMPT = (HERE / "combined_system_prompt.md").read_text(encoding="utf-8")

_MCP_CLIENT: Any = None


class ReactExperimentState(AgentState):
    """DDA/DAA/CVA 工具会读/写的 state 超集。"""

    # DDA / DAA
    project_name: str
    project_id: NotRequired[str]
    is_repair: NotRequired[bool]
    repair_num: NotRequired[int]
    app_type: NotRequired[str]
    date: NotRequired[str]
    task_id: NotRequired[str]
    run_id: NotRequired[str]
    attempt_no: NotRequired[int]
    is_submit: NotRequired[bool]
    is_ops: NotRequired[bool]
    status: NotRequired[str]
    original_task_list: NotRequired[list[str]]
    human_suggestion: NotRequired[str]
    error_msg: NotRequired[str]
    project_check: NotRequired[dict[str, Any]]
    task_list: NotRequired[list[str]]
    task_num: NotRequired[int]

    # CVA / run_shallow / run_deep
    shallow_commands: NotRequired[list[Any]]
    shallow_timeout: NotRequired[float]
    shallow_result: NotRequired[Any]
    shallow_metrics: NotRequired[Any]
    deep_commands: NotRequired[list[Any]]
    deep_timeout: NotRequired[float]
    deep_result: NotRequired[Any]
    deep_metrics: NotRequired[Any]
    deep_retry_num: NotRequired[int]
    deep_test_signature: NotRequired[str]
    mermaid_retry_num: NotRequired[int]
    verification: NotRequired[dict[str, Any]]
    fail_num: NotRequired[int]
    code_summary: NotRequired[dict[str, Any]]
    pending_deep_call: NotRequired[dict[str, Any]]
    pending_deep_tool_call_id: NotRequired[str]
    remaining_tool_calls: NotRequired[list[dict[str, Any]]]
    temp_ai_ids: NotRequired[list[str]]
    processed_action_tool_ids: NotRequired[list[str]]
    verify_end_msg: NotRequired[str]
    submit_desc: NotRequired[str]
    id: NotRequired[str | None]
    usage_metadata: NotRequired[dict[str, Any]]
    response_metadata: NotRequired[dict[str, Any]]
    is_worker: NotRequired[bool]
    project_title: NotRequired[str]
    project_desc: NotRequired[str]
    project_summary: NotRequired[str]
    project_turn_start_id: NotRequired[str]
    worker_repair: NotRequired[bool]
    desc: NotRequired[str]
    from_: NotRequired[str]
    type: NotRequired[str]
    source: NotRequired[str]
    source_msg: NotRequired[str]
    deep_task_id: NotRequired[str]
    background_msg: NotRequired[str]
    is_consult: NotRequired[bool]
    consult_question: NotRequired[str]
    thread_id: NotRequired[str]
    is_background: NotRequired[bool]
    is_system_event: NotRequired[bool]
    output_msg: NotRequired[str]
    metadata: NotRequired[dict[str, Any]]


class UsageMonitor(AsyncCallbackHandler):
    """只打点、不设上限、不中断；用于观察累计 token。"""

    def __init__(self) -> None:
        super().__init__()
        self.calls = 0
        self.input_tokens = 0
        self.output_tokens = 0

    async def on_llm_end(self, response, **kwargs) -> None:
        try:
            usage = None
            generations = getattr(response, "generations", None) or []
            if generations and generations[0]:
                message = getattr(generations[0][0], "message", None)
                usage = getattr(message, "usage_metadata", None)
            if not isinstance(usage, dict):
                llm_output = getattr(response, "llm_output", None) or {}
                usage = llm_output.get("token_usage") or llm_output.get("usage") or {}
            self.input_tokens += int(
                usage.get("input_tokens") or usage.get("prompt_tokens") or 0)
            self.output_tokens += int(
                usage.get("output_tokens") or usage.get("completion_tokens") or 0)
            self.calls += 1
            print(
                f"[usage] calls={self.calls} input={self.input_tokens} "
                f"output={self.output_tokens}",
                flush=True,
            )
        except Exception:
            pass


class CvaUpdateGateway(AgentMiddleware):
    """把 CVA 工具的 `{"update": ..., "content": ...}` 还原成 Command。

    生产 CVA 图有一个工具网关负责把 state 更新写回；create_agent 没有，
    这里补上，否则 run_shallow/run_deep 的 status/结果会丢。
    """

    async def awrap_tool_call(self, request, handler):
        result = await handler(request)
        if not isinstance(result, ToolMessage) or not isinstance(result.content, str):
            return result
        try:
            payload = json.loads(result.content)
        except Exception:
            return result
        if not (isinstance(payload, dict) and "update" in payload and "content" in payload):
            return result

        update = payload.get("update")
        if not isinstance(update, dict):
            update = {}
        update = dict(update)
        raw_messages = update.pop("messages", None)
        if raw_messages is None:
            messages = []
        elif isinstance(raw_messages, (list, tuple)):
            messages = list(raw_messages)
        else:
            messages = [raw_messages]
        messages.append(ToolMessage(
            content=str(payload.get("content") or ""),
            tool_call_id=result.tool_call_id,
            name=result.name,
        ))
        allowed = set(ReactExperimentState.__annotations__)
        filtered = {k: v for k, v in update.items() if k in allowed}
        return Command(update={**filtered, "messages": messages})


def _patch_deepseek_reasoning() -> None:
    """Thinking 模式下把 reasoning_content 回传给 API；与 tests/verify_ds_think_model.py 一致。"""
    try:
        from langchain_deepseek import ChatDeepSeek
    except Exception:
        return
    if getattr(ChatDeepSeek, "_reasoning_content_patched", False):
        return
    original = ChatDeepSeek._get_request_payload

    def patched(self, input_, *, stop=None, **kwargs):
        payload = original(self, input_, stop=stop, **kwargs)
        try:
            messages = self._convert_input(input_).to_messages()
        except Exception:
            return payload
        payload_messages = payload.get("messages", [])
        id_to_payload = {}
        for item in payload_messages:
            mid = item.get("id") or item.get("tool_call_id")
            if mid:
                id_to_payload[mid] = item
        for index, message in enumerate(messages):
            if not isinstance(message, AIMessage):
                continue
            reasoning = (getattr(message, "additional_kwargs", {}) or {}).get("reasoning_content")
            if not reasoning:
                continue
            target = id_to_payload.get(message.id) if message.id else None
            if target is None and index < len(payload_messages):
                target = payload_messages[index]
            if target is not None and target.get("role") == "assistant":
                target["reasoning_content"] = reasoning
        return payload

    ChatDeepSeek._get_request_payload = patched
    ChatDeepSeek._reasoning_content_patched = True


def _registry_tools() -> list[Any]:
    """MA/DDA/DAA/CVA 注册表全量；同一对象去重，重名不同工具加 agent 前缀。"""
    # 导入即注册；不要 import tools 之外的 agent 图，避免 VM 依赖
    import Tools.main_agent_tools  # noqa: F401
    import Tools.cluster_env_tools  # noqa: F401
    import agent.work_worker_graph  # noqa: F401  # 导入 DDA/DAA/CVA 并注册

    groups = (
        ("ma", get_tools("MA")),
        ("dda", get_tools("DDA")),
        ("daa", get_tools("DAA")),
        ("cva", get_tools("CVA")),
    )
    seen_ids: set[int] = set()
    used_names: dict[str, int] = {}
    tools: list[Any] = []
    for group, items in groups:
        for tool in items:
            key = id(tool)
            if key in seen_ids:
                continue
            seen_ids.add(key)
            name = str(getattr(tool, "name", "") or "")
            if name in used_names and used_names[name] != key:
                new_name = f"{group}_{name}"
                tool = tool.model_copy(update={"name": new_name})
                name = new_name
            used_names[name] = key
            tools.append(tool)
    return tools


async def _load_mcp_tools() -> list[Any]:
    global _MCP_CLIENT
    maven = ((config.get("mcp") or {}).get("maven") or {})
    servers = maven.get("mcpServers") or {}
    if not servers:
        return []
    connections = {
        name: {**cfg, "transport": "stdio"}
        for name, cfg in servers.items()
    }
    _MCP_CLIENT = MultiServerMCPClient(connections)
    return await _MCP_CLIENT.get_tools()


def _merge_mcp_tools(tools: list[Any], mcp_tools: list[Any]) -> list[Any]:
    names = {str(getattr(t, "name", "") or "") for t in tools}
    out = list(tools)
    for tool in mcp_tools:
        name = str(getattr(tool, "name", "") or "")
        if name in names:
            name = f"mcp_{name}"
            tool = tool.model_copy(update={"name": name})
        names.add(name)
        out.append(tool)
    return out


def build_model(*, thinking: bool = True):
    _patch_deepseek_reasoning()
    model_config = config.get("model") or {}
    params = get_model_params(
        thinking={"type": "enabled" if thinking else "disabled"}
    )
    # 与 DDA/CVA 生产模型一致：服务端默认按 8192 截工具参数，必须显式放大
    return init_chat_model(
        model=model_config.get("name"),
        max_tokens=16384,
        **params,
    )


async def build_agent(
        *,
        thinking: bool = True,
        use_mcp: bool = True,
        checkpointer: Any = None,
        seed_resources_from: str | Path | None = None,
):
    tools = _registry_tools()
    if use_mcp:
        try:
            tools = _merge_mcp_tools(tools, await _load_mcp_tools())
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] Maven MCP 工具加载失败，按无 MCP 继续：{exc}")

    from tests.react_vs_pipeline.loop_guard import ToolLoopGuard

    middleware: list[Any] = [ToolLoopGuard("react_experiment")]
    middleware.append(PerceptionBackground())
    if seed_resources_from:
        middleware.append(ResourceSeedMiddleware(seed_resources_from))
    middleware.extend([
        CvaToolGateMiddleware(),         # 单 Agent 的 CVA 阶段闸门（shallow -> deep）
        ToolErrorMiddleware(),           # 工具异常转 ToolMessage，避免整轮崩
        CvaUpdateGateway(),              # 单 Agent 适配：还原 CVA 工具的 state 更新
        ToolTraceMiddleware("react_experiment"),
        ProjectResourceGuard("react_experiment"),
        ToolCallHistoryGuard("react_experiment"),
    ])

    agent = create_agent(
        model=build_model(thinking=thinking),
        tools=tools,
        middleware=middleware,
        system_prompt=SYSTEM_PROMPT,
        context_schema=MainStateContext,
        state_schema=ReactExperimentState,
        checkpointer=checkpointer or MemorySaver(),
    )
    return agent, tools


def initial_state(
        task_text: str,
        *,
        project_name: str = "",
        project_id: str = "",
        date: str = "",
        task_id: str = "",
        run_id: str = "",
        is_repair: bool = False,
) -> dict[str, Any]:
    return {
        "messages": [HumanMessage(content=task_text)],
        "project_name": project_name,
        "project_id": project_id,
        "is_repair": is_repair,
        "repair_num": 0,
        "app_type": "flink",
        "date": date,
        "status": "preliminary",
        "original_task_list": [task_text],
        "task_id": task_id,
        "run_id": run_id,
        "attempt_no": 1,
        "is_submit": False,
        "is_ops": False,
        "source": "react_experiment",
        "source_msg": task_text[:1000],
    }


def usage_of_messages(messages: list[Any]) -> dict[str, int]:
    total = {"input_tokens": 0, "output_tokens": 0, "total_tokens": 0}
    for message in messages or []:
        usage = getattr(message, "usage_metadata", None)
        if not isinstance(usage, dict):
            continue
        for key in total:
            total[key] += int(usage.get(key) or 0)
    return total


def tool_stats(messages: list[Any]) -> dict[str, int]:
    calls = failed = 0
    for message in messages or []:
        if isinstance(message, AIMessage):
            calls += len(getattr(message, "tool_calls", None) or [])
        if isinstance(message, ToolMessage) and getattr(message, "status", None) == "error":
            failed += 1
    return {"tool_calls": calls, "failed_tool_messages": failed}


def serialize_messages(messages: list[Any], *, max_tool_chars: int = 20000) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for message in messages or []:
        item: dict[str, Any] = {
            "type": type(message).__name__,
            "name": getattr(message, "name", None),
            "id": getattr(message, "id", None),
            "content": content_text(getattr(message, "content", "")),
        }
        if isinstance(message, ToolMessage):
            item["tool_call_id"] = message.tool_call_id
            item["status"] = getattr(message, "status", None)
            if len(item["content"]) > max_tool_chars:
                item["content"] = item["content"][:max_tool_chars] + "…[truncated]"
        if isinstance(message, AIMessage):
            item["tool_calls"] = list(getattr(message, "tool_calls", None) or [])
            item["usage"] = getattr(message, "usage_metadata", None)
        out.append(item)
    return out


def last_ai_text(messages: list[Any]) -> str:
    for message in reversed(messages or []):
        if isinstance(message, AIMessage):
            text = content_text(message.content).strip()
            if text:
                return text
    return ""


def interrupt_value(payload: Any) -> Any:
    """从 create_agent 的 __interrupt__ 里取第一个 value。"""
    items = payload if isinstance(payload, (list, tuple)) else [payload]
    if not items:
        return None
    first = items[0]
    if isinstance(first, dict):
        return first.get("value", first)
    return getattr(first, "value", first)


def auto_answer(payload: Any) -> Any:
    """无人值守策略：追问按任务要求处理；CVA gate 一律允许；其它继续。"""
    if isinstance(payload, dict):
        if isinstance(payload.get("info_inquiry"), list):
            from tests.react_vs_pipeline.answers import info_replies
            return info_replies(payload)
        if payload.get("gate_kind") or payload.get("kind") or "msg" in payload or "message" in payload:
            return {"pass": True, "msg": "", "force_terminate": False}
    return "继续"
