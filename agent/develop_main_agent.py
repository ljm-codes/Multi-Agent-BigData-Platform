from datetime import datetime
from pathlib import Path
from typing import Any, cast, List, Literal
from uuid import uuid4

from langchain.agents.middleware import ModelRequest, ModelResponse
from langchain.chat_models import init_chat_model
from langchain_core.messages import HumanMessage, SystemMessage, BaseMessage, AIMessage, RemoveMessage
from langgraph.constants import START, END
from langgraph.graph import StateGraph
from langgraph.prebuilt import ToolNode
from langgraph.runtime import Runtime
from langgraph.types import Command, Send

from SPO.main_agent_state_model import DevelopAgentMainState, DevelopAgentOutputState, DevelopAgentInputState, \
    AgentDevelopInputState, WorkEndState, MainStateContext, \
    CodeVerifyAgentInputState, agent_label, content_text
from Tasks.work_registry import architecture_enabled
from Tools.log_settings import LogSetting
from Tools.main_agent_tools import AGENT_NAME as MA
from Tools.registry import get_tools
from Tools.work_tools import work_tools
from Tools.struct_analy import extract_text_content, repair_invalid_tool_calls
from Tools.usage_metrics import merge_raw_usage
import Tools.cluster_env_tools  # noqa: F401
from agent.code_verify_agent import verify_agent
from agent.data_analysis_agent import big_data_analysis_code_agent, preliminary_verify as preliminary_analysis_verify
from agent.data_develop_agent import big_data_develop_code_agent, preliminary_verify
from load_config.config import config, get_model_params
from middleware.compose import chain_model_call_wrappers, run_before_model, ComposedModelResult, run_after_model, \
    chain_tool_call_wrappers
from middleware.task_event_tail import TaskEventTailMiddleware
from middleware.tool_trace_middleware import ToolTraceMiddleware

model_config = config.get("model")
logger = LogSetting.create(__name__)

with open(Path(__file__).parent / "prompt" / "main_agent.md", "r", encoding="utf-8") as f:
    _dispatch_system_prompt = f.read()

_dispatch_model = init_chat_model(
    model=model_config.get("name"),
    max_tokens=16384,  # 框架默认不传，服务端按 8192 截断工具参数
    **get_model_params(),
)
legacy_agent_tools = get_tools(MA)
# flag 关闭时连 ToolNode 也不注册 work 工具：旧链路已退休，flag=false 只保留聊天/追问
main_agent_tools = ([*legacy_agent_tools, *work_tools]
                    if architecture_enabled() else legacy_agent_tools)

dispatch_middleware = [
    ToolTraceMiddleware("dis_chat"),
    TaskEventTailMiddleware(),
]
dispatch_model_chain = chain_model_call_wrappers(dispatch_middleware)


def _stale_system_events(messages: list[BaseMessage] | None) -> list[RemoveMessage]:
    """清掉上一轮遗留的 gate 系统事件，避免它们反复干扰 router。"""
    return [
        RemoveMessage(id=message.id)
        for message in messages or []
        if isinstance(message, SystemMessage)
        and str(message.content or "").startswith("【系统事件】")
        and getattr(message, "id", None)
    ]


def develop_msg_handler(state: DevelopAgentInputState) -> DevelopAgentMainState:
    # TODO: 目前仅仅只是将输入的消息添加到消息列表中，
    #    未来将会加上对应的注入风险检测 与 运维Agent 传入的消息进行处理
    system_event = str(state.get("system_event") or "").strip()
    stale_events = _stale_system_events(state.get("messages"))
    if system_event:
        # 系统事件（gate 已答复/仅查看）只作为尾部 SystemMessage 跑一轮 router；
        # 不产生人类消息、不重置项目 turn，也不允许派发新任务。
        # 事件必须消费掉：通道不清空的话，下一轮人类消息会被这条旧事件顶掉。
        return {
            "messages": [*stale_events, SystemMessage(content=system_event, id=str(uuid4()))],
            "is_background": False,
            "is_system_event": True,
            "system_event": "",
        }
    background = bool(state.get("is_background"))
    update = {
        # 显式给 id：项目登记表要用 HumanMessage.id 作为对话区间起点
        "messages": [*stale_events, HumanMessage(content=state["input_msg"], id=str(uuid4()))],
        # 普通消息显式写 False，避免上一轮后台回流留下的状态把这次误判成后台续跑
        "is_background": background,
        "is_system_event": False,
        # 防御：旧 checkpoint 里可能还留着上一轮的系统事件
        "system_event": "",
        # 旧项目字段保留给旧 checkpoint 收尾兼容；新通道不再写入
        "project_turn_start_id": "",
        "project_summary": "",
    }
    if background:
        if deep_task_id := state.get("deep_task_id"):
            update["deep_task_id"] = deep_task_id
        if source := state.get("source"):
            update["source"] = source
        if status := state.get("status"):
            update["status"] = status
    if state.get("is_ops"):
        update["is_ops"] = True
        if handover := state.get("ops_handover"):
            update["ops_handover"] = handover
    return update


def _llm_messages(messages: list[BaseMessage]) -> list[BaseMessage]:
    """过滤掉零正文的用量台账消息，避免污染调度模型的上下文。"""
    return [
        message for message in messages
        if not (isinstance(message, AIMessage) and (message.additional_kwargs or {}).get("usage_ledger"))
    ]


def _last_human_text(state: DevelopAgentMainState) -> str:
    for message in reversed(state.get("messages", [])):
        if isinstance(message, HumanMessage):
            return message.content if isinstance(message.content, str) else str(message.content)
    return ""


def _route_after_handler(state: DevelopAgentMainState, runtime: Runtime) -> str | Send:
    """普通消息进 dispatch；运维转交直进开发节点；后台回流直接进 CVA 子图"""
    handover = state.get("ops_handover")
    if state.get("is_ops") and handover:
        app_type = handover.get("app_type")
        if app_type not in ("spark", "flink"):
            return Send(
                "work_end",
                WorkEndState(
                    type="error",
                    desc=f"运维转交的应用类型不支持：{app_type!r}",
                    from_="handler",
                    thread_id=runtime.context.thread_id,
                ),
            )
        task_list = [str(item) for item in (handover.get("task_list") or [])]
        return Send(
            "data_develop" if app_type == "flink" else "data_analysis",
            AgentDevelopInputState(
                is_repair=True,  # 项目已搬进 tmp_code，不允许再初始化
                task_list=task_list,
                task_num=len(task_list),
                app_type=app_type,
                date=handover.get("date"),
                project_name=handover.get("project_name"),
                is_submit=True,  # 运维转交的修复完成后强制走提交（人工仍可拒绝）
                is_ops=True,
                ops_handover=handover,
            ),
        )

    if not state.get("is_background"):
        return "dis_chat"

    deep_task_id = state.get("deep_task_id")
    app_type = state.get("app_type")
    date = state.get("date")
    project_name = state.get("project_name")
    if not deep_task_id or not app_type or not date or not project_name:
        return Send(
            "work_end",
            WorkEndState(
                type="error",
                desc="后台续跑缺少任务上下文（deep_task_id/app_type/date/project_name）",
                from_="handler",
                thread_id=runtime.context.thread_id,
            ),
        )

    background_msg = _last_human_text(state)
    return Send(
        "code_verify",
        CodeVerifyAgentInputState(
            source=state.get("source") or "data_develop_agent",
            source_msg=background_msg,
            background_msg=background_msg,
            app_type=app_type,
            project_name=project_name,
            date=date,
            original_task_list=state.get("original_task_list") or [],
            deep_task_id=deep_task_id,
            status=state.get("status", "preliminary"),
            is_submit=state.get("is_submit", False),
        ),
    )


async def dispatch_chat(state: DevelopAgentMainState, runtime: Runtime) -> List[Command]:
    dis_update = await run_before_model(dispatch_middleware, state, runtime)

    alloc_error_msg_list: list[BaseMessage] = []
    if allocate_error_info := state.get("error_info"):
        score = allocate_error_info.get("from_")
        alloc_error_msg_list.append(AIMessage(
            content=f"分配错误：{allocate_error_info['desc']}",
            name=score,
        ))

    work_enabled = architecture_enabled()
    tools = main_agent_tools if work_enabled else legacy_agent_tools
    tail_messages: list[BaseMessage] = [
        *_llm_messages(state["messages"]), *alloc_error_msg_list
    ]
    dis_request = ModelRequest(
        model=_dispatch_model,
        messages=tail_messages,
        system_message=SystemMessage(content=_dispatch_system_prompt),
        tools=tools,
        state=state,  # type: ignore[arg-type]
        runtime=runtime,
    )

    async def dis_execute(dis_req: ModelRequest) -> ModelResponse:
        logger.debug("埋点：调度本轮可用工具：%s",
                     [getattr(tool, "name", str(tool)) for tool in (dis_req.tools or [])])
        mags: list[BaseMessage] = ([dis_req.system_message] if dis_req.system_message else []) + dis_req.messages
        # 父图是手写模型调用，没有 create_agent 的 middleware；中断/取消过的
        # tool_call 必须在这里补 ToolMessage，否则 DeepSeek 兼容接口会直接 400。
        from middleware.tool_call_guard import repair_missing_tool_messages
        repairs = repair_missing_tool_messages(mags)
        if repairs:
            logger.warning("调度模型调用前补齐 %d 条缺失 ToolMessage", len(repairs))
            mags.extend(repairs)

        # 不绑定结构化 schema；auto 允许模型用“无 tool_call”作为收尾信号
        bound_model = dis_req.model.bind_tools(
            dis_req.tools or [],
            tool_choice=dis_req.tool_choice or "auto",
        )

        # 结构化解析失败/工具信息超限会重试，所有真实发生的调用都要计入
        call_usages: list[dict[str, Any]] = []

        async def _ainvoke(messages: list[BaseMessage]) -> tuple[str, BaseMessage]:
            raw_msg = await bound_model.ainvoke(messages, config={"tags": ["agent:dis_chat"]})
            if isinstance(raw_msg, AIMessage) and getattr(raw_msg, "usage_metadata", None):
                call_usages.append(raw_msg.usage_metadata)
            logger.debug(
                f"缓存信息埋点：{raw_msg.usage_metadata if raw_msg and hasattr(raw_msg, 'usage_metadata') else ''}")
            logger.debug(f"缓存信息埋点：{raw_msg.response_metadata}")

            # 和 CVA 一样：模型偶尔把 true/false/null 写成 Python 字面量，LangChain 放进
            # invalid_tool_calls；先修复，不要直接结束整轮。
            if isinstance(raw_msg, AIMessage) and getattr(raw_msg, "invalid_tool_calls", None):
                repair_status, repaired = repair_invalid_tool_calls(raw_msg)
                if repair_status == "ok" and repaired:
                    raw_msg = repaired
                elif repair_status == "error" and repaired:
                    # 工具信息超限，允许重试一次
                    return "retry", repaired
            return "continue", raw_msg

        status, dis_res_raw = await _ainvoke(mags)
        if status == "retry":
            mags.append(dis_res_raw)
            status, dis_res_raw = await _ainvoke(mags)

        if isinstance(dis_res_raw, AIMessage) and dis_res_raw.tool_calls:
            return ModelResponse(result=[dis_res_raw])

        # 工具参数仍不合法：给模型一次改成文字或合法工具调用的机会
        if (isinstance(dis_res_raw, AIMessage)
                and getattr(dis_res_raw, "invalid_tool_calls", None)):
            mags.append(dis_res_raw)
            mags.append(HumanMessage(content=(
                "工具参数不合法，本轮没有执行任何工具。"
                "请重新调用合法工具，或直接用文字回答用户。")))
            status, dis_res_raw = await _ainvoke(mags)
            if isinstance(dis_res_raw, AIMessage) and dis_res_raw.tool_calls:
                return ModelResponse(result=[dis_res_raw])

        text = (extract_text_content(dis_res_raw).strip()
                if isinstance(dis_res_raw, BaseMessage) else "")
        if not text:
            text = "抱歉，本轮没有生成有效回复，请再试一次。"
        usage_metadata = merge_raw_usage(*call_usages) or getattr(dis_res_raw, "usage_metadata", None)
        response_metadata = getattr(dis_res_raw, "response_metadata", {}) or {}
        # 保留 raw id：work_end 会写一条同 id 的最终消息，v3 流据此去重
        return ModelResponse(result=[AIMessage(
            content=text,
            id=getattr(dis_res_raw, "id", None),
            usage_metadata=usage_metadata,
            response_metadata=response_metadata,
        )])

    if dispatch_model_chain is not None:
        dis_result = await dispatch_model_chain(dis_request, dis_execute)
    else:
        dis_result = ComposedModelResult(model_response=await dis_execute(dis_request))

    commands: list[Command] = [Command(update={
        "messages": dis_result.model_response.result,
        **dis_update,
    })]
    commands.extend(dis_result.commands)

    await run_after_model(dispatch_middleware, {**state, 'messages': dis_result.model_response.result}, runtime)

    return commands


def distribute_task_to_agent(state: DevelopAgentMainState, runtime: Runtime) -> Send | Literal["tool"]:
    last_ai_msg = None
    for msg in reversed(state["messages"]):
        if isinstance(msg, AIMessage):
            last_ai_msg = msg
            break

    if last_ai_msg is None:
        return Send(
            "work_end",
            WorkEndState(
                type="error",
                desc="无法解析结果返回的消息",
                from_="distribute_task_to_agent",
                thread_id=runtime.context.thread_id,
            )
        )
    if last_ai_msg.tool_calls:
        return "tool"

    error_info = last_ai_msg.additional_kwargs.get("error")
    if error_info:
        return Send(
            "work_end",
            WorkEndState(
                type="error",
                from_=error_info.get("from_"),
                desc=error_info.get("desc"),
                thread_id=runtime.context.thread_id,
                id=getattr(last_ai_msg, "id", None),
                usage_metadata=getattr(last_ai_msg, "usage_metadata", None),
                response_metadata=getattr(last_ai_msg, "response_metadata", None) or {},
            )
        )

    text = content_text(last_ai_msg.content).strip()
    if not text:
        text = "抱歉，本轮没有生成有效回复，请再试一次。"
    return Send(
        "work_end",
        WorkEndState(
            type="info",
            from_="dis_chat",
            desc=text,
            thread_id=runtime.context.thread_id,
            usage_metadata=getattr(last_ai_msg, "usage_metadata", None),
            response_metadata=getattr(last_ai_msg, "response_metadata", None) or {},
            id=getattr(last_ai_msg, "id", None),
        )
    )


def work_end(state: WorkEndState) -> dict[str, Any]:
    desc_msg = state.get("desc") or ""
    metadata_dict = {
        "type": state.get("type"),
        "from_": state.get("from_"),
        "thread_id": state.get("thread_id"),
    }
    if app_type := state.get("app_type"):
        metadata_dict["app_type"] = app_type
    if date := state.get("date"):
        metadata_dict["date"] = date
    if p_name := state.get("project_name"):
        metadata_dict["project_name"] = p_name
    # 验证子图回传的结构化报告；前端用它在最终消息里展示状态
    if verification := state.get("verification"):
        metadata_dict["verification"] = verification
    result = {
        "output_msg": desc_msg,
        "out_time": datetime.now(),
        "metadata": metadata_dict,
    }
    if desc_msg.strip():
        # 用户可见的最终回复写回父图 messages；output_schema 只影响 ainvoke 的返回值
        result["messages"] = [
            AIMessage(content=desc_msg, name=agent_label(state.get("from_")),
                      id=state.get("id") or None,
                      usage_metadata=state.get("usage_metadata"), response_metadata=state.get("response_metadata") or {}),
        ]
    return result


builder = StateGraph(
    cast("StateT", DevelopAgentMainState),
    context_schema=cast("ContextT", MainStateContext),
    input_schema=cast("InputT", DevelopAgentInputState),
    output_schema=cast("OutputT", DevelopAgentOutputState),
)

builder.add_node("handler", cast("StateNode", develop_msg_handler))
builder.add_node("dis_chat", cast("StateNode", dispatch_chat))
builder.add_node("tool", ToolNode(
    tools=main_agent_tools,
    awrap_tool_call=chain_tool_call_wrappers(dispatch_middleware)
))
builder.add_node("data_develop", cast("StateNode", big_data_develop_code_agent))
builder.add_node("data_analysis", cast("StateNode", big_data_analysis_code_agent))
# 直接挂编译好的 CVA 子图：子图里的 Command(graph=PARENT) / interrupt 才会生效
builder.add_node("code_verify", cast("StateNode", verify_agent))
builder.add_node("work_end", cast("StateNode", work_end))

builder.add_edge(START, "handler")
builder.add_conditional_edges(
    "handler",
    _route_after_handler,
    ["dis_chat", "code_verify", "work_end", "data_develop", "data_analysis"]
)
builder.add_conditional_edges(
    "dis_chat",
    distribute_task_to_agent,
    ["work_end", "tool"]
)
builder.add_edge("tool", "dis_chat")
builder.add_conditional_edges(
    "data_develop",
    preliminary_verify,
    ["dis_chat", "data_develop", "code_verify"]
)
builder.add_conditional_edges(
    "data_analysis",
    preliminary_analysis_verify,
    ["work_end", "data_analysis", "code_verify"]
)
builder.add_edge("work_end", END)
