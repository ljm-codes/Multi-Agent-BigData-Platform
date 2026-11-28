import asyncio
import json
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal, List, TypedDict, NotRequired, Optional

from langchain.agents.middleware import ModelRequest, ModelResponse
from langchain.chat_models import init_chat_model
from langchain_core.messages import HumanMessage, SystemMessage, AIMessage, ToolCall, RemoveMessage, BaseMessage, \
    ToolMessage
from langgraph.cache.sqlite import SqliteCache
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.prebuilt import ToolNode
from langgraph.store.base import BaseStore
from langgraph.store.memory import InMemoryStore
from langgraph.store.postgres import AsyncPostgresStore
from langgraph.types import Command, Send, Checkpointer
from langgraph.constants import START, END
from langgraph.graph import StateGraph
from langgraph.runtime import Runtime
from pydantic import BaseModel, Field
from sqlalchemy import select, delete, and_

from SPO.operations_agent_state_model import (OperationsAndReconcileMainState,
                                              OperationsAndReconcileInputState,
                                              OperationsAndReconcileOutputState, ErrorInfo,
                                              OperationsAndReconcileContext)
from SPO.postgresql_model import CheckLog, app_lease
from Tools.operations_agent_tools import AGENT_NAME as OM_AGENT
from Tools.log_settings import LogSetting
from Tools.alarm_sender import send_feishu_text, send_warning_msg
from Tools.db import SessionLocal, AsyncSessionLocal
from Tools.registry import get_tools, get_priority_tools
from Tools.struct_analy import parse_route_message
from Tasks.work_registry import architecture_enabled
from load_config.config import config, ROOT_BASE_DIR_PATH, get_model_params
from middleware.compose import run_before_model, chain_model_call_wrappers, ComposedModelResult, run_after_model, \
    chain_tool_call_wrappers
from middleware.fail_tool_middleware import ToolFailMarkMiddleware, fail_situation

model_config = config.get("model")
_postgres_conf = (config.get('databases') or {}).get('postgres') or {}
_postgres_url = f"postgresql://{_postgres_conf.get('user')}:{_postgres_conf.get('password')}@{_postgres_conf.get('host')}:{_postgres_conf.get('port')}/{_postgres_conf.get('db')}?sslmode=disable"
_pg_enabled = bool(_postgres_conf.get('enabled', True)) if _postgres_conf else False

model = init_chat_model(
    model=model_config.get("name"),
    **get_model_params(),
)

operations_middleware = [ToolFailMarkMiddleware()]
model_chain = chain_model_call_wrappers(operations_middleware)

operations_tools = get_tools(OM_AGENT)

tool_categories = get_priority_tools(OM_AGENT)
tool_to_category = {
    name: cat for cat, names in tool_categories.items() for name in names
}
maximum_category = max(tool_categories.keys())
_tool_progress_savepoint: dict[str, int] = {}
logger = LogSetting.create(__name__)

with open(Path(__file__).parent / "prompt" / "operations_agent.md", "r", encoding="utf-8") as f:
    operations_rule_manual = f.read()

_operations_system_prompt = f"""
你现在是一个大数据运维助手，现在有一个 调度者（一个整理错误信息的助手） 给你提供对应的 大数据应用或者集群的错误信息。你需要根据这些错误信息，与你的能力，尽量做好运维的工作
下面是对应的运维工作手册：
{operations_rule_manual}
"""


class CodeErrorInfo(BaseModel):
    """辅助于 HandoverMsgModel 类"""
    pass


class HandoverMsgModel(BaseModel):
    """当出现代码错误时，或者需要调优代码时，需要填写的参数"""
    # 错误详细描述
    error_describe: str = Field(description="错误详细描述")
    # 建议
    suggest: str = Field(description="建议")
    # 交给开发 Agent 的修复清单：逐条写明哪个文件/类/方法出的问题、要改什么
    task_list: list[str] = Field(default_factory=list, description="修复清单，逐条写明问题位置与要改什么")


class SummaryMsgModel(TypedDict):
    """总结本次操作的结果"""
    # 已解决错误ID列表
    solve_error_ids: List[int]
    # 未解决错误ID列表
    unsolvable_error_ids: NotRequired[List[int]]
    # 应用ID
    app_id: NotRequired[str]
    # 未解决错误时 需要填写的简述
    unsolvable_description: NotRequired[str]


class SendMsgModel(TypedDict):
    """发送消息"""
    # 发送的目的地
    node: Literal["summary", "handover"]
    # 当为 summary 时，必须要填写的参数Model
    summary_info: NotRequired[SummaryMsgModel]
    # 当为 handover 时，必须要填写的参数Model
    handover_info: NotRequired[HandoverMsgModel]


class OperationsAndMaintenanceAgentOutModel(BaseModel):
    nodes: List[SendMsgModel] = Field(
        default_factory=list,
        description="本次要将所处理后的结果发送到指定结果处理节点"
                    "填入的是一个列表，说明一个列表运行有多个元素，每个元素表示一个节点，我们将会并发处理每个你所填入的元素。"
                    "每个元素的node表示要发送到的节点，当你填入了 summary 时，必须要填入 summary_info 参数，"
                    "其中，summary_info 参数中，solve_error_ids 是你已经解决了对应错误的ID列表，"
                    "unsolvable_error_ids 是可选的，是你无法解决的错误ID列表，"
                    "app_id 是可选的，当错误是非集群问题时，就需要填写这个参数，"
                    "unsolvable_description 是可选的，是对你无法解决的错误的简单描述；"
                    "当你填入 handover 时，必须要填入 handover_info 参数，"
                    "其中，handover_info 参数中，error_describe 是错误详细描述，"
                    "suggest 是建议，task_list 是交给开发 Agent 的修复清单"
                    "（逐条写明哪个文件/类/方法出的问题、要改什么）。"
    )


def input_handler(state: OperationsAndReconcileInputState) -> OperationsAndReconcileMainState:
    """
    将 输入状态 整改成 可以给大模型理解的文本
    """
    if state.get("is_cluster", False):
        # 若为集群问题：{错误ID} 来自 {check_type}，级别为 {error_type}，重复次数为 {repeat_count}，错误描述为 {error_describe}
        error_list = state.get("error_list", [])
        error_str = "\n".join(
            [
                f"错误ID: {error['id']} 来自 {error['check_type']}，级别为 {error['error_type']}，重复次数为 {error['repeat_count']}，"
                f"错误描述为 {error['error_describe']}"
                for error in error_list
            ]
        )

        nl_text = f"""
        大数据集群出现了问题，以下是问题详情：
        {error_str}
        """
        check_msg = HumanMessage(content=nl_text)
        return {
            "messages": [check_msg],
            "error_id_list": [error['id'] for error in error_list]
        }
    if not state.get("is_cluster", False):
        # 若为应用问题：{错误ID} 来自 {check_type}，级别为 {error_type}，重复次数为 {repeat_count}，错误描述为 {error_describe}
        error_list = state.get("error_list", [])
        error_str = "\n".join(
            [
                f"错误ID: {error['id']} 来自 {error['check_type']}，级别为 {error['error_type']}，重复次数为 {error['repeat_count']}，"
                f"错误描述为 {error['error_describe']}"
                for error in error_list
            ]
        )
        nl_text = f"""
        应用 {state.get("app_id", "")} 出现了问题，他的应用类型为 {state.get("app_type", "")}，以下是问题详情：
        {error_str}
        """

        check_msg = HumanMessage(content=nl_text)
        return {
            "messages": [check_msg],
            "error_id_list": [error['id'] for error in error_list]
        }

    return {
        "type": "error",
        "error_desc_text": "输入状态格式错误",
        "messages": []
    }


def filter_msg_handler_node(state: dict) -> Literal["chat_end", "chat"]:
    if state.get("type", "") or state.get("error_desc_text", ""):
        return "chat_end"
    return "chat"


def _parse_route_message(message: BaseMessage) -> OperationsAndMaintenanceAgentOutModel | None:
    """
    将 大模型输出的 AIMessage 解析为 OperationsAndMaintenanceAgentOutModel 类型
    若无法解析 则返回 None
    """
    return parse_route_message(message, OperationsAndMaintenanceAgentOutModel)


async def operations_chat(state: OperationsAndReconcileMainState, runtime: Runtime) -> List[Command]:
    """
    运维 Agent 主对话节点
    """
    # 处理中间件的 调用前 abefore_agent 方法
    pre_update = await run_before_model(operations_middleware, state, runtime)

    # 用于 方便处理 中间件的 wrap_model_call 方法
    request = ModelRequest(
        model=model,
        messages=[*state["messages"]],
        system_message=SystemMessage(content=_operations_system_prompt),
        tools=operations_tools,
        state=state,  # type: ignore[arg-type]
        runtime=runtime,
    )
    error_id_list = state.get("error_id_list", [])
    app_id = runtime.context.app_id

    # 底层内部
    async def execute_model(req: ModelRequest) -> ModelResponse:
        mags = ([req.system_message] if req.system_message else []) + req.messages
        tools = [OperationsAndMaintenanceAgentOutModel, *req.tools] if req.tools else None
        model_ = req.model.bind_tools(tools, tool_choice=req.tool_choice) if tools else req.model

        # 它直接返回的是 AIMessage
        response = await model_.ainvoke(mags)

        # 将 大模型输出的 AIMessage 进行解析
        route = _parse_route_message(response) if isinstance(response, BaseMessage) else None
        if route is None:
            if isinstance(response, AIMessage) and response.tool_calls:
                response = response.model_copy(
                    update={"additional_kwargs": {**response.additional_kwargs, 'stream_visible': False}})
                return ModelResponse(result=[response])
            # 无法解析 -> 告警
            fallback = AIMessage(
                content="",
                additional_kwargs={
                    "route": ErrorInfo(
                        type="error",
                        error_from="_parse_route_message",
                        error_info={
                            "error_id": error_id_list,
                            "app_id": app_id,
                            "description": "出现无法解析消息为 OperationsAndMaintenanceAgentOutModel 类型"
                        }
                    )
                }
            )
            return ModelResponse(result=[fallback])

        # 正常处理 结构化信息 将结构化信息存放于 additional_kwargs 中
        route_dict = route.model_dump()
        ai_msg = AIMessage(
            content="",
            additional_kwargs={
                "route": route_dict,
            }
        )

        return ModelResponse(result=[ai_msg])

    if model_chain is not None:
        # 底层构造 A -> B -> C -> ... -> execute_model 调用链
        result = await model_chain(request, execute_model)
    else:
        result = ComposedModelResult(model_response=await execute_model(request))

    commands: list[Command] = [Command(update={"messages": result.model_response.result, **pre_update})]
    commands.extend(result.commands)

    # 处理中间件的 调用后 after_agent 方法
    await run_after_model(operations_middleware, {**state, 'messages': result.model_response.result}, runtime)

    return commands


def forward_node(
        state: OperationsAndReconcileMainState
) -> Literal["tool_gateway", "summary", "handover"] | Send | List[Send]:
    last_ai_msg = None
    for msg in reversed(state['messages']):
        if isinstance(msg, AIMessage):
            last_ai_msg = msg
            break
    if not last_ai_msg:
        return Send("chat_end", {"type": "error", "error_desc_text": "forward_node节点异常"})

    route = last_ai_msg.additional_kwargs.get("route")
    # 工具调用
    if route is None:
        if last_ai_msg and last_ai_msg.tool_calls:
            return "tool_gateway"
        return Send("chat_end",
                    {"type": "error", "error_desc_text": "由 operations_chat 解析导致的 forward_node节点异常"})

    # 结束情况
    if route.get("type") == "error" and route.get("error_from") == "_parse_route_message":
        return Send("chat_end", {"type": "error", "error_desc_text": json.dumps(route, ensure_ascii=False)})
    nodes = route.get("nodes")  # 理应来说是 List[SendMsgModel]
    if not nodes:
        # 都没有，就是出现了解析异常
        return Send("chat_end", {"type": "error", "error_desc_text": "forward_node节点异常"})
    send_list = []
    vy_type_dict = {node.get("node", ""): node for node in nodes}  # 类型->节点信息 （自动去重，并保留最后一个）
    for node in list(vy_type_dict.values()):
        node_name = node.get("node", "")
        if not node_name:
            return Send("chat_end", {"type": "error", "error_desc_text": json.dumps(route, ensure_ascii=False)})
        if node_name == "summary":
            send_list.append(Send(
                "summary",
                node.get("summary_info", {}),
            ))
        if node_name == "handover":
            # app_type / app_file_path 模型不知道，由状态补上；app_name 从路径最后一段取
            send_list.append(Send(
                "handover",
                {
                    **(node.get("handover_info") or {}),
                    "app_type": state.get("app_type"),
                    "app_file_path": state.get("app_file_path"),
                },
            ))
    return send_list


def app_summary(state: SummaryMsgModel) -> dict | None:
    if not state:
        return {
            "type": "error",
            "error_desc_text": "app_solve节点异常"
        }
    solve_error_ids = state.get("solve_error_ids", [])
    unsolvable_error_ids = state.get("unsolvable_error_ids", [])
    app_id = state.get("app_id", "")
    unsolvable_desc = state.get("unsolvable_description", "")
    if unsolvable_error_ids:
        is_success, msg = send_warning_msg(error_id=unsolvable_error_ids, app_id=app_id, description=unsolvable_desc)
        if not is_success:
            return {
                "type": "error",
                "error_desc_text": msg
            }
    try:
        with SessionLocal() as session:
            stmt = select(CheckLog).where(
                and_(
                    CheckLog.id.in_(solve_error_ids),
                    CheckLog.app_id == app_id
                )
            )
            # 要用 scalars：execute(...).fetchall() 拿到的是 Row，不是 ORM 对象，
            # 给 Row 赋属性会 AttributeError: can't set attribute
            for check_log in session.scalars(stmt).all():
                check_log.is_solved = True
                check_log.status = "DONE"
                check_log.update_time = datetime.now(timezone.utc)
            session.commit()
        return None
    except Exception as e:
        return {
            "type": "error",
            "error_desc_text": f"修改数据库时出错 {type(e).__name__}: {e}"
        }


async def app_handover(state: dict, runtime: Runtime) -> dict:
    """把代码/调优问题转交开发：新架构建 work.task，旧架构搬源码并后台跑开发图。"""
    raw = dict(state or {})
    app_type = str(raw.get("app_type") or "").upper()
    app_file_path = str(raw.get("app_file_path") or "")

    if app_type not in {"SPARK", "FLINK"}:
        return {"type": "error",
                "error_desc_text": f"应用类型 {app_type or '未知'} 不支持转交开发（只支持 SPARK/FLINK）"}

    error_describe = str(raw.get("error_describe") or "")
    suggest = str(raw.get("suggest") or "")
    task_list = [str(item) for item in (raw.get("task_list") or [])]
    if not task_list:
        # 模型偶尔漏填：用错误描述+建议兜底，别让整条转交白跑
        task_list = [f"{error_describe}（建议：{suggest or '按错误描述修复'}）"]

    if architecture_enabled():
        # 新架构：ops 诊断结果直接建 work.task，DDA/DDA 由 work_supervisor 跑；
        # 不搬源码、不启动旧的 ops: 开发线程。
        from Tasks.work_checker import create_task_from_handover
        app_id = runtime.context.app_id
        app_name = Path(app_file_path).name if app_file_path else ""
        try:
            created = await create_task_from_handover(
                app_id=app_id, app_type=app_type, app_name=app_name,
                handover={"error_describe": error_describe,
                          "suggest": suggest, "task_list": task_list},
            )
        except Exception as exc:  # noqa: BLE001
            logger.error(f"创建开发任务失败: {type(exc).__name__}: {exc}")
            return {"type": "error",
                    "error_desc_text": f"创建开发任务失败：{type(exc).__name__}: {exc}"}
        if created is None:
            return {"type": "error",
                    "error_desc_text": "没有可转交的未分配 checker 行（可能已由其他流程建 task）"}
        task_id = str(created["task_id"])
        project_name = str(created.get("project_name") or "")
        await asyncio.to_thread(
            send_feishu_text,
            f"运维转交开发：应用 {app_id}（{app_name or '未知'}，{app_type}）\n"
            f"错误：{error_describe}\n任务：{task_id}",
        )
        return {
            "handover_task_id": task_id,
            "handover_app_name": app_name,
            "handover_project_name": project_name,
            "messages": [AIMessage(content=(
                f"已创建开发任务 {task_id}（项目 {project_name or '待定'}）。\n"
                f"错误描述：{error_describe or '无'}"
            ))],
        }

    # 旧架构：源码搬进 tmp_code -> 后台跑开发图
    if not app_file_path or not Path(app_file_path).is_dir():
        return {"type": "error",
                "error_desc_text": f"没有可用的源码目录（app_file_path={app_file_path!r}），无法转交开发"}

    # 延迟导入：Tasks.dev_handover -> agent.operations_agent_run -> 本模块，模块级导入会成环
    from Tasks.dev_handover import prepare_project, start_handover

    session_id = runtime.context.session_id
    app_id = runtime.context.app_id
    app_name = Path(app_file_path).name
    try:
        project_name, date = await asyncio.to_thread(prepare_project, app_file_path, app_type)
    except Exception as exc:  # noqa: BLE001
        logger.error(f"转交开发前搬移源码失败: {type(exc).__name__}: {exc}")
        return {"type": "error", "error_desc_text": f"搬移源码失败：{type(exc).__name__}: {exc}"}

    handover = {
        "app_id": app_id,
        "app_type": app_type.lower(),
        "app_name": app_name,
        "project_name": project_name,
        "date": date,
        "source_path": app_file_path,
        "session_id": session_id,
        "error_describe": error_describe,
        "suggest": suggest,
        "task_list": task_list,
    }
    try:
        thread_id = await start_handover(session_id=session_id, handover=handover)
    except Exception as exc:  # noqa: BLE001
        logger.error(f"启动开发 Agent 失败: {type(exc).__name__}: {exc}")
        return {"type": "error", "error_desc_text": f"启动开发 Agent 失败：{type(exc).__name__}: {exc}"}

    await asyncio.to_thread(
        send_feishu_text,
        f"运维转交开发：应用 {app_id}（{app_name}，{app_type}）\n"
        f"错误：{handover['error_describe']}\n开发会话：{thread_id}",
    )
    return {
        "handover_dev_thread_id": thread_id,
        "handover_app_name": app_name,
        "handover_project_name": project_name,
        "messages": [AIMessage(content=(
            f"已转交开发 Agent 修复（开发会话 {thread_id}，项目 {project_name}）。\n"
            f"错误描述：{handover['error_describe'] or '无'}"
        ))],
    }


def _annotate_and_sort(tool_calls: list[ToolCall]) -> list[dict]:
    """
    展开 tool_calls 并进行排序
    """
    annotated = [
        {**tc, "_category": tool_to_category.get(tc["name"], -1)}
        for tc in tool_calls
    ]

    def key(tc):
        cat = tc["_category"]
        if cat == -1:
            return float("inf")
        return cat

    return sorted(annotated, key=key, reverse=False)


def _skip_tool_msg_encapsulation(remaining: list[dict], permission: int) -> list[ToolMessage]:
    rejected_tool_calls = []
    for unfinished in remaining:
        rejected_tool_calls.append(
            ToolMessage(
                content=f"工具越级调用被拒，请先调用等级为{permission}的工具",
                name=unfinished.get("name", ""),
                tool_call_id=unfinished.get("id", ""),
                id=f"rejected-{str(uuid.uuid4())}"
            )
        )
    return rejected_tool_calls


def tool_gateway(state: OperationsAndReconcileMainState, runtime: Runtime) -> Command:
    """
    工具网关
    控制 Agent 工具调用的流程
    同一级别允许并行调用， 若不同级别则顺序串行调用
    """
    # 本来打算采用 ToolNode.ainvoke + for 来控制 串行 与 并行
    # 结论：行不通，因为 ToolNode.ainvoke实际返回的是一个list[Command | list[ToolMessage] | dict[str, list[ToolMessage]]]
    #      其中 Command 取决于 工具中间件是否会返回 Command 然而 工具网关 对处理 Command 不方便
    #      除非，手动实现 Langgraph 底层 对于 Command 的处理。
    #      但是即便 不传 Command 也需要解嵌套，复杂度可能为O(n^2)
    # 查阅的代码：
    #       - langgraph._internal._runnable.py 中的 RunnableCallable 类 中的 ainvoke 方法
    #           -> 通过查阅 ToolNode 发现实际只会走 ret = await self.afunc(*args, **kwargs)
    #       - langgraph.prebuilt.tool_node.py 中的 ToolNode 类 中的 _afunc 与 _combine_tool_outputs
    remaining = state.get("remaining_tool_calls") or []
    temp_ids = state.get("temp_ai_ids") or []

    # 初始化
    if not remaining and not temp_ids:
        last_ai_msg = None
        for msg in reversed(state['messages']):
            if isinstance(msg, AIMessage):
                last_ai_msg = msg
                break
        if not last_ai_msg.tool_calls:
            return Command(
                goto="chat"
            )
        remaining = _annotate_and_sort(last_ai_msg.tool_calls)

    # 轮询 调度节点 完毕 -> 无工具可再运行
    if not remaining:
        return Command(
            goto="chat",
            update={
                "messages": [RemoveMessage(id=i) for i in temp_ids],
                "temp_ai_ids": []
            }
        )

    # 调度 工具
    sid = runtime.context.session_id
    old_progress = _tool_progress_savepoint.get(sid, 0)
    next_cat = remaining[0]["_category"]
    if next_cat == -1 and old_progress != maximum_category:
        # 当获取到的工具等级为 -1（即最后执行）且之前所执行的进度不是最大等级时，说明为越级调用，直接拒绝
        rejected_tool_calls = _skip_tool_msg_encapsulation(remaining, maximum_category)
        return Command(
            goto="chat",
            update={
                "messages": [RemoveMessage(id=i) for i in temp_ids] + rejected_tool_calls,
                "temp_ai_ids": []
            }
        )
    elif next_cat - old_progress > 1:
        # 当现有工具等级与之前所执行的进度之差大于1时，说明为越级调用，直接拒绝
        rejected_tool_calls = _skip_tool_msg_encapsulation(remaining, old_progress + 1)
        return Command(
            goto="chat",
            update={
                "messages": [RemoveMessage(id=i) for i in temp_ids] + rejected_tool_calls,
                "temp_ai_ids": []
            }
        )
    # 当下一个状态大于之前的进度 才会更新进度点
    if next_cat > old_progress:
        _tool_progress_savepoint[sid] = next_cat
    calls_this_round = [tc for tc in remaining if tc["_category"] == next_cat]
    rest = [tc for tc in remaining if tc["_category"] != next_cat]
    # 编写拒绝调用的工具消息
    refuse_tool_calls = []
    clean_calls = []
    for tc in calls_this_round:
        # 当存在失败记录时，拒绝调用
        if fail_situation.get(tc.get("name"), 0) >= 2:
            refuse_tool_calls.append(
                ToolMessage(
                    content=f"工具{tc.get('name', '')}调用已经超过最大重试次数，已被拒绝",
                    name=tc.get("name", ""),
                    tool_call_id=tc.get("id", ""),
                    id=f"rejected-{str(uuid.uuid4())}"
                )
            )
            continue
        tc.pop("_category", None)
        clean_calls.append(tc)

    temp_ai = AIMessage(content="", tool_calls=clean_calls, id=f"temp-{str(uuid.uuid4())}")

    return Command(
        goto="tool",
        update={
            "messages": [temp_ai] + refuse_tool_calls,
            "remaining_tool_calls": rest,
            "temp_ai_ids": temp_ids + [temp_ai.id]
        }
    )


async def chat_end(
        state: OperationsAndReconcileMainState,
        runtime: Runtime
) -> OperationsAndReconcileOutputState:
    # 旧架构转交开发时不解锁：开发流程还没结束，运行记录/租约由 Tasks.dev_handover 收尾。
    # 新架构建了 work.task，checker 行/租约归任务管，ops 运行到这里可以解锁。
    handover_tid = state.get("handover_dev_thread_id")
    handover_task_id = state.get("handover_task_id")
    _tool_progress_savepoint.pop(runtime.context.session_id, None)
    if not handover_tid:
        try:
            async with AsyncSessionLocal() as session:
                stmt = delete(app_lease).where(
                    and_(
                        app_lease.c.app_id == runtime.context.app_id,
                        app_lease.c.session_id == runtime.context.session_id
                    )
                )
                await session.execute(stmt)
                # AsyncSession 的上下文管理不会自动 commit；不提交 = delete 回滚，锁永远不释放
                await session.commit()
        except Exception as e:
            logger.exception(f"在尝试解锁应用占用锁时出错 {type(e).__name__}: {e}")
            return OperationsAndReconcileOutputState(
                type="error",
                out_msg=f"解锁应用占用锁时出错 {type(e).__name__}: {e}"
            )

    if state.get("type", "") == "error":
        return OperationsAndReconcileOutputState(
            type="error",
            out_msg=state.get("error_desc_text", ""),
            handover_dev_thread_id=handover_tid or "",
            handover_task_id=handover_task_id or "",
        )
    return OperationsAndReconcileOutputState(
        type="info",
        out_msg=state.get("messages")[-1].content,
        handover_dev_thread_id=handover_tid or "",
        handover_task_id=handover_task_id or "",
    )


_builder = StateGraph(
    OperationsAndReconcileMainState,  # type: ignore
    context_schema=OperationsAndReconcileContext,
    input_schema=OperationsAndReconcileInputState,  # type: ignore
    output_schema=OperationsAndReconcileOutputState,  # type: ignore
)

_builder.add_node("input", input_handler)  # type: ignore[arg-type]
_builder.add_node("chat", operations_chat)  # type: ignore[arg-type]
_builder.add_node("summary", app_summary)  # type: ignore[arg-type]
_builder.add_node("handover", app_handover)  # type: ignore[arg-type]
_builder.add_node("tool_gateway", tool_gateway)  # type: ignore[arg-type]
_builder.add_node("tool", ToolNode(
    tools=operations_tools,
    awrap_tool_call=chain_tool_call_wrappers(operations_middleware)
))
_builder.add_node("chat_end", chat_end)  # type: ignore

_builder.add_edge(START, "input")
_builder.add_conditional_edges(
    "input",
    filter_msg_handler_node,
    ["chat_end", "chat"]
)

_builder.add_conditional_edges(
    "chat",
    forward_node,
    ["tool_gateway", "summary", "handover", "chat_end"]
)
# _builder.add_edge("tool_gateway", "tool")
_builder.add_edge("tool", "tool_gateway")

_builder.add_edge("summary", "chat_end")
_builder.add_edge("handover", "chat_end")
_builder.add_edge("chat_end", END)

operations_agent = None


async def create_ops_graph(
        graph_build: StateGraph,
        store: Optional[BaseStore] = None,
        check: Optional[Checkpointer] = None
):
    """
    当 store 与 check 均为None时，默认使用InMemoryStore和InMemorySaver
    """
    global operations_agent
    if store is None:
        store = InMemoryStore()
    if check is None:
        check = InMemorySaver()
    if hasattr(check, 'setup'):
        await check.setup()
    if hasattr(store, 'setup'):
        await store.setup()
    operations_agent = graph_build.compile(
        checkpointer=check,
        store=store,
        cache=SqliteCache(path=ROOT_BASE_DIR_PATH / 'cache/ops_agent_cache.db')
    )


@asynccontextmanager
async def ops_graph_scope():
    """
    和 main.py 的 _graph_scope 同款: 连接要活到 lifespan 结束

    不能像旧 get_ops_agent 那样在 async with 里建完就退出 ——
    退出时 saver/store 的连接会关闭, 编译出的图之后一用就失败。
    """
    global operations_agent
    try:
        if _pg_enabled:
            async with AsyncPostgresSaver.from_conn_string(_postgres_url) as check, \
                    AsyncPostgresStore.from_conn_string(_postgres_url) as store:
                await create_ops_graph(_builder, store=store, check=check)
                yield
        else:
            logger.warning("不建议未使用 PostgreSQL 时创建操作代理，因为这会导致数据丢失")
            await create_ops_graph(_builder)
            yield
    finally:
        # 连接已关, 不能再把这张图交出去
        operations_agent = None


def get_ops_agent():
    """取已编译的图; 未初始化时直接抛错, 不把 None 传下去"""
    if operations_agent is None:
        raise RuntimeError(
            "operations_agent 尚未初始化（应在 lifespan 的 ops_graph_scope 内启动）"
        )
    return operations_agent


if __name__ == "__main__":
    # graph_png = get_ops_agent.get_graph(xray=True).draw_mermaid_png()
    # # print(graph_png)
    # with open("graph.png", "wb") as f:
    #     f.write(graph_png)
    pass
