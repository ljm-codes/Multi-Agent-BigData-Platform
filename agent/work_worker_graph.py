"""worker 私有图：start → dev → verify（CVA 节点平铺）→ summary。

- 独立 thread：task:<task_id>:run:<run_id>；和 router 不共享图/checkpoint。
- verify 复用 CVA 的节点（`install_verify_nodes`），不把 CVA 再包成子图。
- summary 只产 md；work.report / task.status 由 supervisor 代码落库。
- CVA 的 interrupt 原样保留：worker 图暂停，supervisor 开 gate；resume 由 supervisor 调本图。
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, NotRequired, cast

from langchain_core.messages import AIMessage
from langgraph.graph import END, START, StateGraph
from langgraph.runtime import Runtime
from langgraph.types import Command, interrupt

from SPO.main_agent_state_model import (
    CodeVerifyAgentMainState, MainStateContext, content_text,
)
from Tasks.work_threads import verify_thread_id
from agent import code_verify_agent
from agent.data_develop_agent import (
    big_data_develop_code_agent, set_dev_checkpointer,
)
from agent.work_summary_agent import (
    compile_summary_agent, summarize_worker_result, summary_thread_id,
)
from Tasks.work_submit_action import submit_existing_project
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


class WorkWorkerState(CodeVerifyAgentMainState):
    """worker 图状态：CVA 字段 + dev/summary/信封字段。"""

    payload: NotRequired[dict[str, Any]]
    task: NotRequired[dict[str, Any]]
    run_id: NotRequired[str]
    action: NotRequired[str]
    submit_ok: NotRequired[bool]
    submit_report: NotRequired[str]
    submit_result: NotRequired[dict[str, Any] | None]
    dev_report: NotRequired[str]
    dev_ok: NotRequired[bool]
    verify_report: NotRequired[str]
    # CVA 子图输出必须在这里有 channel，否则会被 LangGraph 丢掉
    desc: NotRequired[str]
    verification: NotRequired[dict[str, Any]]
    summary_md: NotRequired[str]
    summary_headline: NotRequired[str]
    summary_thread_id: NotRequired[str]
    summary_covers_verify: NotRequired[bool]
    worker_status: NotRequired[str]
    worker_error: NotRequired[dict[str, Any] | None]
    worker_reports: NotRequired[list[dict[str, Any]]]
    worker_usage: NotRequired[dict[str, Any]]
    # child（dev/verify/analysis）中断 → 父图 child_interrupt 节点 → 再 resume 回 child
    worker_child_target: NotRequired[str]
    worker_child_pending: NotRequired[bool]
    worker_child_payload: NotRequired[Any]
    worker_child_answer: NotRequired[Any]
    worker_child_resuming: NotRequired[bool]


def _last_ai_text(messages: list[Any]) -> str:
    for message in reversed(messages or []):
        if isinstance(message, AIMessage):
            text = content_text(message.content).strip()
            if text:
                return text
    return ""


def _first_interrupt(result: dict[str, Any]) -> Any:
    raw = result.get("__interrupt__") or []
    items = raw if isinstance(raw, (list, tuple)) else [raw]
    if not items:
        return None
    first = items[0]
    if isinstance(first, dict):
        return first.get("value", first)
    return getattr(first, "value", first)


def _pending_child(target: str, result: dict[str, Any]) -> dict[str, Any]:
    return {
        "worker_child_target": target,
        "worker_child_pending": True,
        "worker_child_payload": _first_interrupt(result),
        "worker_child_resuming": False,
    }


def _clear_child() -> dict[str, Any]:
    return {
        "worker_child_pending": False,
        "worker_child_resuming": False,
        "worker_child_answer": None,
        "worker_child_payload": None,
    }


def _is_resuming(state: WorkWorkerState, target: str) -> bool:
    return bool(state.get("worker_child_resuming")
                and state.get("worker_child_target") == target)


def start_node(state: WorkWorkerState) -> dict[str, Any]:
    payload = state.get("payload") or {}
    task = payload.get("task") or state.get("task") or {}
    workspace = task.get("workspace") or {}
    action = str((task.get("source_ref") or {}).get("action") or "run")
    if action not in ("run", "verify", "submit"):
        action = "run"
    app_type = workspace.get("app_type") or "flink"
    date = workspace.get("project_date") or datetime.now().strftime("%Y-%m-%d")
    task_list = [task.get("goal") or task.get("title") or "完成用户任务"]
    if action == "verify":
        task_list = ["仅验证现有项目；不要修改代码，不要提交。"]
    elif action == "submit":
        task_list = ["提交现有已通过验证的项目；不要修改代码。"]
    if action == "run" and task.get("acceptance"):
        task_list.append(f"验收标准：{task['acceptance']}")
    if action == "run" and task.get("constraints"):
        task_list.append(f"约束：{task['constraints']}")
    failure_brief = str(payload.get("failure_brief") or "").strip()
    if failure_brief and action == "run":
        task_list.append(f"上次失败简报（不要重复）：\n{failure_brief}")
    return {
        "task": task,
        "task_id": str(task.get("task_id") or ""),
        "run_id": str(payload.get("run_id") or ""),
        "attempt_no": int(task.get("attempt") or 1),
        "action": action,
        "is_worker": True,
        "app_type": app_type,
        "date": date,
        "project_name": workspace.get("project_name") or "",
        "project_id": workspace.get("workspace_id") or "",
        "original_task_list": task_list,
        "source": "worker",
        "source_msg": task_list[0],
        "status": "preliminary",
        "is_submit": action == "run" and bool(
            payload.get("is_submit")
            or (task.get("source_ref") or {}).get("is_submit")
            or task.get("is_submit")),
        "is_repair": bool(workspace.get("project_name") and workspace.get("project_date")),
        "dev_ok": False,
        "dev_report": "",
        "verify_report": "",
        "summary_md": "",
        "summary_headline": "",
        "worker_status": "failed",
        "worker_error": None,
        "worker_reports": [],
        "submit_ok": False,
        "submit_report": "",
        "submit_result": None,
    }


async def dev_node(state: WorkWorkerState, runtime: Runtime) -> dict[str, Any]:
    if state.get("app_type") == "spark":
        # Phase 1 先接 Flink dev；Spark analysis 走同一 supervisor，节点在 Phase 4.3 接
        return {
            "dev_ok": False,
            "dev_report": "Spark analysis pipeline 尚未接入（Phase 4.3）",
            "worker_error": {"reason": "analysis_not_implemented"},
        }
    task_list = state.get("original_task_list") or []
    dev_input = {
        "is_repair": bool(state.get("is_repair", False)),
        "task_list": task_list,
        "task_num": len(task_list),
        "app_type": state.get("app_type") or "flink",
        "date": state.get("date"),
        "project_name": state.get("project_name") or None,
        "project_id": state.get("project_id"),
        "is_submit": bool(state.get("is_submit", False)),
        "task_id": state.get("task_id"),
        "run_id": state.get("run_id"),
        "attempt_no": state.get("attempt_no"),
    }
    if state.get("human_suggestion"):
        dev_input["human_suggestion"] = state["human_suggestion"]
    if state.get("repair_num"):
        dev_input["repair_num"] = state["repair_num"]

    resuming = _is_resuming(state, "dev")
    result = await big_data_develop_code_agent(
        dev_input, runtime,
        resume=resuming,
        resume_answer=state.get("worker_child_answer"),
    )
    if isinstance(result, dict) and result.get("__interrupt__"):
        return _pending_child("dev", result)
    if not isinstance(result, dict):
        return {
            "dev_ok": False,
            "dev_report": f"开发 Agent 返回了非字典结果：{type(result).__name__}",
            "worker_error": {"reason": "invalid_dev_result"},
            **_clear_child(),
        }
    if result.get("goto_") and result.get("from_"):
        desc = str(result.get("desc") or "开发失败")
        return {
            "dev_ok": False,
            "dev_report": desc,
            "worker_error": {"reason": desc},
            **_clear_child(),
        }

    messages = result.get("messages") or []
    dev_report = str(result.get("source_msg") or _last_ai_text(messages) or "")
    # 不把 dev 的 messages 带进 CVA：verify 从干净的消息列表开始
    return {
        "dev_ok": True,
        "dev_report": dev_report,
        "worker_error": None,
        "source": result.get("source") or "data_develop_agent",
        "source_msg": dev_report,
        "project_name": result.get("project_name") or state.get("project_name") or "",
        "date": result.get("date") or state.get("date"),
        "original_task_list": result.get("original_task_list") or task_list,
        "project_id": result.get("project_id") or state.get("project_id"),
        "is_repair": result.get("is_repair", state.get("is_repair", False)),
        "is_submit": result.get("is_submit", state.get("is_submit", False)),
        "status": result.get("status") or "preliminary",
        "worker_repair": False,
        **_clear_child(),
    }


def route_after_start(state: WorkWorkerState) -> str:
    action = state.get("action") or "run"
    if action in ("verify", "submit"):
        if not state.get("project_name") or not state.get("date"):
            return "code_finish"
        return action
    return "dev"


async def verify_node(state: WorkWorkerState, runtime: Runtime) -> dict[str, Any]:
    agent = code_verify_agent.work_verify_agent
    if agent is None:
        return {
            "verification": {"passed": False, "status": "failed"},
            "desc": "worker verify graph 未编译",
            "worker_error": {"reason": "verify_graph_not_compiled"},
            **_clear_child(),
        }
    task_id = str(state.get("task_id") or "")
    run_id = str(state.get("run_id") or "")
    resuming = _is_resuming(state, "verify")
    verify_input = {
        "source": state.get("source") or "data_develop_agent",
        "source_msg": (state.get("dev_report")
                       or state.get("source_msg")
                       or state.get("desc") or ""),
        "app_type": state.get("app_type") or "flink",
        "project_name": state.get("project_name") or "",
        "date": state.get("date"),
        "original_task_list": state.get("original_task_list") or [],
        "is_repair": bool(state.get("is_repair", False)),
        "is_submit": bool(state.get("is_submit", False)),
        "is_ops": bool(state.get("is_ops", False)),
        "is_worker": True,
        "status": state.get("status") or "preliminary",
        "project_id": state.get("project_id"),
        "task_id": task_id,
        "run_id": run_id,
        "attempt_no": state.get("attempt_no"),
    }
    if state.get("repair_num"):
        verify_input["repair_num"] = state.get("repair_num")
    if state.get("deep_task_id"):
        verify_input["deep_task_id"] = state.get("deep_task_id")
    if state.get("background_msg"):
        verify_input["background_msg"] = state.get("background_msg")
    inputs: Any = (Command(resume=state.get("worker_child_answer"))
                   if resuming else verify_input)
    result = await agent.ainvoke(
        inputs,
        config={
            "configurable": {
                "thread_id": verify_thread_id(task_id, run_id),
            },
            "tags": ["agent:code_verify_worker"],
        },
        context=runtime.context,
    )
    if isinstance(result, dict) and result.get("__interrupt__"):
        return _pending_child("verify", result)
    if not isinstance(result, dict):
        return {
            "verification": {"passed": False, "status": "failed"},
            "desc": f"验证 Agent 返回了非字典结果：{type(result).__name__}",
            "worker_error": {"reason": "invalid_verify_result"},
            **_clear_child(),
        }
    return {**result, **_clear_child()}


def route_after_dev(state: WorkWorkerState) -> str:
    if state.get("worker_child_pending"):
        return "child_interrupt"
    return "verify" if state.get("dev_ok") else "summary"


def route_after_verify(state: WorkWorkerState) -> str:
    if state.get("worker_child_pending"):
        return "child_interrupt"
    if state.get("action") == "verify":
        return "code_finish"
    return "dev" if state.get("worker_repair") else "summary"


def child_interrupt_node(state: WorkWorkerState) -> dict[str, Any]:
    payload = state.get("worker_child_payload")
    answer = interrupt(payload if payload is not None else {"reason": "child_interrupt"})
    return {
        "worker_child_answer": answer,
        "worker_child_pending": False,
        "worker_child_resuming": True,
    }


def route_after_child_interrupt(state: WorkWorkerState) -> str:
    target = str(state.get("worker_child_target") or "")
    return target if target in ("dev", "verify") else "summary"


async def submit_node(state: WorkWorkerState) -> dict[str, Any]:
    task = state.get("task") or {}
    workspace = task.get("workspace") or {}
    result = await submit_existing_project(
        task, workspace, str(state.get("run_id") or ""),
        int(state.get("attempt_no") or 1),
    )
    message = str((result or {}).get("msg") or "")
    forbidden = "集群被明令禁止启用" in message
    ok = (isinstance(result, dict)
          and result.get("type") != "error"
          and not forbidden)
    report = (f"# 提交结果\n\n"
              f"- 结果：{'成功' if ok else '失败'}\n"
              f"- 信息：{message or '（无）'}")
    return {
        "submit_ok": ok,
        "submit_result": result if isinstance(result, dict) else {"msg": message},
        "submit_report": report,
        "worker_error": None if ok else {"reason": message or "submit_failed"},
    }


def code_finish(state: WorkWorkerState) -> dict[str, Any]:
    action = state.get("action") or "run"
    if not state.get("project_name") or not state.get("date"):
        return {
            "worker_status": "failed",
            "worker_reports": [],
            "worker_error": {"reason": "project_not_initialized"},
        }
    if action == "submit":
        ok = bool(state.get("submit_ok"))
        return {
            "worker_status": "succeeded" if ok else "failed",
            "worker_reports": [{"kind": "summary",
                                "content_md": state.get("submit_report") or ""}],
            "worker_error": state.get("worker_error"),
        }
    if action == "verify":
        status = _verify_status(state)
        text = str(state.get("verify_report") or state.get("desc") or
                   _last_ai_text(state.get("messages") or []))
        reports = ([{"kind": "verify", "content_md": text}] if text else [])
        return {
            "worker_status": status,
            "worker_reports": reports,
            "worker_error": (None if status in ("succeeded", "needs_human")
                             else {"reason": "verification_failed"}),
        }
    return {
        "worker_status": "failed",
        "worker_reports": [],
        "worker_error": {"reason": "invalid_action"},
    }


def _verify_status(state: WorkWorkerState) -> str:
    # verify-only 不走 dev，但验证结论仍以 CVA 为准
    if state.get("action") != "verify" and not state.get("dev_ok"):
        return "failed"
    verification = state.get("verification")
    if not isinstance(verification, dict):
        return "failed"
    if verification.get("passed") is True:
        return "succeeded"
    if verification.get("passed") is False:
        return "failed"
    if verification.get("status") in ("running", "handed_off"):
        return "needs_human"
    return "failed"


async def summary_node(state: WorkWorkerState, runtime: Runtime) -> dict[str, Any]:
    verify_report = str(state.get("verify_report") or state.get("desc") or
                        _last_ai_text(state.get("messages") or []))
    task = state.get("task") or {}
    thread_id = summary_thread_id(
        str(task.get("task_id") or ""), str(state.get("run_id") or ""))
    merged = {**state, "verify_report": verify_report}
    updates = await summarize_worker_result(
        merged, thread_id=thread_id, context=runtime.context)
    status = _verify_status(state)
    reports: list[dict[str, Any]] = []
    if state.get("dev_report"):
        reports.append({"kind": "dev", "content_md": state["dev_report"],
                        "meta": {"run_id": state.get("run_id")}})
    if verify_report:
        reports.append({"kind": "verify", "content_md": verify_report,
                        "meta": {"run_id": state.get("run_id")}})
    reports.append({"kind": "summary", "content_md": updates["summary_md"],
                    "meta": {"run_id": state.get("run_id"),
                             "covers_verify": bool(
                                 updates.get("summary_covers_verify"))}})
    return {
        **updates,
        "verify_report": verify_report,
        "summary_thread_id": thread_id,
        "worker_status": status,
        "worker_reports": reports,
        "worker_error": state.get("worker_error"),
    }


worker_builder = StateGraph(
    cast("StateT", WorkWorkerState),
    context_schema=cast("ContextT", MainStateContext)
)
worker_builder.add_node("start", cast("StateNode", start_node))
worker_builder.add_node("dev", cast("StateNode", dev_node))
worker_builder.add_node("verify", cast("StateNode", verify_node))
worker_builder.add_node("child_interrupt", cast("StateNode", child_interrupt_node))
worker_builder.add_node("submit", cast("StateNode", submit_node))
worker_builder.add_node("code_finish", cast("StateNode", code_finish))
worker_builder.add_node("summary", cast("StateNode", summary_node))

worker_builder.add_edge(START, "start")
worker_builder.add_conditional_edges(
    "start", route_after_start,
    {"dev": "dev", "verify": "verify", "submit": "submit",
     "code_finish": "code_finish"})
worker_builder.add_conditional_edges(
    "dev", route_after_dev,
    {"verify": "verify", "summary": "summary",
     "child_interrupt": "child_interrupt"})
worker_builder.add_conditional_edges(
    "verify", route_after_verify,
    {"dev": "dev", "summary": "summary", "code_finish": "code_finish",
     "child_interrupt": "child_interrupt"})
worker_builder.add_conditional_edges(
    "child_interrupt", route_after_child_interrupt,
    {"dev": "dev", "verify": "verify", "summary": "summary"})
worker_builder.add_edge("submit", "code_finish")
worker_builder.add_edge("code_finish", END)
worker_builder.add_edge("summary", END)

work_worker_graph = None


def compile_worker_graph(checkpointer=None):
    """和 router 共用同一个 checkpointer；私图 thread 重启后还在。"""
    global work_worker_graph
    compile_summary_agent(checkpointer=checkpointer)
    set_dev_checkpointer(checkpointer)
    code_verify_agent.compile_work_verify_agent(checkpointer=checkpointer)
    work_worker_graph = worker_builder.compile(checkpointer=checkpointer)
    return work_worker_graph


async def run_worker(payload: dict[str, Any]) -> dict[str, Any]:
    """Supervisor 的 worker runner：返回信封，或带 __interrupt__ 的原始结果。"""
    if work_worker_graph is None:
        return {"status": "failed",
                "error": {"reason": "worker_graph_not_compiled"}}
    task = payload.get("task") or {}
    workspace = task.get("workspace") or {}
    thread_id = str(payload.get("thread_id") or "")
    context = MainStateContext(
        thread_id=thread_id,
        user_id=str(task.get("admin_id") or ""),
        app_type=workspace.get("app_type") or "flink",
        date=workspace.get("project_date"),
    )
    if payload.get("mode") == "resume":
        inputs: Any = Command(resume=payload.get("answer"))
    else:
        inputs = {
            "payload": payload,
            "task": task,
            "messages": [],
            "app_type": workspace.get("app_type") or "flink",
            "date": workspace.get("project_date") or datetime.now().strftime("%Y-%m-%d"),
            "project_name": workspace.get("project_name") or "",
            "status": "preliminary",
            "is_worker": True,
        }
    result = await work_worker_graph.ainvoke(
        inputs,
        config={"configurable": {"thread_id": thread_id}},
        context=context,
    )
    if not isinstance(result, dict):
        return {"status": "failed", "error": {"reason": "invalid_worker_result"}}
    if result.get("__interrupt__"):
        return result
    return {
        "status": result.get("worker_status") or "failed",
        "reports": result.get("worker_reports") or [],
        "headline": result.get("summary_headline") or "",
        "usage": result.get("worker_usage") or {},
        "error": result.get("worker_error"),
    }
