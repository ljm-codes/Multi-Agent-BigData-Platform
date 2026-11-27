"""router 的 work 工具：submit_task / list_tasks / get_task / get_task_progress / ask_task / answer_gate。

router 不直接碰 worker；这些工具只调 Supervisor 的接口。所有工具在 flag 关闭时返回
disabled，正常不会出现在模型的工具列表里（`dispatch_chat` 按 flag 绑定）。
"""
from __future__ import annotations

import json
from typing import Any, Literal

from langchain_core.messages import HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.types import interrupt

from Tools.registry import AgentToolRuntime

from SPO.main_agent_state_model import content_text
from Tasks.project_registry import admin_id_of
from Tasks.work_registry import architecture_enabled, work_registry
from Tasks.work_supervisor import work_supervisor
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


def _json(data: Any) -> str:
    return json.dumps(data, ensure_ascii=False, default=str)


def _disabled() -> str:
    return _json({"ok": False, "reason": "architecture_disabled",
                  "message": "新任务通道未开启"})


def _last_human(runtime: AgentToolRuntime) -> HumanMessage | None:
    for message in reversed((runtime.state or {}).get("messages", [])):
        if isinstance(message, HumanMessage):
            return message
    return None


_MAX_REQUIREMENTS_CHARS = 24_000
_MAX_REQUIREMENT_MESSAGES = 12


def _user_requirements(runtime: AgentToolRuntime) -> list[str]:
    """当前任务相关的用户原话；以上一次 submit_task 为界，防止旧任务污染新任务。"""
    messages = list((runtime.state or {}).get("messages") or [])
    start = 0
    for index in range(len(messages) - 1, -1, -1):
        message = messages[index]
        if (isinstance(message, ToolMessage)
                and str(getattr(message, "name", "") or "") == "submit_task"):
            start = index + 1
            break
    texts: list[str] = []
    for message in messages[start:]:
        if not isinstance(message, HumanMessage):
            continue
        text = content_text(message.content).strip()
        if text and text not in texts:
            texts.append(text)
    kept: list[str] = []
    total = 0
    for text in reversed(texts[-_MAX_REQUIREMENT_MESSAGES:]):
        if kept and total + len(text) > _MAX_REQUIREMENTS_CHARS:
            break
        kept.append(text)
        total += len(text)
    return list(reversed(kept))


@tool
async def submit_task(
        runtime: AgentToolRuntime,
        task_title: str,
        task_goal: str,
        workspace_id: str = "",
        app_type: str = "",
        workspace_title: str = "",
        workspace_description: str = "",
        acceptance: str = "",
        priority: int = 0,
        is_submit: bool = False,
        action: Literal["run", "verify", "submit"] = "run",
) -> str:
    """
    作用：把用户这次的任务交给 Supervisor；新项目会先建占位 workspace，真实目录由 worker 创建。
    参数：
        task_title：任务短标题；
        task_goal：任务目标/要做的事；必须完整保留用户原始需求（包括但不限于 数字、字段、权重、topic、输出、时间口径 等关键信息）
        workspace_id：已有工作区的 id；为空表示新项目；
        app_type：新项目的类型 flink/spark；有 workspace_id 时以工作区为准；
        workspace_title/workspace_description：新项目的标题/说明；
        acceptance：验收标准（可选）；
        priority：任务优先级（可选）；
        is_submit：run 路线验证通过后是否提交到集群；
        action：run（开发+验证）/ verify（只验证）/ submit（只提交现有项目）。
    返回：JSON ack；含 accepted/task_id/workspace_id/status/queue_pos/reason。
          同一条用户消息重复提交会返回已有 task_id，不会新建。
    注意：
        - 该工具会自动发生中断信号，会自动将信息提供给用户进行审核
        - 会自动将 task_title 和 task_goal 作为中断原文，提供给用户进行审核，若用户确认无误后会自动提交，若有异议不会创建任务，直接返回给你进行修改。
    """
    if not architecture_enabled():
        return _disabled()
    if (runtime.state or {}).get("is_system_event"):
        return _json({
            "ok": False, "accepted": False, "reason": "system_event",
            "message": "系统事件只用于确认 gate 状态，不能创建新任务；"
                       "如未恢复请让用户在任务面板手动处理。",
        })
    admin_id = admin_id_of(getattr(runtime.context, "user_id", None))
    thread_id = str(getattr(runtime.context, "thread_id", "") or "")
    human = _last_human(runtime)
    message_id = str(getattr(human, "id", "") or "") if human is not None else ""
    if not admin_id or not thread_id or not message_id:
        return _json({"ok": False, "reason": "missing_identity",
                      "message": "缺少用户/会话/消息 id，无法提交任务"})
    if action == "run" and not str(task_goal or "").strip():
        return _json({"ok": False, "reason": "missing_goal",
                      "message": "task_goal 不能为空"})
    # 在这里发生中断
    interrupt_text = f'<h1 style="text-align:center;">{task_title}</h1>\n{task_goal}'
    answer = interrupt(interrupt_text)  # 传入 {"passed": true/false, "reason": null/"..."}
    if not isinstance(answer, dict):
        return _json({"ok": False, "reason": "canceled", "message": "用户输入了错误的返回信息，请直接询问用户或者再次运行该工具"})
    passed = answer.get("passed")
    if not isinstance(passed, bool):
        return _json({"ok": False, "reason": "canceled", "message": f"用户输入了错误的返回信息，请直接询问用户或者再次运行该工具"})
    reason = answer.get("reason")
    if not passed and not reason:
        return _json({"ok": False, "reason": "canceled", "message": "用户输入了错误的返回信息，请直接询问用户或者再次运行该工具"})
    if not passed and reason:
        return _json({"ok": False, "reason": "canceled", "message": reason})

    # router 的 task_goal 可能被压缩；把本轮用户原话原样附进 goal，worker 直接按原文执行
    requirements = _user_requirements(runtime)
    goal = str(task_goal or "").strip()
    if requirements:
        original = "\n\n".join(
            f"[用户原话 {index + 1}]\n{text}"
            for index, text in enumerate(requirements)
        )
        goal = f"{goal}\n\n【用户原始需求（逐字保留，不得删减/改写）】\n{original}"

    # 防绕过：当前工作区/会话（或 worker thread 前缀对应的任务）还有 open gate 时，
    # 不允许 router 通过新建任务绕过验证/提交确认。
    pending = await work_supervisor.find_open_gate(
        admin_id, workspace_id=workspace_id or None, thread_id=thread_id)
    if pending is not None:
        return _json({
            "ok": False, "accepted": False, "reason": "gate_pending",
            **pending,
            "message": "当前工作区/会话有未答复的确认项，请先处理现有 gate，不要新建任务。",
        })

    existing = await work_registry.find_turn_task(thread_id, message_id)
    if existing:
        ack = await work_supervisor.submit_task(existing, wait_started=1.0)
        return _json({"ok": bool(ack.get("accepted")), "existing": True,
                      "task_id": existing, **ack})

    title = (str(task_title or "").strip()
             or str(task_goal or "").strip()[:60]
             or action)

    if action in ("verify", "submit"):
        if not workspace_id:
            return _json({"ok": False, "reason": "missing_workspace",
                          "message": f"{action} 必须指定已有 workspace_id"})
        result = await work_supervisor.request_action(
            workspace_id=workspace_id, admin_id=admin_id,
            action=action, title=title, goal=goal,
            origin_thread_id=thread_id,
        )
        if not result.get("ok"):
            return _json(result)
        recorded = await work_registry.record_pending_turn(
            task_id=result["task_id"], admin_id=admin_id, thread_id=thread_id,
            human_message_id=message_id,
            text=content_text(human.content) if human is not None else "",
            assigned_by="router",
        )
        if recorded is None:
            return _json({"ok": False, "reason": "turn_create_failed",
                          "task_id": result["task_id"]})
        return _json({"ok": True, "action": action,
                      "workspace_id": workspace_id, **result})
    if workspace_id:
        workspace = await work_registry.get_workspace(workspace_id, admin_id)
        if workspace is None:
            return _json({"ok": False, "reason": "workspace_not_found",
                          "message": "工作区不存在或不属于当前用户"})
        if app_type and app_type != workspace["app_type"]:
            return _json({"ok": False, "reason": "app_type_mismatch",
                          "message": f"工作区是 {workspace['app_type']}，不是 {app_type}"})
        task = await work_registry.create_task(
            workspace_id=workspace_id, admin_id=admin_id,
            title=title, goal=goal, acceptance=acceptance,
            source="human", origin_thread_id=thread_id,
            status="active", priority=priority,
            source_ref={
                "action": "run", "is_submit": bool(is_submit),
                "requirements": requirements,
            },
        )
        if task is None:
            return _json({"ok": False, "reason": "task_create_failed"})
        workspace_title = workspace.get("title") or workspace_title
    else:
        app_type = app_type or "flink"
        if app_type not in ("spark", "flink"):
            return _json({"ok": False, "reason": "bad_app_type",
                          "message": "app_type 只能是 flink 或 spark"})
        result = await work_registry.create_workspace_and_task(
            admin_id=admin_id, app_type=app_type,
            title=str(workspace_title or title).strip() or title,
            description=str(workspace_description or task_goal).strip(),
            thread_id=thread_id, goal=goal, acceptance=acceptance,
            source="human", priority=priority,
            source_ref={
                "action": "run", "is_submit": bool(is_submit),
                "requirements": requirements,
            },
        )
        if result is None:
            return _json({"ok": False, "reason": "workspace_create_failed"})
        task = result["task"]
        workspace_id = result["workspace"]["workspace_id"]
        workspace_title = result["workspace"].get("title") or workspace_title

    recorded = await work_registry.record_pending_turn(
        task_id=task["task_id"], admin_id=admin_id, thread_id=thread_id,
        human_message_id=message_id,
        text=content_text(human.content) if human is not None else "",
        assigned_by="router",
    )
    if recorded is None:
        return _json({"ok": False, "reason": "turn_create_failed",
                      "task_id": task["task_id"],
                      "message": "任务已创建但消息归属落库失败"})
    if recorded != task["task_id"]:
        logger.warning("submit_task 并发冲突：新建 %s，已有 turn 指向 %s",
                       task["task_id"], recorded)
        task_id = recorded
    else:
        task_id = task["task_id"]

    ack = await work_supervisor.submit_task(task_id, wait_started=1.0)
    return _json({
        "ok": bool(ack.get("accepted")),
        "existing": False,
        "task_id": task_id,
        "workspace_id": workspace_id,
        "workspace_title": workspace_title,
        "task_title": title,
        **ack,
    })


@tool
async def list_tasks(
        runtime: AgentToolRuntime, workspace_id: str = "", limit: int = 20,
) -> str:
    """
    作用：列出当前用户的任务卡，用于让用户选择继续/查看哪个任务。
    参数：
        workspace_id：只看某个工作区（可选）；
        limit：最多返回条数，默认 20。
    返回：JSON；每项含 task_id/workspace_id/title/status/headline/attempt/current_run_id。
    """
    if not architecture_enabled():
        return _disabled()
    admin_id = admin_id_of(getattr(runtime.context, "user_id", None))
    if not admin_id:
        return _json({"ok": False, "reason": "missing_admin"})
    rows = await work_supervisor.list_tasks(
        admin_id, workspace_id=workspace_id or None, limit=limit)
    return _json({"ok": True, "tasks": rows})


@tool
async def get_task(runtime: AgentToolRuntime, task_id: str) -> str:
    """
    作用：读取一个任务卡、当前 run、未答 gate 和最新 summary。
    参数：
        task_id：任务 id。
    返回：JSON；gate 同时返回 question 短摘要和 payload 原文（过长时给 payload preview，
          完整原文请在任务板或聊天面板查看）。
    """
    if not architecture_enabled():
        return _disabled()
    admin_id = admin_id_of(getattr(runtime.context, "user_id", None))
    if not admin_id:
        return _json({"ok": False, "reason": "missing_admin"})
    detail = await work_supervisor.get_task(task_id, admin_id)
    if detail is None:
        return _json({"ok": False, "reason": "task_not_found"})
    gate = detail.get("gate")
    if isinstance(gate, dict) and gate.get("payload"):
        payload_text = json.dumps(gate["payload"], ensure_ascii=False, default=str)
        if len(payload_text) > 6000:
            gate["payload"] = {"truncated": True, "preview": payload_text[:6000]}
            gate["payload_note"] = "完整 payload 请在前端任务板查看"
    return _json({"ok": True, **detail})


@tool
async def get_task_progress(runtime: AgentToolRuntime, task_id: str) -> str:
    """
    作用：查看任务当前进度（用户问“现在到哪了/卡在哪里”时用）。
    参数：
        task_id：任务 id。
    返回：JSON；task_status/status_reason/headline、run 状态/心跳/progress（step/phase/last_tool）、
          未答 gate（gate_id/kind/question）、attempt。报告正文请用 ask_task。
    """
    if not architecture_enabled():
        return _disabled()
    admin_id = admin_id_of(getattr(runtime.context, "user_id", None))
    if not admin_id:
        return _json({"ok": False, "reason": "missing_admin"})
    detail = await work_supervisor.get_task(task_id, admin_id)
    if detail is None:
        return _json({"ok": False, "reason": "task_not_found"})
    task = detail.get("task") or {}
    run = detail.get("run") or {}
    gate = detail.get("gate") or {}
    return _json({
        "ok": True,
        "task_id": task.get("task_id"),
        "title": task.get("title") or "",
        "task_status": task.get("status"),
        "status_reason": task.get("status_reason") or "",
        "headline": task.get("headline") or "",
        "attempt": task.get("attempt"),
        "max_attempts": task.get("max_attempts"),
        "run": ({
                    "run_id": run.get("run_id"),
                    "status": run.get("status"),
                    "outcome": run.get("outcome"),
                    "attempt_no": run.get("attempt_no"),
                    "heartbeat_at": run.get("heartbeat_at"),
                    "progress": run.get("progress") or {},
                } if run else None),
        "gate": ({
                     "gate_id": gate.get("gate_id"),
                     "kind": gate.get("kind"),
                     "question": gate.get("question") or "",
                 } if gate else None),
    })


@tool
async def ask_task(
        runtime: AgentToolRuntime, task_id: str, question: str = "",
        target: Literal["auto", "summary", "dev", "analysis", "verify"] = "auto",
) -> str:
    """
    作用：问某个任务的结果。summary 优先；代码/验证细节可指定 dev/analysis/verify 报告。
    参数：
        task_id：任务 id；
        question：要问的问题；为空则返回最新 summary；
        target：auto（默认）/ summary / dev / analysis / verify。
    返回：JSON；answer 是 summary agent 或对应报告的原文，source 标明来源。
          reviewed=true 表示本次回答包含验证结果，已验证报告已被标记为已查看。
    """
    if not architecture_enabled():
        return _disabled()
    admin_id = admin_id_of(getattr(runtime.context, "user_id", None))
    if not admin_id:
        return _json({"ok": False, "reason": "missing_admin"})
    return _json(await work_supervisor.ask_task(
        task_id, admin_id, question=question, target=target))


@tool
async def answer_gate(
        runtime: AgentToolRuntime, gate_id: str,
        answer: str = "", answer_json: str = "",
) -> str:
    """
    作用：处理一个 gate 的人工答复，并确认对应 run 是否已经恢复。
    参数：
        gate_id：gate id；
        answer：人工答复文本（如 提交/取消/允许/拒绝/仅查看）；
        answer_json：结构化答复（如人工验证 {"pass": true, "msg": "", "force_terminate": false}）。
    返回：JSON；accepted/resumed 表示是否恢复成功；恢复失败时 message 给出当前状态，
          并请用户在任务面板手动恢复。恢复失败时不要改调 submit_task。
    """
    if not architecture_enabled():
        return _disabled()
    admin_id = admin_id_of(getattr(runtime.context, "user_id", None))
    if not admin_id:
        return _json({"ok": False, "reason": "missing_admin"})
    echo: Any = str(answer or "").strip()
    if str(answer_json or "").strip():
        try:
            echo = json.loads(answer_json)
        except json.JSONDecodeError as exc:
            return _json({"ok": False, "reason": "bad_answer_json", "message": str(exc)})
    state = await work_supervisor.get_gate_state(gate_id, admin_id)
    if state is None:
        return _json({
            "ok": False, "accepted": False, "reason": "gate_not_found",
            "message": "恢复失败：找不到该确认项。请用户在任务面板查看。",
        })
    state_out = dict(state)
    payload_text = json.dumps(
        state_out.get("payload"), ensure_ascii=False, default=str)
    if len(payload_text) > 3000:
        state_out["payload"] = {
            "truncated": True, "preview": payload_text[:3000],
        }
        state_out["payload_note"] = "完整 payload 请在任务板或聊天面板查看"
    human_answer: Any = state_out.get("gate_answer")
    if human_answer is None:
        human_answer = echo if echo not in ("", None) else ""
    question = str(state_out.get("question") or "")
    human_text = (human_answer if isinstance(human_answer, str)
                  else json.dumps(human_answer, ensure_ascii=False, default=str))
    resumed = bool(state_out.get("resumed"))
    gate_status = str(state_out.get("gate_status") or "")
    if resumed:
        run_status = str((state_out.get("run") or {}).get("status") or "")
        task_status = str((state_out.get("task") or {}).get("status") or "")
        if run_status == "ended" or task_status in ("completed", "failed", "cancelled"):
            message = f"恢复成功：确认已处理，任务状态 {task_status or run_status}。"
        elif run_status == "running" or task_status in ("running", "active"):
            message = "恢复成功：确认已处理，任务已继续运行。"
        else:
            message = f"恢复成功：确认已处理，当前任务状态 {task_status or '未知'}。"
        result = {
            "ok": True, "accepted": True,
            **state_out,
            "human_answer": human_answer,
            "phrase": f"{question} -> {human_text}",
            "message": message,
        }
    else:
        if gate_status == "open":
            if str(human_text).strip() in ("仅查看", "只看", "查看"):
                message = ("尚未恢复：用户只查看了该确认，没有提交答复。"
                           "请用户在任务面板或聊天面板完成答复后再恢复。")
            else:
                message = ("恢复失败：该确认尚未答复。请用户在任务面板或聊天面板完成答复，"
                           "不要调用 submit_task 新建任务。")
        elif gate_status == "answered":
            message = ("恢复失败：答复已记录，但 run 尚未恢复（supervisor 可能未运行）。"
                       "请用户在任务面板手动恢复。")
        else:
            message = (f"恢复失败：gate 状态为 {gate_status}。"
                       "请用户在任务面板查看并手动恢复。")
        result = {
            "ok": False, "accepted": False, "reason": "not_resumed",
            **state_out,
            "human_answer": human_answer,
            "phrase": f"{question} -> {human_text}",
            "message": message,
        }
    return _json(result)


work_tools = [
    submit_task, list_tasks, get_task, get_task_progress, ask_task, answer_gate,
]
