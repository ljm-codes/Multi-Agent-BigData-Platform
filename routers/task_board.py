"""任务板 REST：任务卡、gate 答复、notice 未读/已读。

鉴权沿用 main.py 的 HTTP 中间件（request.state.info）；所有查询按 admin_id 归属过滤。
"""
from __future__ import annotations

import secrets
from datetime import datetime, timedelta, timezone
from typing import Any

import jwt
from fastapi import APIRouter, Query, Request, WebSocket
from pydantic import BaseModel
from starlette.websockets import WebSocketDisconnect

from SPO.route_results import RouteResponse, ResultCode
from Tasks.work_checker import assign_check, pending_checker_groups
from Tasks.work_notice import notice_service
from Tasks.work_registry import architecture_enabled, work_registry
from Tasks.work_supervisor import work_supervisor
from Tools.log_settings import LogSetting
from Tools.share_check_tool import redis_con
from Tools.task_ws import register_task_ws, unregister_task_ws

route = APIRouter()
logger = LogSetting.create(__name__)


def _admin(request: Request) -> tuple[int | None, RouteResponse | None]:
    info = request.state.info
    if not info or not isinstance(info, dict):
        return None, RouteResponse.error(
            msg="token 信息错误，请重新登录获取",
            code=ResultCode.INVALID_VALUE_ERROR)
    try:
        return int(info.get("id")), None
    except (TypeError, ValueError):
        return None, RouteResponse.error(
            msg="token 信息错误，请重新登录获取",
            code=ResultCode.INVALID_VALUE_ERROR)


class GateAnswerRequest(BaseModel):
    answer: Any = None


class WorkspaceActionRequest(BaseModel):
    title: str = ""
    goal: str = ""


class ReportViewedRequest(BaseModel):
    read_to_end: bool = False
    dwell_ms: int = 0


class CheckerAssignRequest(BaseModel):
    workspace_id: str = ""
    workspace_title: str = ""
    workspace_description: str = ""


@route.get("/workspaces/{workspace_id}/card")
async def workspace_card(request: Request, workspace_id: str) -> RouteResponse:
    """工作区卡 + 任务队列 + 最新任务详情。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    workspace = await work_registry.get_workspace(workspace_id, admin_id)
    if workspace is None:
        return RouteResponse.error(msg="工作区不存在或不属于当前用户",
                                   code=ResultCode.NOT_FOUND)
    tasks = await work_supervisor.list_tasks(
        admin_id, workspace_id=workspace_id, limit=50)
    latest = tasks[0] if tasks else None
    detail = (await work_supervisor.get_task(latest["task_id"], admin_id)
              if latest else None)
    return RouteResponse.ok(data={
        "workspace": workspace,
        "tasks": tasks,
        "latest": detail,
    })


@route.get("/tasks")
async def list_tasks(
        request: Request, workspace_id: str = "",
        status: str = "", limit: int = 20,
) -> RouteResponse:
    """任务卡列表；status 可选 proposed/active/running/waiting_human 等。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    rows = await work_supervisor.list_tasks(
        admin_id, workspace_id=workspace_id or None,
        status=status or None, limit=limit)
    return RouteResponse.ok(data={"tasks": rows})


@route.get("/tasks/{task_id}")
async def get_task(request: Request, task_id: str) -> RouteResponse:
    """单卡 + current run + open gate（含 payload 原文）+ 最新 summary。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    detail = await work_supervisor.get_task(task_id, admin_id)
    if detail is None:
        return RouteResponse.error(msg="任务不存在或不属于当前用户",
                                   code=ResultCode.NOT_FOUND)
    return RouteResponse.ok(data=detail)


@route.post("/reports/{report_id}/viewed")
async def report_viewed(
        request: Request, report_id: str, req: ReportViewedRequest,
) -> RouteResponse:
    """任务板：滚到底并停留 >=5s 后上报；summary 包含验证结果才标记 verify。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.record_report_view(
        report_id, admin_id, read_to_end=req.read_to_end,
        dwell_ms=req.dwell_ms)
    if not result.get("ok"):
        return RouteResponse.error(
            msg=f"记录查看失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.post("/gates/{gate_id}/answer")
async def answer_gate(
        request: Request, gate_id: str, req: GateAnswerRequest,
) -> RouteResponse:
    """任务板答门；gate 只能由任务归属人答。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.answer_gate(
        gate_id, req.answer, answered_by=admin_id)
    if not result.get("accepted"):
        return RouteResponse.error(
            msg=f"答复失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR,
            data=result)
    return RouteResponse.ok(data=result)


@route.post("/tasks/{task_id}/cancel")
async def cancel_task(request: Request, task_id: str) -> RouteResponse:
    """取消排队/待人工任务；running 的安全点取消留到 Phase 3。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.cancel_task(task_id, admin_id)
    if not result.get("accepted"):
        return RouteResponse.error(
            msg=f"取消失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR,
            data=result)
    return RouteResponse.ok(data=result)


@route.post("/tasks/{task_id}/reopen")
async def reopen_task(request: Request, task_id: str) -> RouteResponse:
    """T18：人显式重开终态任务。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.reopen_task(task_id, admin_id)
    if not result.get("accepted"):
        return RouteResponse.error(
            msg=f"重开失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.post("/tasks/{task_id}/archive")
async def archive_task(request: Request, task_id: str) -> RouteResponse:
    """T19：归档终态任务（不改 status）。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.archive_task(task_id, admin_id)
    if not result.get("accepted"):
        return RouteResponse.error(
            msg=f"归档失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.post("/tasks/{task_id}/unbind")
async def unbind_task(request: Request, task_id: str) -> RouteResponse:
    """解绑任务：删明细 + worker thread，保留精简任务卡。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    graph = getattr(request.app.state, "main_graph", None)
    checkpointer = getattr(graph, "checkpointer", None)
    result = await work_supervisor.unbind_task(
        task_id, admin_id, checkpointer=checkpointer)
    if not result.get("ok"):
        return RouteResponse.error(
            msg=f"解绑失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.post("/workspaces/{workspace_id}/unbind")
async def unbind_workspace(request: Request, workspace_id: str) -> RouteResponse:
    """解绑工作区：逐任务解绑，workspace 行保留为精简记录。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    graph = getattr(request.app.state, "main_graph", None)
    checkpointer = getattr(graph, "checkpointer", None)
    result = await work_supervisor.unbind_workspace(
        workspace_id, admin_id, checkpointer=checkpointer)
    if not result.get("ok"):
        return RouteResponse.error(
            msg=f"解绑失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.get("/notices")
async def list_notices(
        request: Request, status: str = "pending", limit: int = 20,
) -> RouteResponse:
    """notice 列表；任务板用 pending/presented/read/all，router 中间件用 pending。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    rows = await notice_service.list(admin_id, status=status, limit=limit)
    return RouteResponse.ok(data={"notices": rows})


@route.post("/notices/{notice_id}/read")
async def read_notice(request: Request, notice_id: str) -> RouteResponse:
    admin_id, error = _admin(request)
    if error is not None:
        return error
    ok = await notice_service.mark_read(notice_id, admin_id)
    if not ok:
        return RouteResponse.error(msg="notice 不存在或不属于当前用户",
                                   code=ResultCode.NOT_FOUND)
    return RouteResponse.ok(data={"notice_id": notice_id, "status": "read"})


@route.post("/workspaces/{workspace_id}/verify")
async def verify_workspace(
        request: Request, workspace_id: str, req: WorkspaceActionRequest,
) -> RouteResponse:
    """只验证现有工作区：start → verify，不跑 dev。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.request_action(
        workspace_id=workspace_id, admin_id=admin_id, action="verify",
        title=req.title, goal=req.goal,
    )
    if not result.get("ok"):
        return RouteResponse.error(
            msg=f"验证任务创建失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.post("/workspaces/{workspace_id}/submit")
async def submit_workspace(
        request: Request, workspace_id: str, req: WorkspaceActionRequest,
) -> RouteResponse:
    """只提交现有工作区：已验证直接提交；未验证先开 warning gate。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    result = await work_supervisor.request_action(
        workspace_id=workspace_id, admin_id=admin_id, action="submit",
        title=req.title, goal=req.goal,
    )
    if not result.get("ok"):
        return RouteResponse.error(
            msg=f"提交任务创建失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.get("/checker/pending")
async def checker_pending(request: Request) -> RouteResponse:
    """未归属 checker 分组；ops 权限可见，供任务板分配。"""
    info = request.state.info
    if not info or int(info.get("permission") or 0) < 1:
        return RouteResponse.error(msg="权限不足", code=ResultCode.PERMISSION_ERROR)
    if not architecture_enabled():
        return RouteResponse.error(msg="新任务通道未开启",
                                   code=ResultCode.INVALID_VALUE_ERROR)
    return RouteResponse.ok(data={"groups": await pending_checker_groups()})


@route.post("/checker/{check_id}/assign")
async def assign_checker(
        request: Request, check_id: int, req: CheckerAssignRequest,
) -> RouteResponse:
    """把未归属 checker 分配给已有/新建工作区；分配即确认，直接建 active task。"""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    if int((request.state.info or {}).get("permission") or 0) < 1:
        return RouteResponse.error(msg="权限不足", code=ResultCode.PERMISSION_ERROR)
    if not architecture_enabled():
        return RouteResponse.error(msg="新任务通道未开启",
                                   code=ResultCode.INVALID_VALUE_ERROR)
    result = await assign_check(
        check_id, admin_id,
        workspace_id=req.workspace_id,
        workspace_title=req.workspace_title,
        workspace_description=req.workspace_description,
    )
    if not result.get("ok"):
        return RouteResponse.error(
            msg=f"分配失败：{result.get('reason') or 'unknown'}",
            code=ResultCode.INVALID_VALUE_ERROR, data=result)
    return RouteResponse.ok(data=result)


@route.post("/ws-ticket")
async def task_ws_ticket(request: Request) -> RouteResponse:
    """换取一次性 WS ticket；前端连 /task/ws?ticket=..."""
    admin_id, error = _admin(request)
    if error is not None:
        return error
    try:
        payload = {
            "user_id": str(admin_id),
            "exp": datetime.now(timezone.utc) + timedelta(seconds=20),
            "iat": datetime.now(timezone.utc),
        }
        # PyJWT 对 HS256 建议 key >= 32 字节；16 字节的 urlsafe token 会触发 RFC 7518 警告
        tmp_key = secrets.token_urlsafe(32)
        redis_con.hset("jwt_key", f"task:temp-{admin_id}", tmp_key)
        token = jwt.encode(payload, tmp_key, algorithm="HS256")
        code = secrets.token_urlsafe(16)
        redis_con.hset("temp_code", code, f"task:{admin_id}:{token}")
        return RouteResponse.ok(data={
            "ticket": code,
            "enabled": architecture_enabled(),
            "supervisor_running": bool(work_supervisor.running),
        })
    except Exception as exc:  # noqa: BLE001
        logger.error("生成任务板 WS ticket 失败：%s", exc)
        return RouteResponse.error(msg=f"生成 ticket 失败：{exc}",
                                   code=ResultCode.SERVER_ERROR)


@route.websocket("/ws")
async def task_ws(websocket: WebSocket, ticket: str = Query(default="")):
    """任务板事件流；只推当前 admin 的任务/gate/notice 事件。"""
    raw = redis_con.hget("temp_code", ticket)
    if not raw:
        await websocket.close(code=1008)
        return
    try:
        prefix, user_id, token = raw.decode("utf-8").split(":", 2)
    except ValueError:
        redis_con.hdel("temp_code", ticket)
        await websocket.close(code=1008)
        return
    redis_con.hdel("temp_code", ticket)
    tmp_key = redis_con.hget("jwt_key", f"task:temp-{user_id}")
    redis_con.hdel("jwt_key", f"task:temp-{user_id}")
    if prefix != "task":
        await websocket.close(code=1008)
        return
    try:
        payload = jwt.decode(token, tmp_key, algorithms=["HS256"])
    except Exception:  # noqa: BLE001
        await websocket.close(code=4008)
        return
    if str(payload.get("user_id")) != str(user_id):
        await websocket.close(code=4008)
        return
    await websocket.accept()
    await register_task_ws(user_id, websocket)
    try:
        while True:
            await websocket.receive()
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        await unregister_task_ws(user_id, websocket)
