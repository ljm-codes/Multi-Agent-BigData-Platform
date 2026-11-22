"""router 尾部事件注入：后台 notice 只进本次模型请求，不写 state/history。"""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Awaitable, Callable

from langchain.agents.middleware import AgentMiddleware, ModelRequest, ModelResponse
from langchain_core.messages import SystemMessage

from Tasks.project_registry import admin_id_of
from Tasks.work_notice import notice_service
from Tools.log_settings import LogSetting

logger = LogSetting.create(__name__)


class TaskEventTailMiddleware(AgentMiddleware):
    """在模型调用前拉 pending notice，追加为临时尾部；成功调用后标 presented。"""

    async def awrap_model_call(
            self,
            request: ModelRequest,
            handler: Callable[[ModelRequest], Awaitable[ModelResponse | Any]],
    ) -> Any:
        ctx = getattr(request.runtime, "context", None)
        admin_id = admin_id_of(getattr(ctx, "user_id", None))
        if not admin_id:
            return await handler(request)
        try:
            notices = await notice_service.list(admin_id, status="pending", limit=8)
            notices = await notice_service.filter_actionable(notices)
            notices = notices[:3]
        except Exception as exc:  # noqa: BLE001
            logger.warning("拉取 pending notice 失败：%s: %s",
                           type(exc).__name__, exc)
            return await handler(request)
        if not notices:
            return await handler(request)

        lines = [
            "【后台任务事件 · 非用户输入】",
            "你仍在处理当前主题。以下任务有未读事件：",
        ]
        for notice in notices:
            lines.append(
                f"- {notice['kind']} | task {notice['task_id']} | "
                f"{notice['headline']}")
        if any(notice.get("kind") == "gate" for notice in notices):
            lines.append(
                "gate 详情先用 get_task 查看；用户答复由前端完成；"
                "恢复状态用 answer_gate 确认，不要代答。")
        lines.append(
            "保持当前主题不变；在本次回复末尾用一句话告知用户，并询问是否现在处理这些任务。"
            "不要为事件任务新建 turn，也不要自动切换任务。")
        tail = SystemMessage(content="\n".join(lines))
        new_request = replace(request, messages=[*request.messages, tail])
        response = await handler(new_request)
        await notice_service.mark_presented(
            [notice["notice_id"] for notice in notices])
        return response
