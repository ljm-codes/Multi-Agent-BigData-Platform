"""
项目/任务登记表（work schema 兼容层）。

约定：
    - 对外仍叫 project_id；值就是 work.workspace.workspace_id；
    - 旧的 admin_project / admin_project_conversation 已迁到 work.workspace/task/turn；
    - 模型只接触 project_id；真实目录由 app_type/project_date/project_name 拼装并校验；
    - 写操作全部按 admin_id 过滤，禁止跨用户；
    - 所有 DB 操作走 AsyncSessionLocal，避免在事件循环里做同步 IO；
    - 任何 DB 异常只记日志、不打断对话。
"""
from __future__ import annotations

from pathlib import Path
from typing import Any

from Tasks.work_registry import project_status_of, work_registry
from load_config.config import ROOT_BASE_DIR_PATH

_MAX_LIMIT = 20


def admin_id_of(user_id: Any) -> int | None:
    try:
        return int(user_id)
    except (TypeError, ValueError):
        return None


def project_path(app_type: Any, project_date: Any, project_name: Any) -> Path | None:
    """由项目坐标拼出真实目录；任何非法坐标返回 None。"""
    app_type = str(app_type or "")
    project_date = str(project_date or "")
    project_name = str(project_name or "")
    if app_type not in ("spark", "flink") or not project_date or not project_name:
        return None
    if "/" in project_name or "\\" in project_name or ".." in project_name:
        return None
    root = (ROOT_BASE_DIR_PATH / "tmp_code").resolve()
    path = (root / app_type / project_date / project_name).resolve()
    return path if root in path.parents else None


def check_project_dir(app_type: Any, project_date: Any, project_name: Any) -> dict[str, Any]:
    """返回目录当前状态：exists / has_code；供调度和回填前校验。"""
    path = project_path(app_type, project_date, project_name)
    if path is None or not path.is_dir():
        return {"exists": False, "has_code": False}
    has_code = any(path.glob("src/main/java/**/*.java")) or any(path.glob("src/main/python/**/*.py"))
    return {"exists": True, "has_code": has_code}


def _turn_bounds(task: dict[str, Any] | None, start: str = "", end: str = "") -> tuple[str, str]:
    legacy = (task or {}).get("legacy") or {}
    return (start or str(legacy.get("start_message_id") or ""),
            end or str(legacy.get("end_message_id") or ""))


def _row_dict(
        workspace: dict[str, Any],
        task: dict[str, Any] | None,
        *,
        start_message_id: str = "",
        end_message_id: str = "",
        with_check: bool = True,
) -> dict[str, Any]:
    date = workspace.get("project_date")
    name = workspace.get("project_name")
    app_type = workspace.get("app_type")
    data = {
        "id": workspace.get("id"),
        "project_id": workspace["workspace_id"],
        "title": workspace.get("title") or "",
        "description": workspace.get("description") or "",
        "summary": workspace.get("summary") or "",
        "app_type": app_type,
        "date": date,
        "project_name": name,
        "thread_id": (task or {}).get("origin_thread_id") or "",
        "start_message_id": start_message_id,
        "end_message_id": end_message_id,
        "status": project_status_of(workspace.get("status") or "active",
                                    (task or {}).get("status")),
        "verify_status": workspace.get("verify_status") or "unknown",
        "project_dir": (str(Path("tmp_code") / app_type / date / name)
                        if date and name else None),
        "updated_at": (workspace.get("updated_at").isoformat()
                       if workspace.get("updated_at") else None),
    }
    if with_check:
        data.update(check_project_dir(app_type, date, name))
    return data


class ProjectRegistry:
    """项目登记、坐标回填、会话区间与目录校验（work.* 兼容层）。"""

    # ---------- 写 ----------
    @staticmethod
    async def create_project(
            *,
            admin_id: int,
            thread_id: str,
            app_type: str,
            title: str,
            description: str,
            start_message_id: str | None = None,
    ) -> dict[str, Any] | None:
        result = await work_registry.create_workspace_and_task(
            admin_id=admin_id,
            app_type=app_type,
            title=title,
            description=description,
            thread_id=thread_id,
        )
        if result is None:
            return None
        return _row_dict(
            result["workspace"], result["task"],
            start_message_id=start_message_id or "",
            with_check=False,
        )

    @staticmethod
    async def set_coordinates(
            project_id: str,
            *,
            admin_id: int,
            app_type: str,
            project_date: str,
            project_name: str,
    ) -> bool:
        """initialize_project 真正建目录后回填坐标；按用户归属过滤。"""
        return await work_registry.set_coordinates(
            project_id, admin_id=admin_id, app_type=app_type,
            project_date=project_date, project_name=project_name,
        )

    @staticmethod
    async def update_meta(
            project_id: str,
            *,
            admin_id: int,
            title: str | None = None,
            description: str | None = None,
            summary: str | None = None,
    ) -> bool:
        return await work_registry.update_meta(
            project_id, admin_id=admin_id,
            title=title, description=description, summary=summary,
        )

    @staticmethod
    async def update_verification(
            project_id: str,
            *,
            admin_id: int,
            verify_status: str,
            status: str | None = None,
            write_task_status: bool = True,
    ) -> bool:
        """CVA 验证结束后更新 verify_status；flag 下不写 task.status。"""
        return await work_registry.update_verification(
            project_id, admin_id=admin_id,
            verify_status=verify_status, status=status,
            write_task_status=write_task_status,
        )

    @staticmethod
    async def append_conversation(
            project_id: str, thread_id: str, start_message_id: str,
            admin_id: int | None = None,
            create_task_if_missing: bool = True,
    ) -> bool:
        """记录旧对话区间起点；flag 下不再自动建 task。"""
        return await work_registry.append_turn(
            project_id, admin_id=int(admin_id or 0), thread_id=thread_id,
            start_message_id=start_message_id,
            create_task_if_missing=create_task_if_missing,
        )

    @staticmethod
    async def finalize_turn(
            *,
            project_id: str,
            admin_id: int,
            thread_id: str,
            start_message_id: str,
            end_message_id: str | None,
            summary: str = "",
            status: str | None = None,
            verify_status: str | None = None,
            write_task_status: bool = True,
            create_task_if_missing: bool = True,
    ) -> bool:
        """一轮结束时更新项目摘要与对话区间终点；flag 下不写 task.status。"""
        return await work_registry.finalize_turn(
            workspace_id=project_id, admin_id=admin_id, thread_id=thread_id,
            start_message_id=start_message_id, end_message_id=end_message_id,
            summary=summary, status=status, verify_status=verify_status,
            write_task_status=write_task_status,
            create_task_if_missing=create_task_if_missing,
        )

    @staticmethod
    async def mark_missing(
            project_id: str, admin_id: int, *, write_task_status: bool = True,
    ) -> None:
        await work_registry.mark_missing(
            project_id, admin_id, write_task_status=write_task_status,
        )

    # ---------- 读 ----------
    @staticmethod
    async def get_project(project_id: str, admin_id: int) -> dict[str, Any] | None:
        workspace = await work_registry.get_workspace(project_id, admin_id)
        if workspace is None:
            return None
        task = await work_registry.get_latest_task(project_id, admin_id)
        start, end = await work_registry.turn_bounds((task or {}).get("task_id", ""))
        start, end = _turn_bounds(task, start, end)
        return _row_dict(workspace, task, start_message_id=start, end_message_id=end)

    @staticmethod
    async def handle_thread_delete(thread_id: str, admin_id: int) -> dict:
        """删会话不删 task/turn；只汇报仍保留的 workspace。"""
        return await work_registry.handle_thread_delete(thread_id, admin_id)

    @staticmethod
    async def list_projects(
            admin_id: int,
            *,
            keyword: str = "",
            limit: int = 20,
    ) -> list[dict[str, Any]]:
        size = max(1, min(int(limit or 20), _MAX_LIMIT))
        workspaces = await work_registry.list_workspaces(
            admin_id, keyword=keyword, limit=size,
        )
        result = []
        for workspace in workspaces:
            project_id = workspace["workspace_id"]
            task = await work_registry.get_latest_task(project_id, admin_id)
            start, end = await work_registry.turn_bounds((task or {}).get("task_id", ""))
            start, end = _turn_bounds(task, start, end)
            result.append(_row_dict(
                workspace, task, start_message_id=start, end_message_id=end,
            ))
        return result

    @staticmethod
    async def conversations(project_id: str, admin_id: int) -> list[dict[str, Any]]:
        """项目登记的所有对话区间；供 RAG/前端排查。"""
        return await work_registry.conversations(project_id, admin_id)


project_registry = ProjectRegistry()
