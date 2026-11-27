"""initialize_project 成功后的环境资源种子中间件。

用途：单 Agent / 无 project_id 的实验项目，在 initialize_project 成功后，
把指定来源目录（通常是另一个已 materialize 的项目 src/main/resources）里的
XML 等环境配置复制到新项目的 src/main/resources。

约定：
    - 只在工具返回 Command 且 update 带 project_name 时拷贝（成功信号）；
    - 工具返回字符串/ToolMessage（失败）不拷贝；
    - 拷贝失败只记日志，不改变工具结果，不阻塞主流程。
"""
from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

from langchain.agents.middleware import AgentMiddleware
from langgraph.prebuilt.tool_node import ToolCallRequest
from langgraph.types import Command

from Tools.log_settings import LogSetting
from load_config.config import ROOT_BASE_DIR_PATH

logger = LogSetting.create(__name__)


def _call_name(call: Any) -> str:
    if isinstance(call, dict):
        return str(call.get("name") or "")
    return str(getattr(call, "name", "") or "")


class ResourceSeedMiddleware(AgentMiddleware):
    """工具后置中间件：initialize_project 成功后复制环境资源。"""

    def __init__(self, source: str | Path):
        super().__init__()
        src = Path(source)
        if not src.is_absolute():
            src = ROOT_BASE_DIR_PATH / src
        self.source = src.resolve()

    async def awrap_tool_call(self, request: ToolCallRequest, handler):
        result = await handler(request)

        name = _call_name(getattr(request, "tool_call", None))
        # DDA 的 initialize_project / DAA 的 daa_initialize_project 都覆盖
        if not name.endswith("initialize_project"):
            return result
        if not isinstance(result, Command):
            return result

        update = result.update or {}
        project_name = str(update.get("project_name") or "").strip()
        if not project_name:
            return result

        context = getattr(getattr(request, "runtime", None), "context", None)
        app_type = str(getattr(context, "app_type", "") or "flink")
        date = str(getattr(context, "date", "") or "")
        if not date:
            return result

        dest = (
            ROOT_BASE_DIR_PATH / "tmp_code" / app_type / date
            / project_name / "src" / "main" / "resources"
        )
        if not self.source.is_dir():
            logger.warning("资源种子源目录不存在，跳过：%s", self.source)
            return result

        try:
            dest.mkdir(parents=True, exist_ok=True)
            copied = 0
            for src in sorted(self.source.iterdir()):
                if not src.is_file():
                    continue
                shutil.copy2(src, dest / src.name)
                copied += 1
            logger.info(
                "initialize_project 成功后拷贝环境资源：source=%s dest=%s files=%d",
                self.source, dest, copied,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "环境资源拷贝失败（不影响工具结果）：source=%s dest=%s %s: %s",
                self.source, dest, type(exc).__name__, exc,
            )
        return result
