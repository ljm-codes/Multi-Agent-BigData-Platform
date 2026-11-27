"""从旧会话 checkpoint 里恢复完整任务提示词。

历史 work.task.goal 被旧版 _MAX_DESC=1000 截断（现已移除该上限），router 当时的
完整 submit_task args 还在主图 checkpoint 里。这个脚本只读 checkpoint，不改库。
"""
from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

from load_config.config import config

THREAD_ID = "1:e04d35a9d16948dda3f433a835a3fc49"
HERE = Path(__file__).resolve().parent


def _postgres_url() -> str:
    pg = (config.get("databases") or {}).get("postgres") or {}
    return (
        f"postgresql://{pg.get('user')}:{pg.get('password')}@"
        f"{pg.get('host')}:{pg.get('port')}/{pg.get('db')}?sslmode=disable"
    )


async def main() -> None:
    async with AsyncPostgresSaver.from_conn_string(_postgres_url()) as check:
        tup = await check.aget_tuple({"configurable": {"thread_id": THREAD_ID}})
        if tup is None:
            raise SystemExit(f"checkpoint 不存在：{THREAD_ID}")
        values = (tup.checkpoint or {}).get("channel_values") or {}
        messages = values.get("messages") or []

    goal = ""
    for message in messages:
        for call in (getattr(message, "tool_calls", None) or []):
            if call.get("name") == "submit_task":
                args = call.get("args") or {}
                goal = str(args.get("task_goal") or "")
    if not goal:
        raise SystemExit("checkpoint 里找不到 submit_task.task_goal")

    # 原始用户消息：两条真正带需求的（排除“没问题/现在什么情况”这类确认）
    originals = []
    for message in messages:
        if message.__class__.__name__ != "HumanMessage":
            continue
        content = message.content if isinstance(message.content, str) else json.dumps(
            message.content, ensure_ascii=False)
        content = content.strip()
        # 排除“没问题/现在什么情况”这类确认；保留正式需求和补充
        if len(content) >= 20:
            originals.append(content)

    (HERE / "task_goal.md").write_text(goal, encoding="utf-8")
    (HERE / "task_original.md").write_text(
        "\n\n---\n\n".join(originals), encoding="utf-8")
    print(f"task_goal.md: {len(goal)} chars")
    print(f"task_original.md: {sum(len(x) for x in originals)} chars, {len(originals)} messages")


if __name__ == "__main__":
    asyncio.run(main())
