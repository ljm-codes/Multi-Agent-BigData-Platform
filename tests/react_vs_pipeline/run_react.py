"""跑 ReAct 单 Agent 实验，记录产物 / token / 工具调用。

示例：
    python tests/react_vs_pipeline/run_react.py --dry-run
    python tests/react_vs_pipeline/run_react.py --project-name react-itemcf --timeout 5400
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
import time
import traceback
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

from langchain_core.messages import AIMessage, HumanMessage
from langgraph.types import Command

from SPO.main_agent_state_model import MainStateContext, content_text
from tests.react_vs_pipeline.react_agent import (
    UsageMonitor, auto_answer, build_agent, initial_state, interrupt_value,
    last_ai_text, serialize_messages, tool_stats, usage_of_messages,
)

HERE = Path(__file__).resolve().parent


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--task-file", default="", help="默认用 task_goal.md + task_original.md")
    parser.add_argument("--project-name", default="react-itemcf")
    parser.add_argument("--project-id", default="", help="可选；有 workspace 时传，用于环境资源")
    parser.add_argument("--create-workspace", action="store_true",
                        help="没有 project_id 时创建一个专用 workspace（不建 task）")
    parser.add_argument("--repair", action="store_true",
                        help="修复现有项目：跳过 initialize_project，复用现有目录")
    parser.add_argument("--date", default=datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d"))
    parser.add_argument("--user-id", default="1")
    parser.add_argument("--thread-id", default="")
    # 不设步数上限（用户要求）：给一个足够大的值，等价于不限制
    parser.add_argument("--recursion-limit", type=int, default=100000)
    # 0 = 不设墙钟超时；>0 才启用
    parser.add_argument("--timeout", type=float, default=0.0)
    parser.add_argument("--max-resumes", type=int, default=3)
    # 完成重试：等价于 worker 图的 attempt/节点重试；不是步数/token 上限
    parser.add_argument("--max-continues", type=int, default=20)
    parser.add_argument("--seed-resources-from", default="",
                        help="initialize_project 成功后拷贝环境资源的来源目录")
    parser.add_argument("--no-mcp", action="store_true")
    parser.add_argument("--no-thinking", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--output-dir", default="")
    return parser.parse_args()


def load_task(task_file: str) -> str:
    if task_file:
        return Path(task_file).read_text(encoding="utf-8")
    goal = (HERE / "task_goal.md").read_text(encoding="utf-8").strip()
    original = (HERE / "task_original.md").read_text(encoding="utf-8").strip()
    return (
        f"{goal}\n\n"
        f"【用户原始需求（逐字保留，不得删减/改写）】\n{original}"
    )


async def create_react_workspace(
        admin_id: int, *, app_type: str, title: str, description: str,
) -> str:
    """建一个只有 workspace、没有 task 的实验工作区；supervisor 不会领。"""
    from datetime import datetime, timezone
    from uuid import uuid4

    from SPO.work_model import WorkWorkspace
    from Tools.db import AsyncSessionLocal

    workspace_id = str(uuid4())
    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as session:
        session.add(WorkWorkspace(
            workspace_id=workspace_id,
            admin_id=int(admin_id),
            app_type=app_type,
            title=(title or "")[:128] or "ReAct 实验工作区",
            description=description or "",
            status="active",
            verify_status="unknown",
            summary="",
            settings={},
            created_at=now,
            updated_at=now,
        ))
        await session.commit()
    return workspace_id


def project_flags(root: Path, date: str, project_name: str) -> tuple[bool, bool]:
    """返回 (有主类, 有测试)。只做文件级检查，真正构建由外部验收再跑。"""
    if not project_name:
        return False, False
    base = root / "tmp_code" / "flink" / date / project_name
    if not base.exists():
        return False, False
    has_main = False
    for path in base.glob("src/main/java/**/*.java"):
        try:
            if "public static void main" in path.read_text(encoding="utf-8", errors="ignore"):
                has_main = True
                break
        except OSError:
            continue
    has_tests = any(base.glob("src/test/**/*.java"))
    return has_main, has_tests


def completion_gap(
        messages: list, root: Path, date: str, project_name: str,
) -> str:
    """返回未完成原因；空串表示可收尾。"""
    last = messages[-1] if messages else None
    if not isinstance(last, AIMessage):
        return "上一轮没有给出最终回答"
    text = content_text(getattr(last, "content", "")).strip()
    if not text:
        return "上一轮返回了空消息"
    if text.startswith("[系统]") or "上一次工具调用参数格式错误" in text:
        return "上一次工具调用参数格式错误后没有继续"
    has_main, has_tests = project_flags(root, date, project_name)
    if not has_main:
        return "项目里还没有主类（public static void main）"
    if not has_tests:
        return "项目里还没有测试代码"
    return ""


async def main() -> int:
    args = parse_args()
    task_text = load_task(args.task_file)
    thread_id = args.thread_id or f"react-experiment:{int(time.time())}"
    context = MainStateContext(
        thread_id=thread_id,
        user_id=args.user_id,
        app_type="flink",
        date=args.date,
    )

    print(f"[build] task={len(task_text)} chars project={args.project_name} date={args.date}")
    agent, tools = await build_agent(
        thinking=not args.no_thinking,
        use_mcp=not args.no_mcp,
        seed_resources_from=args.seed_resources_from or None,
    )
    print(f"[build] tools={len(tools)} thinking={not args.no_thinking}")
    if args.dry_run:
        for tool in tools:
            print(f"  - {tool.name}")
        print("[dry-run] agent built, no model call")
        return 0

    out_dir = Path(args.output_dir) if args.output_dir else (
        HERE / "runs" / datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y%m%d-%H%M%S"))
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "task.md").write_text(task_text, encoding="utf-8")

    project_id = args.project_id
    if not project_id and args.create_workspace:
        try:
            project_id = await create_react_workspace(
                int(args.user_id),
                app_type="flink",
                title=f"ReAct 实验 {args.project_name}",
                description=task_text[:2000],
            )
            print(f"[workspace] created {project_id}")
        except Exception as exc:  # noqa: BLE001
            print(f"[warn] workspace 创建失败：{type(exc).__name__}: {exc}")

    state = initial_state(
        task_text,
        project_name=args.project_name,
        project_id=project_id,
        date=args.date,
        task_id=f"react-{int(time.time())}",
        run_id=f"react-run-{int(time.time())}",
        is_repair=args.repair,
    )
    monitor = UsageMonitor()
    cfg = {
        "configurable": {"thread_id": thread_id},
        "recursion_limit": args.recursion_limit,
        "callbacks": [monitor],
    }

    started = time.monotonic()
    inputs: object = state
    result: dict = {}
    interrupted = False
    resumes = 0
    continues = 0
    gap = ""
    error = ""
    try:
        while True:
            call = agent.ainvoke(inputs, config=cfg, context=context)
            if args.timeout and args.timeout > 0:
                remaining = args.timeout - (time.monotonic() - started)
                if remaining <= 0:
                    raise asyncio.TimeoutError
                result = await asyncio.wait_for(call, timeout=remaining)
            else:
                result = await call
            payload = result.get("__interrupt__") if isinstance(result, dict) else None
            if payload:
                interrupted = True
                if resumes >= args.max_resumes:
                    error = "max_resumes_exceeded"
                    break
                value = interrupt_value(payload)
                answer = auto_answer(value)
                resumes += 1
                print(f"[interrupt] {str(value)[:200]} -> auto answer {str(answer)[:120]}")
                inputs = Command(resume=answer)
                continue

            messages_now = list(result.get("messages") or []) if isinstance(result, dict) else []
            project_now = str(
                (result.get("project_name") if isinstance(result, dict) else "")
                or args.project_name
            )
            gap = completion_gap(messages_now, ROOT, args.date, project_now)
            if not gap:
                break
            if continues >= args.max_continues:
                error = f"incomplete: {gap}"
                break
            continues += 1
            print(f"[continue] {gap} -> retry {continues}/{args.max_continues}")
            inputs = {"messages": [HumanMessage(content=(
                f"[系统] 任务尚未完成：{gap}。请继续在当前项目里完成主类、Hive 写入、"
                "ItemCF 推荐和测试，并实际运行编译/测试；不要只回复说明，"
                "也不要重复已经完成的内容。"
            ))]}
    except asyncio.TimeoutError:
        error = "timeout"
    except Exception as exc:  # noqa: BLE001
        error = f"{type(exc).__name__}: {exc}"
        traceback.print_exc()

    elapsed = round(time.monotonic() - started, 1)
    messages = list((result or {}).get("messages") or [])
    snapshot_values: dict = {}
    if not messages:
        try:
            snapshot = await agent.aget_state(cfg)
            snapshot_values = snapshot.values or {}
            messages = list(snapshot_values.get("messages") or [])
        except Exception:
            messages = []

    final_text = last_ai_text(messages)
    usage = usage_of_messages(messages)
    stats = tool_stats(messages)
    actual_project = str(
        (result.get("project_name") if isinstance(result, dict) else "")
        or snapshot_values.get("project_name")
        or args.project_name
    )
    actual_project_id = str(
        (result.get("project_id") if isinstance(result, dict) else "")
        or snapshot_values.get("project_id")
        or args.project_id
    )
    summary = {
        "thread_id": thread_id,
        "project_name": actual_project,
        "project_id": actual_project_id,
        "date": args.date,
        "elapsed_seconds": elapsed,
        "interrupted": interrupted,
        "resumes": resumes,
        "error": error,
        "complete": not error and not gap,
        "incomplete_reason": gap,
        "continues": continues,
        "usage": usage,
        "usage_monitor": {
            "calls": monitor.calls,
            "input_tokens": monitor.input_tokens,
            "output_tokens": monitor.output_tokens,
        },
        "tool_stats": stats,
        "messages": len(messages),
        "final_text": final_text,
    }
    (out_dir / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8")
    (out_dir / "transcript.json").write_text(
        json.dumps(serialize_messages(messages), ensure_ascii=False, indent=2),
        encoding="utf-8")
    (out_dir / "final.md").write_text(final_text or "", encoding="utf-8")

    print(json.dumps({
        k: summary[k] for k in (
            "elapsed_seconds", "interrupted", "resumes", "continues",
            "error", "complete", "incomplete_reason",
            "usage", "usage_monitor", "tool_stats", "messages",
        )
    }, ensure_ascii=False, indent=2))
    print(f"[done] artifacts: {out_dir}")
    print(f"[done] project: {ROOT / 'tmp_code' / 'flink' / args.date / actual_project}")
    return 0 if not error and not gap else 1


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
