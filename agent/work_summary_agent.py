"""worker 私有图的 summary agent。

- 独立 create_agent + thread：`task:<task_id>:run:<run_id>:summary`；
  初次输入 dev/verify 报告，后续 router 可继续在同一 thread 上询问细节。
- 只产 summary md；work.report / task.status 的落库仍由 supervisor 代码完成。
"""
from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, cast

from langchain.agents import create_agent
from langchain.chat_models import init_chat_model
from langchain_core.messages import HumanMessage, SystemMessage

from SPO.main_agent_state_model import MainStateContext, content_text
from Tools.log_settings import LogSetting
from load_config.config import config, get_model_params

logger = LogSetting.create(__name__)

_model_config = config.get("model") or {}
_summary_model = init_chat_model(
    model=_model_config.get("name"),
    **get_model_params(),
)

with open(Path(__file__).parent / "prompt" / "work_summary.md", "r", encoding="utf-8") as f:
    _summary_prompt = f.read()

_MAX_REPORT = 12000
summary_agent = None


def summary_thread_id(task_id: str, run_id: str) -> str:
    return f"task:{task_id}:run:{run_id}:summary"


def compile_summary_agent(checkpointer=None) -> None:
    """worker 图编译时调用；和私图共用同一个 checkpointer。"""
    global summary_agent
    summary_agent = create_agent(
        model=cast("ChatModel", _summary_model),
        system_prompt=_summary_prompt,
        context_schema=cast("ContextT", MainStateContext),
        checkpointer=checkpointer,
        name="work_summary",
    )


def _clip(text: Any, limit: int = _MAX_REPORT) -> str:
    return str(text or "").strip()[:limit]


_VERIFY_CLASSIFIER_PROMPT = """判断给定回答是否包含“验证结果”。
算：验证通过/失败/未通过、测试用例结论、验证报告里的失败原因或遗留问题。
不算：只有数值、条数、吞吐、耗时等指标；只说“未验证”；只讲开发进度或任务状态。
只输出 JSON：{"includes_verification": true} 或 {"includes_verification": false}。"""


def _parse_flag(text: str) -> bool | None:
    matched = re.search(
        r'["\']?includes_verification["\']?\s*:\s*(true|false)',
        text or "", flags=re.I)
    if matched:
        return matched.group(1).lower() == "true"
    lowered = (text or "").strip().lower()
    if lowered.startswith("true"):
        return True
    if lowered.startswith("false"):
        return False
    return None


def _fallback_has_verification(text: str) -> bool:
    text = text or ""
    if "未验证" in text and not re.search(
            r"验证(通过|失败|未通过)|测试用例|shallow|deep", text, re.I):
        return False
    return bool(re.search(
        r"验证(通过|失败|未通过)|测试用例|浅层验证|深层验证|shallow|deep",
        text, flags=re.I))


async def answer_includes_verification(answer: str) -> bool:
    """判断一次返回给用户的 answer 是否包含验证结果；数值指标不算。"""
    text = _clip(answer, 8000)
    if not text:
        return False
    try:
        result = await _summary_model.ainvoke([
            SystemMessage(content=_VERIFY_CLASSIFIER_PROMPT),
            HumanMessage(content=f"回答：\n{text}"),
        ])
        parsed = _parse_flag(content_text(result.content))
        if parsed is not None:
            return parsed
    except Exception as exc:  # noqa: BLE001
        logger.warning("判断验证结果失败，使用兜底规则：%s: %s",
                       type(exc).__name__, exc)
    return _fallback_has_verification(text)


def _fallback_summary(
        task: dict[str, Any], dev_report: str, verify_report: str,
        verification: dict[str, Any], analysis_report: str = "",
) -> str:
    implementation = analysis_report or dev_report
    lines = [f"# {task.get('title') or '任务总结'}", "", "## 做了什么",
             implementation or "未提供开发/分析报告"]
    lines += ["", "## 验证结果"]
    if verification:
        lines.append(f"- passed={verification.get('passed')!r}, "
                     f"status={verification.get('status')!r}")
        for stage in ("shallow", "deep"):
            if isinstance(verification.get(stage), dict):
                lines.append(f"- {stage}: "
                             f"{json.dumps(verification[stage], ensure_ascii=False, default=str)[:1500]}")
    else:
        lines.append("未提供验证结论")
    lines += ["", "## 验证报告", verify_report or "未提供验证报告"]
    if verification.get("passed") is True:
        lines += ["", "## 建议", "验证通过，无遗留阻塞项。"]
    else:
        lines += ["", "## 建议", "验证未通过或未完成时，请按验证报告中的失败项重新执行。"]
    return "\n".join(lines)


def _headline(text: str, task: dict[str, Any]) -> str:
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        cleaned = stripped.lstrip("-*0123456789.、) ").strip()
        if cleaned:
            return cleaned[:200]
    return str(task.get("title") or "任务完成")[:200]


async def summarize_worker_result(
        state: dict[str, Any], *,
        thread_id: str = "", context: MainStateContext | None = None,
) -> dict[str, Any]:
    """summary 节点：把 dev/verify 报告写进 summary agent 的 thread，并产 summary。"""
    task = state.get("task") or {}
    dev_report = _clip(state.get("dev_report"))
    analysis_report = _clip(state.get("analysis_report"))
    verify_report = _clip(state.get("verify_report") or state.get("desc"))
    verification = state.get("verification") if isinstance(
        state.get("verification"), dict) else {}
    implementation_label = "分析报告" if analysis_report else "开发报告"
    implementation = analysis_report or dev_report
    human = (
        f"任务标题：{task.get('title') or ''}\n"
        f"任务目标：{task.get('goal') or ''}\n"
        f"验收标准：{task.get('acceptance') or ''}\n\n"
        f"{implementation_label}：\n{implementation or '（无）'}\n\n"
        f"验证报告：\n{verify_report or '（无）'}\n\n"
        f"验证结论：{json.dumps(verification, ensure_ascii=False, default=str)[:3000]}"
    )
    text = ""
    if summary_agent is not None and thread_id:
        try:
            result = await summary_agent.ainvoke(
                {"messages": [HumanMessage(content=human)]},
                config={"configurable": {"thread_id": thread_id}},
                context=context,
            )
            messages = result.get("messages") if isinstance(result, dict) else None
            if messages:
                text = content_text(messages[-1].content).strip()
        except Exception as exc:  # noqa: BLE001
            logger.warning("summary agent 调用失败，使用兜底摘要：%s: %s",
                           type(exc).__name__, exc)
    if not text:
        text = _fallback_summary(
            task, dev_report, verify_report, verification,
            analysis_report=analysis_report,
        )
    covers_verify = (await answer_includes_verification(text)
                     if (verify_report or verification) else False)
    return {
        "summary_md": text,
        "summary_headline": _headline(text, task),
        "summary_thread_id": thread_id,
        "summary_covers_verify": covers_verify,
    }


async def ask_summary(
        thread_id: str, question: str,
        context: MainStateContext | None = None,
) -> str:
    """router/任务板问 summary 的入口；同一 thread 保留初始报告上下文。"""
    if summary_agent is None or not thread_id or not question.strip():
        return ""
    try:
        result = await summary_agent.ainvoke(
            {"messages": [HumanMessage(content=question.strip())]},
            config={"configurable": {"thread_id": thread_id}},
            context=context,
        )
        messages = result.get("messages") if isinstance(result, dict) else None
        if messages:
            return content_text(messages[-1].content).strip()
    except Exception as exc:  # noqa: BLE001
        logger.warning("ask_summary 失败：%s: %s", type(exc).__name__, exc)
    return ""
