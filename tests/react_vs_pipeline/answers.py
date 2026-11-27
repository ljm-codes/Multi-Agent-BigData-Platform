"""无人值守答复：info_inquiry 选 router 自己建议的默认项，避免空泛答复卡住流程。"""
from __future__ import annotations

from typing import Any


def info_replies(value: dict[str, Any]) -> list[dict[str, str]]:
    out: list[dict[str, str]] = []
    for item in value.get("info_inquiry") or []:
        suggestions = item.get("suggestion") or []
        index = item.get("suggestion_index")
        try:
            index = int(index)
        except (TypeError, ValueError):
            index = 0
        chosen = ""
        if suggestions and 0 <= index < len(suggestions):
            chosen = str(suggestions[index])
        elif suggestions:
            chosen = str(suggestions[0])
        reply = (f"采用你建议的方案：{chosen}" if chosen
                 else "按任务要求实现；没有明确要求时选择最保守、最通用的做法")
        out.append({"question": str(item.get("question") or ""), "reply": reply})
    return out
