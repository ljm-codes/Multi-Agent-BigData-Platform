"""环检测纯函数：步签名、滑窗判环。"""
from __future__ import annotations

import hashlib
import json
import re
from typing import Any

_TS_RE = re.compile(
    r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?")
_UUID_RE = re.compile(
    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b")
_DROP_KEYS = {"timestamp", "time", "created_at", "updated_at",
              "request_id", "trace_id", "started_at", "finished_at"}


def normalize(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): normalize(val) for key, val in sorted(value.items())
                if str(key).lower() not in _DROP_KEYS}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    if isinstance(value, str):
        value = _TS_RE.sub("<ts>", value)
        value = _UUID_RE.sub("<uuid>", value)
        return value
    return value


def trace_signature(trace: Any) -> str:
    """(tool, norm_args, result_digest, status, phase) -> sha1。"""
    output = getattr(trace, "output", None)
    result_digest = hashlib.sha1(
        str(output or "").encode("utf-8", errors="ignore")).hexdigest()
    payload = {
        "tool": str(getattr(trace, "tool", "") or ""),
        "args": normalize(getattr(trace, "args", {}) or {}),
        "result": result_digest,
        "status": str(getattr(trace, "status", "") or ""),
        "phase": "tool",
    }
    return hashlib.sha1(json.dumps(
        payload, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()


def detect_cycle(window: list[dict[str, Any]], max_period: int = 25) -> dict[str, Any] | None:
    """最近 2p 步成对相等则成一个环；end_step 用全局 tool_trace.id。"""
    sigs = [str(item.get("sig") or "") for item in window]
    n = len(sigs)
    for period in range(1, min(max_period, n // 2) + 1):
        if sigs[-period:] == sigs[-2 * period:-period]:
            return {
                "period": period,
                "cycle_hash": hashlib.sha1(
                    "|".join(sigs[-period:]).encode("utf-8")).hexdigest(),
                "end_step": int(window[-1].get("step") or 0),
            }
    return None
