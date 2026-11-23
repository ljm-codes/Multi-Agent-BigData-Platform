"""
私有图实时监控：按 worker 线程聚合/转发各专家节点的流式块。

没人看时按“一次专家调用”临时聚合思考链/正文；SSE 连上后先回填已聚合的前缀，
之后逐块实时。缓存用量在 message_end 里从 .output 的 usage/response 元数据取。
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable

from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage, ToolMessage

from SPO.main_agent_state_model import content_text
from Tools.log_settings import LogSetting
from Tools.usage_metrics import normalize_usage

logger = LogSetting.create(__name__)

_MAX_TEXT = 20_000
_BUFFER_TYPES = ("token", "reasoning")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class _Part:
    """同一类增量的聚合（思考链或正文）。"""

    type: str
    parts: list[str] = field(default_factory=list)

    @property
    def text(self) -> str:
        return "".join(self.parts)


@dataclass
class _MessageBuf:
    message_id: str
    agent: str
    parts: list[_Part] = field(default_factory=list)


@dataclass
class _Segment:
    """一次专家调用（dev/analysis/verify）的聚合段。"""

    agent: str
    messages: list[_MessageBuf] = field(default_factory=list)


class RealTimeMonitorPGChunk:
    """按 thread_id 维护 SSE 队列；没人看时把块聚合在 pending 段里。"""

    def __init__(self) -> None:
        self._queues: dict[str, asyncio.Queue] = {}
        self._pending: dict[str, _Segment] = {}

    # ---------- 订阅 ----------
    def subscribe(self, thread_id: str) -> asyncio.Queue:
        """SSE 连上时调用；把已聚合的前缀先塞进队列。"""
        queue = self._queues.get(thread_id)
        if queue is None:
            queue = asyncio.Queue()
            self._queues[thread_id] = queue
        self._flush(thread_id, (queue,))
        return queue

    def unsubscribe(self, thread_id: str) -> None:
        """SSE 断开；之后的块重新聚合。"""
        self._queues.pop(thread_id, None)

    async def get_chunk(self, thread_id: str) -> dict[str, Any]:
        queue = self._queues.get(thread_id)
        if queue is None:
            raise RuntimeError("private graph monitor is not subscribed")
        return await queue.get()

    # ---------- 段/消息 ----------
    def begin_segment(self, thread_id: str, agent: str) -> None:
        self._pending[thread_id] = _Segment(agent=agent)

    def begin_message(self, thread_id: str, agent: str, message_id: str) -> None:
        segment = self._pending.get(thread_id)
        if segment is None:
            segment = self._pending[thread_id] = _Segment(agent=agent)
        if segment.messages and segment.messages[-1].message_id == message_id:
            return
        segment.messages.append(_MessageBuf(message_id=message_id, agent=agent))

    def end_segment(self, thread_id: str, agent: str) -> None:
        """专家调用结束：有订阅者先把尾巴发完；没人看则整段丢弃。"""
        queue = self._queues.get(thread_id)
        if queue is not None:
            self._flush(thread_id, (queue,))
        self._pending.pop(thread_id, None)

    # ---------- 块 ----------
    def put_chunk(self, chunk: dict[str, Any], thread_id: str, agent_name: str) -> None:
        event = {
            **chunk,
            "thread_id": thread_id,
            "agent": agent_name,
            "ts": _now(),
        }
        queue = self._queues.get(thread_id)
        if queue is not None:
            self._flush(thread_id, (queue,))
            queue.put_nowait(event)
            return
        if event.get("type") in _BUFFER_TYPES:
            self._buffer(thread_id, agent_name, event)

    def end_message(
            self,
            thread_id: str,
            agent: str,
            message_id: str,
            *,
            tool_calls: Iterable[dict[str, Any]] | None = None,
            usage: dict[str, Any] | None = None,
            text: str = "",
            provider: str = "",
            model: str = "",
    ) -> None:
        queue = self._queues.get(thread_id)
        if queue is None:
            return
        self._flush(thread_id, (queue,))
        clipped = (text or "")[:_MAX_TEXT]
        queue.put_nowait({
            "type": "message_end",
            "thread_id": thread_id,
            "agent": agent,
            "message_id": message_id,
            "tool_calls": list(tool_calls or []),
            "usage": usage,
            "text": clipped,
            "text_truncated": len(text or "") > _MAX_TEXT,
            "provider": provider,
            "model": model,
            "ts": _now(),
        })

    # ---------- 内部 ----------
    def _buffer(self, thread_id: str, agent: str, event: dict[str, Any]) -> None:
        segment = self._pending.get(thread_id)
        if segment is None:
            segment = self._pending[thread_id] = _Segment(agent=agent)
        message_id = str(event.get("message_id") or "")
        message = segment.messages[-1] if segment.messages else None
        if message is None or (message_id and message.message_id and message_id != message.message_id):
            message = _MessageBuf(message_id=message_id, agent=agent)
            segment.messages.append(message)
        content = str(event.get("content") or "")
        if message.parts and message.parts[-1].type == event["type"]:
            message.parts[-1].parts.append(content)
        else:
            message.parts.append(_Part(type=event["type"], parts=[content]))

    def _flush(self, thread_id: str, queues: Iterable[asyncio.Queue]) -> None:
        segment = self._pending.get(thread_id)
        if segment is None:
            return
        for message in segment.messages:
            for part in message.parts:
                if not part.parts:
                    continue
                event = {
                    "type": part.type,
                    "thread_id": thread_id,
                    "agent": message.agent,
                    "message_id": message.message_id,
                    "content": part.text,
                    "prefix": True,
                    "ts": _now(),
                }
                for queue in queues:
                    queue.put_nowait(event)
                part.parts.clear()


pg_chunk = RealTimeMonitorPGChunk()


def _usage_of(message: Any) -> tuple[dict[str, Any] | None, dict[str, Any], str, str]:
    """合并原始 token_usage 与 usage_metadata，再归一化；缓存命中在这里。"""
    if not isinstance(message, AIMessage):
        return None, {}, "", ""
    meta = getattr(message, "response_metadata", None) or {}
    raw = meta.get("token_usage") if isinstance(meta.get("token_usage"), dict) else {}
    merged = {**(raw or {}), **(getattr(message, "usage_metadata", None) or {})}
    return (
        normalize_usage(merged),
        dict(raw or {}),
        str(meta.get("model_provider") or ""),
        str(meta.get("model_name") or ""),
    )


async def _consume_message(message: Any, thread_id: str, agent: str) -> None:
    message_id = str(getattr(message, "message_id", "") or "") or f"msg-{id(message):x}"
    pg_chunk.begin_message(thread_id, agent, message_id)

    async def text():
        try:
            async for delta in message.text:
                if delta:
                    pg_chunk.put_chunk(
                        {"type": "token", "content": delta, "message_id": message_id},
                        thread_id, agent)
        except Exception as exc:  # noqa: BLE001
            logger.debug("监控 text 消费失败：%s: %s", type(exc).__name__, exc)

    async def reasoning():
        try:
            async for delta in message.reasoning:
                if delta:
                    pg_chunk.put_chunk(
                        {"type": "reasoning", "content": delta, "message_id": message_id},
                        thread_id, agent)
        except Exception as exc:  # noqa: BLE001
            logger.debug("监控 reasoning 消费失败：%s: %s", type(exc).__name__, exc)

    async def tool_calls():
        try:
            async for chunk in message.tool_calls:
                pg_chunk.put_chunk(
                    {"type": "tool_call", "tool_call": chunk, "message_id": message_id},
                    thread_id, agent)
        except Exception as exc:  # noqa: BLE001
            logger.debug("监控 tool_calls 消费失败：%s: %s", type(exc).__name__, exc)

    await asyncio.gather(text(), reasoning(), tool_calls())

    final_calls: list[Any] = []
    try:
        final_calls = list(await message.tool_calls or [])
    except Exception as exc:  # noqa: BLE001
        logger.debug("监控 tool_calls 汇总失败：%s: %s", type(exc).__name__, exc)
    output = None
    try:
        output = await message.output
    except Exception as exc:  # noqa: BLE001
        logger.debug("监控 output 读取失败：%s: %s", type(exc).__name__, exc)
    usage, _raw, provider, model = _usage_of(output)
    pg_chunk.end_message(
        thread_id, agent, message_id,
        tool_calls=final_calls,
        usage=usage,
        text=content_text(getattr(output, "content", "")) if output is not None else "",
        provider=provider,
        model=model,
    )


async def stream_agent_events(
        graph: Any,
        inputs: Any,
        *,
        config: dict[str, Any],
        context: Any,
        thread_id: str,
        agent: str,
) -> tuple[dict[str, Any], list[Any]]:
    """用 v3 投影跑专家图，块进监控；返回 (最终状态, interrupts)。"""
    pg_chunk.begin_segment(thread_id, agent)
    try:
        astream_events = getattr(graph, "astream_events", None)
        if astream_events is None:
            # 测试桩/非 LangGraph 对象没有 v3 投影，退回原调用
            result = await graph.ainvoke(inputs, config=config, context=context)
            result = result if isinstance(result, dict) else {}
            return result, list(result.get("__interrupt__") or [])
        stream = await astream_events(
            inputs, config=config, context=context, version="v3")

        async def consume_messages():
            try:
                async for message in stream.messages:
                    await _consume_message(message, thread_id, agent)
            except Exception as exc:  # noqa: BLE001
                logger.debug("监控 messages 消费失败：%s: %s", type(exc).__name__, exc)

        async def consume_subgraphs():
            try:
                async for subgraph in stream.subgraphs:
                    async for message in subgraph.messages:
                        await _consume_message(message, thread_id, agent)
            except Exception as exc:  # noqa: BLE001
                logger.debug("监控 subgraphs 消费失败：%s: %s", type(exc).__name__, exc)

        async def drain(name: str):
            try:
                async for _ in getattr(stream, name):
                    pass
            except Exception as exc:  # noqa: BLE001
                logger.debug("监控 %s 消费失败：%s: %s", name, type(exc).__name__, exc)

        async with stream:
            await asyncio.gather(
                consume_messages(), consume_subgraphs(),
                drain("values"), drain("lifecycle"),
            )
            output = await stream.output() or {}
            interrupts = list(await stream.interrupts() or ())
        return output, interrupts
    finally:
        pg_chunk.end_segment(thread_id, agent)


def project_messages(
        messages: Iterable[BaseMessage] | None,
        *,
        limit: int = 200,
        max_chars: int = _MAX_TEXT,
) -> tuple[list[dict[str, Any]], int]:
    """checkpoint 的 BaseMessage -> 前端精简消息；usage 在每条 AI 消息上。"""
    all_messages = list(messages or [])
    items: list[dict[str, Any]] = []
    for message in all_messages[-max(1, limit):]:
        if isinstance(message, HumanMessage):
            role = "human"
        elif isinstance(message, AIMessage):
            role = "ai"
        elif isinstance(message, ToolMessage):
            role = "tool"
        elif isinstance(message, SystemMessage):
            role = "system"
        else:
            role = str(getattr(message, "type", "") or "unknown")
        content = content_text(getattr(message, "content", ""))
        reasoning = str((getattr(message, "additional_kwargs", None) or {}).get("reasoning_content") or "")
        usage, raw_usage, provider, model = _usage_of(message)
        item: dict[str, Any] = {
            "id": str(getattr(message, "id", "") or ""),
            "role": role,
            "name": str(getattr(message, "name", "") or ""),
            "content": content[:max_chars],
            "content_truncated": len(content) > max_chars,
            "reasoning": reasoning[:max_chars],
            "reasoning_truncated": len(reasoning) > max_chars,
        }
        if role == "ai":
            item["tool_calls"] = list(getattr(message, "tool_calls", None) or [])
            item["usage"] = usage
            item["usage_raw"] = raw_usage
            item["provider"] = provider
            item["model"] = model
        if role == "tool":
            item["tool_call_id"] = str(getattr(message, "tool_call_id", "") or "")
            item["status"] = str(getattr(message, "status", "") or "")
        items.append(item)
    return items, len(all_messages)
