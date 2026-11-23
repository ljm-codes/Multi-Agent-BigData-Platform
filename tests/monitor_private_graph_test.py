"""私有图监控：聚合/回填、v3 取数、checkpoint 消息投影的离线回归。"""
import operator
import unittest
from typing import Annotated, Any, TypedDict

from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import (
    AIMessage, AIMessageChunk, BaseMessage, HumanMessage, ToolMessage,
)
from langchain_core.outputs import ChatGenerationChunk
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from Tasks.monitor_private_graph_chunk import (
    pg_chunk, project_messages, stream_agent_events,
)


class _State(TypedDict):
    messages: Annotated[list[BaseMessage], operator.add]


class _FakeReasonModel(BaseChatModel):
    """先思考链、再正文、最后带 usage 的假流式模型。"""

    @property
    def _llm_type(self) -> str:
        return "fake-reason"

    def _generate(self, messages, stop=None, run_manager=None, **kwargs):  # noqa: ANN001
        raise RuntimeError("only streaming")

    async def _astream(self, messages, stop=None, run_manager=None, **kwargs):  # noqa: ANN001
        for text in ("think-1", "think-2"):
            chunk = AIMessageChunk(content="")
            chunk.additional_kwargs["reasoning_content"] = text
            yield ChatGenerationChunk(message=chunk)
        for text in ("hello ", "world"):
            yield ChatGenerationChunk(message=AIMessageChunk(content=text))
        # DeepSeek 形态：缓存命中只在原始 token_usage 里，usage_metadata 没有明细
        yield ChatGenerationChunk(message=AIMessageChunk(
            content="",
            usage_metadata={
                "input_tokens": 100, "output_tokens": 5, "total_tokens": 105,
            },
            response_metadata={
                "token_usage": {
                    "prompt_tokens": 100, "completion_tokens": 5, "total_tokens": 105,
                    "prompt_cache_hit_tokens": 80, "prompt_cache_miss_tokens": 20,
                },
                "model_name": "deepseek-flash",
            },
        ))


def _drain(queue) -> list[dict[str, Any]]:
    items = []
    while not queue.empty():
        items.append(queue.get_nowait())
    return items


class MonitorAggregationTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.thread_id = f"test:{self._testMethodName}"

    async def asyncTearDown(self):
        pg_chunk.unsubscribe(self.thread_id)

    def _put(self, kind: str, content: str, message_id: str = "m1"):
        pg_chunk.put_chunk(
            {"type": kind, "content": content, "message_id": message_id},
            self.thread_id, "data_develop")

    def test_unwatched_prefix_is_flushed_on_subscribe(self):
        pg_chunk.begin_segment(self.thread_id, "data_develop")
        pg_chunk.begin_message(self.thread_id, "data_develop", "m1")
        self._put("reasoning", "think-1")
        self._put("reasoning", "think-2")
        self._put("token", "hello ")
        self._put("token", "world")

        queue = pg_chunk.subscribe(self.thread_id)
        events = _drain(queue)
        self.assertEqual([e["type"] for e in events], ["reasoning", "token"])
        self.assertEqual(events[0]["content"], "think-1think-2")
        self.assertEqual(events[1]["content"], "hello world")
        self.assertTrue(all(e["prefix"] for e in events))

        self._put("token", "!")
        live = queue.get_nowait()
        self.assertEqual(live["content"], "!")
        self.assertNotIn("prefix", live)

    def test_unwatched_segment_is_dropped(self):
        pg_chunk.begin_segment(self.thread_id, "data_develop")
        pg_chunk.begin_message(self.thread_id, "data_develop", "m1")
        self._put("token", "nobody sees this")
        pg_chunk.end_segment(self.thread_id, "data_develop")

        queue = pg_chunk.subscribe(self.thread_id)
        self.assertEqual(_drain(queue), [])

    def test_reconnect_flushes_only_tail(self):
        queue = pg_chunk.subscribe(self.thread_id)
        self._put("token", "A")
        self.assertEqual(queue.get_nowait()["content"], "A")

        pg_chunk.unsubscribe(self.thread_id)
        self._put("token", "B")
        queue = pg_chunk.subscribe(self.thread_id)
        tail = _drain(queue)
        self.assertEqual([(e["content"], e["prefix"]) for e in tail], [("B", True)])

        self._put("token", "C")
        self.assertEqual(queue.get_nowait()["content"], "C")

    def test_message_end_usage_only_when_watched(self):
        pg_chunk.end_message(
            self.thread_id, "data_develop", "m1",
            usage={"cache_read": 80, "hit_rate": 80.0}, text="done")
        queue = pg_chunk.subscribe(self.thread_id)
        self.assertEqual(_drain(queue), [])

        pg_chunk.end_message(
            self.thread_id, "data_develop", "m1",
            usage={"cache_read": 80, "hit_rate": 80.0}, text="done")
        events = _drain(queue)
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["type"], "message_end")
        self.assertEqual(events[0]["usage"]["cache_read"], 80)


class StreamAgentEventsTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.thread_id = f"test:{self._testMethodName}"

    async def asyncTearDown(self):
        pg_chunk.unsubscribe(self.thread_id)

    async def test_streams_reasoning_text_and_usage(self):
        model = _FakeReasonModel()

        async def node(state):
            return {"messages": [await model.ainvoke(state["messages"])]}

        builder = StateGraph(_State)
        builder.add_node("model", node)
        builder.add_edge(START, "model")
        builder.add_edge("model", END)
        graph = builder.compile(checkpointer=InMemorySaver())

        queue = pg_chunk.subscribe(self.thread_id)
        output, interrupts = await stream_agent_events(
            graph, {"messages": []},
            config={"configurable": {"thread_id": "inner"}},
            context=None, thread_id=self.thread_id, agent="data_develop",
        )
        events = _drain(queue)
        self.assertEqual(len(output.get("messages") or []), 1)
        self.assertEqual(interrupts, [])
        self.assertEqual(
            [e["type"] for e in events],
            ["reasoning", "reasoning", "token", "token", "message_end"],
        )
        end = events[-1]
        self.assertEqual(end["text"], "hello world")
        self.assertEqual(end["usage"]["cache_read"], 80)
        self.assertEqual(end["usage"]["hit_rate"], 80.0)
        self.assertEqual(end["model"], "deepseek-flash")

    async def test_interrupt_is_returned(self):
        async def node(state):
            answer = interrupt({"q": "pass?"})
            return {"messages": [AIMessage(content=f"got {answer}")]}

        builder = StateGraph(_State)
        builder.add_node("ask", node)
        builder.add_edge(START, "ask")
        builder.add_edge("ask", END)
        graph = builder.compile(checkpointer=InMemorySaver())

        output, interrupts = await stream_agent_events(
            graph, {"messages": []},
            config={"configurable": {"thread_id": "inner-int"}},
            context=None, thread_id=self.thread_id, agent="code_verify",
        )
        self.assertTrue(interrupts)
        result = {**output, "__interrupt__": interrupts}
        self.assertIn("__interrupt__", result)


class ProjectMessagesTest(unittest.TestCase):
    def test_roles_usage_truncation_and_limit(self):
        human = HumanMessage(content="go", id="h1")
        ai = AIMessage(
            content=[{"type": "text", "text": "hello world"}],
            id="a1",
            tool_calls=[{"name": "write_code", "args": {"x": 1}, "id": "call1"}],
            usage_metadata={
                "input_tokens": 100, "output_tokens": 5, "total_tokens": 105,
                "input_token_details": {"cache_read": 80},
            },
            additional_kwargs={"reasoning_content": "think"},
        )
        tool = ToolMessage(content="ok", tool_call_id="call1", name="write_code",
                           status="success", id="t1")

        items, total = project_messages([human, ai, tool], limit=2, max_chars=5)
        self.assertEqual(total, 3)
        self.assertEqual([item["role"] for item in items], ["ai", "tool"])
        self.assertEqual(items[0]["content"], "hello")
        self.assertTrue(items[0]["content_truncated"])
        self.assertEqual(items[0]["reasoning"], "think")
        self.assertEqual(items[0]["tool_calls"][0]["name"], "write_code")
        self.assertEqual(items[0]["usage"]["cache_read"], 80)
        self.assertEqual(items[1]["tool_call_id"], "call1")
        self.assertEqual(items[1]["status"], "success")


if __name__ == "__main__":
    unittest.main()
