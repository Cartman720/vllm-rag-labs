import json
import uuid
from collections.abc import AsyncIterable, Sequence
from datetime import timedelta
from typing import TypedDict

import redis.asyncio as redis
from pydantic import BaseModel
from pydantic_ai import AgentStreamEvent, ModelMessagesTypeAdapter, RunContext
from pydantic_ai.durable_exec.temporal import (
    PydanticAIWorkflow,
    TemporalAgent,
)
from pydantic_ai import (
    FinalResultEvent,
    FunctionToolCallEvent,
    FunctionToolResultEvent,
    PartDeltaEvent,
    PartEndEvent,
    PartStartEvent,
    TextPart,
    TextPartDelta,
    ThinkingPart,
    ThinkingPartDelta,
)
from temporalio import workflow

from agent.chat_agent import agent, StreamDeps
from worker.config import REDIS_URL

# Activity names (strings) to avoid importing db/activities in the workflow sandbox.
UPDATE_MESSAGE_STATUS = "update_message_status"
UPDATE_ASSISTANT_MESSAGE_CONTENT = "update_assistant_message_content"
GET_CHAT_HISTORY = "get_chat_history"
PUSH_FINAL_STREAM_STATE = "push_final_stream_state"


class ChatMessageInput(BaseModel):
    id: uuid.UUID
    content: str = ""
    thread_id: uuid.UUID
    role: str


TASK_QUEUE = "chat-task-queue"


class _StreamState(TypedDict):
    text: str
    thinking: str
    tool_calls: list[dict[str, object]]
    tool_results: list[dict[str, object]]
    parts: list[dict[str, object]]
    status: str


def _accumulate_event(state: _StreamState, event: AgentStreamEvent) -> None:
    """Update accumulated state from a single event."""
    if isinstance(event, PartStartEvent):
        state["parts"].append(
            {"index": event.index, "type": type(event.part).__name__}
        )
        if isinstance(event.part, TextPart) and event.part.content:
            state["text"] = event.part.content
        elif isinstance(event.part, ThinkingPart) and event.part.content:
            state["thinking"] = event.part.content
    elif isinstance(event, PartDeltaEvent):
        if isinstance(event.delta, TextPartDelta):
            state["text"] += event.delta.content_delta or ""
        elif isinstance(event.delta, ThinkingPartDelta):
            state["thinking"] += event.delta.content_delta or ""
    elif isinstance(event, PartEndEvent):
        if isinstance(event.part, TextPart):
            state["text"] = event.part.content or ""
        elif isinstance(event.part, ThinkingPart):
            state["thinking"] = event.part.content or ""
    elif isinstance(event, FunctionToolCallEvent):
        state["tool_calls"].append(
            {
                "tool_name": event.part.tool_name,
                "args": event.part.args,
                "tool_call_id": event.part.tool_call_id,
            }
        )
    elif isinstance(event, FunctionToolResultEvent):
        state["tool_results"].append(
            {"tool_call_id": event.tool_call_id, "result": event.result.content}
        )
    elif isinstance(event, FinalResultEvent):
        state["status"] = "completed"


async def _event_stream_handler(
    run_context: RunContext[StreamDeps],
    event_stream: AsyncIterable[AgentStreamEvent],
) -> None:
    """Stream accumulated text chunk-by-chunk to Redis. Each push has old + new words."""
    deps = run_context.deps
    state: _StreamState = {
        "text": "",
        "thinking": "",
        "tool_calls": [],
        "tool_results": [],
        "parts": [],
        "status": "streaming",
    }
    client = redis.Redis.from_url(deps.redis_url)
    try:
        async for event in event_stream:
            prev_text = state["text"]
            _accumulate_event(state, event)
            if state["text"] != prev_text:
                payload = json.dumps({"text": state["text"], "status": "streaming"})
                await client.xadd(deps.stream_key, {"data": payload})
        payload = json.dumps({"text": state["text"], "status": "completed"})
        await client.xadd(deps.stream_key, {"data": payload})
    finally:
        await client.aclose()


temporal_agent = TemporalAgent(
    agent,
    event_stream_handler=_event_stream_handler,
)


@workflow.defn
class ChatAgentWorkflow(PydanticAIWorkflow):
    __pydantic_ai_agents__: Sequence[TemporalAgent[StreamDeps, str]] = [
        temporal_agent
    ]

    @workflow.run
    async def run(
        self,
        user_message: ChatMessageInput,
        assistant_message: ChatMessageInput,
    ) -> str:
        stream_key = (
            f"chat-{assistant_message.thread_id}-{user_message.id}-{assistant_message.id}"
        )

        await workflow.execute_activity(
            UPDATE_MESSAGE_STATUS,
            args=[str(assistant_message.id), "processing"],
            start_to_close_timeout=timedelta(seconds=5),
        )

        chat_messages = await workflow.execute_activity(
            GET_CHAT_HISTORY,
            args=[assistant_message.thread_id],
            start_to_close_timeout=timedelta(seconds=5),
        )

        message_history = ModelMessagesTypeAdapter.validate_python(
            chat_messages
        )  # type: ignore[reportAny]

        result = await temporal_agent.run(
            user_prompt=user_message.content,
            message_history=message_history,
            deps=StreamDeps(stream_key=stream_key, redis_url=REDIS_URL),
        )

        await workflow.execute_activity(
            PUSH_FINAL_STREAM_STATE,
            args=[stream_key, REDIS_URL, result.output],
            start_to_close_timeout=timedelta(seconds=5),
        )

        await workflow.execute_activity(
            UPDATE_ASSISTANT_MESSAGE_CONTENT,
            args=[str(assistant_message.id), result.output],
            start_to_close_timeout=timedelta(seconds=30),
        )

        return result.output
