from pprint import pprint
import uuid
from collections.abc import AsyncIterable, Sequence
from datetime import timedelta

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
    PartStartEvent,
    TextPartDelta,
    ThinkingPartDelta,
    ToolCallPartDelta,
)

from temporalio import workflow

from agent.chat_agent import agent

# Activity names (strings) to avoid importing db/activities in the workflow sandbox.
UPDATE_MESSAGE_STATUS = "update_message_status"
UPDATE_ASSISTANT_MESSAGE_CONTENT = "update_assistant_message_content"
GET_CHAT_HISTORY = "get_chat_history"


class ChatMessageInput(BaseModel):
    id: uuid.UUID
    content: str = ""
    thread_id: uuid.UUID
    role: str


TASK_QUEUE = "chat-task-queue"

temporal_agent = TemporalAgent(agent)


async def handle_event(event: AgentStreamEvent):
    if isinstance(event, PartStartEvent):
        print(f"[Request] Starting part {event.index}: {event.part!r}")
    elif isinstance(event, PartDeltaEvent):
        if isinstance(event.delta, TextPartDelta):
            print(
                f"[Request] Part {event.index} text delta: {event.delta.content_delta!r}"
            )
        elif isinstance(event.delta, ThinkingPartDelta):
            print(
                f"[Request] Part {event.index} thinking delta: {event.delta.content_delta!r}"
            )
    elif isinstance(event, FunctionToolCallEvent):
        print(
            f"[Tools] The LLM calls tool={event.part.tool_name!r} with args={event.part.args} (tool_call_id={event.part.tool_call_id!r})"
        )
    elif isinstance(event, FunctionToolResultEvent):
        print(
            f"[Tools] Tool call {event.tool_call_id!r} returned => {event.result.content}"
        )
    elif isinstance(event, FinalResultEvent):
        print(
            f"[Result] The model starting producing a final result (tool_name={event.tool_name})"
        )


async def event_stream_handler(
    _: RunContext,
    event_stream: AsyncIterable[AgentStreamEvent],
):
    async for event in event_stream:
        await handle_event(event)


@workflow.defn
class ChatAgentWorkflow(PydanticAIWorkflow):
    __pydantic_ai_agents__: Sequence[TemporalAgent] = [temporal_agent]

    @workflow.run
    async def run(
        self,
        user_message: ChatMessageInput,
        assistant_message: ChatMessageInput,
    ) -> str:
        await workflow.execute_activity(
            UPDATE_MESSAGE_STATUS,
            args=[str(assistant_message.id), "processing"],
            start_to_close_timeout=timedelta(seconds=5),
        )

        chat_messages = await workflow.execute_activity(
            GET_CHAT_HISTORY,
            args=[assistant_message.thread_id],
            start_to_close_timeout=timedelta(seconds=5),
        ) # type: ignore[reportAny]
        
        message_history = ModelMessagesTypeAdapter.validate_python(chat_messages)

        pprint(message_history)

        result = await temporal_agent.run(
            user_prompt=user_message.content,
            message_history=message_history,
            event_stream_handler=event_stream_handler,
        )

        await workflow.execute_activity(
            UPDATE_ASSISTANT_MESSAGE_CONTENT,
            args=[str(assistant_message.id), result.output],
            start_to_close_timeout=timedelta(seconds=30),
        )

        return result.output
