import uuid

from pydantic_core import to_jsonable_python
from sqlalchemy.sql import select, update
from temporalio import activity

from db import Message, MessageStatus
from db.base import AsyncSessionLocal
from pydantic_ai import ModelRequest, ModelResponse, SystemPromptPart, TextPart, UserPromptPart


def _parse_uuid(value: uuid.UUID | str) -> uuid.UUID:
    return uuid.UUID(str(value)) if isinstance(value, str) else value


def _message_to_model_message(msg: Message) -> ModelRequest | ModelResponse:
    """Convert DB Message to pydantic-ai ModelRequest or ModelResponse."""
    content = msg.content or ""
    if msg.role == "user":
        return ModelRequest(parts=[UserPromptPart(content=content)])
    if msg.role == "assistant":
        return ModelResponse(parts=[TextPart(content=content)])
    if msg.role == "system":
        return ModelRequest(parts=[SystemPromptPart(content=content)])
    # Default: treat unknown roles as user messages
    return ModelRequest(parts=[UserPromptPart(content=content)])


@activity.defn
async def update_message_status(
    message_id: uuid.UUID | str,
    status: str,
) -> None:
    """Update message status. Status must be a valid MessageStatus value."""
    msg_id = _parse_uuid(message_id)
    async with AsyncSessionLocal() as session:
        await session.execute(
            update(Message).where(Message.id == msg_id).values(status=status)
        )
        await session.commit()


@activity.defn
async def update_assistant_message_content(
    message_id: uuid.UUID | str,
    content: str,
) -> None:
    msg_id = _parse_uuid(message_id)
    async with AsyncSessionLocal() as session:
        await session.execute(
            update(Message)
            .where(Message.id == msg_id)
            .values(content=content, status=MessageStatus.completed.value)
        )
        await session.commit()


@activity.defn
async def get_chat_history(thread_id: uuid.UUID) -> list[dict[str, object]]:
    """Get chat history for a thread in pydantic-ai ModelMessage format (serializable)."""
    async with AsyncSessionLocal() as session:
        messages = await session.execute(
            select(Message).where(Message.thread_id == thread_id)
        )
        model_messages = [_message_to_model_message(m) for m in messages.scalars().all()]
        return to_jsonable_python(model_messages)
