import asyncio
import json
import uuid
from collections.abc import AsyncGenerator
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client

from db import Message, MessageRole, MessageStatus, Thread, get_db
from deps.client import get_temporal_client
from deps.redis import get_redis
from worker.workflows import (
    ChatMessageInput,
    ChatAgentWorkflow,
    TASK_QUEUE,
)

router = APIRouter(
    prefix="/threads",
    tags=["threads"],
)


class MessageRequest(BaseModel):
    thread_id: uuid.UUID | None = None
    message: str


class StreamMetaEvent(BaseModel):
    """First SSE event payload: thread and message IDs."""

    type: str = "meta"
    thread_id: str
    user_message_id: str
    assistant_message_id: str


async def _stream_sse_with_meta(
    stream_key: str,
    thread_id: str,
    user_message_id: str,
    assistant_message_id: str,
) -> AsyncGenerator[str, None]:
    """Yield one meta SSE event, then stream from Redis."""
    meta = StreamMetaEvent(
        thread_id=thread_id,
        user_message_id=user_message_id,
        assistant_message_id=assistant_message_id,
    )
    yield f"data: {meta.model_dump_json()}\n\n"
    async for chunk in _stream_sse(stream_key):
        yield chunk


@router.post("/message")
async def post_message(
    body: MessageRequest,
    db: AsyncSession = Depends(get_db),
    temporal: Client = Depends(get_temporal_client),
) -> StreamingResponse:
    """Create messages, start workflow, and return SSE stream (meta event then content)."""
    if not body.message or not body.message.strip():
        raise HTTPException(status_code=400, detail="message is required")

    now = datetime.now(timezone.utc)
    thread_id: uuid.UUID

    if body.thread_id is None:
        thread = Thread(last_messaged_at=now)
        db.add(thread)
        await db.flush()
        thread_id = thread.id
    else:
        result = await db.execute(select(Thread).where(Thread.id == body.thread_id))
        thread = result.scalar_one_or_none()

        if thread is None:
            raise HTTPException(status_code=400, detail="Thread not found")
        thread_id = thread.id
        object.__setattr__(thread, "last_messaged_at", now)

    user_message = Message(
        content=body.message.strip(),
        thread_id=thread_id,
        role=MessageRole.user.value,
        status=MessageStatus.completed.value,
    )

    assistant_message = Message(
        thread_id=thread_id,
        role=MessageRole.assistant.value,
        status=MessageStatus.scheduled.value,
    )

    db.add_all([user_message, assistant_message])

    # call flush to generate the ids for the messages
    await db.flush()

    stream_key = f"chat-{thread_id}-{user_message.id}-{assistant_message.id}"
    object.__setattr__(assistant_message, "stream_key", stream_key)

    await db.commit()

    user_msg_dto = ChatMessageInput(
        id=user_message.id,
        content=user_message.content,
        thread_id=thread_id,
        role=user_message.role,
    )
    assistant_msg_dto = ChatMessageInput(
        id=assistant_message.id,
        content="",
        thread_id=thread_id,
        role=assistant_message.role,
    )

    await temporal.start_workflow(
        ChatAgentWorkflow.run,
        args=[user_msg_dto, assistant_msg_dto],
        id=f"chat-{thread_id}-{user_message.id}-{assistant_message.id}",
        task_queue=TASK_QUEUE,
    )

    return StreamingResponse(
        _stream_sse_with_meta(
            stream_key,
            str(thread_id),
            str(user_message.id),
            str(assistant_message.id),
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


async def _stream_sse(
    stream_key: str,
) -> AsyncGenerator[str, None]:
    """Read from Redis stream and yield SSE-formatted data."""
    client = await get_redis()
    try:
        last_id: str = "0"
        while True:
            result = await client.xread(
                streams={stream_key: last_id},
                count=10,
                block=30_000,
            )
            if not result:
                continue
            for _stream_name, entries in result:
                for entry_id, fields in entries:
                    last_id = entry_id
                    data_str = str(fields.get("data", "{}"))
                    yield f"data: {data_str}\n\n"
                    try:
                        parsed = json.loads(data_str)
                        if parsed.get("status") == "completed":
                            return
                    except json.JSONDecodeError:
                        pass
    finally:
        await client.aclose()


@router.get("/{thread_id}/message/{message_id}/stream")
async def get_message_stream(
    thread_id: uuid.UUID,
    message_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> StreamingResponse:
    """Reconnect to an existing assistant message stream via SSE (e.g. after disconnect)."""
    result = await db.execute(
        select(Message).where(
            Message.id == message_id,
            Message.thread_id == thread_id,
        )
    )
    message = result.scalar_one_or_none()
    if message is None:
        raise HTTPException(status_code=404, detail="Message not found")
    if message.role != MessageRole.assistant.value:
        raise HTTPException(
            status_code=400, detail="Can only stream assistant messages"
        )
    stream_key = message.stream_key
    if not stream_key:
        raise HTTPException(
            status_code=400, detail="Message has no stream key"
        )
    return StreamingResponse(
        _stream_sse(stream_key),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
