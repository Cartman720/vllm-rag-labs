import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client

from db import Message, MessageRole, MessageStatus, Thread, get_db
from deps.client import get_temporal_client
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


class ChatResponse(BaseModel):
    thread_id: str
    user_message_id: str
    assistant_message_id: str


@router.post("/message", response_model=ChatResponse)
async def post_message(
    body: MessageRequest,
    db: AsyncSession = Depends(get_db),
    temporal: Client = Depends(get_temporal_client),
) -> ChatResponse:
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

    return ChatResponse(
        thread_id=str(thread_id),
        user_message_id=str(user_message.id),
        assistant_message_id=str(assistant_message.id),
    )
