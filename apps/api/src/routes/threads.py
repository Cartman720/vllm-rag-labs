import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from temporalio.client import Client

from db import Message, MessageRole, MessageStatus, Thread, get_db
from deps.client import get_temporal_client
from worker.workflows import GeographyWorkflow, TASK_QUEUE

router = APIRouter(
    prefix="/threads",
    tags=["threads"],
)


class MessageRequest(BaseModel):
    thread_id: uuid.UUID | None = None
    message: str


class MessageResponse(BaseModel):
    thread_id: str
    message_id: str


@router.post("/message", response_model=MessageResponse)
async def post_message(
    body: MessageRequest,
    db: AsyncSession = Depends(get_db),
    temporal: Client = Depends(get_temporal_client),
) -> MessageResponse:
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

    message = Message(
        content=body.message.strip(),
        thread_id=thread_id,
        role=MessageRole.user.value,
        status=MessageStatus.completed.value,
    )
    db.add(message)
    await db.flush()
    
    await temporal.start_workflow(
        GeographyWorkflow.run,
        args=[body.message],
        id=f"chat-{message.id}",
        task_queue=TASK_QUEUE,
    )

    return MessageResponse(
        thread_id=str(thread_id),
        message_id=str(message.id),
    )
