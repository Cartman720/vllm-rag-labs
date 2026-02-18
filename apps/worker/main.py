import asyncio
from dotenv import load_dotenv

load_dotenv()

from temporalio.client import Client
from temporalio.worker import Worker

from pydantic_ai.durable_exec.temporal import PydanticAIPlugin

from worker.activities.messages import (
    get_chat_history,
    push_final_stream_state,
    update_assistant_message_content,
    update_message_status,
)
from worker.workflows import ChatAgentWorkflow, TASK_QUEUE


async def main():
    client = await Client.connect(
        "localhost:7233",
        plugins=[PydanticAIPlugin()],
    )

    async with Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[ChatAgentWorkflow],
        activities=[
            update_message_status,
            update_assistant_message_content,
            get_chat_history,
            push_final_stream_state,
        ],
    ):
        print("Temporal worker running...")
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
