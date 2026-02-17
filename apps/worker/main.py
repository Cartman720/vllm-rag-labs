import asyncio
from dotenv import load_dotenv

load_dotenv()

from temporalio.client import Client
from temporalio.worker import Worker

from pydantic_ai.durable_exec.temporal import PydanticAIPlugin

from worker.workflows import GeographyWorkflow, TASK_QUEUE


async def main():
    client = await Client.connect(
        "localhost:7233",
        plugins=[PydanticAIPlugin()],
    )

    async with Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[GeographyWorkflow],
    ):
        print("Temporal worker running...")
        await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
