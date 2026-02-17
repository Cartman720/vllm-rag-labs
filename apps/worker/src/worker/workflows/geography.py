from asyncio import sleep
from collections.abc import Sequence
from temporalio import workflow

import random

from pydantic_ai.durable_exec.temporal import (
    PydanticAIWorkflow,
    TemporalAgent,
)

from agent.geogrpahy_agent import agent

TASK_QUEUE = "chat-task-queue"

temporal_agent = TemporalAgent(agent)


@workflow.defn
class GeographyWorkflow(PydanticAIWorkflow):
    __pydantic_ai_agents__: Sequence[TemporalAgent] = [temporal_agent]

    @workflow.run
    async def run(self, prompt: str) -> str:
        result = await temporal_agent.run(prompt)
        
        return result.output
