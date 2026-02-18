from pydantic import BaseModel
from pydantic_ai import Agent


class StreamDeps(BaseModel):
    """Deps passed to event stream handler for Redis streaming."""

    stream_key: str
    redis_url: str


agent = Agent(
    "openai:gpt-5.2",
    instructions="You're a helpful assistant.",
    name="chat",
    deps_type=StreamDeps,
)
