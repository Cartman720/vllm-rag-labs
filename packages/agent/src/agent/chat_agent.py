from pydantic_ai import Agent

agent = Agent(
    "openai:gpt-5.2",
    instructions="You're a helpful assistant.",
    name="chat",
)
