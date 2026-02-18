import os

import redis.asyncio as redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")


async def get_redis() -> redis.Redis:
    """Get Redis client. Caller should aclose() when done."""
    return redis.Redis.from_url(REDIS_URL, decode_responses=True)
