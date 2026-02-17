from typing import cast
from fastapi import Request
from temporalio.client import Client


async def get_temporal_client(request: Request) -> Client:
    """Dependency that fetches the Temporal client from the app instance."""
    client = cast(Client | None, getattr(request.app.state, "temporal", None))
    
    if client is None:
        raise RuntimeError("Temporal client not initialized; check app lifespan")
    
    return client
