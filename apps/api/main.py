from dotenv import load_dotenv

load_dotenv()

from fastapi import FastAPI
from contextlib import asynccontextmanager
from routes import threads
from temporalio.client import Client

TEMPORAL_ADDR = "localhost:7233"
TASK_QUEUE = "chat-task-queue"


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: share Temporal client across requests
    app.state.temporal = await Client.connect(TEMPORAL_ADDR)
    # Shutdown: cleanup (client closes on context exit)
    yield


app = FastAPI(lifespan=lifespan)

app.include_router(threads.router)
