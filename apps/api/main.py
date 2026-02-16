from dotenv import load_dotenv

load_dotenv()  # pyright: ignore[reportUnusedCallResult]

from fastapi import FastAPI

from api.routes import threads

app = FastAPI()

app.include_router(threads.router)
