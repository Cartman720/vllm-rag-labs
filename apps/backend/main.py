from pathlib import Path

from dotenv import load_dotenv

# Load .env from project root (search upward from this file)
_path = Path(__file__).resolve().parent
for _ in range(5):
    if (_path / ".env").exists():
        load_dotenv(_path / ".env")
        break
    _path = _path.parent
else:
    load_dotenv()

from fastapi import FastAPI

from routes import threads

app = FastAPI()

app.include_router(threads.router)


@app.get("/")
def read_root():
    return {"Hello": "World"}


@app.get("/items/{item_id}")
def read_item(item_id: int, q: str | None = None):
    return {"item_id": item_id, "q": q}
