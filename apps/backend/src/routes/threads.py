from fastapi import APIRouter, Depends

router = APIRouter(
    prefix="/threads",
    tags=["threads"],
)

@router.post("/")
async def create_thread():
    return {"message": "Thread created"}