"""Live Kafka dashboard. Run with: uv run uvicorn app.dashboard:app --port 8080

Local learning tool only: the control endpoints have no authentication, so the
server must stay bound to 127.0.0.1 (uvicorn's default host).
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

from app.demo import MAX_RATE, running_demo

PAGE = Path(__file__).parent / "static" / "dashboard.html"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    async with running_demo() as demo:
        app.state.demo = demo
        yield


app = FastAPI(title="Kafka live dashboard", lifespan=lifespan)


class LoadSetting(BaseModel):
    rate: int = Field(ge=0, le=MAX_RATE)


@app.get("/", include_in_schema=False)
async def page() -> FileResponse:
    return FileResponse(PAGE)


@app.get("/api/state")
async def state(request: Request) -> dict:
    return request.app.state.demo.snapshot()


@app.put("/api/load")
async def set_load(setting: LoadSetting, request: Request) -> dict:
    request.app.state.demo.load.rate = setting.rate
    return {"rate": setting.rate}


@app.post("/api/consumers", status_code=201)
async def add_consumer(request: Request) -> dict:
    consumer = request.app.state.demo.add_consumer()
    if consumer is None:
        raise HTTPException(status_code=409, detail="consumer limit reached")
    return {"member_no": consumer.member_no, "name": consumer.name}


@app.delete("/api/consumers/{member_no}", status_code=204)
async def remove_consumer(member_no: int, request: Request) -> Response:
    if not request.app.state.demo.remove_consumer(member_no):
        raise HTTPException(status_code=404, detail="no such consumer")
    return Response(status_code=204)
