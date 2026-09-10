"""HTTP layer: POST /chat streams the orchestrator's events as server-sent events."""

import json
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI
from pydantic import BaseModel
from sse_starlette.sse import EventSourceResponse

from src.config import CONFIG
from src.orchestrator import Orchestrator

orchestrator = Orchestrator()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await orchestrator.start()
    yield
    await orchestrator.stop()


app = FastAPI(title="orchestrator", lifespan=lifespan)


class ChatRequest(BaseModel):
    session: str
    message: str


@app.post("/chat")
async def chat(body: ChatRequest) -> EventSourceResponse:
    async def events():
        async for event in orchestrator.handle(body.message, session=body.session):
            yield {"event": event["type"], "data": json.dumps(event)}

    return EventSourceResponse(events())


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=CONFIG.api_port, log_level="warning")
