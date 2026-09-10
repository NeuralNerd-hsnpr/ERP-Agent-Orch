"""Classify a request, hand it to one crew, and stream what happens as events.

When the classifier is not confident, the orchestrator asks the user one
question instead of guessing. The answer is folded into the original request
and classified again. It asks at most once per request: a second unclear
result is dispatched to the best guess, so a vague user cannot loop forever.
"""

import sys
from contextlib import AsyncExitStack
from typing import AsyncIterator

from anthropic import AsyncAnthropic
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from src.config import ROOT
from src.crews import CREWS, run_crew
from src.router import classify


class Orchestrator:
    def __init__(self) -> None:
        self.client = AsyncAnthropic()
        self._stack = AsyncExitStack()
        # session id -> request that is waiting for the user's clarification
        self.pending: dict[str, str] = {}

    async def start(self) -> None:
        params = StdioServerParameters(command=sys.executable, args=["-m", "src.mcp_server"], cwd=str(ROOT))
        read, write = await self._stack.enter_async_context(stdio_client(params))
        self.mcp = await self._stack.enter_async_context(ClientSession(read, write))
        await self.mcp.initialize()
        listed = (await self.mcp.list_tools()).tools
        self.tools = {
            t.name: {"name": t.name, "description": t.description, "input_schema": t.input_schema} for t in listed
        }

    async def stop(self) -> None:
        await self._stack.aclose()

    async def handle(self, request: str, session: str = "default") -> AsyncIterator[dict]:
        clarified = session in self.pending
        if clarified:
            request = f"{self.pending.pop(session)}\n\nClarification from the user: {request}"

        route = await classify(self.client, request)
        if route.unclear and not clarified:
            self.pending[session] = request
            yield {"type": "clarify", "question": route.question, "crew": route.crew, "confidence": route.confidence}
            yield {"type": "done"}
            return
        yield {"type": "route", "crew": route.crew, "confidence": route.confidence, "forced": route.unclear}
        crew = CREWS[route.crew]
        tools = [self.tools[name] for name in crew.tools]
        async for event in run_crew(self.client, crew, tools, self.mcp, request):
            yield event
        yield {"type": "done"}
