"""Classify a request, hand it to one crew, and stream what happens as events."""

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

    async def handle(self, request: str) -> AsyncIterator[dict]:
        route = await classify(self.client, request)
        yield {"type": "route", "crew": route.crew, "confidence": route.confidence}
        crew = CREWS[route.crew]
        tools = [self.tools[name] for name in crew.tools]
        async for event in run_crew(self.client, crew, tools, self.mcp, request):
            yield event
        yield {"type": "done"}
