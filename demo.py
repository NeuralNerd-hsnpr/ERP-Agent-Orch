"""Send three fixed requests, one per crew, and print the routing, tool calls and answer."""

import asyncio
import json
import os
import sys
import threading
import time

import uvicorn

from src.config import CONFIG
from src.erp_service import app as erp_app
from src.orchestrator import Orchestrator

REQUESTS = [
    "How many units of SKU-1002 are on hand, and in which locations?",
    "Which invoices are overdue, and what do they add up to?",
    "What work orders are still scheduled, and who is assigned to each?",
]


def start_erp_service() -> None:
    server = uvicorn.Server(uvicorn.Config(erp_app, host="127.0.0.1", port=CONFIG.erp_port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.05)


def describe_result(text: str) -> str:
    data = json.loads(text)
    return f"{len(data)} rows" if isinstance(data, list) else json.dumps(data)


def print_event(event: dict, answering: bool) -> bool:
    """Print one event; returns whether the answer is mid-stream so the caller can indent."""
    if event["type"] == "token":
        if not answering:
            print("  answer      ", end="")
        print(event["text"], end="", flush=True)
        return True
    if answering:
        print()
    if event["type"] == "route":
        print(f"  route       {event['crew']} (confidence {event['confidence']:.2f})")
    elif event["type"] == "tool_call":
        print(f"  tool call   {event['name']}({json.dumps(event['input'])}) -> {describe_result(event['result'])}")
    return False


async def main() -> None:
    orchestrator = Orchestrator()
    await orchestrator.start()
    started = time.monotonic()
    for i, request in enumerate(REQUESTS, 1):
        print(f'\n[{i}/{len(REQUESTS)}] "{request}"')
        answering = False
        async for event in orchestrator.handle(request):
            answering = print_event(event, answering)
    await orchestrator.stop()
    print(f"\ndone in {time.monotonic() - started:.0f}s")


if __name__ == "__main__":
    if not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit("ANTHROPIC_API_KEY is not set. Export it and run again; it is the only credential the demo needs.")
    start_erp_service()
    asyncio.run(main())
