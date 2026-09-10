"""Send fixed requests through the orchestrator and print the routing, tool calls and answer.

The first three requests target one crew each. The fourth is deliberately
ambiguous; if the classifier is unsure it asks, and the scripted reply below
is sent back as the user's answer.
"""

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
    ("How many units of SKU-1002 are on hand, and in which locations?", None),
    ("Which invoices are overdue, and what do they add up to?", None),
    ("What work orders are still scheduled, and who is assigned to each?", None),
    ("Is there anything outstanding for Warehouse B?", "I mean the jobs scheduled there, not the stock."),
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
        note = ", still unclear after one question, best guess used" if event["forced"] else ""
        print(f"  route       {event['crew']} (confidence {event['confidence']:.2f}{note})")
    elif event["type"] == "memory":
        print(f"  memory      {event['turns']} earlier turns retrieved")
    elif event["type"] == "clarify":
        print(f"  route       unclear (best guess {event['crew']}, confidence {event['confidence']:.2f}), asking")
        print(f"  question    {event['question']}")
    elif event["type"] == "tool_call":
        print(f"  tool call   {event['name']}({json.dumps(event['input'])}) -> {describe_result(event['result'])}")
    return False


async def main() -> None:
    orchestrator = Orchestrator()
    await orchestrator.start()
    started = time.monotonic()
    try:
        for i, (request, reply) in enumerate(REQUESTS, 1):
            print(f'\n[{i}/{len(REQUESTS)}] "{request}"')
            answering = False
            async for event in orchestrator.handle(request, session="demo"):
                answering = print_event(event, answering)
            if "demo" in orchestrator.pending:
                reply = reply or "Not sure, you decide."
                print(f'  reply       "{reply}"')
                async for event in orchestrator.handle(reply, session="demo"):
                    answering = print_event(event, answering)
    finally:
        # Without this an exception mid-run leaves the MCP subprocess holding the loop open.
        await orchestrator.stop()
    print(f"\ndone in {time.monotonic() - started:.0f}s")


if __name__ == "__main__":
    if not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit("ANTHROPIC_API_KEY is not set. Export it and run again; it is the only credential the demo needs.")
    start_erp_service()
    asyncio.run(main())
