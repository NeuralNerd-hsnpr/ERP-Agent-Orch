"""Send fixed requests over the SSE endpoint and print the routing, tool calls and answer.

The first three requests target one crew each. The fourth is deliberately
ambiguous; if the classifier is unsure it asks, and the scripted reply below
is sent back as the user's answer. Both services run in threads of this
process; the MCP tool server is a separate subprocess started by the API.
"""

import json
import os
import sys
import threading
import time
from typing import Iterator

import httpx
import uvicorn

from src.api import app as api_app
from src.config import CONFIG
from src.erp_service import app as erp_app

REQUESTS = [
    ("How many units of SKU-1002 are on hand, and in which locations?", None),
    ("Which invoices are overdue, and what do they add up to?", None),
    ("What work orders are still scheduled, and who is assigned to each?", None),
    ("Is there anything outstanding for Warehouse B?", "I mean the jobs scheduled there, not the stock."),
]


def start_server(app, port: int) -> uvicorn.Server:
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        if not thread.is_alive():
            sys.exit(f"could not start a server on port {port}; is it already in use?")
        time.sleep(0.05)
    return server


def send(client: httpx.Client, message: str) -> Iterator[dict]:
    """POST one message and yield the events from the SSE stream as they arrive."""
    with client.stream("POST", "/chat", json={"session": "demo", "message": message}) as response:
        for line in response.iter_lines():
            if line.startswith("data: "):
                yield json.loads(line[len("data: "):])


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
    if event["type"] == "memory":
        print(f"  memory      {event['turns']} earlier turns retrieved")
    elif event["type"] == "route":
        note = ", still unclear after one question, best guess used" if event["forced"] else ""
        print(f"  route       {event['crew']} (confidence {event['confidence']:.2f}{note})")
    elif event["type"] == "clarify":
        print(f"  route       unclear (best guess {event['crew']}, confidence {event['confidence']:.2f}), asking")
        print(f"  question    {event['question']}")
    elif event["type"] == "tool_call":
        print(f"  tool call   {event['name']}({json.dumps(event['input'])}) -> {describe_result(event['result'])}")
    return False


def main() -> None:
    start_server(erp_app, CONFIG.erp_port)
    api = start_server(api_app, CONFIG.api_port)
    started = time.monotonic()
    with httpx.Client(base_url=f"http://127.0.0.1:{CONFIG.api_port}", timeout=120) as client:
        for i, (request, reply) in enumerate(REQUESTS, 1):
            print(f'\n[{i}/{len(REQUESTS)}] "{request}"')
            answering, asked = False, False
            for event in send(client, request):
                asked = asked or event["type"] == "clarify"
                answering = print_event(event, answering)
            if asked:
                reply = reply or "Not sure, you decide."
                print(f'  reply       "{reply}"')
                for event in send(client, reply):
                    answering = print_event(event, answering)
    print(f"\ndone in {time.monotonic() - started:.0f}s")
    # Shutting the API down runs its lifespan exit, which stops the MCP subprocess.
    api.should_exit = True


if __name__ == "__main__":
    if not os.environ.get("ANTHROPIC_API_KEY"):
        sys.exit("ANTHROPIC_API_KEY is not set. Export it and run again; it is the only credential the demo needs.")
    main()
