"""Smoke tests for the parts that run without a model.

The one test that calls the model is skipped when ANTHROPIC_API_KEY is unset.
"""

import asyncio
import dataclasses
import os
import sys

import pytest
from fastapi.testclient import TestClient
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from demo import start_server
from src import memory, orchestrator
from src.config import CONFIG, ROOT
from src.erp_service import app as erp_app
from src.router import Route


def test_erp_endpoints():
    with TestClient(erp_app) as client:
        assert len(client.get("/items").json()) == 6
        stock = client.get("/items/SKU-1002/stock").json()
        assert {row["location"] for row in stock} == {"Warehouse A", "Warehouse B"}
        assert client.get("/items/NOPE/stock").status_code == 404
        overdue = client.get("/invoices", params={"status": "overdue"}).json()
        assert [row["id"] for row in overdue] == ["INV-2001", "INV-2002", "INV-2005"]
        assert client.get("/invoices/INV-2003").json()["amount"] == 3100.0
        assert [row["id"] for row in client.get("/work_orders", params={"status": "done"}).json()] == ["WO-3004"]


def test_mcp_tools_cross_the_process_boundary():
    erp = start_server(erp_app, CONFIG.erp_port)

    async def check():
        params = StdioServerParameters(command=sys.executable, args=["-m", "src.mcp_server"], cwd=str(ROOT))
        async with stdio_client(params) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                names = {tool.name for tool in (await session.list_tools()).tools}
                assert names == {"list_items", "get_stock", "list_invoices", "get_invoice", "list_work_orders"}
                result = await session.call_tool("get_stock", {"item_id": "SKU-1002"})
                assert not result.is_error and '"on_hand": 12' in result.content[0].text
                missing = await session.call_tool("get_invoice", {"invoice_id": "INV-0000"})
                assert "no invoice INV-0000" in missing.content[0].text

    try:
        asyncio.run(check())
    finally:
        erp.should_exit = True


def test_memory_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr(memory, "CONFIG", dataclasses.replace(CONFIG, memory_path=tmp_path / "memory"))
    store = memory.Memory()
    assert store.recall("s1", "anything") == []
    store.remember("s1", "Which invoices are overdue?", "Three of them.")
    store.remember("s2", "Which invoices are overdue?", "A different session.")
    # A fresh client on the same path must see the stored turn, and only its own session's.
    hits = memory.Memory().recall("s1", "overdue invoices")
    assert hits == ["User: Which invoices are overdue?\nAssistant: Three of them."]


def test_clarification_is_asked_at_most_once(tmp_path, monkeypatch):
    confidences = iter([0.3, 0.4])

    async def fake_classify(client, prompt):
        return Route("finance", next(confidences), "Which records do you mean?")

    async def fake_run_crew(client, crew, tools, mcp, request):
        yield {"type": "token", "text": "answered"}

    monkeypatch.setattr(memory, "CONFIG", dataclasses.replace(CONFIG, memory_path=tmp_path / "memory"))
    monkeypatch.setattr(orchestrator, "classify", fake_classify)
    monkeypatch.setattr(orchestrator, "run_crew", fake_run_crew)
    orch = orchestrator.Orchestrator()
    orch.tools, orch.mcp = {"list_invoices": {}, "get_invoice": {}}, None

    async def collect(message):
        return [event async for event in orch.handle(message, session="t")]

    first = asyncio.run(collect("something vague"))
    assert [event["type"] for event in first] == ["memory", "clarify", "done"]
    assert first[1]["question"] == "Which records do you mean?"

    second = asyncio.run(collect("still vague"))
    assert [event["type"] for event in second] == ["memory", "route", "token", "done"]
    assert second[1]["forced"] is True
    assert "t" not in orch.pending


@pytest.mark.skipif(not os.environ.get("ANTHROPIC_API_KEY"), reason="needs ANTHROPIC_API_KEY")
def test_classifier_routes_fixed_requests():
    from anthropic import AsyncAnthropic

    from src.router import classify

    async def check():
        client = AsyncAnthropic()
        for text, crew in [
            ("How many units of SKU-1002 are on hand?", "inventory"),
            ("Which invoices are overdue?", "finance"),
            ("Which work orders are scheduled for next week?", "operations"),
        ]:
            assert (await classify(client, text)).crew == crew

    asyncio.run(check())
