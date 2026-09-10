"""MCP server that exposes the mock ERP endpoints as tools.

The orchestrator starts this file as a subprocess and talks to it over stdio,
so every tool call crosses a process boundary, as it would with a real
backend integration. Each tool is one HTTP GET against the ERP service.
"""

import json

import httpx
from mcp.server.mcpserver import MCPServer

from src.config import CONFIG

server = MCPServer("erp-tools", log_level="WARNING")


async def get(path: str, **params) -> str:
    params = {k: v for k, v in params.items() if v is not None}
    async with httpx.AsyncClient(base_url=CONFIG.erp_url, timeout=10) as client:
        response = await client.get(path, params=params)
    # A 404 body carries a readable "detail"; passing it through lets the
    # model correct an id instead of receiving an opaque error.
    return json.dumps(response.json())


@server.tool()
async def list_items() -> str:
    """List every item id with its name and reorder point."""
    return await get("/items")


@server.tool()
async def get_stock(item_id: str) -> str:
    """On-hand quantity per location for one item id, e.g. SKU-1002."""
    return await get(f"/items/{item_id}/stock")


@server.tool()
async def list_invoices(status: str | None = None) -> str:
    """List invoices, optionally filtered by status: open, paid or overdue."""
    return await get("/invoices", status=status)


@server.tool()
async def get_invoice(invoice_id: str) -> str:
    """One invoice by id, e.g. INV-2003."""
    return await get(f"/invoices/{invoice_id}")


@server.tool()
async def list_work_orders(status: str | None = None) -> str:
    """List work orders, optionally filtered by status: scheduled, in_progress or done."""
    return await get("/work_orders", status=status)


if __name__ == "__main__":
    server.run("stdio")
