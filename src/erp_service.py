"""Mock ERP service: a FastAPI app over a SQLite fixture.

It exists so the MCP tools have a separate process to call. The endpoints
are read-only and the fixture is rebuilt from data/seed.sql on every start.
"""

import sqlite3
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, HTTPException

from src.config import CONFIG


def init_db() -> None:
    CONFIG.db_path.unlink(missing_ok=True)
    with sqlite3.connect(CONFIG.db_path) as con:
        con.executescript(CONFIG.seed_path.read_text())


def query(sql: str, params: tuple = ()) -> list[dict]:
    with sqlite3.connect(CONFIG.db_path) as con:
        con.row_factory = sqlite3.Row
        return [dict(row) for row in con.execute(sql, params)]


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="mock ERP", lifespan=lifespan)


@app.get("/items")
def list_items() -> list[dict]:
    return query("SELECT * FROM items ORDER BY id")


@app.get("/items/{item_id}/stock")
def item_stock(item_id: str) -> list[dict]:
    rows = query("SELECT * FROM stock WHERE item_id = ? ORDER BY location", (item_id,))
    if not rows:
        raise HTTPException(404, f"no stock rows for item {item_id}")
    return rows


@app.get("/invoices")
def list_invoices(status: str | None = None) -> list[dict]:
    if status is None:
        return query("SELECT * FROM invoices ORDER BY due_date")
    return query("SELECT * FROM invoices WHERE status = ? ORDER BY due_date", (status,))


@app.get("/invoices/{invoice_id}")
def get_invoice(invoice_id: str) -> dict:
    rows = query("SELECT * FROM invoices WHERE id = ?", (invoice_id,))
    if not rows:
        raise HTTPException(404, f"no invoice {invoice_id}")
    return rows[0]


@app.get("/work_orders")
def list_work_orders(status: str | None = None) -> list[dict]:
    if status is None:
        return query("SELECT * FROM work_orders ORDER BY scheduled_for")
    return query("SELECT * FROM work_orders WHERE status = ? ORDER BY scheduled_for", (status,))


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=CONFIG.erp_port, log_level="warning")
