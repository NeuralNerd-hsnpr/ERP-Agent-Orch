"""Mock ERP service: a FastAPI app over a SQLite fixture.

It exists so the MCP tools and the dispatched workers have a separate process
to call. The fixture is rebuilt from data/seed.sql on every start.

The GET endpoints are what the crews read. The POST endpoints are what
dispatched missions write (src/dispatch). Every write must carry three headers:

- Mission-Id: the mission the write belongs to
- Fencing-Token: the token of the lease the worker holds on that mission
- Idempotency-Key: one key per logical action, stable across retries

The service, not the worker, enforces both guarantees, acting as the write
gate in front of the records:

- Leases at the gate. A worker registers its token with a lease (POST /fences)
  right after its claim and renews it with every heartbeat (/fences/renew). A
  write is accepted only if its token is the registered one AND the gate's
  deadline has not passed, checked in the same transaction as the write and on
  the gate's own clock. An expired lease is refused even if nobody has claimed
  the mission since, which closes the window between expiry and reassignment.
  It fails closed: no registration, no writes. When the dispatcher requeues an
  expired mission it revokes the token (/fences/revoke) so the old holder is
  shut out at once; if that call fails, the deadline still shuts it out.
- Idempotency. A key that was already used returns the stored response with
  Idempotent-Replay: true instead of acting twice, so a worker that crashed
  after the write but before recording it can safely repeat the step.
"""

import json
import sqlite3
import time
from contextlib import asynccontextmanager
from typing import Callable

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel

from src.config import CONFIG


def init_db() -> None:
    CONFIG.db_path.unlink(missing_ok=True)
    with sqlite3.connect(CONFIG.db_path) as con:
        con.execute("PRAGMA journal_mode=WAL")
        con.executescript(CONFIG.seed_path.read_text())


def query(sql: str, params: tuple = ()) -> list[dict]:
    with sqlite3.connect(CONFIG.db_path) as con:
        con.row_factory = sqlite3.Row
        return [dict(row) for row in con.execute(sql, params)]


def by_root(table: str, root_id: str | None, order: str, **filters) -> list[dict]:
    where, params = [], []
    for column, value in {**filters, "root_id": root_id}.items():
        if value is not None:
            where.append(f"{column} = ?")
            params.append(value)
    sql = f"SELECT * FROM {table}" + (f" WHERE {' AND '.join(where)}" if where else "") + f" ORDER BY {order}"
    return query(sql, tuple(params))


def guarded_write(
    mission_id: str, token: int, key: str, response: Response, act: Callable[[sqlite3.Connection], dict]
) -> dict:
    """Run one write under the fencing and idempotency rules described above.

    The check, the write and the stored response share one IMMEDIATE transaction,
    so two workers racing on the same key or token cannot both get through.
    """
    con = sqlite3.connect(CONFIG.db_path, timeout=30, isolation_level=None)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN IMMEDIATE")
        refusal = fence_refusal(con, mission_id, token)
        if refusal:
            con.execute("ROLLBACK")
            raise HTTPException(409, refusal)
        stored = con.execute("SELECT response FROM idempotency WHERE key = ?", (key,)).fetchone()
        if stored:
            con.execute("COMMIT")
            response.headers["Idempotent-Replay"] = "true"
            return json.loads(stored["response"])
        result = act(con)
        con.execute("INSERT INTO idempotency VALUES (?, ?, ?, ?)", (key, mission_id, 200, json.dumps(result)))
        con.execute("COMMIT")
        return result
    except HTTPException:
        raise
    except BaseException:
        if con.in_transaction:
            con.execute("ROLLBACK")
        raise
    finally:
        con.close()


def fence_refusal(con: sqlite3.Connection, mission_id: str, token: int) -> str | None:
    """Why this token may not write now, or None. Runs inside the write's transaction."""
    row = con.execute("SELECT token, expires_at FROM write_fences WHERE mission_id = ?", (mission_id,)).fetchone()
    if row is None:
        return f"no lease registered for {mission_id}; writes need a registered lease"
    if token < row["token"]:
        return f"stale fencing token {token} for {mission_id}; current is {row['token']}"
    if token > row["token"]:
        return f"fencing token {token} for {mission_id} is not registered; register it first"
    if time.time() >= row["expires_at"]:
        return f"lease for {mission_id} token {token} expired at the gate"
    return None


def fence_change(mission_id: str, token: int, change: Callable[[sqlite3.Connection, sqlite3.Row | None], str | None]) -> dict:
    """Run one change to a mission's gate lease in an IMMEDIATE transaction; 409 if it refuses."""
    con = sqlite3.connect(CONFIG.db_path, timeout=30, isolation_level=None)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN IMMEDIATE")
        row = con.execute("SELECT token, expires_at FROM write_fences WHERE mission_id = ?", (mission_id,)).fetchone()
        refusal = change(con, row)
        if refusal:
            con.execute("ROLLBACK")
            raise HTTPException(409, refusal)
        con.execute("COMMIT")
        return {"mission_id": mission_id, "token": token}
    finally:
        if con.in_transaction:
            con.execute("ROLLBACK")
        con.close()


def next_id(con: sqlite3.Connection, table: str, prefix: str, base: int) -> str:
    count = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    return f"{prefix}-{base + count + 1}"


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
def list_invoices(status: str | None = None, root_id: str | None = None) -> list[dict]:
    return by_root("invoices", root_id, "due_date, id", status=status)


@app.get("/invoices/{invoice_id}")
def get_invoice(invoice_id: str) -> dict:
    rows = query("SELECT * FROM invoices WHERE id = ?", (invoice_id,))
    if not rows:
        raise HTTPException(404, f"no invoice {invoice_id}")
    return rows[0]


@app.get("/work_orders")
def list_work_orders(status: str | None = None, root_id: str | None = None) -> list[dict]:
    return by_root("work_orders", root_id, "scheduled_for, id", status=status)


@app.get("/reservations")
def list_reservations(root_id: str | None = None) -> list[dict]:
    return by_root("reservations", root_id, "id")


@app.get("/notifications")
def list_notifications(root_id: str | None = None) -> list[dict]:
    return by_root("notifications", root_id, "id")


# ---- writes used by dispatched missions -------------------------------------


class WorkOrderIn(BaseModel):
    root_id: str
    description: str
    scheduled_for: str
    assigned_to: str


class ReservationLine(BaseModel):
    item_id: str
    location: str
    qty: int


class ReservationIn(BaseModel):
    root_id: str
    lines: list[ReservationLine]


class InvoiceLine(BaseModel):
    description: str
    amount: float


class InvoiceIn(BaseModel):
    root_id: str
    customer: str
    due_date: str
    lines: list[InvoiceLine]
    amount: float


class NotificationIn(BaseModel):
    root_id: str
    customer: str
    message: str


Headers = dict(
    mission_id=Header(alias="Mission-Id"),
    fencing_token=Header(alias="Fencing-Token"),
    idempotency_key=Header(alias="Idempotency-Key"),
)


class LeaseIn(BaseModel):
    lease_seconds: float = CONFIG.lease_seconds


@app.post("/fences")
def register_fence(
    body: LeaseIn, mission_id: str = Headers["mission_id"], fencing_token: int = Headers["fencing_token"]
) -> dict:
    """Called by a worker right after it claims a mission, before its first write.

    Registering the new token here, rather than at the new owner's first write,
    shuts the previous owner out from the moment of the claim. A token lower
    than the current one (an old or revoked lease) cannot register.
    """
    def change(con: sqlite3.Connection, row: sqlite3.Row | None) -> str | None:
        if row is not None and fencing_token < row["token"]:
            return f"stale fencing token {fencing_token} for {mission_id}; current is {row['token']}"
        if row is not None and fencing_token == row["token"] and row["expires_at"] == 0:
            return f"fencing token {fencing_token} for {mission_id} was revoked"
        con.execute(
            "INSERT INTO write_fences VALUES (?, ?, ?) ON CONFLICT(mission_id) DO UPDATE SET"
            " token = excluded.token, expires_at = excluded.expires_at",
            (mission_id, fencing_token, time.time() + body.lease_seconds),
        )
        return None
    return fence_change(mission_id, fencing_token, change)


@app.post("/fences/renew")
def renew_fence(
    body: LeaseIn, mission_id: str = Headers["mission_id"], fencing_token: int = Headers["fencing_token"]
) -> dict:
    """Extend the current lease. An expired or replaced lease cannot be revived."""
    def change(con: sqlite3.Connection, row: sqlite3.Row | None) -> str | None:
        refusal = fence_refusal(con, mission_id, fencing_token)
        if refusal:
            return refusal
        con.execute("UPDATE write_fences SET expires_at = ? WHERE mission_id = ?",
                    (time.time() + body.lease_seconds, mission_id))
        return None
    return fence_change(mission_id, fencing_token, change)


@app.post("/fences/revoke")
def revoke_fence(mission_id: str = Headers["mission_id"], fencing_token: int = Headers["fencing_token"]) -> dict:
    """The dispatcher took the mission back: no write until a newer token registers."""
    def change(con: sqlite3.Connection, row: sqlite3.Row | None) -> str | None:
        con.execute(
            "INSERT INTO write_fences VALUES (?, ?, 0) ON CONFLICT(mission_id) DO UPDATE SET"
            " token = max(token, excluded.token), expires_at = 0",
            (mission_id, fencing_token),
        )
        return None
    return fence_change(mission_id, fencing_token, change)


@app.post("/work_orders")
def create_work_order(
    body: WorkOrderIn,
    response: Response,
    mission_id: str = Headers["mission_id"],
    fencing_token: int = Headers["fencing_token"],
    idempotency_key: str = Headers["idempotency_key"],
) -> dict:
    def act(con: sqlite3.Connection) -> dict:
        wo_id = next_id(con, "work_orders", "WO", 3000)
        con.execute(
            "INSERT INTO work_orders VALUES (?, ?, 'scheduled', ?, ?, ?)",
            (wo_id, body.description, body.scheduled_for, body.assigned_to, body.root_id),
        )
        return {"id": wo_id}

    return guarded_write(mission_id, fencing_token, idempotency_key, response, act)


@app.post("/reservations")
def reserve_stock(
    body: ReservationIn,
    response: Response,
    mission_id: str = Headers["mission_id"],
    fencing_token: int = Headers["fencing_token"],
    idempotency_key: str = Headers["idempotency_key"],
) -> dict:
    def act(con: sqlite3.Connection) -> dict:
        for line in body.lines:
            row = con.execute(
                "SELECT on_hand FROM stock WHERE item_id = ? AND location = ?", (line.item_id, line.location)
            ).fetchone()
            if row is None or row["on_hand"] < line.qty:
                raise HTTPException(422, f"not enough {line.item_id} in {line.location}")
        for line in body.lines:
            con.execute(
                "UPDATE stock SET on_hand = on_hand - ? WHERE item_id = ? AND location = ?",
                (line.qty, line.item_id, line.location),
            )
            con.execute(
                "INSERT INTO reservations (root_id, item_id, location, qty) VALUES (?, ?, ?, ?)",
                (body.root_id, line.item_id, line.location, line.qty),
            )
        return {"reserved": len(body.lines)}

    return guarded_write(mission_id, fencing_token, idempotency_key, response, act)


@app.post("/invoices")
def create_invoice(
    body: InvoiceIn,
    response: Response,
    mission_id: str = Headers["mission_id"],
    fencing_token: int = Headers["fencing_token"],
    idempotency_key: str = Headers["idempotency_key"],
) -> dict:
    def act(con: sqlite3.Connection) -> dict:
        inv_id = next_id(con, "invoices", "INV", 2000)
        con.execute(
            "INSERT INTO invoices VALUES (?, ?, ?, ?, 'open', ?, ?)",
            (inv_id, body.customer, round(body.amount, 2), body.due_date,
             json.dumps([line.model_dump() for line in body.lines]), body.root_id),
        )
        return {"id": inv_id, "amount": round(body.amount, 2)}

    return guarded_write(mission_id, fencing_token, idempotency_key, response, act)


@app.post("/invoices/{invoice_id}/void")
def void_invoice(
    invoice_id: str,
    response: Response,
    mission_id: str = Headers["mission_id"],
    fencing_token: int = Headers["fencing_token"],
    idempotency_key: str = Headers["idempotency_key"],
) -> dict:
    def act(con: sqlite3.Connection) -> dict:
        if con.execute("UPDATE invoices SET status = 'void' WHERE id = ?", (invoice_id,)).rowcount != 1:
            raise HTTPException(404, f"no invoice {invoice_id}")
        return {"id": invoice_id, "status": "void"}

    return guarded_write(mission_id, fencing_token, idempotency_key, response, act)


@app.post("/notifications")
def send_notification(
    body: NotificationIn,
    response: Response,
    mission_id: str = Headers["mission_id"],
    fencing_token: int = Headers["fencing_token"],
    idempotency_key: str = Headers["idempotency_key"],
) -> dict:
    def act(con: sqlite3.Connection) -> dict:
        cur = con.execute(
            "INSERT INTO notifications (root_id, customer, message) VALUES (?, ?, ?)",
            (body.root_id, body.customer, body.message),
        )
        return {"id": cur.lastrowid}

    return guarded_write(mission_id, fencing_token, idempotency_key, response, act)


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=CONFIG.erp_port, log_level="warning")
