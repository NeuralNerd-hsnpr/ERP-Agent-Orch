"""Live status panel: a read-only page over the dispatcher's database.

    python -m src.dispatch.panel --latest            # follows the newest run under data/runs
    python -m src.dispatch.panel --db data/runs/<run>/dispatch.db
    open http://127.0.0.1:8030

Everything shown is read from the store as it is now: workers and their
heartbeat and progress ages, what each one holds, the work and QC queues,
recent recoveries, Slack delivery states and escalations. It never writes.
Anything the store cannot know (model usage, cost, server health) is shown as
"unavailable", not as zero.
"""

import argparse
import html
import json
import sqlite3
import time
from pathlib import Path

import uvicorn
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from src.config import CONFIG, ROOT

RECOVERY_EVENTS = (
    "silent_exit_detected", "frozen_worker_killed", "stalled_worker_killed", "requeued", "fence_revoked",
    "stale_write_rejected", "duplicate_suppressed", "usage_limited", "cooldown_over", "verification_failed",
    "correction_enqueued", "verdict_refused", "dead_lettered", "dispatcher_started", "dispatcher_killed",
    "slack_uncertain", "slack_reconciled", "slack_delivery_held", "fault_injected",
)
UNAVAILABLE = "unavailable"


def latest_db(runs: Path = ROOT / "data" / "runs") -> Path | None:
    found = sorted(runs.rglob("dispatch.db"), key=lambda p: p.stat().st_mtime) if runs.exists() else []
    return found[-1] if found else None


def state(db: Path | None) -> dict:
    """Everything the page shows, read in one go from a read-only connection."""
    if db is None or not db.exists():
        return {"db": None, "error": "no run found yet"}
    con = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
    con.row_factory = sqlite3.Row
    now = time.time()
    try:
        held = {r["lease_worker"]: r["id"] for r in con.execute(
            "SELECT id, lease_worker FROM missions WHERE status = 'leased'")}
        workers = [{
            "id": w["id"], "family": w["family"],
            "role": "checker" if w["family"] == CONFIG.checker_family else "worker",
            "status": w["status"],
            "heartbeat_age": round(now - w["last_heartbeat"], 1),
            "progress_age": round(now - w["last_progress"], 1) if w["last_progress"] and w["status"] == "busy" else None,
            "holds": held.get(w["id"]),
            "cooldown_until": w["limited_until"] if w["status"] == "limited" else None,
        } for w in con.execute("SELECT * FROM workers ORDER BY status = 'dead', id")]
        jobs = [dict(r) for r in con.execute(
            "SELECT m.id, m.status, m.fence AS token, m.failures,"
            " (SELECT COUNT(*) FROM missions c WHERE c.root_id = m.id AND c.kind = 'correct_invoice') AS corrections,"
            " EXISTS(SELECT 1 FROM deliveries d WHERE d.root_id = m.id) AS delivered"
            " FROM missions m WHERE m.id = m.root_id AND m.role = 'work' ORDER BY m.id")]
        qc = [{"id": r["id"], "target": json.loads(r["payload"]).get("target"), "status": r["status"],
               "checker": r["lease_worker"]} for r in con.execute(
            "SELECT * FROM missions WHERE role = 'check' ORDER BY created_at DESC LIMIT 12")]
        queues = {f"{r['role']}:{r['status']}": r["n"] for r in con.execute(
            "SELECT role, status, COUNT(*) AS n FROM missions GROUP BY role, status")}
        recoveries = [{"age": round(now - r["ts"], 1), "type": r["type"], "mission": r["mission_id"],
                       "worker": r["worker_id"], "data": json.loads(r["data"])} for r in con.execute(
            f"SELECT * FROM events WHERE type IN ({','.join('?' * len(RECOVERY_EVENTS))}) ORDER BY id DESC LIMIT 14",
            RECOVERY_EVENTS)]
        slack = {r["state"]: r["n"] for r in con.execute("SELECT state, COUNT(*) AS n FROM outbox GROUP BY state")}
        last_slack = [r["text"] for r in con.execute("SELECT text FROM outbox ORDER BY id DESC LIMIT 5")]
        escalated = [r["id"] for r in con.execute(
            "SELECT id FROM missions WHERE status = 'escalated' AND id = root_id ORDER BY id")]
        started = con.execute("SELECT ts FROM events WHERE type = 'dispatcher_started' ORDER BY id DESC LIMIT 1").fetchone()
    finally:
        con.close()
    return {
        "db": str(db), "read_at": now, "workers": workers, "jobs": jobs, "qc": qc, "queues": queues,
        "recoveries": recoveries, "slack": slack, "last_slack": last_slack, "escalated": escalated,
        "dispatcher_started_age": round(now - started["ts"], 1) if started else None,
        "model_usage": UNAVAILABLE, "cost": UNAVAILABLE, "server_health": UNAVAILABLE,
    }


def _cell(value) -> str:
    if value is None:
        return '<span class="na">-</span>'
    return html.escape(str(value))


def _table(headers: list[str], rows: list[list]) -> str:
    if not rows:
        return '<p class="na">none</p>'
    head = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>" for row in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def render(s: dict) -> str:
    if not s.get("db"):
        content = f"<p>{html.escape(s.get('error', 'no data'))}</p>"
    else:
        def age(v, warn):
            if v is None:
                return _cell(None)
            return f'<span class="{"bad" if v > warn else "ok"}">{v}s</span>'
        workers = [[_cell(w["id"]), _cell(w["role"]), f'<span class="st {w["status"]}">{w["status"]}</span>',
                    age(w["heartbeat_age"], CONFIG.frozen_after_seconds) if w["status"] != "dead" else _cell(None),
                    age(w["progress_age"], 10), _cell(w["holds"])] for w in s["workers"]]
        jobs = [[_cell(j["id"]), f'<span class="st {j["status"]}">{j["status"]}</span>', _cell(j["token"]),
                 _cell(j["corrections"]), _cell(j["failures"]), "yes" if j["delivered"] else _cell(None)]
                for j in s["jobs"]]
        qc = [[_cell(q["id"]), _cell(q["target"]), f'<span class="st {q["status"]}">{q["status"]}</span>',
               _cell(q["checker"])] for q in s["qc"]]
        rec = [[f'{r["age"]}s ago', _cell(r["type"]), _cell(r["mission"]), _cell(r["worker"]),
                _cell(", ".join(f"{k}={v}" for k, v in r["data"].items() if k not in ("text", "evidence"))[:90])]
               for r in s["recoveries"]]
        slack = " · ".join(f"{k}: {v}" for k, v in sorted(s["slack"].items())) or "no messages yet"
        content = f"""
<p class="meta">{html.escape(s["db"])} · dispatcher started {_cell(s["dispatcher_started_age"])}s ago ·
model usage: <span class="na">{s["model_usage"]}</span> · cost: <span class="na">{s["cost"]}</span> ·
server health: <span class="na">{s["server_health"]}</span></p>
<div class="grid">
<section><h2>Workers and checkers</h2>{_table(["id", "role", "status", "heartbeat", "progress", "holds"], workers)}</section>
<section><h2>Jobs</h2>{_table(["job", "status", "token", "corrections", "failed deliveries", "delivered"], jobs)}
<p>Escalated to a person: {_cell(", ".join(s["escalated"]) or None)}</p></section>
<section><h2>QC queue</h2>{_table(["qc mission", "result", "status", "checker"], qc)}</section>
<section><h2>Slack outbox</h2><p>{html.escape(slack)}</p>
<ul>{"".join(f"<li>{html.escape(t[:120])}</li>" for t in s["last_slack"])}</ul></section>
</div>
<section><h2>Recent recoveries and injected failures</h2>{_table(["when", "event", "mission", "worker", "detail"], rec)}</section>"""
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><meta http-equiv="refresh" content="2">
<title>Dispatch panel</title><style>
body{{font:14px/1.4 -apple-system,system-ui,sans-serif;background:#111418;color:#e6e6e6;margin:24px}}
h1{{font-size:18px;margin:0 0 4px}} h2{{font-size:14px;margin:18px 0 6px;color:#9aa4ad;text-transform:uppercase}}
.grid{{display:grid;grid-template-columns:1fr 1fr;gap:0 28px}} table{{border-collapse:collapse;width:100%}}
th,td{{text-align:left;padding:3px 8px;border-bottom:1px solid #262b31}} th{{color:#9aa4ad;font-weight:500}}
.meta,.na{{color:#7d8790}} .ok{{color:#4cc38a}} .bad{{color:#ef5a5a;font-weight:600}}
.st{{padding:1px 6px;border-radius:4px;background:#262b31}} .done,.idle{{color:#4cc38a}} .busy,.leased{{color:#6cb6ff}}
.escalated,.dead{{color:#ef5a5a}} .limited,.correcting,.awaiting_verification,.queued{{color:#e5b454}}
</style></head><body><h1>Dispatch panel</h1>{content}</body></html>"""


def create_app(db: Path | None = None) -> FastAPI:
    """db=None follows the newest run under data/runs on every request."""
    app = FastAPI(title="Dispatch panel")

    @app.get("/api/state")
    def api_state() -> dict:
        return state(db or latest_db())

    @app.get("/", response_class=HTMLResponse)
    def page() -> str:
        return render(state(db or latest_db()))

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Read-only live status page for a dispatch run")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--db", type=Path, help="a run's dispatch.db")
    group.add_argument("--latest", action="store_true", help="follow the newest run under data/runs (default)")
    parser.add_argument("--port", type=int, default=8030)
    args = parser.parse_args()
    print(f"Dispatch panel on http://127.0.0.1:{args.port}")
    uvicorn.run(create_app(args.db), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
