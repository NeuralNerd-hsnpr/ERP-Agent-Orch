"""Run the dispatch layer through every failure it is built to survive, in one go.

    python fault_demo.py                 # scripted workers, about a minute, no keys needed
    python fault_demo.py --live          # real Claude Code / Codex / OpenAI workers (see README)
    python fault_demo.py --pool claude_code:3 --live

Six service-request jobs are queued, and a failure is planted in five of them:

    JOB-101  worker hangs mid-task and stops renewing its lease, wakes up after
             the job was reassigned and tries to write          -> lease expiry, fencing
    JOB-102  worker sends the customer notification, then dies
             before recording it                                -> silent exit, duplicate prevention
    JOB-103  model bills one labour hour too many               -> verification, correction
    JOB-104  model hits a usage limit before starting           -> cooldown, handoff
    JOB-105  worker freezes completely while billing            -> frozen worker killed, checkpoint resume
    JOB-106  model keeps getting the invoice wrong              -> two corrections, escalation

Part-way through, the scenario kills the dispatcher with SIGKILL and starts a
new one, which has to adopt the running workers and carry on.

At the end it checks the ERP's own records for every job, prints a pass/fail
table, and writes the full event log and a report to data/runs/<timestamp>/.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime
from pathlib import Path

import uvicorn

from src.config import CONFIG, ROOT
from src.dispatch.erp_client import ErpClient
from src.dispatch.store import Store
from src.dispatch.verifier import evidence, findings_for
from src.erp_service import app as erp_app

JOBS = {
    "JOB-101": {"customer": "Customer One", "description": "Replace pump gaskets, line 1", "team": "Team Red",
                "parts": [{"item_id": "SKU-1006", "qty": 4}], "labour_hours": 1.5, "scheduled_for": "2026-12-21"},
    "JOB-102": {"customer": "Customer Two", "description": "Re-bolt conveyor frame", "team": "Team Blue",
                "parts": [{"item_id": "SKU-1003", "qty": 20}, {"item_id": "SKU-1001", "qty": 2}],
                "labour_hours": 2.0, "scheduled_for": "2026-12-21"},
    "JOB-103": {"customer": "Customer Three", "description": "Patch hopper floor", "team": "Team Green",
                "parts": [{"item_id": "SKU-1005", "qty": 2}], "labour_hours": 3.0, "scheduled_for": "2026-12-22"},
    "JOB-104": {"customer": "Customer Four", "description": "Replace press guard bolts", "team": "Team Red",
                "parts": [{"item_id": "SKU-1004", "qty": 12}], "labour_hours": 1.0, "scheduled_for": "2026-12-22"},
    "JOB-105": {"customer": "Customer One", "description": "Mount new shelving brackets", "team": "Team Blue",
                "parts": [{"item_id": "SKU-1002", "qty": 3}], "labour_hours": 2.5, "scheduled_for": "2026-12-23"},
    "JOB-106": {"customer": "Customer Two", "description": "Gasket kit for boiler 2", "team": "Team Green",
                "parts": [{"item_id": "SKU-1006", "qty": 10}], "labour_hours": 1.0, "scheduled_for": "2026-12-23"},
}

FAULTS = [
    ("JOB-101", "open_work_order", "freeze_then_wake"),
    ("JOB-102", "notify_customer", "crash_after_effect"),
    ("JOB-103", "bill_customer", "bad_output"),
    ("JOB-104", "check_stock", "usage_limit"),
    ("JOB-105", "bill_customer", "freeze"),
    ("JOB-106", "bill_customer", "bad_output"),
    ("JOB-106", "reissue_invoice", "bad_output"),
    ("JOB-106", "reissue_invoice", "bad_output"),
]


def start_erp(port: int) -> uvicorn.Server:
    server = uvicorn.Server(uvicorn.Config(erp_app, host="127.0.0.1", port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    deadline = time.time() + 10
    while not server.started:
        if time.time() > deadline:
            sys.exit(f"could not start the ERP on port {port}; is it in use?")
        time.sleep(0.05)
    return server


def start_dispatcher(db: Path, erp_url: str, pool: str, live: bool) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "src.dispatch.dispatcher", "--db", str(db), "--erp-url", erp_url, "--pool", pool]
    return subprocess.Popen(cmd + (["--live"] if live else []), cwd=ROOT, start_new_session=True)


def describe(event: dict) -> str:
    d = event["data"]
    keep = ("family", "token", "step", "fault", "reason", "attempt", "findings", "excluded_families",
            "adopted_workers", "amount", "invoice", "cooldown", "detail")
    return " ".join(f"{k}={json.dumps(d[k]) if isinstance(d[k], (list, dict)) else d[k]}" for k in keep if k in d)


QUIET = {"worker_started", "enqueued", "slack_dry_run", "step_done"}


def timeline(events: list[dict], t0: float) -> list[str]:
    lines = []
    for e in events:
        if e["type"] in QUIET:
            continue
        who = e["worker_id"] or ""
        lines.append(f'{e["ts"] - t0:7.1f}s  {e["type"]:<24} {e["mission_id"] or "":<12} {who:<14} {describe(e)}')
    return lines


def check(events: list[dict], store: Store, erp: ErpClient) -> list[tuple[str, bool, str]]:
    def of(type_, **match):
        return [e for e in events if e["type"] == type_ and all(
            (e["mission_id"] if k == "mission" else e["data"].get(k)) == v for k, v in match.items())]

    def roots_of(mission_id):
        row = store.mission(mission_id)
        return row["root_id"] if row else mission_id

    claims = of("claimed")
    claimed_roots = {roots_of(e["mission_id"]) for e in claims}
    workers_102 = {e["worker_id"] for e in claims if e["mission_id"] == "JOB-102"}
    workers_104 = {e["worker_id"] for e in claims if e["mission_id"] == "JOB-104"}
    limited = of("usage_limited", mission="JOB-104")
    limited_family = limited[0]["data"]["family"] if limited else None
    last_104 = [e for e in claims if e["mission_id"] == "JOB-104"][-1]["data"]["family"] if workers_104 else None
    families = {w["id"]: w["family"] for w in store.workers(live_only=False)}
    starts = of("dispatcher_started")
    restart_ts = starts[1]["ts"] if len(starts) > 1 else None
    corrections_103 = [m for m in store.missions() if m["root_id"] == "JOB-103" and m["kind"] == "correct_invoice"]
    corr_claims = [e for e in claims if corrections_103 and e["mission_id"] == corrections_103[0]["id"]]
    excluded_103 = json.loads(corrections_103[0]["exclude_families"]) if corrections_103 else []

    erp_ok, erp_detail = True, []
    prices = {i["id"]: i["unit_price"] for i in erp.get("/items")}
    for job, request in JOBS.items():
        problems = findings_for(request, evidence(erp, job), prices, CONFIG.labour_rate)
        status = store.mission(job)["status"]
        if status == "done" and problems:
            erp_ok = False
            erp_detail.append(f"{job}: {problems}")
    notes_102 = erp.get("/notifications", root_id="JOB-102")
    delivered = [r["root_id"] for r in store.con.execute("SELECT root_id FROM deliveries ORDER BY root_id")]

    return [
        ("Automatic assignment: every job was claimed by a worker",
         claimed_roots >= set(JOBS), f"{len(claims)} claims across {len(claimed_roots)} jobs"),
        ("Hung worker: lease expired and the job was reassigned (JOB-101)",
         bool(of("requeued", mission="JOB-101", reason="lease_expired")), "requeued reason=lease_expired"),
        ("Fencing: the woken worker's write was refused by the ERP (JOB-101)",
         bool(of("stale_write_rejected", mission="JOB-101")), "stale_write_rejected"),
        ("Silent exit detected and the job reassigned (JOB-102)",
         bool(of("silent_exit_detected")) and len(workers_102) >= 2, f"workers on JOB-102: {sorted(workers_102)}"),
        ("No duplicate action: notification replayed, ERP holds exactly one (JOB-102)",
         bool(of("duplicate_suppressed", mission="JOB-102", step="notify_customer")) and len(notes_102) == 1,
         f"notifications in ERP: {len(notes_102)}"),
        ("Frozen worker killed and replaced (JOB-105)",
         bool(of("frozen_worker_killed")), f"{len(of('frozen_worker_killed'))} killed, "
                                            f"{len(of('worker_spawned'))} spawned in total"),
        ("Checkpoint recovery: completed steps skipped on resume",
         bool(of("step_skipped_checkpoint", mission="JOB-105")),
         f"{len(of('step_skipped_checkpoint'))} steps skipped across jobs"),
        ("Usage limit: the whole family cooled down, another family finished the job (JOB-104)",
         bool(limited) and bool(of("family_cooldown", family=limited_family)) and last_104 != limited_family
         and store.mission("JOB-104")["status"] == "done",
         f"{limited_family} paused, finished by {last_104}; workers on JOB-104: {sorted(workers_104)}"),
        ("Dispatcher restart: new dispatcher adopted running workers and work continued",
         len(starts) >= 2 and bool(starts[1]["data"].get("adopted_workers"))
         and any(e["ts"] > restart_ts for e in claims) if restart_ts else False,
         f"adopted: {starts[1]['data'].get('adopted_workers') if len(starts) > 1 else []}"),
        ("Independent verification caught a wrong invoice (JOB-103)",
         bool(of("verification_failed", mission="JOB-103")), str(of("verification_failed", mission="JOB-103")[0]
                                                                  ["data"]["findings"]) if of("verification_failed", mission="JOB-103") else ""),
        ("Automatic correction by a different model family, then verified (JOB-103)",
         bool(corr_claims) and families.get(corr_claims[-1]["worker_id"]) not in excluded_103
         and store.mission("JOB-103")["status"] == "done",
         f"excluded {excluded_103}, corrected by {families.get(corr_claims[-1]['worker_id']) if corr_claims else None}"),
        ("Escalation to a person after two failed corrections (JOB-106)",
         store.mission("JOB-106")["status"] == "escalated", f"JOB-106 status: {store.mission('JOB-106')['status']}"),
        ("Final delivery for every recoverable job",
         set(delivered) == set(JOBS) - {"JOB-106"}, f"delivered: {delivered}"),
        ("ERP records match every delivered request (re-checked after the run)",
         erp_ok, "; ".join(erp_detail) or "work orders, reservations, invoices, notifications all correct"),
    ]


def write_report(out: Path, rows: list[tuple[str, bool, str]], lines: list[str], store: Store, seconds: float) -> None:
    md = [f"# Fault demo run, {datetime.now():%Y-%m-%d %H:%M}", "",
          f"Duration {seconds:.0f}s. Generated by `fault_demo.py`; every line below comes from the event log.", "",
          "| Check | Result | Evidence |", "|---|---|---|"]
    md += [f"| {name} | {'PASS' if ok else 'FAIL'} | {detail} |" for name, ok, detail in rows]
    md += ["", "## Final job status", "", "| Job | Status | Corrections |", "|---|---|---|"]
    for job in JOBS:
        row = store.mission(job)
        corrections = len([m for m in store.missions() if m["root_id"] == job and m["kind"] == "correct_invoice"])
        md.append(f"| {job} | {row['status']} | {corrections} |")
    md += ["", "## Timeline", "", "```", *lines, "```", ""]
    (out / "report.md").write_text("\n".join(md))


def run(out: Path, port: int = 8011, pool: str = "claude_code:2,codex:2,openai:2", live: bool = False,
        restart_after: float = 3.0, timeout: float = 150.0, quiet: bool = False) -> list[tuple[str, bool, str]]:
    out.mkdir(parents=True, exist_ok=True)
    db = out / "dispatch.db"
    erp_url = f"http://127.0.0.1:{port}"
    erp_server = start_erp(port)
    store = Store(db)
    for job, request in JOBS.items():
        store.enqueue("service_request", request, mission_id=job)
    if not live:
        for root, step, fault in FAULTS:
            store.add_fault(root, step, fault)

    t0 = time.time()
    dispatcher = start_dispatcher(db, erp_url, pool, live)
    restarted = False
    try:
        while time.time() - t0 < timeout:
            if not restarted and time.time() - t0 > restart_after:
                os.kill(dispatcher.pid, signal.SIGKILL)
                dispatcher.wait()
                store.event("dispatcher_killed", pid=dispatcher.pid, by="fault_demo")
                time.sleep(1.5)
                dispatcher = start_dispatcher(db, erp_url, pool, live)
                restarted = True
            statuses = {store.mission(job)["status"] for job in JOBS}
            events = store.events()
            hung = [e for e in events if e["type"] == "fault_injected" and e["data"]["fault"] == "freeze_then_wake"]
            woken = [e for e in events if e["type"] in ("stale_write_rejected", "lease_lost")
                     and e["worker_id"] in {h["worker_id"] for h in hung}]
            # Done when every job is settled and every hung worker has woken and been stopped.
            if statuses <= {"done", "escalated"} and len(woken) >= len(hung):
                time.sleep(1)  # let the last delivery messages land
                break
            time.sleep(0.3)
    finally:
        dispatcher.send_signal(signal.SIGKILL)
        dispatcher.wait()
        for worker in store.workers(live_only=False):
            try:
                os.kill(worker["pid"], signal.SIGKILL)
            except ProcessLookupError:
                pass

    seconds = time.time() - t0
    events = store.events()
    lines = timeline(events, t0)
    rows = check(events, store, ErpClient.connect(erp_url)) if not live else []
    with (out / "events.jsonl").open("w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
    write_report(out, rows, lines, store, seconds)
    erp_server.should_exit = True

    if not quiet:
        print("\n".join(lines))
        print()
        for name, ok, detail in rows:
            print(f"  {'PASS' if ok else 'FAIL'}  {name}\n        {detail}")
        print(f"\nlog and report: {out}")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--live", action="store_true", help="real CLI/API workers; no injected faults")
    parser.add_argument("--pool", default="claude_code:2,codex:2,openai:2")
    parser.add_argument("--port", type=int, default=8011)
    args = parser.parse_args()
    out = ROOT / "data" / "runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
    rows = run(out, port=args.port, pool=args.pool, live=args.live)
    sys.exit(0 if all(ok for _, ok, _ in rows) else 1)


if __name__ == "__main__":
    main()
