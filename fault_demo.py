"""Run the dispatch layer through every failure it is built to survive, in one go.

    python fault_demo.py                                # scripted workers, under a minute, no keys needed
    python fault_demo.py --live --pool claude_code:2    # real Claude Code workers, same injected failures
    python fault_demo.py --live --pool claude_code:2 --jobs JOB-102,JOB-103,JOB-107   # a shorter live run

Seven service-request jobs are queued, and a failure is planted in six of them:

    JOB-101  worker hangs mid-task and stops renewing its lease, wakes up after
             the job was reassigned and tries to write          -> lease expiry, fencing
    JOB-102  worker sends the customer notification, then dies
             before recording it                                -> silent exit, duplicate prevention
    JOB-103  invoice bills one labour hour too many             -> verification, correction
    JOB-104  model hits a usage limit before starting           -> family cooldown, handoff
    JOB-105  worker freezes completely while billing            -> frozen worker killed, checkpoint resume
    JOB-106  invoice keeps coming back wrong                    -> two corrections, escalation
    JOB-107  task hangs while the heartbeat stays healthy       -> progress watchdog, checkpoint resume
    JOB-108  the checker verifying it hangs mid-check           -> another checker takes the QC over;
                                                                   no automatic approval, other work continues

Verification runs in separate checker processes (two by default), never in
the dispatcher, so the dispatcher only supervises.

Part-way through, the scenario kills the dispatcher with SIGKILL and starts a
new one, which has to adopt the running workers and carry on.

Failures are injected so they happen on cue; every one is logged as a
fault_injected event with injected=true. With --live the work itself (work
orders, reservations, invoices, messages) is planned by the real CLI, and
detection and recovery are the same code paths in both modes.

At the end it checks the ERP's own records for every job, prints a pass/fail
table, and writes the full event log and a report to data/runs/<timestamp>/.
"""

import argparse
import sqlite3
import shutil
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
    "JOB-107": {"customer": "Customer Three", "description": "Swap worn drive belt, mixer 3", "team": "Team Red",
                "parts": [{"item_id": "SKU-1001", "qty": 1}, {"item_id": "SKU-1004", "qty": 6}],
                "labour_hours": 1.5, "scheduled_for": "2026-12-24"},
    "JOB-108": {"customer": "Customer One", "description": "Replace door seal, walk-in cooler", "team": "Team Green",
                "parts": [{"item_id": "SKU-1005", "qty": 1}, {"item_id": "SKU-1003", "qty": 8}],
                "labour_hours": 1.0, "scheduled_for": "2026-12-24"},
}

CHECKERS = "checker:2"

FAULTS = [
    ("JOB-101", "open_work_order", "freeze_then_wake"),
    ("JOB-102", "notify_customer", "crash_after_effect"),
    ("JOB-103", "bill_customer", "bad_output"),
    ("JOB-104", "check_stock", "usage_limit"),
    ("JOB-105", "bill_customer", "freeze"),
    ("JOB-106", "bill_customer", "bad_output"),
    ("JOB-106", "reissue_invoice", "bad_output"),
    ("JOB-106", "reissue_invoice", "bad_output"),
    ("JOB-107", "reserve_parts", "stall"),
    ("JOB-108", "verify", "stall"),
]


def start_erp(port: int) -> uvicorn.Server:
    server = uvicorn.Server(uvicorn.Config(erp_app, host="127.0.0.1", port=port, log_level="warning"))
    server.thread = threading.Thread(target=server.run, daemon=True)  # type: ignore[attr-defined]
    server.thread.start()  # type: ignore[attr-defined]
    deadline = time.time() + 10
    while not server.started:
        if time.time() > deadline:
            sys.exit(f"could not start the ERP on port {port}; is it in use?")
        time.sleep(0.05)
    return server


def start_dispatcher(db: Path, erp_url: str, pool: str, live: bool, stall_after: float | None) -> subprocess.Popen:
    cmd = [sys.executable, "-m", "src.dispatch.dispatcher", "--db", str(db), "--erp-url", erp_url, "--pool", pool]
    cmd += ["--live"] if live else []
    cmd += ["--stall-after", str(stall_after)] if stall_after else []
    return subprocess.Popen(cmd, cwd=ROOT, start_new_session=True)


def describe(event: dict) -> str:
    d = event["data"]
    keep = ("family", "token", "step", "fault", "reason", "attempt", "findings", "excluded_families",
            "adopted_workers", "amount", "invoice", "cooldown", "stalled_for", "heartbeat_age", "detail")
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


def check(events: list[dict], store: Store, erp: ErpClient, jobs: dict) -> list[tuple[str, bool, str]]:
    """Each check names the jobs it needs; checks for jobs left out of the run are skipped."""
    def of(type_, **match):
        return [e for e in events if e["type"] == type_ and all(
            (e["mission_id"] if k == "mission" else e["data"].get(k)) == v for k, v in match.items())]

    def roots_of(mission_id):
        row = store.mission(mission_id)
        return row["root_id"] if row else mission_id

    def status(job):
        return store.mission(job)["status"]

    claims = of("claimed")
    claimed_roots = {roots_of(e["mission_id"]) for e in claims}
    families = {w["id"]: w["family"] for w in store.workers(live_only=False) if w["family"] != CONFIG.checker_family}
    one_family = len(set(families.values())) == 1
    starts = of("dispatcher_started")
    restart_ts = starts[1]["ts"] if len(starts) > 1 else None
    rows: list[tuple[set, str, bool, str]] = []

    rows.append((set(), "Automatic assignment: every job was claimed by a worker",
                 claimed_roots >= set(jobs), f"{len(claims)} claims across {len(claimed_roots)} jobs"))

    if "JOB-101" in jobs:
        rows.append(({"JOB-101"}, "Hung worker: lease expired and the job was reassigned (JOB-101)",
                     bool(of("requeued", mission="JOB-101", reason="lease_expired")), "requeued reason=lease_expired"))
        # Which guard stops the woken worker depends on timing: if another worker already holds
        # the job, the ERP refuses the old token; if not, the ERP accepts the (only) write but the
        # result is refused at the checkpoint and the next worker's identical write is replayed.
        hung = {e["worker_id"] for e in of("fault_injected", mission="JOB-101", fault="freeze_then_wake")}
        refused = [e for e in events if e["mission_id"] == "JOB-101" and e["worker_id"] in hung
                   and e["type"] in ("stale_write_rejected", "checkpoint_refused", "lease_lost")]
        orders_101 = erp.get("/work_orders", root_id="JOB-101")
        rows.append(({"JOB-101"}, "Obsolete result refused: the woken worker could not complete its old lease (JOB-101)",
                     bool(refused) and len(orders_101) == 1,
                     f"stopped by {refused[0]['type'] if refused else None}; work orders in ERP: {len(orders_101)}"))

    if "JOB-102" in jobs:
        workers_102 = {e["worker_id"] for e in claims if e["mission_id"] == "JOB-102"}
        notes_102 = erp.get("/notifications", root_id="JOB-102")
        rows.append(({"JOB-102"}, "Silent exit detected and the job reassigned (JOB-102)",
                     bool(of("silent_exit_detected")) and len(workers_102) >= 2,
                     f"workers on JOB-102: {sorted(workers_102)}"))
        rows.append(({"JOB-102"}, "No duplicate action: notification replayed, ERP holds exactly one (JOB-102)",
                     bool(of("duplicate_suppressed", mission="JOB-102", step="notify_customer"))
                     and len(notes_102) == 1, f"notifications in ERP: {len(notes_102)}"))

    if "JOB-105" in jobs:
        rows.append(({"JOB-105"}, "Frozen worker (no heartbeat) killed and replaced (JOB-105)",
                     bool(of("frozen_worker_killed")),
                     f"{len(of('frozen_worker_killed'))} killed, {len(of('worker_spawned'))} spawned in total"))

    if "JOB-107" in jobs:
        stalled = [e for e in of("stalled_worker_killed") if e["data"].get("family") != CONFIG.checker_family]
        rows.append(({"JOB-107"}, "Stalled worker with a healthy heartbeat killed by the progress watchdog (JOB-107)",
                     bool(stalled) and status("JOB-107") == "done",
                     f"heartbeat age {stalled[0]['data'].get('heartbeat_age')}s, no progress for "
                     f"{stalled[0]['data'].get('stalled_for')}s" if stalled else "no stalled_worker_killed event"))

    if "JOB-108" in jobs:
        hung = [e for e in of("fault_injected", step="verify") if roots_of(e["mission_id"]) == "JOB-108"]
        hung_checker = hung[0]["worker_id"] if hung else None
        killed = [e for e in of("stalled_worker_killed") if e["worker_id"] == hung_checker]
        passed_108 = [e for e in of("verification_passed") if e["data"].get("root_id") == "JOB-108"]
        by = passed_108[-1]["data"].get("checker") if passed_108 else None
        during = [e for e in of("verification_passed") if hung and killed
                  and hung[0]["ts"] < e["ts"] < killed[0]["ts"] and e["data"].get("root_id") != "JOB-108"]
        rows.append(({"JOB-108"}, "Verifier failover: a hung checker was replaced and another checker gave the verdict (JOB-108)",
                     bool(hung) and bool(killed) and by is not None and by != hung_checker
                     and status("JOB-108") == "done",
                     f"{hung_checker} hung mid-check, killed after {killed[0]['data'].get('stalled_for') if killed else '?'}s;"
                     f" verdict by {by}; {len(during)} other verifications completed meanwhile"))

    resumed = [j for j in ("JOB-105", "JOB-107", "JOB-102") if j in jobs]
    if resumed:
        rows.append((set(resumed), "Checkpoint recovery: completed steps skipped on resume",
                     any(of("step_skipped_checkpoint", mission=j) for j in resumed),
                     f"{len(of('step_skipped_checkpoint'))} steps skipped across jobs"))

    if "JOB-104" in jobs:
        workers_104 = {e["worker_id"] for e in claims if e["mission_id"] == "JOB-104"}
        limited = of("usage_limited", mission="JOB-104")
        limited_family = limited[0]["data"]["family"] if limited else None
        last_104 = [e for e in claims if e["mission_id"] == "JOB-104"][-1]["data"]["family"] if workers_104 else None
        paused = bool(limited) and bool(of("family_cooldown", family=limited_family))
        if one_family:
            rows.append(({"JOB-104"}, "Usage limit: the family paused, resumed after the cooldown, job finished (JOB-104)",
                         paused and bool(of("cooldown_over")) and status("JOB-104") == "done",
                         f"{limited_family} paused, then resumed; workers on JOB-104: {sorted(workers_104)}"))
        else:
            rows.append(({"JOB-104"}, "Usage limit: the whole family cooled down, another family finished the job (JOB-104)",
                         paused and last_104 != limited_family and status("JOB-104") == "done",
                         f"{limited_family} paused, finished by {last_104}; workers on JOB-104: {sorted(workers_104)}"))

    rows.append((set(), "Dispatcher restart: new dispatcher adopted running workers and work continued",
                 len(starts) >= 2 and bool(starts[1]["data"].get("adopted_workers"))
                 and any(e["ts"] > restart_ts for e in claims) if restart_ts else False,
                 f"adopted: {starts[1]['data'].get('adopted_workers') if len(starts) > 1 else []}"))

    if "JOB-103" in jobs:
        failed = of("verification_failed", mission="JOB-103")
        corrections = [m for m in store.missions() if m["root_id"] == "JOB-103" and m["kind"] == "correct_invoice"]
        corr_claims = [e for e in claims if corrections and e["mission_id"] == corrections[0]["id"]]
        excluded = json.loads(corrections[0]["exclude_families"]) if corrections else []
        by = families.get(corr_claims[-1]["worker_id"]) if corr_claims else None
        rows.append(({"JOB-103"}, "Independent verification caught a wrong invoice (JOB-103)",
                     bool(failed), str(failed[0]["data"]["findings"]) if failed else ""))
        if one_family:
            rows.append(({"JOB-103"}, "Automatic correction in a fresh session, re-verified and delivered (JOB-103)",
                         bool(corr_claims) and bool(of("same_family_correction", mission="JOB-103"))
                         and status("JOB-103") == "done",
                         f"single-family pool: corrected by {by}, then verified again"))
        else:
            rows.append(({"JOB-103"}, "Automatic correction by a different model family, then verified (JOB-103)",
                         bool(corr_claims) and by not in excluded and status("JOB-103") == "done",
                         f"excluded {excluded}, corrected by {by}"))

    if "JOB-106" in jobs:
        rows.append(({"JOB-106"}, "Escalation to a person after two failed corrections (JOB-106)",
                     status("JOB-106") == "escalated", f"JOB-106 status: {status('JOB-106')}"))

    delivered = [r["root_id"] for r in store.con.execute("SELECT root_id FROM deliveries ORDER BY root_id")]
    rows.append((set(), "Final delivery for every recoverable job",
                 set(delivered) == set(jobs) - {"JOB-106"}, f"delivered: {delivered}"))

    erp_ok, erp_detail = True, []
    prices = {i["id"]: i["unit_price"] for i in erp.get("/items")}
    for job, request in jobs.items():
        problems = findings_for(request, evidence(erp, job), prices, CONFIG.labour_rate)
        if status(job) == "done" and problems:
            erp_ok = False
            erp_detail.append(f"{job}: {problems}")
    rows.append((set(), "ERP records match every delivered request (re-checked after the run)",
                 erp_ok, "; ".join(erp_detail) or "work orders, reservations, invoices, notifications all correct"))
    return [(name, ok, detail) for _, name, ok, detail in rows]


def write_report(out: Path, rows: list[tuple[str, bool, str]], lines: list[str], store: Store, seconds: float,
                 jobs: dict, mode: str) -> None:
    md = [f"# Fault demo run, {datetime.now():%Y-%m-%d %H:%M}", "",
          (f"Mode: {mode}. Duration {seconds:.0f}s. Generated by `fault_demo.py`; every line below comes from the "
           "event log. Failures are injected on cue and logged as `fault_injected`."), "",
          "| Check | Result | Evidence |", "|---|---|---|"]
    md += [f"| {name} | {'PASS' if ok else 'FAIL'} | {detail} |" for name, ok, detail in rows]
    md += ["", "## Final job status", "", "| Job | Status | Corrections |", "|---|---|---|"]
    for job in jobs:
        row = store.mission(job)
        corrections = len([m for m in store.missions() if m["root_id"] == job and m["kind"] == "correct_invoice"])
        md.append(f"| {job} | {row['status']} | {corrections} |")
    md += ["", "## Timeline", "", "```", *lines, "```", ""]
    (out / "report.md").write_text("\n".join(md))


def run(out: Path, port: int = 8011, pool: str = "claude_code:2,codex:2,openai:2", live: bool = False,
        restart_after: float | None = None, timeout: float | None = None, quiet: bool = False,
        jobs: list[str] | None = None, stall_after: float | None = None) -> list[tuple[str, bool, str]]:
    selected = {job: JOBS[job] for job in (jobs or JOBS)}
    if CONFIG.checker_family not in pool:  # results are only verified by checkers, never by the dispatcher
        pool = f"{pool},{CHECKERS}"
    restart_after = restart_after or (20.0 if live else 3.0)
    timeout = timeout or (1200.0 if live else 150.0)
    out.mkdir(parents=True, exist_ok=True)
    db = out / "dispatch.db"
    erp_url = f"http://127.0.0.1:{port}"
    erp_server = start_erp(port)
    store = Store(db)
    for job, request in selected.items():
        store.enqueue("service_request", request, mission_id=job)
    for root, step, fault in FAULTS:
        if root in selected:
            store.add_fault(root, step, fault)

    t0 = time.time()
    dispatcher = start_dispatcher(db, erp_url, pool, live, stall_after)
    restarted = False
    try:
        while time.time() - t0 < timeout:
            # Kill the dispatcher mid-run: at the first delivery (work is still in flight
            # then) or after restart_after, whichever comes first.
            first_delivery = store.con.execute("SELECT 1 FROM deliveries LIMIT 1").fetchone()
            if not restarted and (time.time() - t0 > restart_after or first_delivery):
                os.kill(dispatcher.pid, signal.SIGKILL)
                dispatcher.wait()
                store.event("dispatcher_killed", pid=dispatcher.pid, by="fault_demo")
                time.sleep(1.5)
                dispatcher = start_dispatcher(db, erp_url, pool, live, stall_after)
                restarted = True
            statuses = {store.mission(job)["status"] for job in selected}
            events = store.events()
            hung = [e for e in events if e["type"] == "fault_injected" and e["data"]["fault"] == "freeze_then_wake"]
            woken = [e for e in events if e["type"] in ("stale_write_rejected", "lease_lost", "checkpoint_refused")
                     and e["worker_id"] in {h["worker_id"] for h in hung}]
            # Done when every job is settled and every hung worker has woken and been stopped.
            if statuses <= {"done", "escalated"} and len(woken) >= len(hung) and restarted:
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
    rows = check(events, store, ErpClient.connect(erp_url), selected)
    with (out / "events.jsonl").open("w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
    write_report(out, rows, lines, store, seconds, selected, f"live ({pool})" if live else f"scripted ({pool})")
    erp_server.should_exit = True
    erp_server.thread.join(timeout=10)  # free the port before the next run  # type: ignore[attr-defined]
    if CONFIG.db_path.exists():  # keep the ERP's own records with the run
        with sqlite3.connect(CONFIG.db_path) as con:
            con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        shutil.copy2(CONFIG.db_path, out / "erp.db")

    if not quiet:
        print("\n".join(lines))
        print()
        for name, ok, detail in rows:
            print(f"  {'PASS' if ok else 'FAIL'}  {name}\n        {detail}")
        print(f"\nlog and report: {out}")
    return rows


CYCLE_JOBS = ["JOB-102", "JOB-103", "JOB-107", "JOB-108"]


def run_cycles(out: Path, cycles: int, port: int = 8011, pool: str = "claude_code:2,codex:2,openai:2",
               live: bool = False, stall_after: float | None = None) -> list[tuple[str, bool, str]]:
    """Run the same end-to-end cycle again and again on a fresh ERP and queue each time.

    Every cycle includes: a worker killed right after an external action (the
    action must not repeat), a worker stuck while its heartbeat stays healthy, a
    checker that hangs mid-check (another checker must give the verdict), a
    wrong result rejected, corrected and re-verified, the dispatcher killed and
    restarted, and Slack delivery through the outbox. Each cycle keeps its own
    report, event log and databases under out/cycle-NN/.
    """
    rows, streak, best = [], 0, 0
    for n in range(1, cycles + 1):
        started = time.time()
        cycle_rows = run(out / f"cycle-{n:02d}", port=port, pool=pool, live=live, jobs=CYCLE_JOBS,
                         stall_after=stall_after, quiet=True)
        passed = sum(ok for _, ok, _ in cycle_rows)
        ok = passed == len(cycle_rows)
        streak = streak + 1 if ok else 0
        best = max(best, streak)
        failed = [name for name, good, _ in cycle_rows if not good]
        detail = f"{passed}/{len(cycle_rows)} checks, {time.time() - started:.0f}s" + (f"; failed: {failed}" if failed else "")
        rows.append((f"Cycle {n:02d}", ok, detail))
        print(f"  cycle {n:02d}/{cycles}: {'PASS' if ok else 'FAIL'}  {detail}", flush=True)
    consecutive = f"{best}/{cycles} consecutive cycles passed"
    lines = ["| Cycle | Result | Detail |", "|---|---|---|"]
    lines += [f"| {name} | {'PASS' if ok else 'FAIL'} | {detail} |" for name, ok, detail in rows]
    (out / "report.md").write_text(
        f"# {cycles} end-to-end cycles, {datetime.now():%Y-%m-%d %H:%M}\n\n"
        f"Mode: {'live' if live else 'scripted'} ({pool}). Each cycle runs jobs {', '.join(CYCLE_JOBS)} with their "
        "injected failures (crash after an external action, stuck worker with a healthy heartbeat, checker hanging "
        "mid-check, wrong invoice) and a dispatcher kill. Per-cycle reports and event logs are in cycle-NN/.\n\n"
        + "\n".join(lines) + f"\n\n**{consecutive}.**\n")
    print(f"\n{consecutive}. Report: {out / 'report.md'}")
    return rows


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--live", action="store_true", help="real CLI workers (see README, Live mode)")
    parser.add_argument("--pool", default=None,
                        help="family:count,... (default claude_code:2,codex:2,openai:2 scripted, claude_code:2 live)")
    parser.add_argument("--jobs", default=None, help=f"comma-separated subset of {','.join(JOBS)}")
    parser.add_argument("--stall-after", type=float, default=None,
                        help="seconds without progress before a heartbeating worker is killed "
                             f"(default {CONFIG.stalled_after_seconds:g} scripted, "
                             f"{CONFIG.live_stalled_after_seconds:g} live)")
    parser.add_argument("--port", type=int, default=8011)
    parser.add_argument("--cycles", type=int, default=0,
                        help=f"run N consecutive end-to-end cycles of {', '.join(CYCLE_JOBS)} instead of one run")
    args = parser.parse_args()
    jobs = [j.strip() for j in args.jobs.split(",")] if args.jobs else None
    unknown = set(jobs or []) - set(JOBS)
    if unknown:
        parser.error(f"unknown jobs: {sorted(unknown)}")
    pool = args.pool or ("claude_code:2" if args.live else "claude_code:2,codex:2,openai:2")
    out = ROOT / "data" / "runs" / datetime.now().strftime("%Y%m%d-%H%M%S")
    if args.cycles:
        rows = run_cycles(out, args.cycles, port=args.port, pool=pool, live=args.live, stall_after=args.stall_after)
        sys.exit(0 if all(ok for _, ok, _ in rows) else 1)
    rows = run(out, port=args.port, pool=pool, live=args.live, jobs=jobs, stall_after=args.stall_after)
    sys.exit(0 if all(ok for _, ok, _ in rows) else 1)


if __name__ == "__main__":
    main()
