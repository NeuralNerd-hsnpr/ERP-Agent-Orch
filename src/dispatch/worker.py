"""One worker process: claim a mission, run its steps, hand it in for verification.

    python -m src.dispatch.worker --id w1 --family codex --db data/dispatch.db --erp-url http://127.0.0.1:8011

A background thread does three jobs every heartbeat: it reports the worker as
alive, renews the lease on the mission in hand, and reports when that mission
last made progress (a step finished, or the CLI printed something). The last
one matters because a heartbeat thread can stay healthy while the task itself
is stuck; the supervisor kills a worker whose heartbeat is fine but whose
mission has not moved for too long. If a renewal fails, the
lease is gone (the supervisor gave the mission to someone else) and the worker
stops at the next step boundary.

Three independent guards stop a worker that lost its mission from doing damage:
the renewal check between steps, the checkpoint write (refused without the
current token), and the ERP itself (refuses writes with an old token).

Faults for the demo are read from the store and injected here, at the step
where they are registered:

    freeze              stop every heartbeat and hang: the supervisor must kill and replace the worker
    stall               hang the task while the heartbeat and lease renewals carry on looking healthy
    freeze_then_wake    stop renewing the lease but stay alive, wake later and try to write
    crash_after_effect  do the ERP write, then exit before recording the checkpoint
    usage_limit         the model refuses with a usage limit before doing anything
    bad_output          the model returns a wrong invoice

A worker started with --family checker is a QC checker instead: it claims only
verify missions and runs the independent verifier on them (see verifier.py),
under the same heartbeat, lease and watchdog. Faults registered at step
"verify" (stall, freeze) hit the checker, to show failover to another checker.
"""

import argparse
import os
import sqlite3
import threading
import time
import uuid
from pathlib import Path

from src.config import CONFIG
from src.dispatch.agents import Agent, AgentError, UsageLimited, make_agent
from src.dispatch.erp_client import ErpClient, StaleFence
from src.dispatch.missions import run_step, steps_for
from src.dispatch.store import Claim, Store
from src.dispatch.verifier import verify


class Heartbeat(threading.Thread):
    """Reports the worker alive and renews the current lease, on its own DB connection.

    Once the worker has registered its lease at the ERP gate, each renewal also
    renews it there. If the gate refuses (expired, revoked, replaced), the lease
    is gone. If the gate cannot be reached, nothing is renewed there and the
    gate's own deadline shuts this worker out: it fails closed.
    """

    def __init__(self, db_path: str, worker_id: str, erp_url: str | None = None) -> None:
        super().__init__(daemon=True)
        self.store = Store(db_path)
        self.worker_id = worker_id
        self.erp = ErpClient.connect(erp_url) if erp_url else None
        self.at_gate = False   # set once the current lease is registered at the ERP gate
        self.claim: Claim | None = None
        self.lost = threading.Event()
        self.renewing = True   # off for freeze_then_wake: alive, but the lease lapses
        self.beating = True    # off for freeze: looks dead to the supervisor
        self.progress_at = time.time()

    def mark(self) -> None:
        """The mission in hand moved forward. Called from the main loop and the CLI reader."""
        self.progress_at = time.time()

    def hold(self, claim: Claim | None) -> None:
        self.claim = claim
        self.at_gate = False
        self.progress_at = time.time()
        self.lost.clear()
        self.renewing = True

    def run(self) -> None:
        while True:
            if self.beating:
                claim = self.claim
                self.store.heartbeat(self.worker_id, self.progress_at if claim else None)
                if claim and self.renewing and not self.lost.is_set():
                    if not self.store.renew(claim.mission_id, self.worker_id, claim.token, CONFIG.lease_seconds):
                        self.lost.set()
                    elif self.at_gate and self.erp is not None:
                        try:
                            self.erp.renew_fence(claim.mission_id, claim.token)
                        except StaleFence:
                            self.lost.set()
                        except Exception:  # gate unreachable: its deadline will refuse our writes
                            pass
            time.sleep(CONFIG.heartbeat_seconds)


def hit_usage_limit(store: Store, worker_id: str, family: str, claim: Claim, step: str,
                    cooldown: float, detail: str) -> str:
    """Hand the mission back and pause the whole family; the work goes to another family."""
    # Pause the family first, so no sibling can claim the mission in between.
    store.limit_family(family, time.time() + cooldown)
    store.release(claim.mission_id, worker_id, claim.token, reason="usage_limit")
    store.event("usage_limited", claim.mission_id, worker_id, step=step, family=family,
                cooldown=cooldown, detail=detail)
    return "limited"


def run_mission(store: Store, erp: ErpClient, agent: Agent, worker_id: str, claim: Claim,
                heartbeat: Heartbeat | None = None) -> str:
    """Run one claimed mission. Returns how it ended: submitted, lost, stale, limited or failed."""
    mid = claim.mission_id
    try:
        erp.register_fence(mid, claim.token)
    except StaleFence:
        store.event("stale_write_rejected", mid, worker_id, step="register_fence", token=claim.token)
        return "stale"
    if heartbeat:
        heartbeat.at_gate = True

    context: dict = {}
    for step in steps_for(claim.kind):
        if heartbeat and heartbeat.lost.is_set():
            store.event("lease_lost", mid, worker_id, step=step, token=claim.token)
            return "lost"
        done = store.checkpoint(mid, step)
        if done is not None:
            context[step] = done
            store.event("step_skipped_checkpoint", mid, worker_id, step=step)
            if heartbeat:
                heartbeat.mark()
            continue

        fault = store.take_fault(claim.root_id, step)
        if fault:
            store.event("fault_injected", mid, worker_id, step=step, fault=fault, injected=True,
                        family=agent.family)
        if fault == "freeze" and heartbeat:
            heartbeat.beating = False
            while True:
                time.sleep(3600)
        if fault == "stall":
            while True:  # heartbeat thread keeps beating and renewing; only the progress watchdog notices
                time.sleep(3600)
        if fault == "freeze_then_wake" and heartbeat:
            heartbeat.renewing = False
            # Long enough for the lease to lapse and the job to move on, short of the stall watchdog.
            time.sleep(CONFIG.lease_seconds * 2)
            store.event("worker_woke", mid, worker_id, step=step, token=claim.token)
        if fault == "usage_limit":
            return hit_usage_limit(store, worker_id, agent.family, claim, step, CONFIG.usage_cooldown_seconds,
                                   "injected usage limit")

        try:
            result = run_step(step, claim, context, agent, erp, broken=fault == "bad_output")
        except StaleFence as exc:
            store.event("stale_write_rejected", mid, worker_id, step=step, token=claim.token, detail=str(exc))
            return "stale"
        except UsageLimited as exc:
            return hit_usage_limit(store, worker_id, agent.family, claim, step,
                                   exc.retry_after or CONFIG.usage_cooldown_seconds, str(exc))
        except AgentError as exc:
            store.release(mid, worker_id, claim.token, reason="agent_error")
            store.event("agent_error", mid, worker_id, step=step, detail=str(exc))
            return "failed"

        if result.get("replayed"):
            store.event("duplicate_suppressed", mid, worker_id, step=step, response=result)
        if fault == "crash_after_effect":
            os._exit(1)  # the write happened; the checkpoint did not
        if not store.save_checkpoint(mid, step, result, worker_id, claim.token):
            return "lost"
        context[step] = result
        if heartbeat:
            heartbeat.mark()

    store.submit(mid, worker_id, claim.token, agent.family)
    return "submitted"


def run_check(store: Store, erp: ErpClient, checker_id: str, claim: Claim,
              heartbeat: Heartbeat | None = None) -> str:
    """Run one QC mission: verify the result it points at. Returns the verdict or refused."""
    target = claim.payload["target"]
    fault = store.take_fault(claim.root_id, "verify")
    if fault:
        store.event("fault_injected", claim.mission_id, checker_id, step="verify", fault=fault, injected=True,
                    family=CONFIG.checker_family, target=target)
        if fault == "freeze" and heartbeat:
            heartbeat.beating = False
        while fault in ("stall", "freeze"):  # the watchdog must notice and hand the check to another checker
            time.sleep(3600)
    if heartbeat:
        heartbeat.mark()
    return verify(store, erp, target, check=claim, checker_id=checker_id)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True)
    parser.add_argument("--family", required=True)
    parser.add_argument("--db", default=str(CONFIG.dispatch_db_path))
    parser.add_argument("--erp-url", default=CONFIG.erp_url)
    parser.add_argument("--live", action="store_true", help="use the real CLI/API adapters instead of scripted ones")
    args = parser.parse_args()

    store = Store(args.db)
    store.register_worker(args.id, args.family, os.getpid())
    checker = args.family == CONFIG.checker_family
    agent = None if checker else make_agent(args.family, args.live,
                                            workspace=Path(args.db).parent / "workspaces" / args.id)
    erp = ErpClient.connect(args.erp_url)
    heartbeat = Heartbeat(args.db, args.id, args.erp_url)
    heartbeat.start()
    if agent is not None and hasattr(agent, "on_output"):
        agent.on_output = heartbeat.mark  # every line the CLI prints counts as progress

    while True:
        me = store.worker(args.id)
        if me["status"] == "limited":
            if me["limited_until"] and me["limited_until"] > time.time():
                time.sleep(0.2)
                continue
            store.set_worker(args.id, "idle")
            store.event("cooldown_over", worker_id=args.id)
        # One request id per claim attempt: if the answer is lost (e.g. the
        # database is briefly locked after the commit), the retry gets the same mission.
        request_id = uuid.uuid4().hex
        claim = None
        for _ in range(3):
            try:
                claim = store.claim(args.id, args.family, CONFIG.lease_seconds, request_id=request_id,
                                    role="check" if checker else "work")
                break
            except sqlite3.OperationalError as exc:
                store.event("claim_retry", worker_id=args.id, error=str(exc))
                time.sleep(0.2)
        if claim is None:
            time.sleep(0.2)
            continue
        heartbeat.hold(claim)
        if checker:
            run_check(store, erp, args.id, claim, heartbeat)
        else:
            run_mission(store, erp, agent, args.id, claim, heartbeat)
        heartbeat.hold(None)
        if store.worker(args.id)["status"] == "busy":  # leave a family-wide cooldown in place
            store.set_worker(args.id, "idle")


if __name__ == "__main__":
    main()
