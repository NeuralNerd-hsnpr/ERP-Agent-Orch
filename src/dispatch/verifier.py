"""Independent verification: read what the ERP actually contains for a job and
compare it with the request. A worker's "done" is never taken as evidence.

The verifier gets prices from the ERP itself, not from the worker's
checkpoints, so a worker that misread a price cannot also mislead the check.

On failure it queues a correction mission that carries the findings and is
barred from the model family that produced the faulty result. After
CONFIG.max_corrections failed rounds the job is escalated to a person with the
evidence attached.

Verification runs in checker processes, never in the dispatcher: submitting a
mission queues a "verify" mission that only checkers may claim, under the same
leases, heartbeats and watchdog as any worker. A checker that freezes is
replaced and its check reclaimed by another checker, while the dispatcher and
every other worker carry on. A verdict is recorded only if, inside the
transaction that records it, the mission is still awaiting verification and
the checker still holds its lease; so a checker that woke up late, or a second
checker racing the first, cannot record a verdict twice. With no checker
available, results wait in the QC queue: nothing is ever approved by default.
"""

import json

from src.config import CONFIG
from src.dispatch.erp_client import ErpClient
from src.dispatch.notify import notify
from src.dispatch.store import Claim, Store


def expected_amount(request: dict, prices: dict[str, float], labour_rate: float) -> float:
    parts = sum(p["qty"] * prices[p["item_id"]] for p in request["parts"])
    return round(parts + request["labour_hours"] * labour_rate, 2)


def evidence(erp: ErpClient, root_id: str) -> dict:
    return {
        "work_orders": erp.get("/work_orders", root_id=root_id),
        "reservations": erp.get("/reservations", root_id=root_id),
        "invoices": erp.get("/invoices", root_id=root_id),
        "notifications": erp.get("/notifications", root_id=root_id),
    }


def findings_for(request: dict, found: dict, prices: dict[str, float], labour_rate: float) -> list[str]:
    """Everything wrong with the job as the ERP records it. An empty list means it passes."""
    problems = []
    if len(found["work_orders"]) != 1:
        problems.append(f'expected 1 work order, found {len(found["work_orders"])}')

    wanted = {p["item_id"]: p["qty"] for p in request["parts"]}
    reserved: dict[str, int] = {}
    for row in found["reservations"]:
        reserved[row["item_id"]] = reserved.get(row["item_id"], 0) + row["qty"]
    if reserved != wanted:
        problems.append(f"reserved {reserved}, expected {wanted}")

    active = [i for i in found["invoices"] if i["status"] != "void"]
    if len(active) != 1:
        problems.append(f"expected 1 active invoice, found {len(active)}")
    else:
        expected = expected_amount(request, prices, labour_rate)
        if abs(active[0]["amount"] - expected) > 0.005:
            problems.append(f'invoice {active[0]["id"]} is {active[0]["amount"]:.2f}, expected {expected:.2f}')

    notes = found["notifications"]
    if len(notes) != 1:
        problems.append(f"expected 1 customer notification, found {len(notes)}")
    elif notes[0]["customer"] != request["customer"]:
        problems.append(f'notification went to {notes[0]["customer"]}, expected {request["customer"]}')
    return problems


class VerdictRefused(Exception):
    """The verdict was not recorded: the mission was already decided, or the checker lost its lease."""


def _may_record(store: Store, mission_id: str, check: Claim | None, checker_id: str | None) -> None:
    """Inside the verdict's transaction: refuse a second or stale verdict."""
    status = store.mission(mission_id)["status"]
    if status != "awaiting_verification":
        raise VerdictRefused(f"{mission_id} is already {status}")
    if check is not None and not store.holds(check.mission_id, checker_id, check.token):
        raise VerdictRefused(f"checker {checker_id} no longer holds {check.mission_id}")


def _close_checks(store: Store, mission_id: str) -> None:
    """Inside the verdict's transaction: the QC missions for this result are finished."""
    store.con.execute(
        "UPDATE missions SET status = 'done', lease_worker = NULL, lease_expires = NULL"
        " WHERE kind = 'verify' AND json_extract(payload, '$.target') = ? AND status IN ('queued', 'leased')",
        (mission_id,),
    )


def verify(store: Store, erp: ErpClient, mission_id: str, check: Claim | None = None,
           checker_id: str | None = None) -> str:
    """Check one submitted mission. Returns done, correcting, escalated or refused.

    check and checker_id identify the QC mission and checker doing the check;
    the verdict is recorded only while that checker still holds its lease.
    """
    try:
        return _verify(store, erp, mission_id, check, checker_id)
    except VerdictRefused as exc:
        store.event("verdict_refused", mission_id, checker_id, reason=str(exc))
        return "refused"


def _verify(store: Store, erp: ErpClient, mission_id: str, check: Claim | None, checker_id: str | None) -> str:
    mission = store.mission(mission_id)
    if mission["status"] != "awaiting_verification":
        raise VerdictRefused(f"{mission_id} is already {mission['status']}")
    root_id = mission["root_id"]
    request = json.loads(store.mission(root_id)["payload"])
    prices = {item["id"]: item["unit_price"] for item in erp.get("/items")}
    found = evidence(erp, root_id)
    problems = findings_for(request, found, prices, CONFIG.labour_rate)

    # Each verdict is recorded in one transaction: the status changes, the
    # delivery or correction, and the Slack message commit together or not at
    # all. A crash midway leaves the mission awaiting verification, and the
    # next pass verifies it again from the ERP's records.
    if not problems:
        active = [i for i in found["invoices"] if i["status"] != "void"][0]
        summary = {"work_order": found["work_orders"][0]["id"], "invoice": active["id"],
                   "amount": active["amount"], "corrections": mission["attempt"]}
        with store.tx():
            _may_record(store, mission_id, check, checker_id)
            store.event("verification_passed", mission_id, root_id=root_id, attempt=mission["attempt"],
                        evidence=summary, checker=checker_id)
            store.set_status(mission_id, "done")
            if mission_id != root_id:
                store.set_status(root_id, "done")
            store.deliver(root_id, summary)
            notify(store, f"Job {root_id} delivered: work order {summary['work_order']}, "
                          f"invoice {summary['invoice']} for {summary['amount']:.2f}.")
            _close_checks(store, mission_id)
        return "done"

    if mission["attempt"] >= CONFIG.max_corrections:
        with store.tx():
            _may_record(store, mission_id, check, checker_id)
            store.event("verification_failed", mission_id, root_id=root_id, attempt=mission["attempt"],
                        findings=problems, checker=checker_id)
            if mission_id != root_id:
                store.set_status(mission_id, "failed_verification")
            store.set_status(root_id, "escalated", findings=problems)
            notify(store, f"Job {root_id} needs a person: {CONFIG.max_corrections} correction rounds failed. "
                          f"Open findings: {'; '.join(problems)}. Evidence: {json.dumps(found)}")
            _close_checks(store, mission_id)
        return "escalated"

    excluded = sorted(({mission["produced_by_family"]} | set(json.loads(mission["exclude_families"]))) - {None})
    in_pool = {w["family"] for w in store.workers() if w["family"] != CONFIG.checker_family}
    same_family = bool(in_pool) and in_pool <= set(excluded)
    with store.tx():
        _may_record(store, mission_id, check, checker_id)
        store.event("verification_failed", mission_id, root_id=root_id, attempt=mission["attempt"],
                    findings=problems, checker=checker_id)
        if mission_id != root_id:
            store.set_status(mission_id, "failed_verification")
        store.set_status(root_id, "correcting")
        if same_family:
            # Only excluded families are running (e.g. a Claude-only pool). Rather than leave the
            # correction with no one to take it, let the same family retry: each step is a fresh
            # model session that gets the verifier's findings, and the verifier checks it again.
            store.event("same_family_correction", root_id, would_exclude=excluded, pool=sorted(in_pool))
            excluded = []
        store.enqueue("correct_invoice", request, root_id=root_id, attempt=mission["attempt"] + 1,
                      findings=problems, exclude_families=excluded)
        store.event("correction_enqueued", root_id, attempt=mission["attempt"] + 1,
                    excluded_families=excluded, findings=problems)
        _close_checks(store, mission_id)
    return "correcting"
