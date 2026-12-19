"""What a mission does, step by step, and how each step touches the ERP.

A service request mission books a maintenance job end to end:

    check_stock      read prices and find a location with enough stock   (read only)
    open_work_order  create the work order                               (ERP write)
    reserve_parts    take the parts out of stock                         (ERP write)
    bill_customer    issue the invoice                                   (ERP write)
    notify_customer  tell the customer                                   (ERP write)

A correction mission repairs a rejected invoice:

    check_stock      as above, to get current prices                     (read only)
    void_invoice     void every active invoice for the job               (ERP write)
    reissue_invoice  issue a corrected invoice                           (ERP write)

Every write carries the mission's fencing token and an idempotency key made of
the mission id and the step, so repeating a step after a crash returns the
original result instead of acting again.
"""

from src.config import CONFIG
from src.dispatch.agents import Agent, AgentError
from src.dispatch.erp_client import ErpClient
from src.dispatch.store import Claim

SERVICE_STEPS = ("check_stock", "open_work_order", "reserve_parts", "bill_customer", "notify_customer")
CORRECTION_STEPS = ("check_stock", "void_invoice", "reissue_invoice")


def steps_for(kind: str) -> tuple[str, ...]:
    return {"service_request": SERVICE_STEPS, "correct_invoice": CORRECTION_STEPS}[kind]


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AgentError(f"agent output rejected: {message}")


def invoice_plan(plan: dict) -> dict:
    """The invoice a model returned, as {lines, amount}.

    Real models sometimes wrap the object one level deep ({"invoice": {...}}).
    That is unwrapped; anything else without lines and amount is rejected, and
    the error names the keys that came back so the log shows what went wrong.
    """
    if "lines" not in plan and len(plan) == 1:
        (inner,) = plan.values()
        if isinstance(inner, dict):
            plan = inner
    lines, amount = plan.get("lines"), plan.get("amount")
    require(isinstance(lines, list) and bool(lines) and isinstance(amount, (int, float)),
            f"invoice needs lines and amount; got keys {sorted(plan)}")
    return {"lines": lines, "amount": amount}


def add_labour_hour(plan: dict, rate: float) -> dict:
    """Injected bad_output: bill one labour hour too many, whatever the model returned.

    Applied after the model answers, so the same fault works with scripted and
    real workers. The verifier has to catch it from the ERP's records.
    """
    lines = [dict(line) for line in plan.get("lines") or []]
    labour = next((line for line in lines if str(line.get("description", "")).lower().startswith("labour")), None)
    if labour is None:
        labour = {"description": "Labour", "amount": 0.0}
        lines.append(labour)
    labour["amount"] = round(float(labour.get("amount", 0)) + rate, 2)
    labour["description"] = f'{labour["description"]} (+1 h)'
    return {**plan, "lines": lines, "amount": round(sum(float(line.get("amount", 0)) for line in lines), 2)}


def run_step(step: str, claim: Claim, context: dict, agent: Agent, erp: ErpClient, broken: bool = False) -> dict:
    """Run one step and return what to checkpoint. 'replayed' records a duplicate the ERP absorbed."""
    mission, mid, token, root = claim.payload, claim.mission_id, claim.token, claim.root_id
    key = f"{mid}:{step}"

    if step == "check_stock":
        prices = {item["id"]: item["unit_price"] for item in erp.get("/items")}
        locations = {}
        for part in mission["parts"]:
            rows = erp.get(f'/items/{part["item_id"]}/stock')
            enough = [r["location"] for r in rows if r["on_hand"] >= part["qty"]]
            if not enough:
                raise AgentError(f'not enough {part["item_id"]} in any location')
            locations[part["item_id"]] = enough[0]
        return {"prices": prices, "locations": locations, "labour_rate": CONFIG.labour_rate}

    if step == "open_work_order":
        plan = agent.plan(step, mission, context, claim.findings, broken)
        require(plan.get("assigned_to") in ("Team Red", "Team Blue", "Team Green"), "unknown team")
        result = erp.write("/work_orders", mid, token, key, {
            "root_id": root, "description": plan["description"],
            "scheduled_for": plan["scheduled_for"], "assigned_to": plan["assigned_to"],
        })
        return {**result.body, "replayed": result.replayed}

    if step == "reserve_parts":
        plan = agent.plan(step, mission, context, claim.findings, broken)
        require(isinstance(plan.get("lines"), list) and plan["lines"], "no reservation lines")
        result = erp.write("/reservations", mid, token, key, {"root_id": root, "lines": plan["lines"]})
        return {**result.body, "replayed": result.replayed}

    if step in ("bill_customer", "reissue_invoice"):
        plan = invoice_plan(agent.plan(step, mission, context, claim.findings, broken))
        if broken:
            plan = add_labour_hour(plan, context.get("check_stock", {}).get("labour_rate", CONFIG.labour_rate))
        result = erp.write("/invoices", mid, token, key, {
            "root_id": root, "customer": mission["customer"], "due_date": mission["scheduled_for"],
            "lines": plan["lines"], "amount": plan["amount"],
        })
        return {**result.body, "replayed": result.replayed}

    if step == "notify_customer":
        plan = agent.plan(step, mission, context, claim.findings, broken)
        require(bool(plan.get("message")), "empty message")
        result = erp.write("/notifications", mid, token, key,
                           {"root_id": root, "customer": mission["customer"], "message": plan["message"]})
        return {**result.body, "replayed": result.replayed}

    if step == "void_invoice":
        voided = []
        for invoice in erp.get("/invoices", root_id=root):
            if invoice["status"] != "void":
                erp.write(f'/invoices/{invoice["id"]}/void', mid, token, f'{key}:{invoice["id"]}')
                voided.append(invoice["id"])
        return {"voided": voided}

    raise ValueError(f"unknown step {step}")
