"""Tests for the dispatch layer: one test per guarantee, then the whole fault demo.

Everything runs without a model or a key: agents are ScriptedAgent, and the
ERP runs in-process through FastAPI's TestClient (or in a thread for the
end-to-end run).
"""

import json
import threading
import time

import pytest
from fastapi.testclient import TestClient

import fault_demo
from src.config import CONFIG
from src.dispatch.agents import ScriptedAgent
from src.dispatch.erp_client import ErpClient, StaleFence
from src.dispatch.missions import run_step, steps_for
from src.dispatch.store import Store
from src.dispatch.verifier import verify
from src.dispatch.worker import run_mission
from src.erp_service import app as erp_app

REQUEST = {"customer": "Customer Two", "description": "Gasket kit", "team": "Team Green",
           "parts": [{"item_id": "SKU-1006", "qty": 10}], "labour_hours": 1.0, "scheduled_for": "2026-12-23"}


@pytest.fixture
def store(tmp_path):
    s = Store(tmp_path / "dispatch.db")
    yield s
    s.close()


@pytest.fixture
def erp():
    with TestClient(erp_app) as client:  # entering runs the lifespan, which rebuilds the fixture DB
        yield ErpClient(client)


def agent(family="codex"):
    return ScriptedAgent(family, step_seconds=0)


def test_claims_are_exclusive_under_concurrency(tmp_path):
    db = tmp_path / "dispatch.db"
    seed = Store(db)
    for i in range(60):
        seed.enqueue("service_request", REQUEST, mission_id=f"J{i:02d}")
    claimed, lock = [], threading.Lock()

    def claimer(n):
        own = Store(db)  # one connection per thread, as separate worker processes would have
        while (claim := own.claim(f"w{n}", "codex", 30)) is not None:
            with lock:
                claimed.append(claim.mission_id)

    threads = [threading.Thread(target=claimer, args=(n,)) for n in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(claimed) == 60
    assert len(set(claimed)) == 60, "a mission was claimed twice"


def test_expired_lease_is_requeued_and_the_old_token_stops_working(store):
    store.enqueue("service_request", REQUEST, mission_id="J1")
    first = store.claim("w1", "codex", lease_seconds=0.05)
    assert first.token == 1
    assert store.renew("J1", "w1", 1, lease_seconds=0.05)

    time.sleep(0.1)
    for mission in store.expired_leases():
        store.requeue(mission["id"], reason="lease_expired")

    second = store.claim("w2", "openai", lease_seconds=30)
    assert second.mission_id == "J1" and second.token == 2
    assert not store.renew("J1", "w1", 1, lease_seconds=30), "old holder renewed a lease it lost"
    assert not store.save_checkpoint("J1", "check_stock", {}, "w1", 1), "old holder wrote a checkpoint"
    assert store.save_checkpoint("J1", "check_stock", {}, "w2", 2)


def test_erp_refuses_stale_tokens_and_replays_repeated_keys(erp):
    erp.register_fence("J1", 2)
    body = {"root_id": "J1", "customer": "Customer Two", "message": "booked"}
    with pytest.raises(StaleFence):
        erp.write("/notifications", "J1", 1, "J1:notify_customer", body)

    first = erp.write("/notifications", "J1", 2, "J1:notify_customer", body)
    again = erp.write("/notifications", "J1", 2, "J1:notify_customer", body)
    assert not first.replayed and again.replayed
    assert again.body == first.body
    assert len(erp.get("/notifications", root_id="J1")) == 1


def test_crash_after_a_write_resumes_from_checkpoint_without_acting_twice(store, erp):
    store.enqueue("service_request", REQUEST, mission_id="J1")
    first = store.claim("w1", "codex", 30)
    erp.register_fence("J1", first.token)
    context = {}
    for step in steps_for("service_request"):
        context[step] = run_step(step, first, context, agent(), erp)
        if step == "notify_customer":
            break  # the notification went out; the worker dies before checkpointing it
        store.save_checkpoint("J1", step, context[step], "w1", first.token)
    store.requeue("J1", reason="silent_exit_detected")

    second = store.claim("w2", "openai", 30)
    assert run_mission(store, erp, agent("openai"), "w2", second) == "submitted"

    events = store.events()
    skipped = [e["data"]["step"] for e in events if e["type"] == "step_skipped_checkpoint"]
    assert skipped == ["check_stock", "open_work_order", "reserve_parts", "bill_customer"]
    assert any(e["type"] == "duplicate_suppressed" and e["data"]["step"] == "notify_customer" for e in events)
    assert len(erp.get("/notifications", root_id="J1")) == 1
    assert len(erp.get("/work_orders", root_id="J1")) == 1


def test_wrong_invoice_is_corrected_by_another_family_and_then_delivered(store, erp):
    store.enqueue("service_request", REQUEST, mission_id="J1")
    store.add_fault("J1", "bill_customer", "bad_output")
    claim = store.claim("w1", "openai", 30)
    assert run_mission(store, erp, agent("openai"), "w1", claim) == "submitted"
    assert verify(store, erp, "J1") == "correcting"

    correction = store.missions("queued")[0]
    assert correction["kind"] == "correct_invoice"
    assert json.loads(correction["exclude_families"]) == ["openai"]
    assert "expected 96.00" in json.loads(correction["findings"])[0]
    assert store.claim("w9", "openai", 30) is None, "the family that made the mistake was given the correction"

    fix = store.claim("w2", "codex", 30)
    assert run_mission(store, erp, agent("codex"), "w2", fix) == "submitted"
    assert verify(store, erp, fix.mission_id) == "done"
    assert store.mission("J1")["status"] == "done"
    active = [i for i in erp.get("/invoices", root_id="J1") if i["status"] != "void"]
    assert len(active) == 1 and active[0]["amount"] == 96.0


def test_job_is_escalated_after_the_last_correction_round_fails(store, erp):
    store.enqueue("service_request", REQUEST, mission_id="J1")
    store.add_fault("J1", "bill_customer", "bad_output")
    for _ in range(CONFIG.max_corrections):
        store.add_fault("J1", "reissue_invoice", "bad_output")

    families = iter(["openai", "codex", "claude_code"])
    while True:
        family = next(families)
        claim = store.claim(f"w-{family}", family, 30)
        assert claim is not None, f"no mission available to {family}"
        run_mission(store, erp, agent(family), f"w-{family}", claim)
        outcome = verify(store, erp, claim.mission_id)
        if outcome != "correcting":
            break
    assert outcome == "escalated"
    assert store.mission("J1")["status"] == "escalated"
    assert any(e["type"] == "slack_dry_run" and "needs a person" in e["data"]["text"] for e in store.events())


def test_fault_demo_end_to_end(tmp_path):
    """Run the full scenario: real worker processes, a real dispatcher killed mid-run."""
    rows = fault_demo.run(tmp_path / "run", port=8013, quiet=True)
    failed = [(name, detail) for name, ok, detail in rows if not ok]
    assert not failed, failed
    assert (tmp_path / "run" / "events.jsonl").exists()
    assert (tmp_path / "run" / "report.md").exists()


# ---- CLI adapter behaviour, against a fake `claude` executable -----------------

FAKE_CLAUDE = """#!/usr/bin/env python3
import json, os, sys, time
mode = os.environ["FAKE_MODE"]
print(json.dumps({"type": "system", "subtype": "init"}), flush=True)
if mode == "ok":
    print(json.dumps({"type": "result", "is_error": False,
                      "result": 'Here you go: {"message": "Booked for Monday."}'}), flush=True)
elif mode == "limit":
    print(json.dumps({"type": "result", "is_error": True, "result": "Claude usage limit reached."}), flush=True)
    sys.exit(1)
elif mode == "hang":
    time.sleep(30)
"""


@pytest.fixture
def fake_claude(tmp_path, monkeypatch):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    script = bin_dir / "claude"
    script.write_text(FAKE_CLAUDE)
    script.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{__import__('os').environ['PATH']}")
    return tmp_path / "workspace"


def test_claude_code_adapter_reads_the_result_event(fake_claude, monkeypatch):
    from src.dispatch.agents import ClaudeCodeAgent
    monkeypatch.setenv("FAKE_MODE", "ok")
    plan = ClaudeCodeAgent(fake_claude).plan("notify_customer", REQUEST, {}, [])
    assert plan == {"message": "Booked for Monday."}
    assert fake_claude.is_dir(), "the worker's own workspace was not created"


def test_claude_code_adapter_turns_a_limit_message_into_a_cooldown(fake_claude, monkeypatch):
    from src.dispatch.agents import ClaudeCodeAgent, UsageLimited
    monkeypatch.setenv("FAKE_MODE", "limit")
    with pytest.raises(UsageLimited):
        ClaudeCodeAgent(fake_claude).plan("notify_customer", REQUEST, {}, [])


def test_claude_code_adapter_kills_a_silent_cli(fake_claude, monkeypatch):
    from src.dispatch.agents import AgentError, ClaudeCodeAgent
    monkeypatch.setenv("FAKE_MODE", "hang")
    started = time.monotonic()
    with pytest.raises(AgentError, match="killed as hung"):
        ClaudeCodeAgent(fake_claude, stall_seconds=1).plan("notify_customer", REQUEST, {}, [])
    assert time.monotonic() - started < 5


def test_a_family_on_cooldown_cannot_claim(store):
    store.enqueue("service_request", REQUEST, mission_id="J1")
    store.register_worker("openai-1", "openai", 1)
    store.register_worker("openai-2", "openai", 2)
    store.limit_family("openai", time.time() + 30)
    assert store.claim("openai-2", "openai", 30) is None, "a paused family claimed work"
    assert store.claim("codex-1", "codex", 30).mission_id == "J1"
