"""Tests for the dispatch layer: one test per guarantee, then the whole fault demo.

Everything runs without a model or a key: agents are ScriptedAgent, and the
ERP runs in-process through FastAPI's TestClient (or in a thread for the
end-to-end run).
"""

import json
from pathlib import Path
import threading
import time

import pytest
from fastapi.testclient import TestClient

import fault_demo
from src.config import CONFIG
from src.dispatch.agents import ScriptedAgent
from src.dispatch.erp_client import ErpClient, StaleFence
from src.dispatch.missions import run_step, steps_for
from src.dispatch.notify import flush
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


def test_expired_lease_stops_the_holder_even_before_it_is_requeued(store):
    """Expiry alone ends the right to act: no renew, no checkpoint, no submit, no write check."""
    store.enqueue("service_request", REQUEST, mission_id="J1")
    claim = store.claim("w1", "codex", lease_seconds=0.05)
    time.sleep(0.1)  # expired, and no supervisor has run: the row still says leased to w1, token 1
    assert store.mission("J1")["status"] == "leased" and store.mission("J1")["lease_worker"] == "w1"
    assert not store.holds("J1", "w1", claim.token)
    assert not store.renew("J1", "w1", claim.token, lease_seconds=30), "an expired lease was revived"
    assert not store.save_checkpoint("J1", "check_stock", {}, "w1", claim.token)
    assert not store.submit("J1", "w1", claim.token, "codex")
    assert store.mission("J1")["status"] == "leased"


def test_requeue_on_expiry_revokes_the_old_token_at_the_erp(store, erp, monkeypatch, tmp_path):
    """Between expiry and the next claim, the ERP already refuses the old holder's writes."""
    from src.dispatch import dispatcher as dispatcher_mod
    from src.dispatch.erp_client import StaleFence as Stale
    monkeypatch.setattr(dispatcher_mod.ErpClient, "connect", staticmethod(lambda url: erp))
    d = dispatcher_mod.Dispatcher(str(store.path), "http://unused", pool={})
    store.enqueue("service_request", REQUEST, mission_id="J1")
    claim = store.claim("w1", "codex", lease_seconds=0.05)
    erp.register_fence("J1", claim.token)
    time.sleep(0.1)
    d.supervise()
    assert store.mission("J1")["status"] == "queued"
    body = {"root_id": "J1", "customer": "Customer Two", "message": "booked"}
    with pytest.raises(Stale):
        erp.write("/notifications", "J1", claim.token, "J1:notify_customer", body)
    assert erp.get("/notifications", root_id="J1") == []
    nxt = store.claim("w2", "openai", lease_seconds=30)
    assert nxt.token == claim.token + 1
    erp.register_fence("J1", nxt.token)
    assert not erp.write("/notifications", "J1", nxt.token, "J1:notify_customer", body).replayed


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
    flush(store)  # Slack messages are queued in the verdict's transaction and sent by flush()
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
    with open(os.environ["FAKE_ARGS"], "w") as f:
        json.dump(sys.argv[1:], f)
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
    monkeypatch.setenv("FAKE_ARGS", str(fake_claude.parent / "args.json"))
    plan = ClaudeCodeAgent(fake_claude).plan("notify_customer", REQUEST, {}, [])
    assert plan == {"message": "Booked for Monday."}
    assert fake_claude.is_dir(), "the worker's own workspace was not created"


def test_claude_model_comes_from_the_environment(fake_claude, monkeypatch, tmp_path):
    from src.dispatch.agents import ClaudeCodeAgent
    args_file = tmp_path / "args.json"
    monkeypatch.setenv("FAKE_MODE", "ok")
    monkeypatch.setenv("FAKE_ARGS", str(args_file))
    monkeypatch.delenv("CLAUDE_MODEL", raising=False)
    ClaudeCodeAgent(fake_claude).plan("notify_customer", REQUEST, {}, [])
    assert "--model" not in json.loads(args_file.read_text())
    monkeypatch.setenv("CLAUDE_MODEL", "sonnet")
    ClaudeCodeAgent(fake_claude).plan("notify_customer", REQUEST, {}, [])
    args = json.loads(args_file.read_text())
    assert args[args.index("--model") + 1] == "sonnet"


def test_pid_check_without_proc_treats_zombies_as_dead(monkeypatch):
    """macOS has no /proc: the check falls back to ps and must still see a zombie as dead."""
    import subprocess
    from pathlib import Path

    from src.dispatch import dispatcher
    real_exists = Path.exists
    monkeypatch.setattr(Path, "exists", lambda self: False if str(self).startswith("/proc/") else real_exists(self))
    child = subprocess.Popen(["sleep", "30"])
    try:
        assert dispatcher.pid_alive(child.pid)
        child.kill()
        deadline = time.monotonic() + 5
        while dispatcher.pid_alive(child.pid) and time.monotonic() < deadline:
            time.sleep(0.05)  # not reaped yet, so the process is a zombie
        assert not dispatcher.pid_alive(child.pid)
    finally:
        child.wait()
    assert not dispatcher.pid_alive(child.pid)  # reaped and gone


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


# ---- progress watchdog ------------------------------------------------------------

def test_heartbeating_worker_whose_mission_does_not_move_is_killed_and_the_job_requeued(tmp_path, monkeypatch):
    """A healthy heartbeat is not enough: no step done and no CLI output for too long is a stall."""
    import subprocess

    from src.dispatch import dispatcher as dispatcher_mod

    db = tmp_path / "dispatch.db"
    store = Store(db)
    store.enqueue("service_request", REQUEST, mission_id="J1")
    stuck = subprocess.Popen(["sleep", "60"])  # stands in for the worker process
    try:
        store.register_worker("w1", "claude_code", stuck.pid)
        claim = store.claim("w1", "claude_code", 30)
        assert claim is not None
        monkeypatch.setattr(dispatcher_mod.ErpClient, "connect", staticmethod(lambda url: None))
        d = dispatcher_mod.Dispatcher(str(db), "http://unused", pool={}, stalled_after=1.0)
        d.children["w1"] = stuck

        store.heartbeat("w1", progress_at=time.time())
        d.supervise()
        assert store.mission("J1")["status"] == "leased", "a worker that just made progress was killed"

        store.heartbeat("w1", progress_at=time.time() - 5)  # heartbeat now, progress 5 s ago
        d.supervise()
        assert stuck.wait(timeout=5) is not None, "the stalled worker process was not killed"
        assert store.mission("J1")["status"] == "queued"
        assert store.worker("w1")["status"] == "dead"
        killed = [e for e in store.events() if e["type"] == "stalled_worker_killed"]
        assert killed and killed[0]["data"]["heartbeat_age"] < 1 and killed[0]["data"]["stalled_for"] >= 5
    finally:
        stuck.kill()
        stuck.wait()


def test_heartbeat_without_a_mission_does_not_touch_progress(store):
    store.register_worker("w1", "codex", 1)
    store.heartbeat("w1")
    assert store.worker("w1")["last_progress"] is None


def test_cli_output_counts_as_progress(fake_claude, monkeypatch):
    from src.dispatch.agents import ClaudeCodeAgent
    monkeypatch.setenv("FAKE_MODE", "ok")
    monkeypatch.setenv("FAKE_ARGS", str(fake_claude.parent / "args.json"))
    marks = []
    a = ClaudeCodeAgent(fake_claude)
    a.on_output = lambda: marks.append(time.time())
    a.plan("notify_customer", REQUEST, {}, [])
    assert len(marks) >= 2  # init event and result event


# ---- injected wrong output and single-family pools ------------------------------

def test_injected_bad_output_adds_exactly_one_labour_hour():
    from src.dispatch.missions import add_labour_hour
    plan = {"lines": [{"description": "SKU-1001 x2", "amount": 8.4}, {"description": "Labour 1.0 h", "amount": 85.0}],
            "amount": 93.4}
    wrong = add_labour_hour(plan, 85.0)
    assert wrong["amount"] == 178.4
    assert plan["amount"] == 93.4, "the original plan was changed in place"


def test_correction_stays_in_the_family_when_no_other_family_is_running(store, erp):
    store.register_worker("c1", "claude_code", 1)
    store.register_worker("c2", "claude_code", 2)
    store.enqueue("service_request", REQUEST, mission_id="J1")
    store.add_fault("J1", "bill_customer", "bad_output")
    claim = store.claim("c1", "claude_code", 30)
    assert run_mission(store, erp, agent("claude_code"), "c1", claim) == "submitted"
    assert verify(store, erp, "J1") == "correcting"
    correction = store.missions("queued")[0]
    assert json.loads(correction["exclude_families"]) == []
    assert any(e["type"] == "same_family_correction" for e in store.events())
    fix = store.claim("c2", "claude_code", 30)
    assert fix is not None and fix.mission_id == correction["id"]
    assert run_mission(store, erp, agent("claude_code"), "c2", fix) == "submitted"
    assert verify(store, erp, fix.mission_id) == "done"


def test_live_mode_end_to_end_with_a_stand_in_claude_cli(tmp_path, monkeypatch):
    """The --live path (real adapter, workspaces, streamed liveness, injected faults) with a stand-in CLI."""
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    monkeypatch.setenv("PATH", f"{root / 'tests' / 'support'}:{__import__('os').environ['PATH']}")
    monkeypatch.setenv("ERP_AGENT_ROOT", str(root))
    rows = fault_demo.run(tmp_path / "run", port=8014, pool="claude_code:2", live=True, quiet=True,
                          restart_after=3.0, timeout=150.0, stall_after=8.0)
    failed = [(name, detail) for name, ok, detail in rows if not ok]
    assert not failed, failed
    assert any((tmp_path / "run" / "workspaces").iterdir()), "live workers did not get their own workspaces"


# ---- lost claim acknowledgement ----------------------------------------------------

def test_a_repeated_claim_returns_the_mission_the_worker_already_holds(store):
    """The claim committed but the worker never saw the answer and asks again."""
    store.enqueue("service_request", REQUEST, mission_id="J1")
    store.enqueue("service_request", REQUEST, mission_id="J2")
    first = store.claim("w1", "codex", lease_seconds=30, request_id="req-1")
    again = store.claim("w1", "codex", lease_seconds=30, request_id="req-1")
    assert (again.mission_id, again.token) == (first.mission_id, first.token)
    assert store.mission("J2")["status"] == "queued", "a second mission was leased to the same worker"
    assert any(e["type"] == "claim_redelivered" for e in store.events())
    # A new request is a new claim.
    assert store.claim("w1", "codex", lease_seconds=30, request_id="req-2").mission_id == "J2"


# ---- bounded redelivery ---------------------------------------------------------

def test_a_mission_that_keeps_failing_is_escalated_instead_of_retried_forever(store):
    from src.config import CONFIG
    store.enqueue("service_request", REQUEST, mission_id="J1")
    for n in range(CONFIG.max_failed_deliveries):
        claim = store.claim(f"w{n}", "codex", lease_seconds=30)
        assert claim is not None, f"delivery {n + 1} was not offered"
        store.requeue("J1", reason="silent_exit_detected")
    assert store.mission("J1")["status"] == "escalated"
    assert store.claim("w9", "codex", lease_seconds=30) is None
    dead = [e for e in store.events() if e["type"] == "dead_lettered"]
    assert dead and dead[0]["data"]["failures"] == CONFIG.max_failed_deliveries
    assert any("needs a person" in m["text"] for m in store.outbox_pending())


def test_usage_limit_releases_do_not_count_as_failures(store):
    from src.config import CONFIG
    store.enqueue("service_request", REQUEST, mission_id="J1")
    for n in range(CONFIG.max_failed_deliveries + 2):
        claim = store.claim(f"w{n}", "codex", lease_seconds=30)
        store.release("J1", f"w{n}", claim.token, reason="usage_limit")
    assert store.mission("J1")["status"] == "queued"


# ---- verifier: one transaction per verdict, Slack through an outbox --------------

def _submitted_job(store, erp, broken=False):
    store.register_worker("c1", "codex", 1)
    store.enqueue("service_request", REQUEST, mission_id="J1")
    if broken:
        store.add_fault("J1", "bill_customer", "bad_output")
    claim = store.claim("c1", "codex", 30)
    assert run_mission(store, erp, agent("codex"), "c1", claim) == "submitted"


def test_crash_while_recording_a_pass_leaves_nothing_half_done(store, erp, monkeypatch):
    _submitted_job(store, erp)
    real_deliver = store.deliver
    monkeypatch.setattr(store, "deliver", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("killed")))
    with pytest.raises(RuntimeError):
        verify(store, erp, "J1")
    assert store.mission("J1")["status"] == "awaiting_verification", "marked done without a delivery"
    assert store.outbox_pending() == []
    monkeypatch.setattr(store, "deliver", real_deliver)
    assert verify(store, erp, "J1") == "done"
    assert [r["root_id"] for r in store.con.execute("SELECT root_id FROM deliveries")] == ["J1"]
    assert len(store.outbox_pending()) == 1


def test_crash_while_routing_a_correction_leaves_nothing_half_done(store, erp, monkeypatch):
    _submitted_job(store, erp, broken=True)
    real_enqueue = store.enqueue
    monkeypatch.setattr(store, "enqueue", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("killed")))
    with pytest.raises(RuntimeError):
        verify(store, erp, "J1")
    assert store.mission("J1")["status"] == "awaiting_verification", "stuck in correcting with no correction"
    monkeypatch.setattr(store, "enqueue", real_enqueue)
    assert verify(store, erp, "J1") == "correcting"
    corrections = [m for m in store.missions() if m["kind"] == "correct_invoice"]
    assert len(corrections) == 1


def test_slack_messages_survive_a_failed_post_and_are_sent_once(store, monkeypatch):
    from src.dispatch import notify as notify_mod
    store.outbox_add("Job J1 delivered")
    posts = []

    def flaky(url, json, timeout):
        posts.append(json["text"])
        if len(posts) == 1:
            raise notify_mod.httpx.ConnectError("down")
        return type("R", (), {"raise_for_status": lambda self: None})()

    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.example.invalid/x")
    monkeypatch.setattr(notify_mod.httpx, "post", flaky)
    notify_mod.flush(store, now=0)
    assert len(store.outbox_pending()) == 1, "a failed post dropped the message"
    notify_mod.flush(store, now=0)  # still inside the retry wait: no second post yet
    assert len(posts) == 1
    notify_mod.flush(store, now=3600)
    assert store.outbox_pending() == [] and posts == ["Job J1 delivered", "Job J1 delivered"]
    notify_mod.flush(store, now=7200)
    assert len(posts) == 2, "a sent message was posted again"


def test_nested_transactions_commit_or_roll_back_together(store):
    with pytest.raises(RuntimeError), store.tx():
        store.enqueue("service_request", REQUEST, mission_id="J1")
        raise RuntimeError("abort")
    assert store.mission("J1") is None


# ---- live_check.py ----------------------------------------------------------------

def test_live_check_preflight_passes_with_a_logged_in_cli(monkeypatch):
    import os
    from pathlib import Path
    import live_check
    root = Path(__file__).resolve().parent.parent
    monkeypatch.setenv("PATH", f"{root / 'tests' / 'support'}:{os.environ['PATH']}")
    monkeypatch.setenv("ERP_AGENT_ROOT", str(root))
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    rows = live_check.preflight(port=8015)
    assert [name for name, ok, _, _ in rows if not ok] == []
    assert any(name == "Claude answers non-interactively" for name, *_ in rows)


def test_live_check_preflight_reports_a_missing_cli_and_an_api_key(monkeypatch, tmp_path):
    import live_check
    monkeypatch.setenv("PATH", str(tmp_path))  # no claude here
    monkeypatch.setenv("ANTHROPIC_API_KEY", "x")
    failed = {name: fix for name, ok, _, fix in live_check.preflight(port=8016) if not ok}
    assert "claude CLI on PATH" in failed and "log in" in failed["claude CLI on PATH"]
    assert "ANTHROPIC_API_KEY not set" in failed


# ---- invoice output from a real model ----------------------------------------------

def test_reissue_contract_spells_out_the_invoice_shape():
    from src.dispatch.agents import STEP_CONTRACTS
    contract = STEP_CONTRACTS["reissue_invoice"]
    assert '"lines"' in contract and '"amount"' in contract and "findings" in contract


@pytest.mark.parametrize("plan", [
    {"invoice": {"lines": [{"description": "Labour", "amount": 85.0}], "amount": 85.0}},
    {"corrected_invoice": {"lines": [{"description": "Labour", "amount": 85.0}], "amount": 85.0}},
    {"lines": [{"description": "Labour", "amount": 85.0}], "amount": 85.0},
])
def test_an_invoice_wrapped_one_level_deep_is_accepted(plan):
    from src.dispatch.missions import invoice_plan
    assert invoice_plan(plan) == {"lines": [{"description": "Labour", "amount": 85.0}], "amount": 85.0}


def test_a_rejected_invoice_names_the_keys_the_model_returned():
    from src.dispatch.agents import AgentError
    from src.dispatch.missions import invoice_plan
    with pytest.raises(AgentError, match=r"got keys \['note', 'total'\]"):
        invoice_plan({"total": 85.0, "note": "corrected"})


def test_evidence_bundle_holds_what_a_reviewer_needs(tmp_path):
    import zipfile
    import live_check
    out = tmp_path / "live-20261220-120000"
    out.mkdir()
    (out / "report.md").write_text("report")
    (out / "events.jsonl").write_text("{}\n")
    rows = [("Silent exit detected", True, "ok"), ("Final delivery", False, "missing JOB-103")]
    bundle = live_check.write_evidence(out, "quick", rows, [("claude CLI on PATH", True, "/x", "")], "3 passed\n")
    names = {Path(n).name for n in zipfile.ZipFile(bundle).namelist()}
    assert {"report.md", "events.jsonl", "revision.txt", "environment.txt", "tests.txt", "checks.txt",
            "REPRODUCE.md"} <= names
    assert "1/2 checks passed" in (out / "checks.txt").read_text()
    assert "FAIL  Final delivery" in (out / "checks.txt").read_text()
    assert "commit: " in (out / "revision.txt").read_text()
    assert "--run quick" in (out / "REPRODUCE.md").read_text()


# ---- the ERP write gate checks the lease deadline itself -------------------------------

BODY = {"root_id": "J1", "customer": "Customer Two", "message": "booked"}


def test_gate_refuses_a_write_with_no_registered_lease(erp):
    """Fail closed: a token the gate never registered cannot write."""
    with pytest.raises(StaleFence, match="no lease"):
        erp.write("/notifications", "J1", 1, "J1:notify_customer", BODY)
    assert erp.get("/notifications", root_id="J1") == []


def test_gate_refuses_the_current_token_once_its_deadline_passes(erp):
    """Closes the race: expired at the gate means refused, even before anyone reclaims."""
    erp.register_fence("J1", 1, lease_seconds=0.2)
    time.sleep(0.3)
    with pytest.raises(StaleFence, match="expired"):
        erp.write("/notifications", "J1", 1, "J1:notify_customer", BODY)
    with pytest.raises(StaleFence, match="expired"):
        erp.renew_fence("J1", 1, lease_seconds=5)  # an expired lease cannot be revived
    assert erp.get("/notifications", root_id="J1") == []


def test_gate_renewal_keeps_the_lease_alive(erp):
    erp.register_fence("J1", 1, lease_seconds=0.3)
    for _ in range(3):
        time.sleep(0.15)
        erp.renew_fence("J1", 1, lease_seconds=0.3)
    assert not erp.write("/notifications", "J1", 1, "J1:notify_customer", BODY).replayed


def test_gate_revocation_blocks_the_old_token_until_a_new_claim_registers(erp):
    erp.register_fence("J1", 1, lease_seconds=30)
    erp.revoke_fence("J1", 1)
    with pytest.raises(StaleFence):
        erp.write("/notifications", "J1", 1, "J1:notify_customer", BODY)
    with pytest.raises(StaleFence):
        erp.register_fence("J1", 1, lease_seconds=30)  # the revoked token cannot come back
    erp.register_fence("J1", 2, lease_seconds=30)
    assert not erp.write("/notifications", "J1", 2, "J1:notify_customer", BODY).replayed


def test_gate_refuses_a_higher_token_that_was_never_registered(erp):
    erp.register_fence("J1", 1, lease_seconds=30)
    with pytest.raises(StaleFence, match="not registered"):
        erp.write("/notifications", "J1", 2, "J1:notify_customer", BODY)


# ---- verification in checker processes --------------------------------------------------

def _submitted(store, erp, worker="c1", family="codex"):
    store.register_worker(worker, family, 1)
    store.enqueue("service_request", REQUEST, mission_id="J1")
    claim = store.claim(worker, family, 30)
    assert run_mission(store, erp, agent(family), worker, claim) == "submitted"


def test_submitting_queues_a_qc_mission_that_only_checkers_can_claim(store, erp):
    _submitted(store, erp)
    assert store.claim("c2", "openai", 30) is None, "a worker picked up a QC mission"
    qc = store.claim("q1", "checker", 30, role="check")
    assert qc.kind == "verify" and qc.payload["target"] == "J1"
    assert store.claim("q2", "checker", 30, role="check") is None


def test_results_wait_in_the_qc_queue_when_no_checker_is_available(store, erp):
    """No automatic approval: without a checker nothing is verified, and other work is unaffected."""
    from src.dispatch.dispatcher import Dispatcher
    _submitted(store, erp)
    store.enqueue("service_request", REQUEST, mission_id="J2")
    d = Dispatcher.__new__(Dispatcher)  # supervision only; no pool to spawn
    d.store, d.erp, d.pool, d.children, d.stalled_after = store, erp, {}, {}, 8
    d.tick()
    assert store.mission("J1")["status"] == "awaiting_verification"
    assert store.claim("c1", "codex", 30).mission_id == "J2"


def test_a_checker_that_lost_its_lease_cannot_record_a_verdict(store, erp):
    from src.dispatch.worker import run_check
    _submitted(store, erp)
    qc = store.claim("q1", "checker", lease_seconds=0.05, role="check")
    time.sleep(0.1)  # q1's lease ran out while it was checking
    assert run_check(store, erp, "q1", qc) == "refused"
    assert store.mission("J1")["status"] == "awaiting_verification"
    store.requeue(qc.mission_id, reason="lease_expired")
    backup = store.claim("q2", "checker", 30, role="check")
    assert run_check(store, erp, "q2", backup) == "done"
    passed = [e for e in store.events() if e["type"] == "verification_passed"]
    assert len(passed) == 1 and passed[0]["data"]["checker"] == "q2"


def test_the_same_result_cannot_be_verified_twice(store, erp):
    _submitted(store, erp)
    assert verify(store, erp, "J1") == "done"
    assert verify(store, erp, "J1") == "refused"
    assert [r["root_id"] for r in store.con.execute("SELECT root_id FROM deliveries")] == ["J1"]
    assert store.claim("q1", "checker", 30, role="check") is None, "the QC mission was not closed by the verdict"


# ---- Slack: ambiguous outcomes are reconciled, never blindly reposted -----------------

class FakeSlack:
    """Slack's Web API, as an httpx transport: chat.postMessage and conversations.history."""

    def __init__(self, post_outcomes):
        import httpx
        self.httpx = httpx
        self.outcomes = list(post_outcomes)  # per post: "ok", "ok_but_timeout", "timeout_unsent", "error"
        self.posts, self.channel = [], []

    def handler(self, request):
        import json as _json
        if request.url.path.endswith("chat.postMessage"):
            body = _json.loads(request.content)
            self.posts.append(body)
            outcome = self.outcomes.pop(0)
            if outcome in ("ok", "ok_but_timeout"):
                self.channel.append({"text": body["text"], "ts": str(len(self.posts)), "metadata": body["metadata"]})
            if outcome in ("ok_but_timeout", "timeout_unsent"):
                raise self.httpx.ReadTimeout("no response", request=request)
            if outcome == "error":
                return self.httpx.Response(200, json={"ok": False, "error": "ratelimited"})
            return self.httpx.Response(200, json={"ok": True, "ts": str(len(self.posts))})
        if request.url.path.endswith("conversations.history"):
            return self.httpx.Response(200, json={"ok": True, "messages": list(reversed(self.channel))})
        return self.httpx.Response(404)

    def client(self):
        return self.httpx.Client(transport=self.httpx.MockTransport(self.handler))


@pytest.fixture
def slack_bot(monkeypatch):
    monkeypatch.delenv("SLACK_WEBHOOK_URL", raising=False)
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-test")
    monkeypatch.setenv("SLACK_CHANNEL", "C123")


def test_a_post_whose_answer_was_lost_is_found_in_history_and_not_reposted(store, slack_bot):
    from src.dispatch import notify as notify_mod
    slack = FakeSlack(["ok_but_timeout"])
    store.outbox_add("Job J1 delivered")
    notify_mod.flush(store, now=100, client=slack.client())
    assert store.outbox_pending()[0]["state"] == "uncertain"
    notify_mod.flush(store, now=101, client=slack.client())  # inside the visibility grace: no check yet
    notify_mod.flush(store, now=200, client=slack.client())
    assert store.outbox_pending() == []
    assert len(slack.posts) == 1 and len(slack.channel) == 1
    assert any(e["type"] == "slack_reconciled" for e in store.events())


def test_an_unconfirmed_post_is_held_for_review_not_reposted(store, slack_bot):
    from src.config import CONFIG
    from src.dispatch import notify as notify_mod
    slack = FakeSlack(["timeout_unsent"])
    store.outbox_add("Job J1 delivered")
    t = 100.0
    notify_mod.flush(store, now=t, client=slack.client())
    for _ in range(CONFIG.slack_reconcile_checks + 1):
        t += CONFIG.slack_visibility_grace_seconds + 1
        notify_mod.flush(store, now=t, client=slack.client())
    held = store.outbox_pending()
    assert len(held) == 1 and held[0]["state"] == "held"
    assert len(slack.posts) == 1, "an unconfirmed message was posted again"
    assert any(e["type"] == "slack_delivery_held" for e in store.events())


def test_a_definite_slack_error_is_retried_and_sent(store, slack_bot):
    from src.dispatch import notify as notify_mod
    slack = FakeSlack(["error", "ok"])
    store.outbox_add("Job J1 delivered")
    notify_mod.flush(store, now=100, client=slack.client())
    assert store.outbox_pending()[0]["state"] == "pending"
    notify_mod.flush(store, now=1000, client=slack.client())
    assert store.outbox_pending() == [] and len(slack.channel) == 1
    assert slack.posts[-1]["metadata"]["event_payload"]["outbox_id"] == 1


def test_webhook_ambiguous_outcome_is_held_because_it_cannot_be_checked(store, monkeypatch):
    from src.config import CONFIG
    from src.dispatch import notify as notify_mod
    monkeypatch.delenv("SLACK_BOT_TOKEN", raising=False)
    monkeypatch.setenv("SLACK_WEBHOOK_URL", "https://hooks.example.invalid/x")
    posts = []

    def lost_answer(url, json, timeout):
        posts.append(json["text"])
        raise notify_mod.httpx.ReadTimeout("no response")

    monkeypatch.setattr(notify_mod.httpx, "post", lost_answer)
    store.outbox_add("Job J1 delivered")
    notify_mod.flush(store, now=100)
    notify_mod.flush(store, now=100 + CONFIG.slack_visibility_grace_seconds + 1)
    assert store.outbox_pending()[0]["state"] == "held" and len(posts) == 1


def test_live_check_reports_the_slack_mode(monkeypatch):
    import live_check
    for var in ("SLACK_BOT_TOKEN", "SLACK_CHANNEL", "SLACK_WEBHOOK_URL"):
        monkeypatch.delenv(var, raising=False)
    name, ok, detail, _ = live_check.slack_ready()
    assert ok and "dry run" in detail

    import httpx
    monkeypatch.setenv("SLACK_BOT_TOKEN", "xoxb-test")
    monkeypatch.setenv("SLACK_CHANNEL", "C123")
    answers = iter([{"ok": False, "error": "not_in_channel"}, {"ok": True, "messages": []}])
    monkeypatch.setattr(httpx, "get", lambda *a, **k: type("R", (), {"json": lambda self: next(answers)})())
    name, ok, detail, fix = live_check.slack_ready()
    assert not ok and detail == "not_in_channel" and "/invite" in fix
    name, ok, detail, _ = live_check.slack_ready()
    assert ok and "C123" in detail


# ---- status panel -------------------------------------------------------------------------

def test_panel_shows_live_state_and_marks_unknowns_unavailable(store, erp):
    from fastapi.testclient import TestClient
    from src.dispatch.panel import create_app, state
    store.register_worker("c1", "codex", 1)
    store.register_worker("checker-1", "checker", 2)
    store.enqueue("service_request", REQUEST, mission_id="J1")
    store.enqueue("service_request", REQUEST, mission_id="J2")
    claim = store.claim("c1", "codex", 30)
    assert run_mission(store, erp, agent("codex"), "c1", claim) == "submitted"
    store.requeue("J2", reason="silent_exit_detected")
    s = state(Path(store.path))
    assert {w["id"]: w["role"] for w in s["workers"]} == {"c1": "worker", "checker-1": "checker"}
    assert [(q["target"], q["status"]) for q in s["qc"]] == [("J1", "queued")]
    assert {j["id"]: j["status"] for j in s["jobs"]} == {"J1": "awaiting_verification", "J2": "queued"}
    assert s["cost"] == s["model_usage"] == "unavailable"
    page = TestClient(create_app(Path(store.path))).get("/").text
    assert "checker-1" in page and "QC queue" in page and "unavailable" in page


def test_panel_without_a_run_says_so(tmp_path):
    from src.dispatch.panel import render, state
    assert "no run found" in render(state(tmp_path / "missing.db"))
