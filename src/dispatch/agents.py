"""Model families a worker can run, behind one interface.

An agent only proposes: given a step and the mission so far, it returns the
JSON the step needs (who to assign, what to bill, what to tell the customer).
The worker validates that JSON and performs the ERP write itself, with the
fencing token and idempotency key. Agents never touch the ERP directly, so a
model can be wrong but cannot act twice or act after losing its lease.

Families:
- claude_code: the Claude Code CLI in non-interactive mode
- codex:       the Codex CLI in non-interactive mode
- openai:      the OpenAI chat completions API

The fault demo and the tests use ScriptedAgent under each family name, so the
failures it injects are reproducible and need no keys. Pass --live to the
worker to use the real adapters below.

CLI workers fail differently from API calls, so the CLI adapters:
- run each worker's CLI in its own workspace directory, so two workers never
  share files or session state;
- read the CLI's output as a stream and treat every line as a sign of life: a
  CLI that goes silent for stall_seconds is killed as hung (Claude Code runs
  with --output-format stream-json, which emits one JSON event per line);
- parse limit and login messages, which arrive as text rather than HTTP
  statuses, into UsageLimited (the family cools down) or AgentError (the
  mission goes back to the queue), instead of treating them as crashes.
"""

import json
import os
import re
import subprocess
import threading
import time
from pathlib import Path
from collections.abc import Callable
from typing import Protocol

import httpx

FAMILIES = ("claude_code", "codex", "openai")

LIMIT_PATTERNS = re.compile(r"usage limit|rate limit|limit reached|quota|too many requests|429", re.I)
AUTH_PATTERNS = re.compile(r"not logged in|please log in|unauthori[sz]ed|invalid api key|401", re.I)

STEP_CONTRACTS = {
    "open_work_order": '{"description": str, "scheduled_for": "YYYY-MM-DD", "assigned_to": one of '
                       '"Team Red" | "Team Blue" | "Team Green"}',
    "reserve_parts": '{"lines": [{"item_id": str, "location": str, "qty": int}]} using the locations found in check_stock',
    "bill_customer": '{"lines": [{"description": str, "amount": number}], "amount": number} where amount is the sum of '
                     'qty x unit_price for every part plus labour_hours x labour_rate',
    "reissue_invoice": '{"lines": [{"description": str, "amount": number}], "amount": number}, with "lines" and '
                       '"amount" at the top level, where amount is the sum of qty x unit_price for every part plus '
                       'labour_hours x labour_rate. This replaces an invoice the verifier rejected: fix every '
                       'problem listed in findings',
    "notify_customer": '{"message": str} one or two sentences confirming the visit date and team',
}


class UsageLimited(Exception):
    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


class AgentError(Exception):
    """The agent failed in a way another worker might not (bad output, auth, timeout)."""


class Agent(Protocol):
    family: str

    def plan(self, step: str, mission: dict, context: dict, findings: list, broken: bool = False) -> dict: ...


def prompt_for(step: str, mission: dict, context: dict, findings: list) -> str:
    return (
        "You are one worker in an ERP fulfilment pipeline. Produce the input for one step.\n"
        f"Step: {step}\n"
        f"Return only a JSON object of this shape, nothing else: {STEP_CONTRACTS[step]}\n\n"
        f"Service request:\n{json.dumps(mission, indent=2)}\n\n"
        f"Results of earlier steps:\n{json.dumps(context, indent=2)}\n"
        + (f"\nA verifier rejected the previous attempt with these findings:\n{json.dumps(findings, indent=2)}\n"
           if findings else "")
    )


def extract_json(text: str) -> dict:
    """Pull the last JSON object out of CLI output that may contain prose around it."""
    for match in reversed(list(re.finditer(r"\{.*\}", text, re.S))):
        try:
            return json.loads(match.group(0))
        except json.JSONDecodeError:
            continue
    raise AgentError(f"no JSON object in agent output: {text[:200]!r}")


def invoice_lines(mission: dict, context: dict, labour_hours: float) -> dict:
    prices = context["check_stock"]["prices"]
    rate = context["check_stock"]["labour_rate"]
    lines = [
        {"description": f'{p["qty"]} x {p["item_id"]}', "amount": round(p["qty"] * prices[p["item_id"]], 2)}
        for p in mission["parts"]
    ]
    lines.append({"description": f"Labour {labour_hours} h", "amount": round(labour_hours * rate, 2)})
    return {"lines": lines, "amount": round(sum(line["amount"] for line in lines), 2)}


class ScriptedAgent:
    """Deterministic stand-in for a model: always answers correctly. Wrong answers are injected in missions."""

    def __init__(self, family: str, step_seconds: float = 0.4) -> None:
        self.family = family
        self.step_seconds = step_seconds

    def plan(self, step: str, mission: dict, context: dict, findings: list, broken: bool = False) -> dict:
        time.sleep(self.step_seconds)  # stands in for model latency
        if step == "open_work_order":
            return {"description": mission["description"], "scheduled_for": mission["scheduled_for"],
                    "assigned_to": mission.get("team", "Team Red")}
        if step == "reserve_parts":
            locations = context["check_stock"]["locations"]
            return {"lines": [{"item_id": p["item_id"], "location": locations[p["item_id"]], "qty": p["qty"]}
                              for p in mission["parts"]]}
        if step in ("bill_customer", "reissue_invoice"):
            return invoice_lines(mission, context, mission["labour_hours"])
        if step == "notify_customer":
            return {"message": f'Your visit "{mission["description"]}" is booked for {mission["scheduled_for"]} '
                               f'with {mission.get("team", "Team Red")}.'}
        raise AgentError(f"no plan for step {step}")


def run_cli(cmd: list[str], workspace: Path, stall_seconds: float, total_seconds: float,
            on_output: Callable[[], None] | None = None) -> tuple[int, list[str]]:
    """Run a CLI agent in its own workspace and watch its output stream for liveness.

    Every line the CLI prints counts as a sign of life. A CLI that prints
    nothing for stall_seconds is treated as hung: it is killed and the step
    fails with AgentError, so the mission can go to another worker instead of
    waiting for the lease to run out.
    """
    workspace.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(cmd, cwd=workspace, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    lines: list[str] = []
    last_output = time.monotonic()
    started = last_output

    def reader() -> None:
        nonlocal last_output
        for line in proc.stdout:
            lines.append(line)
            last_output = time.monotonic()
            if on_output:
                on_output()  # the worker reports this as progress on its mission

    thread = threading.Thread(target=reader, daemon=True)
    thread.start()
    while proc.poll() is None:
        now = time.monotonic()
        if now - last_output > stall_seconds or now - started > total_seconds:
            proc.kill()
            proc.wait()
            raise AgentError(f"{cmd[0]} produced no output for {now - last_output:.0f}s; killed as hung")
        time.sleep(0.2)
    thread.join(timeout=2)
    return proc.returncode, lines


class ClaudeCodeAgent:
    """Claude Code in print mode, streaming JSON events (one per line) as a heartbeat."""

    family = "claude_code"

    def __init__(self, workspace: Path, stall_seconds: float = 120, total_seconds: float = 600) -> None:
        self.workspace, self.stall, self.total = workspace, stall_seconds, total_seconds
        self.on_output: Callable[[], None] | None = None

    @staticmethod
    def model_args() -> list[str]:
        """CLAUDE_MODEL (e.g. sonnet) picks the worker model without touching your own default."""
        model = os.environ.get("CLAUDE_MODEL")
        return ["--model", model] if model else []

    def plan(self, step: str, mission: dict, context: dict, findings: list, broken: bool = False) -> dict:
        code, lines = run_cli(
            ["claude", "-p", prompt_for(step, mission, context, findings),
             "--output-format", "stream-json", "--verbose", *self.model_args()],
            self.workspace, self.stall, self.total, self.on_output,
        )
        text = "".join(lines)
        result = None
        for line in lines:
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(event, dict) and event.get("type") == "result":
                result = event
        if result is None or code != 0 or result.get("is_error"):
            message = str(result.get("result", "")) if result else text
            if LIMIT_PATTERNS.search(message):
                raise UsageLimited(message.strip()[:200])
            if AUTH_PATTERNS.search(message):
                raise AgentError("claude is not authenticated")
            raise AgentError(f"claude failed (exit {code}): {message[:200]!r}")
        return extract_json(str(result.get("result", "")))


class CodexAgent:
    """Codex in exec mode. Its workspace is a git repository, which codex expects."""

    family = "codex"

    def __init__(self, workspace: Path, stall_seconds: float = 120, total_seconds: float = 600) -> None:
        self.workspace, self.stall, self.total = workspace, stall_seconds, total_seconds
        self.on_output: Callable[[], None] | None = None

    def plan(self, step: str, mission: dict, context: dict, findings: list, broken: bool = False) -> dict:
        if not (self.workspace / ".git").exists():
            self.workspace.mkdir(parents=True, exist_ok=True)
            subprocess.run(["git", "init", "-q"], cwd=self.workspace, check=True)
        code, lines = run_cli(["codex", "exec", prompt_for(step, mission, context, findings)],
                              self.workspace, self.stall, self.total, self.on_output)
        text = "".join(lines)
        if code != 0:
            if LIMIT_PATTERNS.search(text):
                raise UsageLimited(text.strip()[-200:])
            if AUTH_PATTERNS.search(text):
                raise AgentError("codex is not authenticated")
            raise AgentError(f"codex exited {code}: {text[-200:]!r}")
        return extract_json(text)


class OpenAIAgent:
    family = "openai"

    def __init__(self, timeout: float = 120) -> None:
        self.model = os.environ.get("OPENAI_MODEL")
        if not self.model:
            raise AgentError("set OPENAI_MODEL to the model id this worker should use")
        self.http = httpx.Client(
            base_url="https://api.openai.com/v1", timeout=timeout,
            headers={"Authorization": f'Bearer {os.environ.get("OPENAI_API_KEY", "")}'},
        )

    def plan(self, step: str, mission: dict, context: dict, findings: list, broken: bool = False) -> dict:
        response = self.http.post("/chat/completions", json={
            "model": self.model,
            "response_format": {"type": "json_object"},
            "messages": [{"role": "user", "content": prompt_for(step, mission, context, findings)}],
        })
        if response.status_code == 429:
            retry = response.headers.get("retry-after")
            raise UsageLimited("openai rate limit", float(retry) if retry else None)
        if response.status_code >= 400:
            raise AgentError(f"openai {response.status_code}: {response.text[:200]!r}")
        return extract_json(response.json()["choices"][0]["message"]["content"])


def make_agent(family: str, live: bool, workspace: Path | None = None) -> Agent:
    if family not in FAMILIES:
        raise ValueError(f"unknown family {family}; expected one of {FAMILIES}")
    if not live:
        return ScriptedAgent(family)
    workspace = workspace or Path("data/workspaces") / family
    if family == "claude_code":
        return ClaudeCodeAgent(workspace)
    if family == "codex":
        return CodexAgent(workspace)
    return OpenAIAgent()
