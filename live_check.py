"""Check this machine is ready for a live run, then run one and say whether it passed.

    python live_check.py                 # checks only, about 10 seconds
    python live_check.py --run quick     # checks, then 3 jobs with real Claude Code workers, ~3-5 min
    python live_check.py --run full      # checks, then all 7 jobs (the full recording), ~8-12 min

A live run uses your Claude subscription through the logged-in `claude` CLI.
No API key, GPU or other service is needed. Every failure in the run is
injected on purpose and logged as such; the work itself is done by Claude.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
QUICK_JOBS = ["JOB-102", "JOB-103", "JOB-107"]  # crash after an action, wrong invoice, stuck worker


def check(name: str, ok: bool, detail: str, fix: str = "") -> tuple[str, bool, str, str]:
    return name, ok, detail, fix


def preflight(port: int = 8011) -> list[tuple[str, bool, str, str]]:
    rows = []
    v = sys.version_info
    rows.append(check("Python 3.11 or newer", v >= (3, 11), f"{v.major}.{v.minor}.{v.micro}",
                      "install Python 3.11+ and create the venv with it"))
    missing = [m for m in ("fastapi", "uvicorn", "httpx") if importlib.util.find_spec(m) is None]
    rows.append(check("Python packages installed", not missing, "ok" if not missing else f"missing {missing}",
                      "pip install -r requirements-dispatch.txt"))
    rows.append(check("Linux or macOS", platform.system() in ("Linux", "Darwin"), platform.system(),
                      "on Windows, run inside WSL"))
    claude = shutil.which("claude")
    rows.append(check("claude CLI on PATH", claude is not None, claude or "not found",
                      "install Claude Code and run `claude` once to log in"))
    key_set = bool(os.environ.get("ANTHROPIC_API_KEY"))
    rows.append(check("ANTHROPIC_API_KEY not set", not key_set,
                      "set: the CLI would bill this key instead of your subscription" if key_set else "not set",
                      "unset ANTHROPIC_API_KEY"))
    try:
        with socket.socket() as s:
            s.bind(("127.0.0.1", port))
        port_ok, port_detail = True, f"{port} free"
    except OSError:
        port_ok, port_detail = False, f"{port} in use"
    rows.append(check("Demo port free", port_ok, port_detail,
                      "stop the other process, or pass --port to fault_demo.py"))
    if claude:
        rows.append(claude_answers(claude))
    return rows


def claude_answers(claude: str) -> tuple[str, bool, str, str]:
    """One tiny non-interactive call, the same mode the workers use."""
    cmd = [claude, "-p", "Reply with the single word OK", "--output-format", "json"]
    if os.environ.get("CLAUDE_MODEL"):
        cmd += ["--model", os.environ["CLAUDE_MODEL"]]
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=90, cwd=ROOT / "data")
    except subprocess.TimeoutExpired:
        return check("Claude answers non-interactively", False, "no answer in 90 s", "check your connection")
    try:
        data = json.loads(out.stdout)
    except json.JSONDecodeError:
        text = (out.stdout + out.stderr).strip().splitlines()
        return check("Claude answers non-interactively", False, text[-1] if text else f"exit {out.returncode}",
                     "run `claude`, then /login, and try again")
    ok = not data.get("is_error") and "OK" in str(data.get("result", ""))
    models = ", ".join(data.get("modelUsage", {})) or "unknown model"
    return check("Claude answers non-interactively", ok, f"{data.get('result')!r} from {models}",
                 "run `claude`, then /login, and try again")


def print_rows(rows: list[tuple[str, bool, str, str]]) -> bool:
    for name, ok, detail, fix in rows:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}: {detail}" + ("" if ok else f"\n        fix: {fix}"))
    return all(ok for _, ok, _, _ in rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--run", choices=["quick", "full"], help="after the checks, do a live run")
    parser.add_argument("--stall-after", type=float, default=30.0,
                        help="seconds without progress before a stuck worker is killed (default 30)")
    parser.add_argument("--port", type=int, default=8011)
    args = parser.parse_args()
    (ROOT / "data").mkdir(exist_ok=True)

    print("Preflight")
    if not print_rows(preflight(args.port)):
        print("\nNot ready: fix the FAIL lines above and run again.")
        return 1
    if not args.run:
        print("\nReady. Next: python live_check.py --run quick")
        return 0

    sys.path.insert(0, str(ROOT))
    import fault_demo

    jobs = QUICK_JOBS if args.run == "quick" else None
    out = ROOT / "data" / "runs" / f"live-{datetime.now():%Y%m%d-%H%M%S}"
    print(f"\nLive run ({args.run}): Claude Code workers, model "
          f"{os.environ.get('CLAUDE_MODEL', 'your Claude Code default')}. Results go to {out}\n")
    rows = fault_demo.run(out, port=args.port, pool="claude_code:2", live=True,
                          jobs=jobs, stall_after=args.stall_after)
    passed = sum(ok for _, ok, _ in rows)
    verdict = "LIVE RUN VERIFIED" if passed == len(rows) else "LIVE RUN FAILED"
    print(f"\n{verdict}: {passed}/{len(rows)} checks. Report: {out / 'report.md'}")
    return 0 if passed == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main())
