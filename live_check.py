"""Check this machine is ready for a live run, then run one and say whether it passed.

    python live_check.py                 # checks only, about 10 seconds
    python live_check.py --run quick     # checks, then 3 jobs with real Claude Code workers, ~3-5 min
    python live_check.py --run full      # checks, then all 8 jobs (the full recording), ~8-12 min
    python live_check.py --run cycles --cycles 10   # 10 consecutive end-to-end cycles, ~2-3 min each

Slack: with SLACK_BOT_TOKEN and SLACK_CHANNEL set, delivery and escalation
messages are posted to that channel (and checked against its history when a
post's outcome is unknown). Without them they are recorded as dry runs.

Every run also writes an evidence bundle next to its report and zips it:
the source revision, the environment, the automated test results, the pass/fail
checks, the full event log and how to reproduce the run.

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
import sqlite3
import subprocess
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
QUICK_JOBS = ["JOB-102", "JOB-103", "JOB-107", "JOB-108"]  # crash after an action, wrong invoice, stuck worker,
                                                            # hung checker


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
    rows.append(slack_ready())
    return rows


def slack_ready() -> tuple[str, bool, str, str]:
    """Which Slack mode the run will use, and for the bot: that it can read its channel."""
    token, channel = os.environ.get("SLACK_BOT_TOKEN"), os.environ.get("SLACK_CHANNEL")
    if not (token and channel):
        if os.environ.get("SLACK_WEBHOOK_URL"):
            return check("Slack", True, "webhook: messages are posted; an unknown outcome is held for review")
        return check("Slack", True, "dry run: messages go to the event log (set SLACK_BOT_TOKEN and SLACK_CHANNEL to post)")
    import httpx
    try:
        data = httpx.get("https://slack.com/api/conversations.history", params={"channel": channel, "limit": 1},
                         headers={"Authorization": f"Bearer {token}"}, timeout=10).json()
    except Exception as exc:
        return check("Slack bot can read the channel", False, f"{type(exc).__name__}: {exc}",
                     "check your connection")
    if not data.get("ok"):
        return check("Slack bot can read the channel", False, data.get("error", "not ok"),
                     "add the chat:write and channels:history scopes, reinstall the app, "
                     "and /invite the app to the channel")
    return check("Slack bot can read the channel", True, f"channel {channel}: messages will be posted there")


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


def git(*args: str) -> str:
    out = subprocess.run(["git", *args], capture_output=True, text=True, cwd=ROOT)
    return out.stdout.strip() if out.returncode == 0 else "unavailable"


def run_tests() -> str:
    """The automated suite, as text. Recorded in the bundle whatever the result."""
    out = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests/test_dispatch.py"],
                         capture_output=True, text=True, cwd=ROOT, timeout=900)
    return f"$ python -m pytest -q tests/test_dispatch.py\n{out.stdout}{out.stderr}exit code {out.returncode}\n"


def write_evidence(out: Path, mode: str, rows: list[tuple[str, bool, str]],
                   preflight_rows: list[tuple[str, bool, str, str]], tests: str) -> Path:
    """Everything a reviewer needs to check the run, in the run folder and as one zip."""
    passed = sum(ok for _, ok, _ in rows)
    claude = shutil.which("claude")
    version = subprocess.run([claude, "--version"], capture_output=True, text=True).stdout.strip() if claude else "none"
    dirty = git("status", "--porcelain")
    (out / "revision.txt").write_text(
        f"commit: {git('rev-parse', 'HEAD')}\nbranch: {git('rev-parse', '--abbrev-ref', 'HEAD')}\n"
        f"remote: {git('remote', 'get-url', 'origin')}\n"
        f"local changes: {'none' if not dirty else chr(10) + dirty}\n")
    (out / "environment.txt").write_text(
        f"run started: {out.name}\npython: {platform.python_version()}\nos: {platform.platform()}\n"
        f"claude cli: {version}\nCLAUDE_MODEL: {os.environ.get('CLAUDE_MODEL', 'default')}\n"
        f"slack: {'bot ' + os.environ['SLACK_CHANNEL'] if os.environ.get('SLACK_BOT_TOKEN') and os.environ.get('SLACK_CHANNEL') else 'webhook' if os.environ.get('SLACK_WEBHOOK_URL') else 'dry run'}\n"
        "\npreflight:\n"
        + "".join(f"  {'PASS' if ok else 'FAIL'}  {name}: {detail}\n" for name, ok, detail, _ in preflight_rows))
    (out / "tests.txt").write_text(tests)
    (out / "checks.txt").write_text(
        "".join(f"{'PASS' if ok else 'FAIL'}  {name}\n      {detail}\n" for name, ok, detail in rows)
        + f"\n{passed}/{len(rows)} checks passed\n")
    (out / "REPRODUCE.md").write_text(f"""# Reproducing this run

Source: commit in revision.txt (git checkout <commit>).

```
python3 -m venv .venv && source .venv/bin/activate     # Python 3.11 or newer
pip install -r requirements-dispatch.txt
python live_check.py                                     # readiness checks
python live_check.py --run {mode}{" --cycles " + str(len(rows)) if mode == "cycles" else ""}    # the same run, with a logged-in Claude Code CLI
python -m pytest -q tests/test_dispatch.py               # the automated tests
```

Files in this bundle:

- report.md: the pass/fail table, final job states and the timeline
  (for a cycles run: one line per cycle; each cycle-NN/ folder has its own
  report, event log and databases)
- events.jsonl: every event of the run, one JSON object per line
- checks.txt, tests.txt: the run's checks and the automated test results
- revision.txt, environment.txt: source revision, machine and CLI versions
- dispatch.db: the dispatcher's database after the run (SQLite)
- erp.db: the mock ERP's own records (work orders, reservations, invoices,
  notifications, idempotency keys, write fences), which the checks re-read

Failures in this run are injected on purpose and logged as fault_injected
with injected=true; detection and recovery after them are the normal code
paths. This is a demonstration sample: SQLite, one host, a mock ERP.
""")
    # Fold each database's write-ahead log into the file and copy the ERP's own
    # records in, so the bundle holds two self-contained SQLite files.
    for db in [*out.rglob("dispatch.db"), ROOT / "data" / "erp.db"]:
        if db.exists():
            with sqlite3.connect(db) as con:
                con.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    erp_db = ROOT / "data" / "erp.db"
    if erp_db.exists() and not (out / "erp.db").exists() and mode != "cycles":
        shutil.copy2(erp_db, out / "erp.db")
    for leftover in out.rglob("*.db-*"):
        leftover.unlink()
    return Path(shutil.make_archive(str(out), "zip", root_dir=out.parent, base_dir=out.name))


def print_rows(rows: list[tuple[str, bool, str, str]]) -> bool:
    for name, ok, detail, fix in rows:
        print(f"  {'PASS' if ok else 'FAIL'}  {name}: {detail}" + ("" if ok else f"\n        fix: {fix}"))
    return all(ok for _, ok, _, _ in rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--run", choices=["quick", "full", "cycles"], help="after the checks, do a live run")
    parser.add_argument("--cycles", type=int, default=10, help="number of consecutive cycles for --run cycles")
    parser.add_argument("--stall-after", type=float, default=30.0,
                        help="seconds without progress before a stuck worker is killed (default 30)")
    parser.add_argument("--port", type=int, default=8011)
    parser.add_argument("--skip-tests", action="store_true", help="do not run the automated tests for the bundle")
    args = parser.parse_args()
    (ROOT / "data").mkdir(exist_ok=True)

    print("Preflight")
    checks = preflight(args.port)
    if not print_rows(checks):
        print("\nNot ready: fix the FAIL lines above and run again.")
        return 1
    if not args.run:
        print("\nReady. Next: python live_check.py --run quick")
        return 0

    sys.path.insert(0, str(ROOT))
    import fault_demo

    if args.skip_tests:
        tests = "not run (--skip-tests)\n"
    else:
        print("\nAutomated tests (about a minute) ...")
        tests = run_tests()
        print("  " + tests.strip().splitlines()[-2])

    jobs = QUICK_JOBS if args.run == "quick" else None
    out = ROOT / "data" / "runs" / f"live-{datetime.now():%Y%m%d-%H%M%S}"
    print(f"\nLive run ({args.run}): Claude Code workers, model "
          f"{os.environ.get('CLAUDE_MODEL', 'your Claude Code default')}. Results go to {out}\n")
    if args.run == "cycles":
        rows = fault_demo.run_cycles(out, args.cycles, port=args.port, pool="claude_code:2", live=True,
                                     stall_after=args.stall_after)
    else:
        rows = fault_demo.run(out, port=args.port, pool="claude_code:2", live=True,
                              jobs=jobs, stall_after=args.stall_after)
    passed = sum(ok for _, ok, _ in rows)
    verdict = "LIVE RUN VERIFIED" if passed == len(rows) else "LIVE RUN FAILED"
    bundle = write_evidence(out, args.run, rows, checks, tests)
    print(f"\n{verdict}: {passed}/{len(rows)} checks. Report: {out / 'report.md'}")
    print(f"Evidence bundle for reviewers: {bundle}")
    return 0 if passed == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main())
