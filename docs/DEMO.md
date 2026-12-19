# Live session walkthrough

A script for showing the dispatch layer with real Claude Code workers, about
45 minutes. Each section below covers one behaviour: what to run, what to
point at, and where the proof is. The proof is always in two places: the
event log (what the dispatcher and workers did) and the ERP's own tables (what
actually happened).

Failures are injected on cue, because a real crash or usage limit cannot be
scheduled for a call. Each injection is logged as `fault_injected` with
`injected: true`. Everything after it (detection, reassignment, resumption,
refusal, verification) is the normal code path, and the work itself is done
by the real CLI.

## Before the session

```
git clone https://github.com/NeuralNerd-hsnpr/ERP-Agent-Orch.git && cd ERP-Agent-Orch
python3 -m venv .venv                    # Python 3.11 or newer
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements-dispatch.txt   # dispatch demo only, nothing to compile
python live_check.py                     # checks Python, packages, the claude login and the port
python live_check.py --run quick         # 4 jobs with real Claude Code workers, ends with LIVE RUN VERIFIED
```

Each live run ends with an evidence bundle, `data/runs/live-<time>.zip`: the report, the full event log,
both databases, the automated test results, the source revision, the environment and reproduction steps.

`live_check.py` stops with a FAIL line and the fix if anything is missing,
for example a `claude` CLI that is not logged in, or an `ANTHROPIC_API_KEY`
that would be billed instead of your subscription.

## During the session

### Status panel

```
python -m src.dispatch.panel        # http://127.0.0.1:8030, follows the newest run
```

Open it in a browser next to the terminal. It refreshes every 2 seconds:
workers and checkers with heartbeat and progress ages, what each one holds,
the jobs, the QC queue, Slack delivery states and recent recoveries.

### 0. Start the live run (leave it running in one terminal)

```
export CLAUDE_MODEL=sonnet
python fault_demo.py --live --pool claude_code:2
```

Seven jobs, two Claude Code workers. The timeline prints at the end; while it
runs, follow it from a second terminal:

```
RUN=$(ls -td data/runs/* | head -1)
sqlite3 $RUN/dispatch.db "select id, status, fence, lease_worker from missions order by id"
sqlite3 $RUN/dispatch.db "select id, status, pid, round(strftime('%s','now') - last_heartbeat,1) as hb_age,
                          round(strftime('%s','now') - last_progress,1) as progress_age from workers"
ls $RUN/workspaces/          # one workspace per worker
```

For a shorter run, pick the jobs to show: `--jobs JOB-101,JOB-102,JOB-103,JOB-107`.

### 1. Interrupted missions are recovered automatically (JOB-102, JOB-105)

- JOB-102: the worker exits right after sending the customer notification.
  Look for `silent_exit_detected`, then `requeued`, then a `claimed` by another
  worker with a higher `token`.
- JOB-105: the worker stops heartbeating entirely. Look for
  `frozen_worker_killed` about 4 seconds later, and `worker_spawned` for its
  replacement.

### 2. A worker that keeps heartbeating but has stopped working (JOB-107)

The task hangs inside `reserve_parts` while its heartbeat thread keeps
reporting in and renewing the lease, so every liveness check based on
heartbeats alone says it is healthy. The worker also reports when its mission
last moved: a finished step, or any line of CLI output. Look for
`stalled_worker_killed` with `heartbeat_age` near 0 and `stalled_for` above
the threshold (60 s live; `--stall-after 30` shortens it for the call). In the
workers query above, `hb_age` stays small while `progress_age` climbs.

### 3. Ownership and checkpoints survive the process (all jobs)

Ownership is a row, not a process: `missions.lease_worker`, `lease_expires`
and `fence`. Checkpoints are rows too:

```
sqlite3 $RUN/dispatch.db "select mission_id, step, fence, worker_id from checkpoints order by mission_id, created_at"
```

On every resumed job, `step_skipped_checkpoint` events show the new worker
skipping what the previous one finished, and the `fence` column shows which
lease each step was done under.

### 4. Obsolete results are rejected (JOB-101)

The worker stops renewing its lease, the lease expires, and the worker wakes
later and tries to carry on. The ERP's write gate stops it: a write needs the
registered token and an unexpired lease deadline on the gate's own clock,
checked in the same transaction as the write. So the late write is refused
(`stale_write_rejected`, HTTP 409) even if nobody has claimed the job yet. The
store applies the same rule to renewals, checkpoints and hand-ins, and the
supervisor's `fence_revoked` shuts the old token out at once, though
correctness does not depend on that call succeeding.

The ERP holds one work order for JOB-101:

```
sqlite3 data/erp.db "select root_id, count(*) from work_orders group by root_id"
sqlite3 data/erp.db "select mission_id, token, expires_at from write_fences order by mission_id"
```

### 5. No duplicate external actions after a crash (JOB-102)

The notification was sent, then the worker died before recording it. The next
worker sends it again with the same idempotency key, and the ERP returns the
stored response instead of sending a second message: `duplicate_suppressed`.

```
sqlite3 data/erp.db "select root_id, count(*) from notifications group by root_id"   # 1 per job
sqlite3 data/erp.db "select key, mission_id, status from idempotency where key like 'JOB-102:%'"
```

### 6. Independent verification, rejection, correction, re-verification (JOB-103, JOB-106, JOB-108)

Verification runs in separate checker processes (`checker-1`, `checker-2`),
never in the dispatcher. Submitting a job queues a QC mission that only
checkers can claim, so no worker approves its own result.

- JOB-108: the checker verifying it hangs mid-check. Its heartbeat stays fresh
  while its progress age climbs (watch it on the panel), it is killed, and the
  other checker gives the verdict. Other jobs keep being verified meanwhile.

The verifier never reads the worker's report. It rebuilds the expected invoice
from the request and the ERP's prices and compares it with the ERP's records.

- JOB-103: `verification_failed` with the finding (`invoice ... is X, expected Y`),
  `correction_enqueued`, a correction mission that voids the wrong invoice and
  issues a new one, `verification_passed`, `delivered`.
- JOB-106: the correction is wrong twice, so the job ends `escalated` with
  its evidence, and a Slack message (or `slack_dry_run` event) for a person.

```
sqlite3 data/erp.db "select id, root_id, amount, status from invoices where root_id in ('JOB-103','JOB-106')"
```

With a single family in the pool the correction stays in that family
(`same_family_correction`); with Claude Code and another family running it
goes to the other one.

### 7. Recovery after the dispatcher is killed (all jobs)

About 20 seconds into a live run, the scenario kills the dispatcher with
SIGKILL and starts a new one. Look for `dispatcher_killed`, then
`dispatcher_started` with `adopted_workers` listing the workers that kept
running, then claims and deliveries continuing after it. Nothing is lost
because the dispatcher holds no state of its own: leases, tokens,
checkpoints and worker pids are all in the store it reopens.

### 8. Usage-limit detection and recovery (JOB-104)

The injected limit goes through the same path as a real one: `usage_limited`,
then `family_cooldown` for the whole family (limits belong to the account, not
the worker), then `cooldown_over` and the job finishing. Real limit messages
from the CLI are recognised by `LIMIT_PATTERNS` in `src/dispatch/agents.py`:

```
pytest -q tests/test_dispatch.py -k "limit or cooldown"
```

### Closing

The pass/fail table at the end of the run re-reads the ERP for every job.
The run's `report.md` and `events.jsonl` stay in `data/runs/<timestamp>/` to
share afterwards.
