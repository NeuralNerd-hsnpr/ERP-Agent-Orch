# erp-agent-orchestrator

An orchestrator that classifies an incoming request, routes it to one of three
small agent crews (inventory, finance, operations), and streams the answer. Each
crew reaches a mock ERP service only through MCP tools running in a separate
process. Past turns are kept in a vector store and retrieved per request. When
the classifier is not confident, the orchestrator asks one question instead of
guessing.

Everything here is a stand-in: the ERP is a SQLite fixture, and no business
rule from any real system is modelled.

The second half of the repo, `src/dispatch`, runs the same domain as long-lived
work instead of chat: a pool of model workers (Claude Code, Codex, OpenAI)
takes service-request missions from a durable queue and carries them out
against the ERP, and the system survives workers that hang, crash, freeze,
get stuck while still heartbeating or hit usage limits, a dispatcher that is
killed mid-run, and models that get the answer wrong. See [Durable dispatch](#durable-dispatch).

## Running it

Python 3.11 (the version this was run with) and one API key.

```
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
export ANTHROPIC_API_KEY=...
python demo.py
```

The demo starts the mock ERP and the orchestrator API in threads, starts the
MCP tool server as a subprocess, and sends four fixed requests over the SSE
endpoint. For each one it prints how many earlier turns were retrieved from
memory, the routing decision with the classifier's confidence, every tool call
with its arguments and how many rows came back, and the answer as it streams.
The fourth request is deliberately ambiguous. If the classifier's confidence
falls below the threshold, the demo prints the question the orchestrator asked
and sends a scripted reply. It exits with a message if the key is missing.

Memory persists in `data/memory/` between runs, so a second run retrieves turns
from the first. Delete that directory to start clean.

```
pytest
```

runs the smoke tests. The one test that calls the model is skipped without the
key.

## How a request moves

1. `POST /chat` with a session id and a message arrives at `src/api.py`.
2. `src/memory.py` retrieves the most similar earlier turns from the same
   session and they are prepended to the request.
3. `src/router.py` makes one model call with a JSON-schema output: a crew name
   and a confidence in [0, 1].
4. Below the threshold in `src/config.py`, `src/orchestrator.py` parks the
   request and emits a `clarify` event with the question the classifier wrote.
   The next message on that session is folded into the parked request and
   classified again.
5. Otherwise the crew from `src/crews.py` runs a streaming tool-use loop with
   only its own tools. Tool calls go to `src/mcp_server.py` over stdio, which
   turns each into an HTTP request to `src/erp_service.py`.
6. The request and answer are stored as one document in memory.

Every step yields an event (`memory`, `route`, `clarify`, `tool_call`, `token`,
`done`) that the API forwards as a server-sent event.

## Why route to crews instead of one agent holding every tool

Two things get worse as one agent's tool list grows.

The first is context budget. Every tool definition is sent with every model
call, on every turn of the loop, whether or not the tool is relevant. With the
five tools here that is negligible. The mechanism is what matters: the cost is
paid per call and scales with the size of the catalogue, not with what the
request needs.

The second is tool-selection accuracy. Tools that do similar things with
similar names (`list_invoices`, `list_work_orders`, `list_items`) are easier to
confuse when they all sit in one list. A crew that only sees the two tools for
its domain has a shorter menu and a system prompt written for that domain.

Routing turns one large decision into two small ones: which crew, then which
tool. The classifier call is cheap because it carries no tool definitions at
all, just three crew descriptions.

## What routing costs

Routing adds a failure mode a single agent does not have. If the classifier
picks the wrong crew, the request lands with an agent that lacks the tool to
answer it. A single agent with every tool can recover by picking another
tool; a crew cannot, because the tool is not there.

The clarification path exists to bound that failure. The classifier reports a
confidence alongside its choice, and below the threshold the orchestrator asks
rather than dispatches. The threshold is a tradeoff: set it high and the
orchestrator asks about requests it would have routed correctly, which is
annoying; set it low and misroutes pass silently. The value here (0.7) was
picked by hand, not measured, and is the first thing to tune with real traffic.

The orchestrator asks at most once per request. If the answer is still unclear
it dispatches to the best guess and says so in the `route` event. The
alternative, asking until confident, lets a vague user loop indefinitely. One
round bounds the cost of clarification at one extra turn, at the price of
sometimes routing a still-ambiguous request wrong.

## Other decisions and their tradeoffs

The MCP server is a real subprocess over stdio rather than in-process function
calls. In-process would be shorter and faster to start. The subprocess makes
the tool boundary the same shape it would have against a real backend: a
schema the model sees, a transport, and code on the other side that the agent
cannot reach into.

Memory embeddings are a hashed bag of words computed locally, not a learned
embedding model. That keeps the demo to one API key and downloads nothing at
runtime. The store and the retrieval path are the same as with a real
embedding function; only the similarity is lexical, so "invoice" and "bill"
do not match.

The classifier's confidence is the model's own report through a structured
output, not a calibrated probability. It is usable as a threshold signal and
nothing more. The honest alternative, a logistic classifier over labelled
requests, needs labelled requests.

## Limitations

- Confidence is self-reported and uncalibrated, and the threshold is untested
  against any measured routing accuracy. Nothing in this repo measures whether
  routing is right.
- Memory similarity is lexical. Retrieval also happens per session only; a
  turn from one session is never visible to another.
- One clarification round. A request that stays ambiguous is routed to the
  best guess.
- Parked clarifications live in a dictionary in the API process and are lost
  on restart.
- The chat crews' tools are read-only (the dispatch layer has its own write
  path). There is no authentication and no handling of concurrent requests on
  the same chat session.
- The mock ERP has five endpoints and a few rows. It is enough to show the
  routing, not enough to stress a crew.
- The smoke tests cover the mock service, the MCP boundary, the memory store,
  and the clarification bound with a fake classifier. The model-dependent test
  checks only that three unambiguous requests route to the expected crew.
- The demo prints for a human to judge; it asserts nothing about the answers.

## Layout

```
demo.py             starts both services, sends the fixed requests over SSE, prints events
data/seed.sql       SQLite fixture: items, stock, invoices, work orders
src/config.py       one dataclass: model, confidence threshold, ports, paths
src/erp_service.py  mock ERP: FastAPI over SQLite, five GET endpoints
src/mcp_server.py   MCP server over stdio; each tool is one HTTP call to the ERP
src/router.py       classifier: crew, confidence, and a clarifying question
src/crews.py        the three crews and the streaming tool-use loop they share
src/memory.py       chromadb collection of past turns with a local embedding function
src/orchestrator.py classify, clarify or dispatch, remember; yields events
src/api.py          FastAPI app, POST /chat as server-sent events
src/dispatch/       durable dispatch layer (see below); panel.py is the read-only status page
fault_demo.py       runs the dispatch layer through every failure it handles
tests/test_smoke.py smoke tests
tests/test_dispatch.py  one test per dispatch guarantee, plus the full fault demo
tests/support/claude    stand-in claude CLI used to test the live path without a login
docs/sample-run/    a committed fault-demo run (report, full event log) and 10 consecutive cycles (cycles.md)
docs/DEMO.md        step-by-step script for a live session with real Claude Code workers
live_check.py       readiness checks for a live run, then a quick, full or multi-cycle live run with an evidence bundle
```

## Durable dispatch

### What it is for

The chat path answers one question at a time and forgets. Real operations work
is different: a job takes several steps, each step changes something in the
ERP, and the worker doing it can die, hang or run out of quota halfway. The
dispatch layer is built so that none of those leaves the ERP with a missing,
half-done or duplicated job, and so that a job is only called done when the
ERP's own records prove it.

A service-request mission books a maintenance job end to end:

| Step | What happens | ERP write |
|---|---|---|
| check_stock | read prices, find a location with enough stock | no |
| open_work_order | create the work order | yes |
| reserve_parts | take the parts out of stock | yes |
| bill_customer | issue the invoice (the model computes it) | yes |
| notify_customer | message the customer | yes |

### How a mission moves

```
enqueue ──► queued ──claim (atomic, token+1, lease registered at the ERP gate)──► leased ──steps──► submitted
              ▲                                   │                                               │
              │  lease expired / worker died /    │                         same transaction: QC mission queued
              └── stuck / usage limit ────────────┘                                               │
                  (3 failed deliveries: escalated)                     a checker claims it (checkers only, leased,
                                                                       supervised; a hung checker is replaced)
                                                                                 │                │
                                                                               pass             fail
                                                                                 │                │
                                                                    done + delivered + Slack   correction mission
                                                                                               (other model family)
                                                                                               └─► after 2 rounds: escalated
```

The dispatcher only supervises: it keeps the pool (workers and checkers) at
size, kills dead, frozen and stuck processes, requeues their missions and
revokes their tokens. It never runs a check itself, so no check can hold it up.

### The guarantees and where each one lives

| Failure | What stops it | Code | Test |
|---|---|---|---|
| Two workers take the same mission | Claim is one `BEGIN IMMEDIATE` transaction: select and mark leased together | `store.claim` | `test_claims_are_exclusive_under_concurrency` |
| Worker hangs mid-task | Lease must be renewed every heartbeat; the dispatcher requeues expired leases | `worker.Heartbeat`, `dispatcher.supervise` | `test_expired_lease_is_requeued_and_the_old_token_stops_working` |
| Hung worker wakes up and writes after reassignment | Fencing token: every claim raises it and registers it with a lease at the ERP gate; the gate refuses lower tokens with 409 | `erp_service.guarded_write`, `/fences` | `test_erp_refuses_stale_tokens_and_replays_repeated_keys` |
| Lease expired but nobody has reclaimed the job yet | The ERP gate checks the lease itself: a write needs the registered token AND an unexpired deadline on the gate's own clock, in the same transaction as the write. Workers renew at the gate with every heartbeat; an unregistered or revoked token cannot write (fail closed). The store applies the same rule to renewals, checkpoints and hand-ins. Revoking on requeue shuts the old holder out at once, but correctness does not depend on it | `erp_service.fence_refusal`, `/fences/renew`, `/fences/revoke`, `store.renew` | `test_gate_refuses_the_current_token_once_its_deadline_passes`, `test_gate_revocation_blocks_the_old_token_until_a_new_claim_registers`, `test_gate_refuses_a_write_with_no_registered_lease`, `test_expired_lease_stops_the_holder_even_before_it_is_requeued` |
| Claim committed but the answer never reached the worker | The worker sends a request id with each claim and retries with the same id; a retry returns the mission it already holds instead of leasing a second one | `store.claim(request_id=...)`, `worker.main` | `test_a_repeated_claim_returns_the_mission_the_worker_already_holds` |
| Worker crashes after a write, before recording it | Idempotency key per step; the ERP returns the stored response instead of acting again | `erp_service.guarded_write` | `test_crash_after_a_write_resumes_from_checkpoint_without_acting_twice` |
| Work redone after reassignment | Step checkpoints, accepted only from the current token holder; resumed missions skip finished steps | `store.save_checkpoint`, `worker.run_mission` | same test |
| Worker process exits silently | Dispatcher sees the process end and requeues at once, without waiting for the lease | `dispatcher.supervise` | fault demo |
| Worker frozen (no heartbeat at all) | Killed with SIGKILL and replaced; its mission requeued | `dispatcher.supervise` | fault demo |
| Worker stuck while its heartbeat stays healthy | Progress watchdog: the worker reports when its mission last moved (a step finished, a line of CLI output). Heartbeat fine but no progress past `stalled_after_seconds`: killed, replaced, mission requeued | `worker.Heartbeat.mark`, `dispatcher.supervise` | `test_heartbeating_worker_whose_mission_does_not_move_is_killed_and_the_job_requeued`, fault demo |
| Usage limit | The whole family cools down (limits belong to the account) and the mission goes to another family | `worker.hit_usage_limit`, `store.limit_family`, `store.claim` | `test_a_family_on_cooldown_cannot_claim`, `test_claude_code_adapter_turns_a_limit_message_into_a_cooldown` |
| CLI hangs without output | Each CLI runs in its own workspace; every output line counts as liveness; silence past `stall_seconds` kills it | `agents.run_cli` | `test_claude_code_adapter_kills_a_silent_cli` |
| Dispatcher killed | All state is in the store; a new dispatcher adopts the running workers by pid and continues | `dispatcher.start` | fault demo |
| A worker approves its own result | Submitting queues a QC mission that only checkers can claim (role `check`); workers claim only role `work` | `store.submit`, `store.claim(role=...)` | `test_submitting_queues_a_qc_mission_that_only_checkers_can_claim` |
| The checker hangs or dies mid-check | Checkers run under the same heartbeat, lease, progress watchdog and bounded redelivery as workers; a hung checker is killed and another checker takes the check over, while every other job keeps flowing | `worker.run_check`, `dispatcher.supervise` | fault demo (JOB-108), `test_a_checker_that_lost_its_lease_cannot_record_a_verdict` |
| Two checkers, or a late one, record a verdict | A verdict is recorded only if, inside its transaction, the mission is still awaiting verification and the checker still holds its lease; the verdict closes the QC missions for that result | `verifier._may_record` | `test_the_same_result_cannot_be_verified_twice`, `test_a_checker_that_lost_its_lease_cannot_record_a_verdict` |
| No checker available | Results wait in the QC queue; nothing is approved by default, and other work continues | `store.claim` | `test_results_wait_in_the_qc_queue_when_no_checker_is_available` |
| Model gets the result wrong | Verifier reads the ERP (work orders, reservations, invoices, notifications, prices) and never the worker's report | `verifier.findings_for` | `test_wrong_invoice_is_corrected_by_another_family_and_then_delivered` |
| Correction also wrong | Correction goes to a different family each round; after `max_corrections` the job is escalated with its evidence | `verifier.verify` | `test_job_is_escalated_after_the_last_correction_round_fails` |
| Only one family running | The correction stays in that family rather than waiting forever; each step is a fresh model session with the findings, and it is verified again | `verifier.verify` | `test_correction_stays_in_the_family_when_no_other_family_is_running` |
| A mission that crashes every worker, or whose model always errors | Bounded redelivery: crashes, lease expiries and agent errors count as failed deliveries; after `max_failed_deliveries` (3) the job is escalated to a person instead of retried forever. Usage limits do not count | `store._count_failure` | `test_a_mission_that_keeps_failing_is_escalated_instead_of_retried_forever`, `test_usage_limit_releases_do_not_count_as_failures` |
| Dispatcher dies while recording a verdict | Each verdict (status changes, delivery or correction, Slack message) commits in one transaction; a crash midway leaves the mission awaiting verification and it is verified again | `verifier.verify`, `store.tx` (nested calls join one transaction) | `test_crash_while_recording_a_pass_leaves_nothing_half_done`, `test_crash_while_routing_a_correction_leaves_nothing_half_done` |
| Slack is down, or the process dies right after a verdict | Messages go to an outbox in the verdict's transaction and are sent afterwards; a definite failure is retried with backoff, so none is lost | `notify.flush`, `outbox` table | `test_slack_messages_survive_a_failed_post_and_are_sent_once`, `test_a_definite_slack_error_is_retried_and_sent` |
| A Slack post went out but the answer was lost | Never reposted blindly. Each post carries its outbox id as message metadata; after a visibility grace period the channel history is checked: found means sent, still missing after a few checks means held for a person. A webhook has no history, so an unknown webhook outcome is held. This keeps duplicates out without claiming exactly-once delivery | `notify._reconcile` | `test_a_post_whose_answer_was_lost_is_found_in_history_and_not_reposted`, `test_an_unconfirmed_post_is_held_for_review_not_reposted`, `test_webhook_ambiguous_outcome_is_held_because_it_cannot_be_checked` |

The protection is layered on purpose. The claim transaction stops two workers
claiming at once, but it cannot stop a worker that already holds a lease from
freezing, losing it, and waking later. Fencing handles that case, at the ERP,
so it does not depend on the stale worker behaving. Idempotency keys handle
the case fencing cannot: the same, legitimate holder repeating a write it
already made.

### Running it

```
pip install -r requirements.txt
python fault_demo.py
```

About 15 seconds, no keys. It starts the ERP, queues eight jobs with a failure
planted in seven of them, kills the dispatcher with SIGKILL mid-run (at the
first delivery) and starts a new one, then re-reads the ERP and prints a
pass/fail table of 16 checks. The full
event log and a report go to `data/runs/<timestamp>/`. A committed example is
in [`docs/sample-run/`](docs/sample-run/report.md).

| Job | Planted failure | What should happen |
|---|---|---|
| JOB-101 | worker stops renewing its lease, wakes later and writes | reassigned; the late write refused at the ERP gate (expired or revoked lease) |
| JOB-102 | worker sends the notification, then exits before checkpointing | silent exit detected; resumed; notification not sent twice |
| JOB-103 | model bills one labour hour too many | verifier rejects; corrected by another family; delivered |
| JOB-104 | usage limit before starting | family cools down; another family finishes it |
| JOB-105 | worker freezes completely while billing | killed and replaced; resumed from its checkpoints |
| JOB-106 | model keeps getting the invoice wrong | two corrections fail; escalated to a person |
| JOB-107 | task hangs while heartbeats and lease renewals carry on | progress watchdog kills it; resumed from its checkpoints |
| JOB-108 | the checker verifying it hangs mid-check | the checker is killed; another checker gives the verdict; other work keeps flowing |

Failures are injected so they happen on cue rather than by chance. Every one
is logged as a `fault_injected` event with `injected: true`; the detection and
recovery that follow are the normal code paths. `--jobs JOB-102,JOB-107` runs
a subset.

```
pytest tests/test_dispatch.py
```

runs one test per guarantee, then the whole fault demo twice: scripted, and through the live path with a stand-in `claude` CLI (`tests/support/claude`). About a minute.

### Running real workers

```
python fault_demo.py --live --pool claude_code:2
python fault_demo.py --live --pool claude_code:2 --jobs JOB-102,JOB-103,JOB-107   # shorter
```

`--live` swaps the scripted stand-ins for real model CLIs. Each worker runs
`claude -p ... --output-format stream-json --verbose` in its own workspace
under `workspaces/<worker>/` next to the run's store, and every line the CLI streams counts as
progress for the watchdog. The same failures are injected as in the scripted
run; the work orders, reservations, invoices and customer messages are
planned by the real model, and the verifier checks them against the ERP.

Install with `pip install -r requirements-dispatch.txt` (fastapi, uvicorn and httpx, nothing to compile; `requirements.txt` adds the chat orchestrator's packages). Requirements: the `claude` CLI installed and logged in (a Claude subscription
is enough; make sure `ANTHROPIC_API_KEY` is unset if you want the
subscription used), Python 3.11, and Linux or macOS (on Windows, use WSL). No
GPU. Optional settings:

| Variable / flag | Effect |
|---|---|
| `CLAUDE_MODEL` | model for the workers, e.g. `sonnet`, without changing your own default |
| `--stall-after` | seconds without progress before a heartbeating worker is killed (default 60 live, 8 scripted) |
| `SLACK_BOT_TOKEN`, `SLACK_CHANNEL` | post delivery and escalation messages with a Slack app (scopes `chat:write`, `channels:history`), with history reconciliation for unknown outcomes |
| `SLACK_WEBHOOK_URL` | post through an incoming webhook instead (no reconciliation: unknown outcomes are held). With neither, messages are logged as `slack_dry_run` |

With one family in the pool, usage-limit recovery means the family pauses and
resumes after the cooldown, and corrections stay in the family (logged as
`same_family_correction`). With several families, the work moves to another
family instead. `CodexAgent` (`codex exec`) and `OpenAIAgent` (chat
completions, `OPENAI_API_KEY` and `OPENAI_MODEL`) implement the same interface.

`python live_check.py` checks that a machine is ready for this (Python, packages, the `claude` login, Slack if configured); `--run quick`, `--run full` or `--run cycles --cycles 10` then does a live run that ends with a pass/fail verdict and an evidence bundle (`data/runs/live-<time>.zip`: report, event log, both databases, test results, source revision, environment, reproduction steps).

`python fault_demo.py --cycles 10` runs the same end-to-end cycle ten times in a row (a crash after an external action, a stuck worker with a healthy heartbeat, a checker hanging mid-check, a wrong result corrected, a dispatcher kill, Slack delivery) and reports how many passed consecutively; a committed run is in [`docs/sample-run/cycles.md`](docs/sample-run/cycles.md).

`python -m src.dispatch.panel` serves a read-only status page on http://127.0.0.1:8030 that follows the newest run: workers and checkers with heartbeat and progress ages, what each holds, the work and QC queues, recoveries, Slack delivery states and escalations. What the store cannot know (model usage, cost, server health) is shown as unavailable. A walkthrough of a live session, step by step, is in
[`docs/DEMO.md`](docs/DEMO.md).

The dispatcher and workers can also run on their own:

```
python -m src.erp_service                                             # mock ERP on :8001
python -m src.dispatch.dispatcher --pool codex:2,openai:2,checker:2   # spawns and supervises workers and checkers
```

### Limits of this implementation

- SQLite and one host. The store's methods map directly onto PostgreSQL
  (`SELECT ... FOR UPDATE SKIP LOCKED` for the claim), which a multi-host pool
  would need. Nothing here has run at more than a handful of workers.
- The Claude Code adapter is tested in CI against a fake `claude` executable
  that emits the same stream format; real runs need a logged-in CLI, so they
  are run by hand (`--live`). The Codex and OpenAI adapters follow the same
  interface but have not been run against the real tools.
- Timings are shortened so the demo runs in seconds (3 s leases, 0.5 s
  heartbeats, 8 s stall threshold). Real values belong in the tens of seconds and depend on how
  long a step can legitimately take.
- The verifier checks the business rules of this mock (counts, quantities,
  invoice arithmetic). A real one is only as good as the checks written for
  that business, and checks like these cannot tell whether a message to a
  customer was well worded.
- A job escalated to a person stays escalated; the panel shows it, but there is
  no screen to resolve it.
- Ten cycles take minutes, not the days a production soak test needs; long-run
  behaviour (memory, log growth, token refresh) is untested here.
- Slack reconciliation depends on the history being visible to the app;
  permissions or long delays can still leave a post held for review rather
  than resolved, which is the intended, safe outcome.
- The progress watchdog cannot tell a stuck step from a legitimately slow one
  that prints nothing; the threshold has to sit above the slowest silent step.
