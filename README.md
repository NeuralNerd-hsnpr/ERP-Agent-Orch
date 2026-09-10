# erp-agent-orchestrator

An orchestrator that classifies an incoming request, routes it to one of three
small agent crews (inventory, finance, operations), and streams the answer. Each
crew reaches a mock ERP service only through MCP tools running in a separate
process. Past turns are kept in a vector store and retrieved per request. When
the classifier is not confident, the orchestrator asks one question instead of
guessing.

Everything here is a stand-in: the ERP is a SQLite fixture behind five GET
endpoints, and no business rule from any real system is modelled.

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
- Every tool is read-only. There is no authentication, no write path, and no
  handling of concurrent requests on the same session.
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
tests/test_smoke.py smoke tests
```
