"""Durable dispatch layer: a pool of model workers that survive crashes, freezes,
usage limits and dispatcher restarts, with independent verification of results.

store.py       queue, leases, fencing tokens, checkpoints, event log (SQLite)
worker.py      one worker process: claim, run steps, heartbeat, hand in
missions.py    the steps of each mission kind and the ERP write each one makes
agents.py      model families behind one interface (scripted, Claude Code, Codex, OpenAI)
dispatcher.py  pool, supervision (silent exits, frozen workers, expired leases), verification loop
verifier.py    checks ERP records against the request; queues corrections or escalates
notify.py      Slack delivery and escalation messages
"""
