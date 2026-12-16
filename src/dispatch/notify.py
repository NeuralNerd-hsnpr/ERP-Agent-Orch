"""Delivery and escalation messages to Slack.

With SLACK_WEBHOOK_URL set, messages go to that incoming webhook. Without it
they are only recorded in the event log as dry runs, so the demo needs no
Slack workspace. A failed post is logged and never blocks the dispatcher.
"""

import os

import httpx

from src.dispatch.store import Store


def notify(store: Store, text: str) -> None:
    url = os.environ.get("SLACK_WEBHOOK_URL")
    if not url:
        store.event("slack_dry_run", text=text)
        return
    try:
        httpx.post(url, json={"text": text}, timeout=5).raise_for_status()
        store.event("slack_sent", text=text)
    except httpx.HTTPError as exc:
        store.event("slack_failed", text=text, error=str(exc))
