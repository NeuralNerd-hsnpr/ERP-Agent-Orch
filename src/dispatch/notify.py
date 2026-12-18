"""Delivery and escalation messages to Slack.

Messages are written to the store's outbox in the same transaction as the
state change they announce, and flush() sends them afterwards. A crash after
the commit leaves the message in the outbox, and the next flush sends it. A
failed post is retried with backoff and never blocks the dispatcher.

Delivery is at least once: a crash between a successful post and recording it
can repeat one message; it can never drop one.

With SLACK_WEBHOOK_URL set, messages go to that incoming webhook. Without it
they are recorded in the event log as dry runs, so the demo needs no Slack.
"""

import os
import time

import httpx

from src.dispatch.store import Store


def notify(store: Store, text: str) -> None:
    """Queue a message. Call it inside the transaction that makes it true."""
    store.outbox_add(text)


def flush(store: Store, now: float | None = None) -> None:
    """Send every queued message that is due."""
    now = time.time() if now is None else now
    url = os.environ.get("SLACK_WEBHOOK_URL")
    for message in store.outbox_due(now):
        if not url:
            store.event("slack_dry_run", text=message["text"])
            store.outbox_sent(message["id"], now)
            continue
        try:
            httpx.post(url, json={"text": message["text"]}, timeout=5).raise_for_status()
        except httpx.HTTPError as exc:
            store.event("slack_failed", text=message["text"], error=str(exc), attempt=message["attempts"] + 1)
            store.outbox_retry_later(message["id"], now)
            continue
        store.outbox_sent(message["id"], now)
        store.event("slack_sent", text=message["text"])
