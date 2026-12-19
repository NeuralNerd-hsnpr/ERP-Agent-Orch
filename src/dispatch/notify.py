"""Delivery and escalation messages to Slack.

Messages are written to the store's outbox in the same transaction as the
state change they announce, and flush() sends them afterwards, so a crash
after the commit cannot lose one: the next flush sends it.

What happens after a post depends on what is known about it:

- Sent and confirmed: marked sent.
- Definitely not sent (connection refused, an error answer from Slack):
  retried with backoff.
- Unknown (the request went out but the answer was lost: a read timeout, a
  dropped connection, a 5xx): never reposted blindly. The message carries its
  outbox id as Slack message metadata. After a short grace period for Slack
  to show it, flush looks for that id in the channel's history: found means
  sent; still missing after a few checks means the message is held for a
  person to review. This keeps duplicates out without pretending to know.
  Visibility delays, permissions or pagination can still hide a post, which
  is exactly why a miss is held rather than reposted.

Modes, by environment:
  SLACK_BOT_TOKEN + SLACK_CHANNEL  Web API (chat.postMessage with metadata,
                                   conversations.history): full reconciliation
  SLACK_WEBHOOK_URL                incoming webhook: no history to check, so an
                                   unknown outcome is held for review
  neither                          dry run: messages are recorded as events
"""

import os
import time

import httpx

from src.config import CONFIG
from src.dispatch.store import Store


def notify(store: Store, text: str) -> None:
    """Queue a message. Call it inside the transaction that makes it true."""
    store.outbox_add(text)


API = "https://slack.com/api"
AMBIGUOUS = (httpx.TimeoutException, httpx.RemoteProtocolError, httpx.ReadError, httpx.WriteError)
UNSENT = (httpx.ConnectError, httpx.ConnectTimeout)


def flush(store: Store, now: float | None = None, client: httpx.Client | None = None) -> None:
    """Send every queued message that is due, and reconcile posts whose outcome is unknown."""
    now = time.time() if now is None else now
    token, channel = os.environ.get("SLACK_BOT_TOKEN"), os.environ.get("SLACK_CHANNEL")
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    bot = bool(token and channel)
    if bot and client is None:
        client = httpx.Client(timeout=5, headers={"Authorization": f"Bearer {token}"})
    for message in store.outbox_due(now, "uncertain"):
        if bot:
            _reconcile(store, client, channel, message, now)
        else:
            store.outbox_hold(message["id"])
            store.event("slack_delivery_held", text=message["text"],
                        reason="the webhook answer was lost and webhooks have no history to check")
    for message in store.outbox_due(now):
        if bot:
            _post_api(store, client, channel, message, now)
        elif webhook:
            _post_webhook(store, webhook, message, now)
        else:
            store.event("slack_dry_run", text=message["text"])
            store.outbox_sent(message["id"], now)


def _unknown(store: Store, message: dict, now: float, exc: Exception) -> None:
    store.event("slack_uncertain", text=message["text"], error=f"{type(exc).__name__}: {exc}")
    store.outbox_uncertain(message["id"], now + CONFIG.slack_visibility_grace_seconds)


def _failed(store: Store, message: dict, now: float, error: str) -> None:
    store.event("slack_failed", text=message["text"], error=error, attempt=message["attempts"] + 1)
    store.outbox_retry_later(message["id"], now)


def _post_webhook(store: Store, url: str, message: dict, now: float) -> None:
    try:
        response = httpx.post(url, json={"text": message["text"]}, timeout=5)
        response.raise_for_status()
    except httpx.HTTPStatusError as exc:
        if exc.response.status_code >= 500:
            return _unknown(store, message, now, exc)
        return _failed(store, message, now, str(exc))
    except AMBIGUOUS as exc:
        return _unknown(store, message, now, exc)
    except httpx.HTTPError as exc:
        return _failed(store, message, now, str(exc))
    store.outbox_sent(message["id"], now)
    store.event("slack_sent", text=message["text"])


def _post_api(store: Store, client: httpx.Client, channel: str, message: dict, now: float) -> None:
    body = {"channel": channel, "text": message["text"],
            "metadata": {"event_type": "dispatch_outbox", "event_payload": {"outbox_id": message["id"]}}}
    try:
        response = client.post(f"{API}/chat.postMessage", json=body)
        if response.status_code >= 500:
            return _unknown(store, message, now, RuntimeError(f"HTTP {response.status_code}"))
        data = response.json()
    except AMBIGUOUS as exc:
        return _unknown(store, message, now, exc)
    except httpx.HTTPError as exc:
        return _failed(store, message, now, str(exc))
    if not data.get("ok"):
        return _failed(store, message, now, data.get("error", "not ok"))
    store.outbox_sent(message["id"], now, slack_ts=data.get("ts"))
    store.event("slack_sent", text=message["text"], ts=data.get("ts"))


def _reconcile(store: Store, client: httpx.Client, channel: str, message: dict, now: float) -> None:
    """Look for the message's outbox id in recent channel history."""
    try:
        response = client.get(f"{API}/conversations.history", params={
            "channel": channel, "oldest": str(message["created_at"] - 5), "include_all_metadata": "true",
            "limit": 200})
        data = response.json()
        if not data.get("ok"):
            raise RuntimeError(data.get("error", "not ok"))
    except Exception as exc:  # could not look: stay uncertain and look again later
        store.event("slack_reconcile_failed", text=message["text"], error=f"{type(exc).__name__}: {exc}")
        store.outbox_uncertain(message["id"], now + CONFIG.slack_visibility_grace_seconds)
        return
    for posted in data.get("messages", []):
        payload = (posted.get("metadata") or {}).get("event_payload") or {}
        if payload.get("outbox_id") == message["id"]:
            store.outbox_sent(message["id"], now, slack_ts=posted.get("ts"), attempted=False)
            store.event("slack_reconciled", text=message["text"], ts=posted.get("ts"), found=True)
            return
    if message["checks"] + 1 >= CONFIG.slack_reconcile_checks:
        store.outbox_hold(message["id"])
        store.event("slack_delivery_held", text=message["text"],
                    reason=f"not found in channel history after {message['checks'] + 1} checks")
        return
    store.outbox_uncertain(message["id"], now + CONFIG.slack_visibility_grace_seconds, checked=True)
