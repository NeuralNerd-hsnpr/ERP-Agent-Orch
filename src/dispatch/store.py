"""Durable mission store: the queue, leases, fencing tokens, checkpoints and the
event log, all in one SQLite file.

Everything the dispatcher knows lives here, not in process memory. That is
what lets the dispatcher be killed and restarted without losing work: a new
dispatcher reads the same file and carries on.

Every state change runs in a BEGIN IMMEDIATE transaction, which takes SQLite's
write lock up front, so a claim is one atomic step across processes. Under
real load this file would be PostgreSQL, and the claim query would use
SELECT ... FOR UPDATE SKIP LOCKED; the guarantees each method gives would not
change.

Mission statuses:
    queued -> leased -> awaiting_verification -> done
                     -> (lease lost)  queued
    awaiting_verification -> correcting (a correction mission is queued)
                          -> escalated (out of correction rounds)
    correction missions end as done or failed_verification
"""

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS missions (
    id                 TEXT PRIMARY KEY,
    kind               TEXT NOT NULL,
    payload            TEXT NOT NULL,
    status             TEXT NOT NULL,
    root_id            TEXT NOT NULL,
    attempt            INTEGER NOT NULL DEFAULT 0,  -- 0 for the original, n for the nth correction
    findings           TEXT,
    fence              INTEGER NOT NULL DEFAULT 0,  -- fencing token, +1 on every claim
    lease_worker       TEXT,
    lease_expires      REAL,
    exclude_families   TEXT NOT NULL DEFAULT '[]',
    produced_by_family TEXT,
    failures           INTEGER NOT NULL DEFAULT 0,  -- deliveries that ended in a crash, expiry or agent error
    claim_request      TEXT,                        -- id the worker sent with its claim, for safe retries
    role               TEXT NOT NULL DEFAULT 'work', -- work: done by workers; check: QC, done by checkers only
    created_at         REAL NOT NULL,
    updated_at         REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS missions_status ON missions(status, created_at);

CREATE TABLE IF NOT EXISTS checkpoints (
    mission_id TEXT NOT NULL,
    step       TEXT NOT NULL,
    data       TEXT NOT NULL,
    fence      INTEGER NOT NULL,
    worker_id  TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY (mission_id, step)
);

CREATE TABLE IF NOT EXISTS workers (
    id             TEXT PRIMARY KEY,
    family         TEXT NOT NULL,
    pid            INTEGER NOT NULL,
    status         TEXT NOT NULL,   -- idle | busy | limited | dead
    last_heartbeat REAL NOT NULL,
    limited_until  REAL,
    started_at     REAL NOT NULL,
    last_progress  REAL             -- last sign the mission in hand is moving: a step done or CLI output
);

-- Injected failures for the fault demo and tests. Each row fires once.
CREATE TABLE IF NOT EXISTS faults (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    root_id  TEXT NOT NULL,
    step     TEXT NOT NULL,
    fault    TEXT NOT NULL,
    consumed INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS deliveries (
    root_id      TEXT PRIMARY KEY,
    summary      TEXT NOT NULL,
    delivered_at REAL NOT NULL
);

-- Messages for Slack. Written in the same transaction as the state change
-- they announce, sent afterwards with retries: a crash cannot lose one.
CREATE TABLE IF NOT EXISTS outbox (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    text            TEXT NOT NULL,
    created_at      REAL NOT NULL,
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at REAL NOT NULL DEFAULT 0,
    sent_at         REAL,
    state           TEXT NOT NULL DEFAULT 'pending',  -- pending | uncertain | held | sent
    checks          INTEGER NOT NULL DEFAULT 0,        -- history checks made for an uncertain post
    slack_ts        TEXT                               -- Slack's id for the posted message
);

CREATE TABLE IF NOT EXISTS events (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    ts         REAL NOT NULL,
    type       TEXT NOT NULL,
    mission_id TEXT,
    worker_id  TEXT,
    data       TEXT NOT NULL
);
"""


@dataclass(frozen=True)
class Claim:
    mission_id: str
    kind: str
    root_id: str
    token: int
    payload: dict
    findings: list
    attempt: int


class Store:
    def __init__(self, path: Path | str) -> None:
        self.path = str(path)
        self.con = sqlite3.connect(self.path, timeout=30, isolation_level=None, check_same_thread=False)
        self.con.row_factory = sqlite3.Row
        self.con.execute("PRAGMA journal_mode=WAL")
        self.con.execute("PRAGMA busy_timeout=30000")
        self.con.executescript(SCHEMA)
        columns = {r["name"] for r in self.con.execute("PRAGMA table_info(workers)")}
        if "last_progress" not in columns:  # database created before the progress watchdog
            self.con.execute("ALTER TABLE workers ADD COLUMN last_progress REAL")
        columns = {r["name"] for r in self.con.execute("PRAGMA table_info(missions)")}
        if "failures" not in columns:  # database created before bounded redelivery
            self.con.execute("ALTER TABLE missions ADD COLUMN failures INTEGER NOT NULL DEFAULT 0")
        if "claim_request" not in columns:
            self.con.execute("ALTER TABLE missions ADD COLUMN claim_request TEXT")
        if "role" not in columns:
            self.con.execute("ALTER TABLE missions ADD COLUMN role TEXT NOT NULL DEFAULT 'work'")
        columns = {r["name"] for r in self.con.execute("PRAGMA table_info(outbox)")}
        for name, ddl in (("state", "TEXT NOT NULL DEFAULT 'pending'"), ("checks", "INTEGER NOT NULL DEFAULT 0"),
                          ("slack_ts", "TEXT")):
            if name not in columns:  # outbox created before delivery reconciliation
                self.con.execute(f"ALTER TABLE outbox ADD COLUMN {name} {ddl}")
        self._tx_depth = 0

    def close(self) -> None:
        self.con.close()

    @contextmanager
    def tx(self) -> Iterator[sqlite3.Connection]:
        """One IMMEDIATE transaction. Nested calls join the outer one, so several
        store methods can be made atomic together: all commit or none do."""
        if self._tx_depth:
            self._tx_depth += 1
            try:
                yield self.con
            finally:
                self._tx_depth -= 1
            return
        self.con.execute("BEGIN IMMEDIATE")
        self._tx_depth = 1
        try:
            yield self.con
            self.con.execute("COMMIT")
        except BaseException:
            self.con.execute("ROLLBACK")
            raise
        finally:
            self._tx_depth = 0

    def _event(self, type_: str, mission_id: str | None = None, worker_id: str | None = None, **data) -> None:
        self.con.execute(
            "INSERT INTO events (ts, type, mission_id, worker_id, data) VALUES (?, ?, ?, ?, ?)",
            (time.time(), type_, mission_id, worker_id, json.dumps(data, sort_keys=True)),
        )

    def event(self, type_: str, mission_id: str | None = None, worker_id: str | None = None, **data) -> None:
        with self.tx():
            self._event(type_, mission_id, worker_id, **data)

    # ---- missions ----------------------------------------------------------

    def enqueue(
        self,
        kind: str,
        payload: dict,
        *,
        mission_id: str | None = None,
        root_id: str | None = None,
        attempt: int = 0,
        findings: list | None = None,
        exclude_families: list[str] | tuple = (),
        role: str = "work",
    ) -> str:
        mission_id = mission_id or f"m-{uuid.uuid4().hex[:8]}"
        now = time.time()
        with self.tx():
            self.con.execute(
                "INSERT INTO missions (id, kind, payload, status, root_id, attempt, findings, exclude_families,"
                " role, created_at, updated_at) VALUES (?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?)",
                (mission_id, kind, json.dumps(payload), root_id or mission_id, attempt,
                 json.dumps(findings or []), json.dumps(list(exclude_families)), role, now, now),
            )
            self._event("enqueued", mission_id, kind=kind, root_id=root_id or mission_id, attempt=attempt)
        return mission_id

    def mission(self, mission_id: str) -> sqlite3.Row:
        return self.con.execute("SELECT * FROM missions WHERE id = ?", (mission_id,)).fetchone()

    def missions(self, status: str | None = None) -> list[sqlite3.Row]:
        if status is None:
            return self.con.execute("SELECT * FROM missions ORDER BY created_at").fetchall()
        return self.con.execute("SELECT * FROM missions WHERE status = ? ORDER BY created_at", (status,)).fetchall()

    def set_status(self, mission_id: str, status: str, **data) -> None:
        with self.tx():
            self.con.execute(
                "UPDATE missions SET status = ?, lease_worker = NULL, lease_expires = NULL, updated_at = ? WHERE id = ?",
                (status, time.time(), mission_id),
            )
            self._event(f"mission_{status}", mission_id, **data)

    def claim(self, worker_id: str, family: str, lease_seconds: float, request_id: str | None = None,
              role: str = "work") -> Claim | None:
        """Take the oldest queued mission of this role that this family may work on, or None.

        Workers claim role 'work', checkers role 'check': a worker can never pick
        up the QC of a result, so no one approves their own work.

        Selecting and updating inside one IMMEDIATE transaction is what makes
        the claim exclusive: no other process can write between the two.
        """
        now = time.time()
        with self.tx():
            # The claim may have committed while its answer never reached the worker
            # (timeout, dropped connection). Retrying with the same request_id
            # returns that mission, instead of leasing a second one and stranding
            # the first until its lease runs out.
            held = None if request_id is None else self.con.execute(
                "SELECT * FROM missions WHERE status = 'leased' AND lease_worker = ? AND claim_request = ?"
                " AND lease_expires > ?",
                (worker_id, request_id, now),
            ).fetchone()
            if held is not None:
                self._event("claim_redelivered", held["id"], worker_id, token=held["fence"])
                return Claim(held["id"], held["kind"], held["root_id"], held["fence"], json.loads(held["payload"]),
                             json.loads(held["findings"] or "[]"), held["attempt"])
            # Checked inside the same transaction as the claim: a family put on
            # cooldown a moment ago cannot slip one more claim in.
            paused = self.con.execute(
                "SELECT 1 FROM workers WHERE family = ? AND status = 'limited' AND limited_until > ? LIMIT 1",
                (family, now),
            ).fetchone()
            if paused:
                return None
            rows = self.con.execute(
                "SELECT * FROM missions WHERE status = 'queued' AND role = ? ORDER BY created_at LIMIT 50", (role,)
            ).fetchall()
            row = next((r for r in rows if family not in json.loads(r["exclude_families"])), None)
            if row is None:
                return None
            token = row["fence"] + 1
            self.con.execute(
                "UPDATE missions SET status = 'leased', fence = ?, lease_worker = ?, lease_expires = ?, updated_at = ?,"
                " claim_request = ? WHERE id = ? AND status = 'queued'",
                (token, worker_id, now + lease_seconds, now, request_id, row["id"]),
            )
            self.con.execute("UPDATE workers SET status = 'busy', last_progress = ? WHERE id = ?", (now, worker_id))
            self._event("claimed", row["id"], worker_id, family=family, token=token)
        return Claim(row["id"], row["kind"], row["root_id"], token, json.loads(row["payload"]),
                     json.loads(row["findings"] or "[]"), row["attempt"])

    def renew(self, mission_id: str, worker_id: str, token: int, lease_seconds: float) -> bool:
        """Extend a lease. False means the lease is gone: stop working on the mission.

        An expired lease cannot be renewed, even before the supervisor requeues it:
        renew, holds, submit and save_checkpoint all require token, owner AND an
        unexpired lease in the same statement.
        """
        with self.tx():
            cur = self.con.execute(
                "UPDATE missions SET lease_expires = ?, updated_at = ?"
                " WHERE id = ? AND status = 'leased' AND lease_worker = ? AND fence = ? AND lease_expires > ?",
                (time.time() + lease_seconds, time.time(), mission_id, worker_id, token, time.time()),
            )
            return cur.rowcount == 1

    def holds(self, mission_id: str, worker_id: str, token: int) -> bool:
        row = self.con.execute(
            "SELECT 1 FROM missions WHERE id = ? AND status = 'leased' AND lease_worker = ? AND fence = ?"
            " AND lease_expires > ?",
            (mission_id, worker_id, token, time.time()),
        ).fetchone()
        return row is not None

    def release(self, mission_id: str, worker_id: str, token: int, reason: str) -> bool:
        """Give a mission back to the queue voluntarily. A usage limit is not the
        mission's fault; any other reason (agent error) counts as a failed delivery."""
        with self.tx():
            cur = self.con.execute(
                "UPDATE missions SET status = 'queued', lease_worker = NULL, lease_expires = NULL, updated_at = ?"
                " WHERE id = ? AND status = 'leased' AND lease_worker = ? AND fence = ?",
                (time.time(), mission_id, worker_id, token),
            )
            if cur.rowcount == 1:
                self._event("released", mission_id, worker_id, reason=reason)
                if reason != "usage_limit":
                    self._count_failure(mission_id, reason)
            return cur.rowcount == 1

    def _count_failure(self, mission_id: str, reason: str) -> None:
        """Inside a transaction: one more failed delivery; at the limit, stop retrying."""
        from src.config import CONFIG
        self.con.execute("UPDATE missions SET failures = failures + 1 WHERE id = ?", (mission_id,))
        row = self.con.execute("SELECT failures, root_id FROM missions WHERE id = ?", (mission_id,)).fetchone()
        if row["failures"] < CONFIG.max_failed_deliveries:
            return
        now = time.time()
        for target in {mission_id, row["root_id"]}:
            self.con.execute(
                "UPDATE missions SET status = 'escalated', lease_worker = NULL, lease_expires = NULL, updated_at = ?"
                " WHERE id = ?", (now, target),
            )
        self._event("dead_lettered", mission_id, root_id=row["root_id"], failures=row["failures"], last_reason=reason)
        self.outbox_add(f"Job {row['root_id']} needs a person: mission {mission_id} failed "
                        f"{row['failures']} times (last: {reason}). It will not be retried automatically.")

    def requeue(self, mission_id: str, reason: str, **data) -> bool:
        """Supervisor takes a mission back from a worker it no longer trusts."""
        with self.tx():
            cur = self.con.execute(
                "UPDATE missions SET status = 'queued', lease_worker = NULL, lease_expires = NULL, updated_at = ?"
                " WHERE id = ? AND status = 'leased'",
                (time.time(), mission_id),
            )
            if cur.rowcount == 1:
                self._event("requeued", mission_id, reason=reason, **data)
                self._count_failure(mission_id, reason)
            return cur.rowcount == 1

    def expired_leases(self) -> list[sqlite3.Row]:
        return self.con.execute(
            "SELECT * FROM missions WHERE status = 'leased' AND lease_expires < ?", (time.time(),)
        ).fetchall()

    def leased_by(self, worker_id: str) -> list[sqlite3.Row]:
        return self.con.execute(
            "SELECT * FROM missions WHERE status = 'leased' AND lease_worker = ?", (worker_id,)
        ).fetchall()

    def submit(self, mission_id: str, worker_id: str, token: int, family: str) -> bool:
        """The worker says it is done. That only makes the mission ready for verification:
        in the same transaction a QC mission is queued for the checkers."""
        with self.tx():
            cur = self.con.execute(
                "UPDATE missions SET status = 'awaiting_verification', produced_by_family = ?,"
                " lease_worker = NULL, lease_expires = NULL, updated_at = ?"
                " WHERE id = ? AND status = 'leased' AND lease_worker = ? AND fence = ? AND lease_expires > ?",
                (family, time.time(), mission_id, worker_id, token, time.time()),
            )
            if cur.rowcount == 1:
                self.con.execute("UPDATE workers SET status = 'idle' WHERE id = ?", (worker_id,))
                self._event("submitted", mission_id, worker_id, family=family, token=token)
                row = self.mission(mission_id)
                self.enqueue("verify", {"target": mission_id, "produced_by": worker_id},
                             root_id=row["root_id"], attempt=row["attempt"], role="check")
            return cur.rowcount == 1

    # ---- checkpoints -------------------------------------------------------

    def checkpoint(self, mission_id: str, step: str) -> dict | None:
        row = self.con.execute(
            "SELECT data FROM checkpoints WHERE mission_id = ? AND step = ?", (mission_id, step)
        ).fetchone()
        return json.loads(row["data"]) if row else None

    def save_checkpoint(self, mission_id: str, step: str, data: dict, worker_id: str, token: int) -> bool:
        """Record a finished step, but only for the worker holding the current token."""
        with self.tx():
            current = self.con.execute(
                "SELECT 1 FROM missions WHERE id = ? AND status = 'leased' AND lease_worker = ? AND fence = ?"
                " AND lease_expires > ?",
                (mission_id, worker_id, token, time.time()),
            ).fetchone()
            if current is None:
                self._event("checkpoint_refused", mission_id, worker_id, step=step, token=token)
                return False
            self.con.execute(
                "INSERT OR IGNORE INTO checkpoints VALUES (?, ?, ?, ?, ?, ?)",
                (mission_id, step, json.dumps(data), token, worker_id, time.time()),
            )
            self._event("step_done", mission_id, worker_id, step=step, token=token)
        return True

    # ---- workers -----------------------------------------------------------

    def register_worker(self, worker_id: str, family: str, pid: int) -> None:
        now = time.time()
        with self.tx():
            self.con.execute(
                "INSERT INTO workers (id, family, pid, status, last_heartbeat, limited_until, started_at)"
                " VALUES (?, ?, ?, 'idle', ?, NULL, ?) ON CONFLICT(id) DO UPDATE SET"
                " pid = excluded.pid, status = 'idle', last_heartbeat = excluded.last_heartbeat,"
                " started_at = excluded.started_at, limited_until = NULL",
                (worker_id, family, pid, now, now),
            )
            self._event("worker_started", worker_id=worker_id, family=family, pid=pid)

    def heartbeat(self, worker_id: str, progress_at: float | None = None) -> None:
        """Report the worker alive, and, while it holds a mission, when that mission last moved."""
        with self.tx():
            self.con.execute(
                "UPDATE workers SET last_heartbeat = ?, last_progress = COALESCE(?, last_progress) WHERE id = ?",
                (time.time(), progress_at, worker_id),
            )

    def worker(self, worker_id: str) -> sqlite3.Row:
        return self.con.execute("SELECT * FROM workers WHERE id = ?", (worker_id,)).fetchone()

    def workers(self, live_only: bool = True) -> list[sqlite3.Row]:
        sql = "SELECT * FROM workers" + (" WHERE status != 'dead'" if live_only else "") + " ORDER BY id"
        return self.con.execute(sql).fetchall()

    def set_worker(self, worker_id: str, status: str, limited_until: float | None = None) -> None:
        with self.tx():
            self.con.execute(
                "UPDATE workers SET status = ?, limited_until = ? WHERE id = ?", (status, limited_until, worker_id)
            )

    def limit_family(self, family: str, until: float) -> list[str]:
        """Put every live worker of one family on cooldown.

        Usage limits belong to the account behind a family (one Claude
        subscription, one OpenAI key), not to one worker, so when one worker
        hits the limit its siblings would hit it too. Pausing the whole family
        sends the queued work to the other families instead.
        """
        with self.tx():
            rows = self.con.execute(
                "SELECT id FROM workers WHERE family = ? AND status != 'dead'", (family,)
            ).fetchall()
            self.con.execute(
                "UPDATE workers SET status = 'limited', limited_until = ? WHERE family = ? AND status != 'dead'",
                (until, family),
            )
            ids = [r["id"] for r in rows]
            self._event("family_cooldown", family=family, workers=ids, until=until)
        return ids

    # ---- faults (demo and tests only) --------------------------------------

    def add_fault(self, root_id: str, step: str, fault: str) -> None:
        with self.tx():
            self.con.execute("INSERT INTO faults (root_id, step, fault) VALUES (?, ?, ?)", (root_id, step, fault))

    def take_fault(self, root_id: str, step: str) -> str | None:
        with self.tx():
            row = self.con.execute(
                "SELECT id, fault FROM faults WHERE root_id = ? AND step = ? AND consumed = 0 ORDER BY id LIMIT 1",
                (root_id, step),
            ).fetchone()
            if row is None:
                return None
            self.con.execute("UPDATE faults SET consumed = 1 WHERE id = ?", (row["id"],))
            return row["fault"]

    # ---- delivery and log --------------------------------------------------

    def deliver(self, root_id: str, summary: dict) -> None:
        with self.tx():
            self.con.execute(
                "INSERT OR REPLACE INTO deliveries VALUES (?, ?, ?)", (root_id, json.dumps(summary), time.time())
            )
            self._event("delivered", root_id, **summary)

    # ---- outbox ------------------------------------------------------------

    def outbox_add(self, text: str) -> None:
        with self.tx():
            self.con.execute("INSERT INTO outbox (text, created_at) VALUES (?, ?)", (text, time.time()))

    def outbox_pending(self) -> list[dict]:
        rows = self.con.execute("SELECT * FROM outbox WHERE sent_at IS NULL ORDER BY id").fetchall()
        return [dict(r) for r in rows]

    def outbox_due(self, now: float, state: str = "pending") -> list[dict]:
        rows = self.con.execute(
            "SELECT * FROM outbox WHERE state = ? AND next_attempt_at <= ? ORDER BY id", (state, now)
        ).fetchall()
        return [dict(r) for r in rows]

    def outbox_sent(self, message_id: int, now: float, slack_ts: str | None = None, attempted: bool = True) -> None:
        with self.tx():
            self.con.execute(
                "UPDATE outbox SET state = 'sent', sent_at = ?, slack_ts = COALESCE(?, slack_ts),"
                " attempts = attempts + ? WHERE id = ?", (now, slack_ts, 1 if attempted else 0, message_id))

    def outbox_uncertain(self, message_id: int, next_check_at: float, checked: bool = False) -> None:
        """The post may or may not have reached Slack: check history before doing anything else."""
        with self.tx():
            self.con.execute(
                "UPDATE outbox SET state = 'uncertain', next_attempt_at = ?, checks = checks + ?,"
                " attempts = attempts + ? WHERE id = ?",
                (next_check_at, 1 if checked else 0, 0 if checked else 1, message_id))

    def outbox_hold(self, message_id: int) -> None:
        """Delivery cannot be confirmed either way: keep it for a person, never repost on a guess."""
        with self.tx():
            self.con.execute("UPDATE outbox SET state = 'held' WHERE id = ?", (message_id,))

    def outbox_retry_later(self, message_id: int, now: float) -> None:
        """Back off 2, 4, 8 ... seconds, at most 5 minutes between tries."""
        with self.tx():
            row = self.con.execute("SELECT attempts FROM outbox WHERE id = ?", (message_id,)).fetchone()
            wait = min(2 ** (row["attempts"] + 1), 300)
            self.con.execute(
                "UPDATE outbox SET attempts = attempts + 1, next_attempt_at = ? WHERE id = ?", (now + wait, message_id)
            )

    def events(self) -> list[dict]:
        rows = self.con.execute("SELECT * FROM events ORDER BY id").fetchall()
        return [{**dict(r), "data": json.loads(r["data"])} for r in rows]
