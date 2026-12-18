"""The dispatcher: keeps the worker pool full, supervises it, and verifies results.

    python -m src.dispatch.dispatcher --pool claude_code:2,codex:2,openai:2 --erp-url http://127.0.0.1:8011

Assignment is pull-based: idle workers claim the oldest mission they are
allowed to take, so the dispatcher never pushes work to a worker that might
already be dead. Its job is everything around that:

- Silent exit: a worker process that ended while holding a mission. Its
  mission is requeued at once, without waiting for the lease to run out.
- Stalled worker: heartbeat healthy, lease renewed, but the mission in hand has
  not moved (no step finished, no CLI output) for stalled_after_seconds. The
  heartbeat alone would call this worker healthy; it is killed and replaced and
  the mission requeued.
- Frozen worker: process alive, no heartbeat for frozen_after_seconds. It is
  killed, and its mission requeued.
- Expired lease: a worker that is alive and reporting in, but stopped renewing
  its lease (a hung task, a stuck model call). The mission is requeued; the
  fencing token keeps the old worker from writing if it wakes up.
- Usage limits are handled by the worker itself (it releases the mission and
  cools down); the supervisor leaves a limited worker alone.
- Pool: any family below its target size gets a new worker.
- Verification: every submitted mission goes through src/dispatch/verifier.py.

All of this state is in the store, not in this process. Kill the dispatcher
and start it again and it adopts the workers that are still running (it checks
their pids), requeues what the dead ones held, and carries on.
"""

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from src.config import CONFIG, ROOT
from src.dispatch.erp_client import ErpClient
from src.dispatch.notify import flush
from src.dispatch.store import Store
from src.dispatch.verifier import verify


def pid_alive(pid: int) -> bool:
    """True if the process exists and is not a zombie. Works on Linux and macOS."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    stat = Path(f"/proc/{pid}/stat")
    try:
        if stat.exists():  # Linux
            state = stat.read_text().rsplit(")", 1)[1].split()[0]
        else:  # macOS and other BSDs have no /proc
            state = subprocess.run(["ps", "-o", "stat=", "-p", str(pid)],
                                   capture_output=True, text=True, check=False).stdout.strip()
    except (OSError, IndexError):
        return True
    return bool(state) and state[0] not in ("Z", "X")


def parse_pool(spec: str) -> dict[str, int]:
    pool = {}
    for part in spec.split(","):
        family, count = part.split(":")
        pool[family.strip()] = int(count)
    return pool


class Dispatcher:
    def __init__(self, db: str, erp_url: str, pool: dict[str, int], live: bool = False,
                 stalled_after: float | None = None) -> None:
        self.db = db
        self.stalled_after = stalled_after or (
            CONFIG.live_stalled_after_seconds if live else CONFIG.stalled_after_seconds)
        self.erp_url = erp_url
        self.pool = pool
        self.live = live
        self.store = Store(db)
        self.erp = ErpClient.connect(erp_url)
        self.children: dict[str, subprocess.Popen] = {}

    def start(self) -> None:
        adopted = [w["id"] for w in self.store.workers() if pid_alive(w["pid"])]
        self.store.event("dispatcher_started", pid=os.getpid(), adopted_workers=adopted)

    def spawn(self, family: str) -> None:
        taken = {w["id"] for w in self.store.workers(live_only=False)}
        n = 1
        while f"{family}-{n}" in taken:
            n += 1
        worker_id = f"{family}-{n}"
        cmd = [sys.executable, "-m", "src.dispatch.worker", "--id", worker_id, "--family", family,
               "--db", self.db, "--erp-url", self.erp_url] + (["--live"] if self.live else [])
        # A new session, so killing the dispatcher does not take its workers down with it.
        proc = subprocess.Popen(cmd, cwd=ROOT, start_new_session=True,
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.children[worker_id] = proc
        # Register now so the next pass counts it even before the worker process boots.
        self.store.register_worker(worker_id, family, proc.pid)
        self.store.event("worker_spawned", worker_id=worker_id, family=family, pid=proc.pid)

    def alive(self, worker) -> bool:
        child = self.children.get(worker["id"])
        if child is not None:
            return child.poll() is None
        return pid_alive(worker["pid"])

    def retire(self, worker, reason: str, **data) -> None:
        self.store.set_worker(worker["id"], "dead")
        self.store.event(reason, worker_id=worker["id"], family=worker["family"], pid=worker["pid"], **data)
        for mission in self.store.leased_by(worker["id"]):
            self.store.requeue(mission["id"], reason=reason, worker_id=worker["id"])

    def revoke(self, mission_id: str, token: int) -> None:
        """Tell the ERP the expired token is dead before anyone reclaims the mission.

        The next claim gets token + 1, so registering it now makes the ERP refuse
        the old holder's writes immediately, not only after a new worker shows up.
        """
        try:
            self.erp.register_fence(mission_id, token + 1)
            self.store.event("fence_revoked", mission_id, token=token, registered=token + 1)
        except Exception as exc:  # the store already refuses the old token; the ERP is a second line
            self.store.event("fence_revoke_failed", mission_id, token=token, error=type(exc).__name__)

    def supervise(self) -> None:
        now = time.time()
        for worker in self.store.workers():
            if not self.alive(worker):
                self.retire(worker, "silent_exit_detected")
            elif now - worker["last_heartbeat"] > CONFIG.frozen_after_seconds:
                try:
                    os.kill(worker["pid"], signal.SIGKILL)
                except ProcessLookupError:
                    pass
                self.retire(worker, "frozen_worker_killed")
            elif (worker["status"] == "busy" and worker["last_progress"]
                  and now - worker["last_progress"] > self.stalled_after):
                try:
                    os.kill(worker["pid"], signal.SIGKILL)
                except ProcessLookupError:
                    pass
                self.retire(worker, "stalled_worker_killed", heartbeat_age=round(now - worker["last_heartbeat"], 1),
                            stalled_for=round(now - worker["last_progress"], 1))

        for mission in self.store.expired_leases():
            if self.store.requeue(mission["id"], reason="lease_expired", worker_id=mission["lease_worker"],
                                  token=mission["fence"]):
                self.revoke(mission["id"], mission["fence"])

        counts = {family: 0 for family in self.pool}
        for worker in self.store.workers():
            if worker["family"] in counts:
                counts[worker["family"]] += 1
        for family, target in self.pool.items():
            for _ in range(target - counts[family]):
                self.spawn(family)

    def verify_submitted(self) -> None:
        for mission in self.store.missions("awaiting_verification"):
            verify(self.store, self.erp, mission["id"])

    def tick(self) -> None:
        self.supervise()
        self.verify_submitted()
        flush(self.store)

    def run(self, seconds: float | None = None) -> None:
        self.start()
        stop = time.time() + seconds if seconds else None
        while stop is None or time.time() < stop:
            try:
                self.tick()
            except Exception as exc:  # one bad pass (ERP briefly down, a locked DB) must not stop supervision
                self.store.event("dispatcher_error", error=f"{type(exc).__name__}: {exc}")
            time.sleep(0.25)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--db", default=str(CONFIG.dispatch_db_path))
    parser.add_argument("--erp-url", default=CONFIG.erp_url)
    parser.add_argument("--pool", default="claude_code:2,codex:2,openai:2")
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--seconds", type=float, default=None)
    parser.add_argument("--stall-after", type=float, default=None,
                        help="kill a heartbeating worker whose mission has not moved for this many seconds")
    args = parser.parse_args()
    Dispatcher(args.db, args.erp_url, parse_pool(args.pool), args.live, args.stall_after).run(args.seconds)


if __name__ == "__main__":
    main()
