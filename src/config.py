from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Config:
    model: str = "claude-opus-5"
    # Below this classifier confidence the orchestrator asks instead of routing.
    confidence_threshold: float = 0.7
    erp_port: int = 8001
    api_port: int = 8000
    db_path: Path = ROOT / "data" / "erp.db"
    seed_path: Path = ROOT / "data" / "seed.sql"
    memory_path: Path = ROOT / "data" / "memory"
    memory_top_k: int = 3

    # Dispatch layer (src/dispatch). Short timings so the fault demo runs in about
    # a minute; production values would be tens of seconds to minutes.
    dispatch_db_path: Path = ROOT / "data" / "dispatch.db"
    lease_seconds: float = 3.0          # a claim lapses if not renewed for this long
    heartbeat_seconds: float = 0.5      # how often a worker renews its lease and reports in
    frozen_after_seconds: float = 4.0   # no worker heartbeat for this long: kill and replace
    stalled_after_seconds: float = 8.0  # heartbeat fine but the mission has not moved: kill and replace
    live_stalled_after_seconds: float = 60.0  # same, with real CLIs: a model step can be quiet for a while
    usage_cooldown_seconds: float = 8.0 # pause for a worker that hit a usage limit
    max_corrections: int = 2            # correction rounds before escalating to a person
    checker_family: str = "checker"     # QC workers: claim only verify missions, never produce work
    slack_visibility_grace_seconds: float = 5.0  # wait before looking for an unconfirmed post in history
    slack_reconcile_checks: int = 3     # history checks before an unconfirmed post is held for review
    max_failed_deliveries: int = 3      # crashes, expiries or agent errors before a mission goes to a person
    labour_rate: float = 85.0           # per hour, used to price service requests

    @property
    def erp_url(self) -> str:
        return f"http://127.0.0.1:{self.erp_port}"


CONFIG = Config()
