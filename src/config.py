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

    @property
    def erp_url(self) -> str:
        return f"http://127.0.0.1:{self.erp_port}"


CONFIG = Config()
