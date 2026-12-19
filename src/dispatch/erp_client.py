"""HTTP client for the ERP's write endpoints, used by workers and the verifier.

It takes any httpx.Client, so tests can pass FastAPI's TestClient and run the
ERP in-process.
"""

from dataclasses import dataclass

import httpx


class StaleFence(Exception):
    """The ERP refused a write: the lease is stale, expired, revoked or was never registered."""


@dataclass
class WriteResult:
    body: dict
    replayed: bool  # True when the ERP returned a stored result for a key it had already seen


class ErpClient:
    def __init__(self, http: httpx.Client) -> None:
        self.http = http

    @classmethod
    def connect(cls, base_url: str) -> "ErpClient":
        return cls(httpx.Client(base_url=base_url, timeout=10))

    def get(self, path: str, **params) -> list | dict:
        response = self.http.get(path, params={k: v for k, v in params.items() if v is not None})
        response.raise_for_status()
        return response.json()

    def write(self, path: str, mission_id: str, token: int, key: str, body: dict | None = None) -> WriteResult:
        headers = {"Mission-Id": mission_id, "Fencing-Token": str(token), "Idempotency-Key": key}
        response = self.http.post(path, json=body or {}, headers=headers)
        if response.status_code == 409:
            raise StaleFence(response.json().get("detail", "stale fencing token"))
        response.raise_for_status()
        return WriteResult(response.json(), response.headers.get("Idempotent-Replay") == "true")

    def _fence(self, path: str, mission_id: str, token: int, body: dict | None = None) -> None:
        response = self.http.post(path, json=body or {}, headers={"Mission-Id": mission_id, "Fencing-Token": str(token)})
        if response.status_code == 409:
            raise StaleFence(response.json().get("detail", "lease refused"))
        response.raise_for_status()

    def register_fence(self, mission_id: str, token: int, lease_seconds: float | None = None) -> None:
        """Register a freshly claimed token with its lease at the gate."""
        from src.config import CONFIG
        self._fence("/fences", mission_id, token, {"lease_seconds": lease_seconds or CONFIG.lease_seconds})

    def renew_fence(self, mission_id: str, token: int, lease_seconds: float | None = None) -> None:
        from src.config import CONFIG
        self._fence("/fences/renew", mission_id, token, {"lease_seconds": lease_seconds or CONFIG.lease_seconds})

    def revoke_fence(self, mission_id: str, token: int) -> None:
        self._fence("/fences/revoke", mission_id, token)
