"""HTTP client for the ERP's write endpoints, used by workers and the verifier.

It takes any httpx.Client, so tests can pass FastAPI's TestClient and run the
ERP in-process.
"""

from dataclasses import dataclass

import httpx


class StaleFence(Exception):
    """The ERP refused a write because a newer lease holder exists."""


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

    def register_fence(self, mission_id: str, token: int) -> None:
        self.write("/fences", mission_id, token, f"fence:{mission_id}:{token}")
