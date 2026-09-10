"""Intent classification: one model call that names a crew and a confidence."""

import json
from dataclasses import dataclass

from anthropic import AsyncAnthropic

from src.config import CONFIG

SYSTEM = """\
You route requests to one of three crews. Pick the crew whose tools can answer.

- inventory: items, stock on hand, quantities, warehouse locations, reorder points.
- finance: invoices, amounts owed, customers, payment status, overdue balances.
- operations: work orders, maintenance jobs, schedules, team assignments.

Report a confidence between 0 and 1 for how clearly the request belongs to that
one crew. Give a low confidence when the request could reasonably belong to two
crews, or when it mentions nothing that any crew handles.

Always also write one short question, addressed to the user, that would settle
which crew is meant. It is only shown when the confidence is low."""

SCHEMA = {
    "type": "object",
    "properties": {
        "crew": {"type": "string", "enum": ["inventory", "finance", "operations"]},
        "confidence": {"type": "number"},
        "question": {"type": "string"},
    },
    "required": ["crew", "confidence", "question"],
    "additionalProperties": False,
}


@dataclass(frozen=True)
class Route:
    crew: str
    confidence: float
    question: str

    @property
    def unclear(self) -> bool:
        return self.confidence < CONFIG.confidence_threshold


async def classify(client: AsyncAnthropic, request: str) -> Route:
    response = await client.messages.create(
        model=CONFIG.model,
        max_tokens=2048,
        system=SYSTEM,
        output_config={"effort": "low", "format": {"type": "json_schema", "schema": SCHEMA}},
        messages=[{"role": "user", "content": request}],
    )
    data = json.loads(next(block.text for block in response.content if block.type == "text"))
    confidence = min(max(float(data["confidence"]), 0.0), 1.0)
    return Route(crew=data["crew"], confidence=confidence, question=data["question"])
