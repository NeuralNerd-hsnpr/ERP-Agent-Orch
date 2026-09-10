"""The three crews and the tool-use loop they share.

A crew is a system prompt plus the subset of MCP tools it is allowed to call.
Keeping the subsets disjoint is the point: each crew sees only the tools that
fit its job, so the model never has to pick from the whole catalogue.
"""

from dataclasses import dataclass
from typing import AsyncIterator

from anthropic import AsyncAnthropic
from mcp import ClientSession

from src.config import CONFIG


@dataclass(frozen=True)
class Crew:
    name: str
    tools: tuple[str, ...]
    system: str


CREWS = {
    "inventory": Crew(
        "inventory",
        ("list_items", "get_stock"),
        "You answer questions about items and stock levels using the tools provided. "
        "Look up the data before answering; do not guess quantities. "
        "Answer in two or three plain sentences.",
    ),
    "finance": Crew(
        "finance",
        ("list_invoices", "get_invoice"),
        "You answer questions about invoices using the tools provided. "
        "Look up the data before answering; do the arithmetic yourself from the rows. "
        "Answer in two or three plain sentences.",
    ),
    "operations": Crew(
        "operations",
        ("list_work_orders",),
        "You answer questions about work orders using the tools provided. "
        "Look up the data before answering. "
        "Answer in two or three plain sentences.",
    ),
}


async def run_crew(
    client: AsyncAnthropic, crew: Crew, tools: list[dict], mcp: ClientSession, request: str
) -> AsyncIterator[dict]:
    """Stream the crew's answer, calling MCP tools until the model stops asking for them."""
    messages = [{"role": "user", "content": request}]
    while True:
        async with client.messages.stream(
            model=CONFIG.model,
            max_tokens=4096,
            system=crew.system,
            tools=tools,
            output_config={"effort": "low"},
            messages=messages,
        ) as stream:
            async for text in stream.text_stream:
                yield {"type": "token", "text": text}
            response = await stream.get_final_message()

        messages.append({"role": "assistant", "content": response.content})
        if response.stop_reason != "tool_use":
            return

        results = []
        for block in response.content:
            if block.type != "tool_use":
                continue
            result = await mcp.call_tool(block.name, block.input)
            text = "".join(part.text for part in result.content if part.type == "text")
            yield {"type": "tool_call", "name": block.name, "input": block.input, "result": text}
            results.append(
                {"type": "tool_result", "tool_use_id": block.id, "content": text, "is_error": bool(result.is_error)}
            )
        # All results for one assistant turn go back in a single user message.
        messages.append({"role": "user", "content": results})
