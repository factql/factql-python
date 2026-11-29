"""FactQL as a tool for any tool-calling model.

``TOOL`` is a plain definition: ``name``, ``description`` and a JSON Schema
under ``input_schema`` (rename that key if your model's API expects another).
When the model calls the tool, pass its arguments to :func:`run_tool` (or
:func:`arun_tool` with :class:`~factql.AsyncFactQL`) and send the returned
dict back as the tool result. HTTP errors still raise :class:`~factql.FactQLError`.
"""

from __future__ import annotations

from typing import Any

from ._client import Answer, AsyncFactQL, FactQL

ROW_CAP = 50

DECLINED_NOTE = (
    "FactQL could not verify an answer, so it gave none rather than guess. "
    "This is deliberate, not a tool failure: tell the user the reason and do "
    "not supply a figure yourself."
)
ERROR_NOTE = (
    "FactQL could not produce an answer to this question. Tell the user the "
    "reason and do not supply a figure yourself."
)

TOOL: dict[str, Any] = {
    "name": "factql_ask",
    "description": (
        "Ask a plain-English question about the connected business data. "
        "Returns the answer, the query that ran, the rows and the lineage, or "
        "a decline with a reason when the data can't answer. Each call is "
        "stateless: restate the subject in follow-up questions. A "
        "needs_clarification result means the question was too vague: ask "
        "the user, then call again with the detail."
    ),
    "input_schema": {
        "type": "object",
        "properties": {
            "question": {
                "type": "string",
                "minLength": 1,
                "maxLength": 4096,
                "description": "The question, in plain English.",
            }
        },
        "required": ["question"],
        "additionalProperties": False,
    },
}


def run_tool(
    client: FactQL, args: dict[str, Any], *, workspace_id: str | None = None
) -> dict[str, Any]:
    """Run a ``factql_ask`` call and return a model-friendly dict."""
    return _shape(client.ask(args["question"], workspace_id=workspace_id))


async def arun_tool(
    client: AsyncFactQL, args: dict[str, Any], *, workspace_id: str | None = None
) -> dict[str, Any]:
    """Async :func:`run_tool`."""
    return _shape(await client.ask(args["question"], workspace_id=workspace_id))


def _shape(answer: Answer) -> dict[str, Any]:
    if answer.declined or answer.result == "error":
        out = {
            "result": "declined" if answer.declined else "error",
            "reason": answer.explanation or answer.error,
            "suggestions": answer.suggestions,
            "note": DECLINED_NOTE if answer.declined else ERROR_NOTE,
        }
        return {k: v for k, v in out.items() if v}
    out = {
        "result": answer.result,
        "answer": answer.text,
        "sql": answer.sql,
        "lineage": (answer.lineage or {}).get("text"),
        "suggestions": answer.suggestions,
    }
    out = {k: v for k, v in out.items() if v}
    if answer.columns or answer.rows:
        total = answer.total_rows or len(answer.rows)
        out["columns"] = answer.columns
        out["rows"] = answer.rows[:ROW_CAP]
        out["row_count"] = total
        if total > len(out["rows"]):
            out["note"] = f"Showing the first {len(out['rows'])} of {total} rows."
    return out
