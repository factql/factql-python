import asyncio
import json

import httpx
import pytest

from factql import (
    AsyncFactQL,
    AuthenticationError,
    FactQL,
    FactQLError,
    PaymentRequiredError,
    RateLimitError,
    ServiceUnavailableError,
)
from factql._client import _SSEDecoder
from factql.tool import DECLINED_NOTE, ROW_CAP, TOOL, arun_tool, run_tool

ANSWER = {
    "type": "text2sql",
    "result": "success",
    "sql": "SELECT region, SUM(revenue) AS total_revenue FROM orders GROUP BY region",
    "data": {
        "columns": ["region", "total_revenue"],
        "rows": [["North", 43148.0], ["South", 41223.0]],
    },
    "explanation": "North leads with 43,148, followed by South (41,223).",
    "lineage": {
        "tables": ["orders"],
        "measures": ["SUM(revenue)"],
        "grouped_by": ["region"],
        "text": "Computed SUM(revenue); from orders; broken down by region.",
    },
    "agent": "Text2SQL",
    "trace_id": "c5f50cff",
}

DECLINE = {
    "error": "Invalid or unsafe SQL generated",
    "error_type": "QUERY_ERROR",
    "type": "text2sql",
    "result": "error",
    "kind": "decline",
    "decline_reason": "no_safe_sql",
    "explanation": "I couldn't find data that answers this.",
    "trace_id": "c5f50cff",
}

# As sse-starlette sends it: CRLF line endings, a keep-alive comment, a
# multi-line data field, and two done events (the last one is the richer one).
STREAM = (
    b'event: session\r\ndata: {"session_id": "s-1"}\r\n\r\n'
    b": ping - 2026-11-29 10:00:00\r\n\r\n"
    b'event: status\r\ndata: {"stage": "routing"}\r\n\r\n'
    b'event: result\r\ndata: {"columns": ["n"],\r\ndata:  "rows": [[1]]}\r\n\r\n'
    b'event: explanation\r\ndata: {"text": "One."}\r\n\r\n'
    b'event: done\r\ndata: {"agent": "text2sql"}\r\n\r\n'
    b'event: done\r\ndata: {"agent": "text2sql", "duration_ms": 42,'
    b' "session_id": "s-1"}\r\n\r\n'
)


def sync_client(handler, **kw):
    return FactQL(
        api_key="k",
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        **kw,
    )


def async_client(handler, **kw):
    transport = httpx.MockTransport(handler)
    return AsyncFactQL(
        api_key="k", http_client=httpx.AsyncClient(transport=transport), **kw
    )


def test_answer():
    seen = {}

    def handler(request):
        seen["request"] = request
        return httpx.Response(200, json=ANSWER)

    client = sync_client(handler, end_user_id="u-1")
    answer = client.ask("Revenue by region", workspace_id="ws-1", locale="en-GB")

    request = seen["request"]
    assert request.method == "POST" and request.url.path == "/query"
    assert json.loads(request.content) == {
        "q": "Revenue by region",
        "workspace_id": "ws-1",
        "locale": "en-GB",
    }
    assert request.headers["x-api-key"] == "k"
    assert request.headers["x-end-user-id"] == "u-1"

    assert not answer.declined
    assert answer.result == "success" and answer.type == "text2sql"
    assert answer.sql.startswith("SELECT region")
    assert answer.columns == ["region", "total_revenue"]
    assert answer.rows[0] == ["North", 43148.0]
    assert answer.lineage["tables"] == ["orders"]
    assert answer.text == ANSWER["explanation"]
    assert answer.trace_id == "c5f50cff"
    assert answer.raw["agent"] == "Text2SQL"  # unnamed fields stay reachable


def test_decline_is_a_result_not_an_error():
    answer = sync_client(lambda r: httpx.Response(200, json=DECLINE)).ask("Churn?")
    assert answer.declined
    assert answer.result == "error"
    assert answer.decline_reason == "no_safe_sql"
    assert answer.text == DECLINE["explanation"]
    assert answer.rows == [] and answer.sql is None


@pytest.mark.parametrize(
    "status, body, headers, cls, code, message, retry_after",
    [
        (
            401,
            {"detail": "Invalid or revoked API key"},
            {},
            AuthenticationError,
            None,
            "Invalid or revoked API key",
            None,
        ),
        (
            402,
            {"detail": {"error": "budget_exceeded", "message": "Cap reached."}},
            {},
            PaymentRequiredError,
            "budget_exceeded",
            "Cap reached.",
            None,
        ),
        (
            429,
            {"detail": {"error": "Rate limit exceeded", "message": "Wait 17s."}},
            {"Retry-After": "17"},
            RateLimitError,
            "Rate limit exceeded",
            "Wait 17s.",
            17.0,
        ),
        (
            503,
            {"detail": {"error": "llm_unavailable", "message": "Retry soon."}},
            {"Retry-After": "30"},
            ServiceUnavailableError,
            "llm_unavailable",
            "Retry soon.",
            30.0,
        ),
        (
            422,
            {"detail": "This workspace has no data yet."},
            {"X-FactQL-Reason": "no_data"},
            FactQLError,
            "no_data",
            "This workspace has no data yet.",
            None,
        ),
        (500, "upstream broke", {}, FactQLError, None, "upstream broke", None),
    ],
)
def test_errors(status, body, headers, cls, code, message, retry_after):
    def handler(request):
        if isinstance(body, str):
            return httpx.Response(status, text=body, headers=headers)
        return httpx.Response(status, json=body, headers=headers)

    with pytest.raises(cls) as info:
        sync_client(handler).ask("q")
    err = info.value
    assert type(err) is cls
    assert err.status == status
    assert err.code == code
    assert err.message == message
    assert err.retry_after == retry_after
    assert str(err) == f"HTTP {status}: {message}"


def test_missing_key(monkeypatch):
    monkeypatch.delenv("FACTQL_API_KEY", raising=False)
    with pytest.raises(FactQLError):
        FactQL()
    monkeypatch.setenv("FACTQL_API_KEY", "from-env")
    assert FactQL().api_key == "from-env"


def test_sse_decoder():
    d = _SSEDecoder()
    lines = ["event: a", "data: line one", "data:line two", "id: 7", ""]
    events = [e for e in map(d.feed, lines) if e]
    assert [(e.event, e.data) for e in events] == [("a", "line one\nline two")]
    # No event name -> "message"; data-less blocks dispatch nothing.
    assert d.feed("event: lonely") is None and d.feed("") is None
    assert d.feed("data: {}") is None
    assert (d.flush().event, d.flush()) == ("message", None)


def test_stream():
    seen = {}

    def handler(request):
        seen["request"] = request
        return httpx.Response(
            200, content=STREAM, headers={"content-type": "text/event-stream"}
        )

    client = sync_client(handler, end_user_id="visitor-1")
    events = list(client.stream("Count", client_id="acme", new_session=True))

    request = seen["request"]
    assert request.url.path == "/clients/acme/ask/stream"
    assert json.loads(request.content) == {"query": "Count", "new_session": True}
    assert request.headers["accept"] == "text/event-stream"
    assert request.headers["x-end-user-id"] == "visitor-1"

    names = [e.event for e in events]
    assert names == ["session", "status", "result", "explanation", "done", "done"]
    assert events[2].data == {"columns": ["n"], "rows": [[1]]}  # multi-line data
    assert events[-1].data == {
        "agent": "text2sql",
        "duration_ms": 42,
        "session_id": "s-1",
    }


def test_stream_error_before_start():
    def handler(request):
        return httpx.Response(
            429,
            json={"detail": {"error": "Rate limit exceeded"}},
            headers={"Retry-After": "5"},
        )

    with pytest.raises(RateLimitError) as info:
        list(sync_client(handler).stream("q", client_id="acme"))
    assert info.value.retry_after == 5.0


def test_async_client():
    def handler(request):
        if request.url.path == "/query":
            return httpx.Response(200, json=DECLINE)
        return httpx.Response(200, content=STREAM)

    async def main():
        async with async_client(handler) as client:
            answer = await client.ask("Churn?")
            events = [e async for e in client.stream("Count", client_id="acme")]
            shaped = await arun_tool(client, {"question": "Churn?"})
        return answer, events, shaped

    answer, events, shaped = asyncio.run(main())
    assert answer.declined
    assert events[-1].event == "done" and events[-1].data["duration_ms"] == 42
    assert shaped["result"] == "declined"


def test_tool():
    json.dumps(TOOL)  # plain JSON
    assert TOOL["input_schema"]["required"] == ["question"]

    many = {**ANSWER, "data": {"columns": ["n"], "rows": [[i] for i in range(80)]}}
    out = run_tool(
        sync_client(lambda r: httpx.Response(200, json=many)), {"question": "q"}
    )
    assert out["result"] == "success"
    assert out["answer"] == ANSWER["explanation"]
    assert out["sql"] == ANSWER["sql"]
    assert out["lineage"] == ANSWER["lineage"]["text"]
    assert len(out["rows"]) == ROW_CAP and out["row_count"] == 80
    assert out["note"] == "Showing the first 50 of 80 rows."
    json.dumps(out)

    out = run_tool(
        sync_client(lambda r: httpx.Response(200, json=DECLINE)), {"question": "q"}
    )
    assert out == {
        "result": "declined",
        "reason": DECLINE["explanation"],
        "note": DECLINED_NOTE,
    }
