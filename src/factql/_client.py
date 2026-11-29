"""Sync and async clients for the FactQL API."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field, fields
from typing import Any
from urllib.parse import quote

import httpx

DEFAULT_BASE_URL = "https://api.factql.ai"
DEFAULT_TIMEOUT = 120.0  # seconds; an answer can take a while to compute


# --------------------------------------------------------------------------
# Errors
# --------------------------------------------------------------------------


class FactQLError(Exception):
    """An error from the FactQL API (or no API key to call it with).

    ``status`` is the HTTP status, ``code`` the machine-readable code from the
    body (e.g. ``"budget_exceeded"``, ``"email_unverified"``, ``"no_data"``),
    ``retry_after`` the seconds from the ``Retry-After`` header, and ``body``
    the parsed response body.
    """

    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        code: str | None = None,
        retry_after: float | None = None,
        body: Any = None,
    ) -> None:
        super().__init__(f"HTTP {status}: {message}" if status else message)
        self.message = message
        self.status = status
        self.code = code
        self.retry_after = retry_after
        self.body = body


class AuthenticationError(FactQLError):
    """401: the API key is missing, invalid or revoked. Don't retry."""


class PaymentRequiredError(FactQLError):
    """402: a spend cap is reached. Don't retry until it resets or is raised."""


class RateLimitError(FactQLError):
    """429: too many requests. Wait ``retry_after`` seconds."""


class ServiceUnavailableError(FactQLError):
    """503: the model service is briefly unavailable. Wait ``retry_after``."""


_ERRORS: dict[int, type[FactQLError]] = {
    401: AuthenticationError,
    402: PaymentRequiredError,
    429: RateLimitError,
    503: ServiceUnavailableError,
}


def _seconds(value: str | None) -> float | None:
    try:
        return float(value) if value is not None else None
    except ValueError:  # an HTTP-date; FactQL sends seconds
        return None


def _error_from(response: httpx.Response) -> FactQLError:
    try:
        body: Any = response.json()
    except ValueError:
        body = response.text
    # FastAPI errors: {"detail": "a sentence"} or {"detail": {"error", "message"}}.
    detail = body.get("detail", body) if isinstance(body, dict) else body
    code = None
    if isinstance(detail, dict):
        code = detail.get("error")
        message = detail.get("message") or code
    else:
        message = detail if isinstance(detail, str) else None
    status = response.status_code
    cls = _ERRORS.get(status, FactQLError)
    return cls(
        message or (json.dumps(detail) if detail else f"HTTP {status}"),
        status=status,
        # A 422 "nothing to query yet" marks itself in a header, not the body.
        code=code or response.headers.get("x-factql-reason"),
        retry_after=_seconds(response.headers.get("retry-after")),
        body=body,
    )


def _json(response: httpx.Response) -> dict[str, Any]:
    if not response.is_success:
        raise _error_from(response)
    payload = response.json()
    if not isinstance(payload, dict):
        raise FactQLError(f"Unexpected response: {payload!r}")
    return payload


# --------------------------------------------------------------------------
# Results
# --------------------------------------------------------------------------


@dataclass
class Answer:
    """The response to one question (``POST /query``).

    A question the data can't answer is a normal result, not an exception:
    ``declined`` is true and ``explanation`` says why, written for your user.
    Fields the response doesn't carry are ``None``; ``raw`` holds the whole
    response, including fields this class doesn't name.
    """

    result: str | None = None
    """``success``, ``large_dataset``, ``needs_clarification``, ``error``, …"""
    type: str | None = None
    """How it was answered: ``text2sql``, ``analytics`` or ``rag``."""
    explanation: str | None = None
    """Describes only the rows returned. Safe to show to your user."""
    answer: str | None = None
    """The prose answer on a document (``rag``) answer."""
    sql: str | None = None
    """The query that ran."""
    columns: list[str] = field(default_factory=list)
    rows: list[list[Any]] = field(default_factory=list)
    total_rows: int | None = None
    """Set when there are more rows than were returned inline."""
    lineage: dict[str, Any] | None = None
    """Tables, measures, period, filters and groupings, plus a ``text`` summary."""
    breakdown: dict[str, Any] | None = None
    """On a total question: the per-group ``columns``, ``rows`` and ``sql``."""
    verification: dict[str, Any] | None = None
    clarification_request: str | None = None
    suggestions: list[Any] | None = None
    error: str | None = None
    error_type: str | None = None
    kind: str | None = None
    decline_reason: str | None = None
    """Why FactQL declined, e.g. ``no_safe_sql``."""
    is_timeout: bool | None = None
    budget_alerts: list[dict[str, Any]] | None = None
    locale: str | None = None
    trace_id: str | None = None
    """Quote it when you contact support."""
    raw: dict[str, Any] = field(default_factory=dict, repr=False)

    @property
    def declined(self) -> bool:
        """FactQL chose not to answer rather than guess. Don't retry it."""
        return self.kind == "decline" or bool(self.decline_reason)

    @property
    def text(self) -> str | None:
        """The words to show your user: explanation, answer, question or error."""
        return (
            self.explanation or self.answer or self.clarification_request or self.error
        )

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> Answer:
        data = payload.get("data")
        data = data if isinstance(data, dict) else {}
        named = {f.name for f in fields(cls)} - {"columns", "rows", "raw"}
        return cls(
            columns=list(data.get("columns") or []),
            rows=list(data.get("rows") or []),
            raw=payload,
            **{k: payload.get(k) for k in named},
        )


@dataclass
class StreamEvent:
    """One server-sent event from ``/ask/stream``.

    ``event`` is ``session``, ``status``, ``thinking``, ``sql``, ``result``,
    ``explanation``, ``error`` or ``done``; ``data`` is the parsed JSON (or the
    raw text when it isn't JSON).
    """

    event: str
    data: Any


class _SSEDecoder:
    """Line-at-a-time server-sent-events parser (the parts FactQL uses)."""

    def __init__(self) -> None:
        self._event = ""
        self._data: list[str] = []

    def feed(self, line: str) -> StreamEvent | None:
        line = line.rstrip("\r\n")
        if not line:
            return self.flush()
        if line.startswith(":"):  # comment, e.g. the keep-alive ping
            return None
        name, _, value = line.partition(":")
        if value.startswith(" "):
            value = value[1:]
        if name == "event":
            self._event = value
        elif name == "data":
            self._data.append(value)
        return None  # id/retry: FactQL doesn't use them

    def flush(self) -> StreamEvent | None:
        event, data = self._event or "message", "\n".join(self._data)
        had_data = bool(self._data)
        self._event, self._data = "", []
        if not had_data:
            return None
        try:
            return StreamEvent(event, json.loads(data))
        except ValueError:
            return StreamEvent(event, data)


# --------------------------------------------------------------------------
# Clients
# --------------------------------------------------------------------------


def _compact(**values: Any) -> dict[str, Any]:
    """Drop unset optional body fields (None, False, "")."""
    return {k: v for k, v in values.items() if v}


class _Base:
    def __init__(
        self, api_key: str | None, base_url: str, end_user_id: str | None
    ) -> None:
        key = api_key or os.environ.get("FACTQL_API_KEY")
        if not key:
            raise FactQLError("No API key: pass api_key= or set FACTQL_API_KEY")
        self.api_key = key
        self.base_url = base_url.rstrip("/")
        self.end_user_id = end_user_id

    def _headers(self, end_user_id: str | None = None) -> dict[str, str]:
        headers = {"X-API-Key": self.api_key, "User-Agent": "factql-python"}
        user = end_user_id or self.end_user_id
        if user:
            headers["X-End-User-Id"] = user
        return headers

    def _stream_args(
        self,
        question: str,
        client_id: str,
        workspace_id: str | None,
        end_user_id: str | None,
        session_id: str | None,
        new_session: bool,
        locale: str | None,
    ) -> dict[str, Any]:
        return {
            "url": f"{self.base_url}/clients/{quote(client_id, safe='')}/ask/stream",
            "json": {
                "query": question,
                **_compact(
                    workspace_id=workspace_id,
                    session_id=session_id,
                    new_session=new_session,
                    locale=locale,
                ),
            },
            "headers": {**self._headers(end_user_id), "Accept": "text/event-stream"},
        }


def _query_body(
    question: str, workspace_id: str | None, locale: str | None, dry_run: bool
) -> dict[str, Any]:
    return {
        "q": question,
        **_compact(workspace_id=workspace_id, locale=locale, dry_run=dry_run),
    }


class FactQL(_Base):
    """FactQL API client.

    ``api_key`` defaults to the ``FACTQL_API_KEY`` environment variable.
    ``end_user_id`` is a stable, opaque id for the person asking, sent as
    ``X-End-User-Id``; it keeps each person's chats separate on ``stream``.
    Pass ``http_client`` to supply your own configured ``httpx.Client``.
    """

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str = DEFAULT_BASE_URL,
        end_user_id: str | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        http_client: httpx.Client | None = None,
    ) -> None:
        super().__init__(api_key, base_url, end_user_id)
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(timeout=timeout)

    def ask(
        self,
        question: str,
        workspace_id: str | None = None,
        end_user_id: str | None = None,
        locale: str | None = None,
        dry_run: bool = False,
    ) -> Answer:
        """Ask one question (``POST /query``). Each call stands alone.

        ``workspace_id`` is needed only when the key isn't bound to one.
        ``locale`` (``en-GB``, ``en-US``) picks the English of the answer prose.
        ``dry_run`` writes the query without running it.
        """
        response = self._http.post(
            f"{self.base_url}/query",
            json=_query_body(question, workspace_id, locale, dry_run),
            headers=self._headers(end_user_id),
        )
        return Answer.from_payload(_json(response))

    def stream(
        self,
        question: str,
        client_id: str,
        workspace_id: str | None = None,
        end_user_id: str | None = None,
        session_id: str | None = None,
        new_session: bool = False,
        locale: str | None = None,
    ) -> Iterator[StreamEvent]:
        """Ask in a conversation and stream the answer as it's worked out.

        Yields every event of ``/clients/{client_id}/ask/stream``; the last is
        the final ``done``. Pass ``new_session=True`` to start a chat and the
        ``session_id`` from its first event to follow up. HTTP errors before
        the stream starts raise; after that, problems (a decline, a reached
        spend cap) arrive as an ``error`` event.
        """
        args = self._stream_args(
            question,
            client_id,
            workspace_id,
            end_user_id,
            session_id,
            new_session,
            locale,
        )
        with self._http.stream("POST", **args) as response:
            if not response.is_success:
                response.read()
                raise _error_from(response)
            decoder = _SSEDecoder()
            for line in response.iter_lines():
                event = decoder.feed(line)
                if event:
                    yield event
            event = decoder.flush()  # a stream cut before its final blank line
            if event:
                yield event

    def whoami(self) -> dict[str, Any]:
        """What this key is and where it points (``GET /whoami``): its
        ``client_id``, bound ``workspace_id`` or ``workspaces``, plan and limits."""
        return _json(self._http.get(f"{self.base_url}/whoami", headers=self._headers()))

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> FactQL:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()


class AsyncFactQL(_Base):
    """Async FactQL API client; the same surface as :class:`FactQL`."""

    def __init__(
        self,
        api_key: str | None = None,
        base_url: str = DEFAULT_BASE_URL,
        end_user_id: str | None = None,
        *,
        timeout: float = DEFAULT_TIMEOUT,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(api_key, base_url, end_user_id)
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=timeout)

    async def ask(
        self,
        question: str,
        workspace_id: str | None = None,
        end_user_id: str | None = None,
        locale: str | None = None,
        dry_run: bool = False,
    ) -> Answer:
        """Ask one question (``POST /query``). See :meth:`FactQL.ask`."""
        response = await self._http.post(
            f"{self.base_url}/query",
            json=_query_body(question, workspace_id, locale, dry_run),
            headers=self._headers(end_user_id),
        )
        return Answer.from_payload(_json(response))

    async def stream(
        self,
        question: str,
        client_id: str,
        workspace_id: str | None = None,
        end_user_id: str | None = None,
        session_id: str | None = None,
        new_session: bool = False,
        locale: str | None = None,
    ) -> AsyncIterator[StreamEvent]:
        """Stream an answer in a conversation. See :meth:`FactQL.stream`."""
        args = self._stream_args(
            question,
            client_id,
            workspace_id,
            end_user_id,
            session_id,
            new_session,
            locale,
        )
        async with self._http.stream("POST", **args) as response:
            if not response.is_success:
                await response.aread()
                raise _error_from(response)
            decoder = _SSEDecoder()
            async for line in response.aiter_lines():
                event = decoder.feed(line)
                if event:
                    yield event
            event = decoder.flush()
            if event:
                yield event

    async def whoami(self) -> dict[str, Any]:
        """What this key is and where it points. See :meth:`FactQL.whoami`."""
        return _json(
            await self._http.get(f"{self.base_url}/whoami", headers=self._headers())
        )

    async def aclose(self) -> None:
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> AsyncFactQL:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()
