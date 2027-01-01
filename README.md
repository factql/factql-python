# factql

The Python client for [FactQL](https://factql.ai/?ref=pypi). FactQL is the harness around the model.

Ask a question about your data. FactQL runs the query, checks the result before you see an answer, and declines instead of guessing when it can't verify.

Every answer comes with the query that ran, the rows it returned and the lineage behind it. One API call. Works with Postgres, MySQL, DuckDB, uploaded CSV and XLSX files, and PDFs with cited answers.

Built for developers putting AI near real data: AI apps, agents and internal tools that can't afford a confident wrong number.

## Install

```bash
pip install factql
```

Python 3.9 or newer. The only dependency is `httpx`.

## Quickstart

Try it on FactQL's public sample data, no signup needed:

```python
import httpx
from factql import FactQL

# The public sample key, its ids and suggested questions
sample = httpx.get("https://api.factql.ai/sample").json()
client = FactQL(api_key=sample["api_key"])

answer = client.ask(sample["suggested_questions"][0])
print(answer.text)  # the answer, written for your user
print(answer.sql)  # the query that ran
print(answer.columns, answer.rows)
print(answer.lineage["text"])  # what the numbers were computed from
```

The sample key is shared and limited per IP (`sample["limits"]`). With your own key, set `FACTQL_API_KEY` and call `FactQL()`. If your key isn't bound to a workspace, pass `workspace_id=` to `ask`; `client.whoami()` lists the workspaces it can reach.

`ask` returns an `Answer` with these fields: `result`, `type`, `explanation`, `answer`, `sql`, `columns`, `rows`, `total_rows`, `lineage`, `breakdown`, `verification`, `clarification_request`, `suggestions`, `decline_reason`, `trace_id` and more. A field the response doesn't carry is `None`. `answer.raw` is the whole response.

Each `ask` call stands alone and has no memory. For follow-ups, use [streaming](#streaming), which keeps a conversation.

## When FactQL declines

A question the data can't answer is a normal result, not an exception. Show the explanation, and don't retry the same question, because you'll get the same answer.

```python
answer = client.ask("What will revenue be in 2030?")
if answer.declined:
    print(answer.text)  # why, written for your user
    print(answer.decline_reason)  # a code such as "no_safe_sql"
    print(answer.suggestions)  # hints, when FactQL has them
elif answer.result == "needs_clarification":
    print(answer.text)  # ask your user, then ask again with the detail
```

## Errors

HTTP errors raise a `FactQLError`. Each one has `status`, `code` (the machine-readable error from the body, such as `"budget_exceeded"`), `message`, `retry_after` (seconds, from `Retry-After`) and `body`.

| Exception | Status | Meaning |
|---|---|---|
| `AuthenticationError` | 401 | The key is missing, invalid or revoked. |
| `PaymentRequiredError` | 402 | Your plan's questions are used up, or a spend cap was reached. The free plan's 25 questions are one-time and don't reset. |
| `RateLimitError` | 429 | Too many requests. Wait `retry_after` seconds. |
| `ServiceUnavailableError` | 503 | The model service is briefly unavailable. Wait `retry_after` seconds. |
| `FactQLError` | other | For example, 403 `email_unverified`, or 422 `no_data` when the workspace has no data yet. |

```python
import time
from factql import FactQLError, RateLimitError

try:
    answer = client.ask("Revenue by month this year")
except RateLimitError as err:
    time.sleep(err.retry_after or 2)
except FactQLError as err:
    print(err.status, err.code, err.message)
```

The client doesn't retry for you. Only 429, 500 and 503 are worth retrying.

## Streaming

`stream` asks inside a conversation and yields events as FactQL works: `session`, `status`, `thinking`, `sql`, `result`, `explanation`, `error` and `done`. It needs your tenant's `client_id`, which `whoami()` returns. Set `end_user_id` to a stable id for the person asking, so each person keeps their own chats.

```python
client = FactQL(end_user_id="user-42")
client_id = client.whoami()["client_id"]

session_id = None
question = "Revenue by month this year"
for event in client.stream(question, client_id=client_id, new_session=True):
    if event.event == "session":
        session_id = event.data["session_id"]
    elif event.event == "explanation":
        print(event.data["text"])
    elif event.event == "error":
        print("No answer:", event.data.get("message"))

# Follow up in the same conversation:
question = "And last year?"
for event in client.stream(question, client_id=client_id, session_id=session_id):
    ...
```

`done` can arrive twice. The last one is the final event and carries `duration_ms` and `session_id`. Errors before the stream starts raise the exceptions above. After the stream starts, problems such as a decline or a reached spend cap (`"status": 402` in its data) arrive as an `error` event.

## Async

`AsyncFactQL` has the same methods. Await them, and use `async for` with `stream`:

```python
import asyncio
from factql import AsyncFactQL


async def main():
    async with AsyncFactQL() as client:
        answer = await client.ask("Top 5 products by revenue")
        print(answer.text)
        async for event in client.stream("And by region?", client_id="your-client-id"):
            print(event.event, event.data)


asyncio.run(main())
```

## As a tool for your model

`factql.tool` gives you a tool definition you can hand to any model that supports tool calling, plus a function that runs it:

```python
from factql import FactQL
from factql.tool import TOOL, run_tool

client = FactQL()

# 1. Give TOOL to your model. It's a plain dict: "name", "description" and a
#    JSON Schema under "input_schema" (rename the key if your API expects another).
# 2. When the model calls it, run it and send the dict back as the tool result:
result = run_tool(client, {"question": "Top 5 products by revenue"})
```

The result is compact. It carries the answer, the query that ran, at most 50 rows, the row count and the lineage. A decline comes back as `{"result": "declined", "reason": ...}` with a note telling the model not to supply a figure of its own. `arun_tool` does the same with `AsyncFactQL`. If your key isn't bound to a workspace, pass `workspace_id=`.

## Links

- Docs: https://docs.factql.ai
- FactQL: https://factql.ai/?ref=pypi

## License

MIT
