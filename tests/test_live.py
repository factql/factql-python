"""One real question against the public sample data. Opt in: FACTQL_LIVE=1.

The sample key is fetched at run time (never committed) and limited per IP,
so this asks exactly once and skips on 429 instead of retrying.
"""

import os

import httpx
import pytest

from factql import FactQL, RateLimitError

BASE_URL = os.environ.get("FACTQL_BASE_URL", "https://api.factql.ai")

pytestmark = pytest.mark.skipif(
    os.environ.get("FACTQL_LIVE") != "1", reason="set FACTQL_LIVE=1 to run"
)


def test_sample_question():
    sample = httpx.get(f"{BASE_URL}/sample", timeout=30)
    if sample.status_code == 429:
        pytest.skip("sample data rate-limited for this IP; try again later")
    sample.raise_for_status()
    sample = sample.json()

    with FactQL(
        api_key=sample["api_key"], base_url=BASE_URL, end_user_id="factql-python-test"
    ) as client:
        try:
            answer = client.ask(sample["suggested_questions"][0])
        except RateLimitError as err:
            pytest.skip(f"rate-limited (retry after {err.retry_after}s)")

    assert answer.result, answer.raw
    assert answer.declined or (answer.sql and answer.columns), answer.raw
    assert answer.text
