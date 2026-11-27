"""Pagination and retry behaviour of EliaClient, using an in-memory HTTP transport."""

from datetime import UTC, datetime

import httpx
import pytest

from gridtime.ingestion import elia_client
from gridtime.ingestion.elia_client import EliaClient

BASE = "https://example.test/api/explore/v2.1"
SINCE = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    """Record backoff waits instead of actually sleeping."""
    waits: list[float] = []
    monkeypatch.setattr(elia_client.time, "sleep", waits.append)
    return waits


def make_client(handler, **kwargs) -> EliaClient:
    client = EliaClient(BASE, **kwargs)
    client._http.close()
    client._http = httpx.Client(transport=httpx.MockTransport(handler))
    return client


def test_records_url_strips_trailing_slash():
    client = EliaClient(BASE + "/")
    assert client.records_url("ods001") == f"{BASE}/catalog/datasets/ods001/records"
    client.close()


def test_fetch_since_follows_pages_until_short_page():
    rows = [{"datetime": f"t{i}"} for i in range(5)]
    seen_offsets: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        offset = int(request.url.params["offset"])
        limit = int(request.url.params["limit"])
        seen_offsets.append(offset)
        assert request.url.params["where"] == f"datetime >= '{SINCE.isoformat()}'"
        assert request.url.params["order_by"] == "datetime desc"
        return httpx.Response(200, json={"results": rows[offset : offset + limit]})

    client = make_client(handler, page_size=2)
    assert client.fetch_since("ods001", SINCE) == rows
    assert seen_offsets == [0, 2, 4]


def test_fetch_since_exact_multiple_ends_on_empty_page():
    rows = [{"datetime": f"t{i}"} for i in range(4)]
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        offset = int(request.url.params["offset"])
        return httpx.Response(200, json={"results": rows[offset : offset + 2]})

    client = make_client(handler, page_size=2)
    assert client.fetch_since("ods001", SINCE) == rows
    assert calls == 3


def test_fetch_since_tolerates_missing_results_key():
    client = make_client(lambda r: httpx.Response(200, json={}), page_size=2)
    assert client.fetch_since("ods001", SINCE) == []


@pytest.mark.parametrize("status", [429, 500, 503])
def test_retryable_status_is_retried_with_backoff(status, no_sleep):
    responses = iter([httpx.Response(status), httpx.Response(200, json={"results": []})])
    client = make_client(lambda r: next(responses), max_retries=3)
    assert client.fetch_since("ods001", SINCE) == []
    assert no_sleep == [2]


def test_transport_error_is_retried(no_sleep):
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise httpx.ConnectError("boom", request=request)
        return httpx.Response(200, json={"results": [{"datetime": "t0"}]})

    client = make_client(handler, max_retries=3, page_size=10)
    assert client.fetch_since("ods001", SINCE) == [{"datetime": "t0"}]
    assert no_sleep == [2, 4]


def test_gives_up_after_max_retries(no_sleep):
    client = make_client(lambda r: httpx.Response(503), max_retries=3)
    with pytest.raises(httpx.HTTPStatusError):
        client.fetch_since("ods001", SINCE)
    assert no_sleep == [2, 4]


@pytest.mark.parametrize("status", [400, 404])
def test_client_errors_are_not_retried(status, no_sleep):
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status)

    client = make_client(handler, max_retries=3)
    with pytest.raises(httpx.HTTPStatusError):
        client.fetch_since("ods001", SINCE)
    assert calls == 1
    assert no_sleep == []
