import pytest
import requests

from ingestion import http_client


class FakeResp:
    def __init__(self, code: int, headers: dict | None = None):
        self.status_code = code
        self.headers = headers or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, events: list):
        self.events = list(events)
        self.calls = 0

    def request(self, method: str, url: str, **kwargs):
        self.calls += 1
        item = self.events.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def test_retries_transient_errors_then_succeeds(monkeypatch):
    sleeps = []
    monkeypatch.setattr(http_client.time, "sleep", lambda s: sleeps.append(s))
    fake = FakeSession([FakeResp(429), FakeResp(503), FakeResp(200)])

    resp = http_client.request_with_retry(fake, "GET", "https://example.test/api", max_retries=4)
    assert resp.status_code == 200
    assert fake.calls == 3
    assert len(sleeps) == 2


def test_honors_retry_after_header(monkeypatch):
    sleeps = []
    monkeypatch.setattr(http_client.time, "sleep", lambda s: sleeps.append(s))
    fake = FakeSession([FakeResp(429, headers={"Retry-After": "7"}), FakeResp(200)])

    resp = http_client.request_with_retry(fake, "GET", "https://example.test/api", max_retries=3)
    assert resp.status_code == 200
    assert sleeps == [7.0]


def test_retries_on_connection_error(monkeypatch):
    sleeps = []
    monkeypatch.setattr(http_client.time, "sleep", lambda s: sleeps.append(s))
    fake = FakeSession([requests.Timeout("timed out"), FakeResp(200)])

    resp = http_client.request_with_retry(fake, "GET", "https://example.test/api", max_retries=2)
    assert resp.status_code == 200
    assert fake.calls == 2
    assert len(sleeps) == 1


def test_fails_fast_on_400(monkeypatch):
    monkeypatch.setattr(http_client.time, "sleep", lambda s: None)
    fake = FakeSession([FakeResp(400)])

    with pytest.raises(RuntimeError):
        http_client.request_with_retry(fake, "GET", "https://example.test/api")
    assert fake.calls == 1


def test_does_not_sleep_after_final_failure(monkeypatch):
    sleeps = []
    monkeypatch.setattr(http_client.time, "sleep", lambda s: sleeps.append(s))
    fake = FakeSession([FakeResp(500), FakeResp(502), FakeResp(503)])

    with pytest.raises(RuntimeError):
        http_client.request_with_retry(fake, "GET", "https://example.test/api", max_retries=3)
    assert fake.calls == 3
    assert len(sleeps) == 2