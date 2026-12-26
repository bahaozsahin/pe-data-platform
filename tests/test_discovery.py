"""A Form D catalogue is shared, but archive lookups fail independently."""
from unittest.mock import Mock

import httpx
import pytest

from pe_platform import ingest, sources, storage
from pe_platform.assets import common

PAGE = "".join(f'<a href="/2025q{q}_d.zip"></a>' for q in range(1, 4))


@pytest.fixture
def requests(monkeypatch):
    calls = []
    replies = {}

    def send(self, request):
        key = request.url.path
        calls.append(key)
        if request.method == "GET":
            return httpx.Response(200, text=PAGE)
        reply = replies[key].pop(0) if key in replies else {"etag": "A"}
        if isinstance(reply, Exception):
            raise reply
        if isinstance(reply, int):
            return httpx.Response(reply)
        return httpx.Response(200, headers=reply)

    monkeypatch.setenv("SEC_USER_AGENT", "test test@example.com")
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", send)
    monkeypatch.setattr(sources._form_d_head.retry, "sleep", lambda _: None)
    monkeypatch.setattr(sources, "SEC_DELAY_SECONDS", 0)
    return calls, replies


@pytest.mark.parametrize(("replies", "failure"), [
    ([404], "HTTP 404"),
    ([503] * 4, "HTTP 503"),
    ([{}], "Invalid revision marker"),
    ([httpx.ReadTimeout("timeout")] * 4, "ReadTimeout"),
    ([429, httpx.ConnectError("offline"), {"etag": "B"}], None),
])
def test_only_failed_lookup_retries(requests, replies, failure):
    calls, responses = requests
    responses["/2025q2_d.zip"] = replies.copy()
    result = sources.discover_form_d(2025)
    assert calls == (["/dera/data/form-d", "/2025q1_d.zip"]
                     + ["/2025q2_d.zip"] * len(replies) + ["/2025q3_d.zip"])
    if failure:
        assert result.failures == (sources.DiscoveryFailure("2025q2_d.zip", "2025-Q2", failure),)
        assert [f.period for f in result.files] == ["2025-Q1", "2025-Q3"]
    else:
        assert result.failures == ()
        assert [f.marker for f in result.files] == ["A", "B", "A"]


def test_all_lookups_fail_then_recover(requests):
    _, responses = requests
    responses.update({f"/2025q{q}_d.zip": [404] for q in range(1, 4)})
    failed = sources.discover_form_d(2025)
    assert not failed.files and len(failed.failures) == 3
    responses.clear()
    recovered = sources.discover_form_d(2025)
    assert len(recovered.files) == 3 and not recovered.failures


def test_lookup_failures_do_not_reduce_download_count(requests, monkeypatch):
    _, responses = requests
    responses["/2025q2_d.zip"] = [404]
    result = sources.discover_form_d(2025)
    monkeypatch.setattr(storage, "known_versions", lambda source: {})
    download = Mock(side_effect=[None, OSError()])
    monkeypatch.setattr(ingest, "download", download)
    raw = common.download_new(Mock(), "form_d", result.files, {}, result.failures)
    assert raw.metadata == {
        "discovered": 3, "available": 2, "discovery_failed": 1, "already_archived": 0,
        "downloaded": 1, "download_failed": 1,
        "failed": {"2025q2_d.zip (2025-Q2 discovery)": "HTTP 404", "2025q3_d.zip (A)": "OSError"},
    }
