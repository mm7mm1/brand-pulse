import json
import threading
from datetime import date
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from pulse.wiki import RateLimiter, SourceError, WikiClient, find_redirects


class FakeResponse:
    def __init__(self, status, payload=None, headers=None):
        self.status_code, self._payload = status, payload or {}
        self.headers, self.text = headers or {}, "body"

    def json(self):
        return self._payload


class ScriptedSession:
    def __init__(self, *responses):
        self.responses, self.headers, self.urls = list(responses), {}, []

    def get(self, url, timeout):
        self.urls.append(url)
        return self.responses.pop(0)


def client(session, sleeps):
    return WikiClient(session=session, sleep=sleeps.append, backoff_seconds=1)


def test_retries_429_honouring_retry_after():
    ok = FakeResponse(200, {"items": [{"timestamp": "2026110100", "views": 5}]})
    sleeps = []
    session = ScriptedSession(FakeResponse(429, headers={"Retry-After": "19"}), ok)
    items = client(session, sleeps).daily_views(
        "en.wikipedia", "Nike,_Inc.", date(2026, 11, 1), date(2026, 11, 1)
    )
    assert items[0]["views"] == 5
    assert sleeps == [19.0]
    assert "Nike%2C_Inc." in session.urls[0]


def test_404_is_not_retried():
    sleeps = []
    with pytest.raises(SourceError) as err:
        client(ScriptedSession(FakeResponse(404)), sleeps).daily_views(
            "en.wikipedia", "Nope", date(2026, 11, 1), date(2026, 11, 2)
        )
    assert err.value.status == 404 and sleeps == []


def test_gives_up_after_max_attempts_with_backoff():
    sleeps = []
    session = ScriptedSession(*[FakeResponse(503)] * 4)
    with pytest.raises(SourceError) as err:
        client(session, sleeps).daily_views(
            "en.wikipedia", "X", date(2026, 11, 1), date(2026, 11, 2)
        )
    assert err.value.status == 503
    assert sleeps == [1, 2, 4]


def test_rate_limiter_spaces_calls_across_threads():
    now, slept = [0.0], []

    def sleep(seconds):
        slept.append(seconds)

    limiter = RateLimiter(per_minute=6, clock=lambda: now[0], sleep=sleep)
    for _ in range(3):
        limiter.wait()
    assert slept == [10.0, 20.0]


def test_find_redirects_maps_registry_titles_back_from_normalized_form():
    payload = {
        "query": {
            "normalized": [{"from": "Claude_(language_model)", "to": "Claude (language model)"}],
            "redirects": [
                {"from": "Claude (language model)", "to": "Claude (AI)"},
                {"from": "ASICS", "to": "Asics"},
            ],
        }
    }

    class Session:
        def get(self, url, params, headers, timeout):
            assert params["titles"] == "Claude_(language_model)|ASICS|Adidas"
            resp = FakeResponse(200, payload)
            resp.raise_for_status = lambda: None
            return resp

    found = find_redirects(["Claude_(language_model)", "ASICS", "Adidas"], session=Session())
    assert found == {"Claude_(language_model)": "Claude_(AI)", "ASICS": "Asics"}


def test_retry_after_accepts_http_date_and_caps_long_waits():
    from datetime import UTC, datetime

    from pulse.wiki import MAX_RETRY_AFTER, parse_retry_after

    now = datetime(2026, 11, 10, 6, 0, 0, tzinfo=UTC)
    assert parse_retry_after("Tue, 10 Nov 2026 06:00:30 GMT", now=now) == 30.0
    assert parse_retry_after("86400") == MAX_RETRY_AFTER
    assert parse_retry_after("-5") == 0.0
    assert parse_retry_after("soon") is None  # falls back to exponential backoff
    assert parse_retry_after(None) is None


def test_unparseable_retry_after_backs_off_instead_of_failing():
    ok = FakeResponse(200, {"items": []})
    sleeps = []
    session = ScriptedSession(FakeResponse(429, headers={"Retry-After": "soon"}), ok)
    client(session, sleeps).daily_views("en.wikipedia", "X", date(2026, 11, 1), date(2026, 11, 1))
    assert sleeps == [1]


@pytest.fixture
def cut_off_server(monkeypatch):
    """A real server that closes the connection in the middle of its first `cuts` answers.
    With a length announced requests sees a broken transfer, without one invalid JSON."""
    body = json.dumps({"items": [{"timestamp": "2026110100", "views": 5}]}).encode()

    class Handler(BaseHTTPRequestHandler):
        cuts, requests, announce_length = 0, 0, True

        def do_GET(self):
            Handler.requests += 1
            cut = Handler.requests <= Handler.cuts
            self.send_response(200)
            if Handler.announce_length:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body[:20] if cut else body)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr("pulse.wiki.API", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    yield Handler
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("announce_length", [True, False])
def test_a_response_cut_off_mid_body_is_retried(cut_off_server, announce_length):
    cut_off_server.cuts, cut_off_server.announce_length = 1, announce_length
    sleeps = []
    items = WikiClient(sleep=sleeps.append, backoff_seconds=1).daily_views(
        "en.wikipedia", "X", date(2026, 11, 1), date(2026, 11, 1)
    )
    assert items == [{"timestamp": "2026110100", "views": 5}] and sleeps == [1]


def test_a_response_that_stays_cut_off_fails_the_brand_not_the_run(cut_off_server):
    cut_off_server.cuts = 99
    with pytest.raises(SourceError) as err:  # what ingest skips a brand on
        WikiClient(sleep=lambda s: None).daily_views(
            "en.wikipedia", "X", date(2026, 11, 1), date(2026, 11, 1)
        )
    assert err.value.status == "network" and cut_off_server.requests == 4
