"""SSRF 防护与重定向拦截单测（全程离线）。"""

import socket

import pytest

from funread.base import config
from funread.legado.engine.errors import FetchError
from funread.legado.engine.fetch import Request
from funread.legado.net import RequestsFetcher, validate_public_url


class _Resp:
    def __init__(self, body=b"ok", *, status=200, url="", headers=None):
        self.content = body
        self.status_code = status
        self.url = url
        self.headers = headers or {}
        self.closed = False

    def iter_content(self, size):
        yield self.content

    def close(self):
        self.closed = True


class _Session:
    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def request(self, method, url, **kwargs):
        self.calls.append({"method": method, "url": url, **kwargs})
        return self.responses[min(len(self.calls) - 1, len(self.responses) - 1)]

    def close(self):
        pass


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://127.0.0.1/admin",
        "http://localhost:18811/api/v1/sources",
        "http://foo.localhost/a",
        "http://10.0.0.1/secret",
        "http://172.16.0.5/internal",
        "http://192.168.1.10:8811/",
        "http://169.254.169.254/latest/meta-data/",
        "http://[::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://2130706433/",  # 十进制 127.0.0.1
        "http://metadata.google.internal/computeMetadata/v1/",
        "file:///etc/passwd",
        "gopher://127.0.0.1:6379/_INFO",
    ],
)
def test_validate_public_url_rejects_private_and_non_http(bad_url):
    with pytest.raises(FetchError):
        validate_public_url(bad_url, allow_private=False, resolve_dns=False)


def test_validate_public_url_blocks_dns_resolving_to_private(monkeypatch):
    def fake_getaddrinfo(host, port, type=0):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.168.1.5", port))]

    monkeypatch.setattr(socket, "getaddrinfo", fake_getaddrinfo)
    with pytest.raises(FetchError, match="私网"):
        validate_public_url("https://rebind.example.com/feed.xml", allow_private=False)


def test_validate_public_url_allows_public_ip():
    assert validate_public_url("https://93.184.216.34/feed.xml", allow_private=False) == (
        "https://93.184.216.34/feed.xml"
    )


def test_validate_public_url_honours_config_override(monkeypatch):
    config.set_overrides(allow_private_urls=True)
    try:
        assert validate_public_url("http://192.168.1.10/feed.xml") == "http://192.168.1.10/feed.xml"
    finally:
        config.set_overrides(allow_private_urls=False)


def test_fetcher_blocks_redirect_into_private_network():
    session = _Session(
        _Resp(status=302, headers={"Location": "http://169.254.169.254/latest/meta-data/"}),
        _Resp(b"secret", status=200),
    )
    fetcher = RequestsFetcher(session=session)
    with pytest.raises(FetchError, match="私网"):
        fetcher.fetch(Request(url="https://public.example.com/start"))
    #  第二跳根本没发出去
    assert len(session.calls) == 1


def test_fetcher_follows_safe_public_redirect():
    session = _Session(
        _Resp(status=302, headers={"Location": "/final"}),
        _Resp(b"hello", status=200, url="https://public.example.com/final"),
    )
    fetcher = RequestsFetcher(session=session)
    page = fetcher.fetch(Request(url="https://public.example.com/start"))
    assert page.text == "hello"
    assert page.url == "https://public.example.com/final"
    assert len(session.calls) == 2


def test_fetcher_strips_credentials_on_cross_host_redirect():
    session = _Session(
        _Resp(status=302, headers={"Location": "https://cdn.other.example.com/file"}),
        _Resp(b"ok", status=200, url="https://cdn.other.example.com/file"),
    )
    fetcher = RequestsFetcher(session=session)
    page = fetcher.fetch(
        Request(
            url="https://origin.example.com/start",
            headers={"Authorization": "Bearer secret", "Cookie": "sid=1", "X-Custom": "keep"},
        )
    )
    assert page.text == "ok"
    assert len(session.calls) == 2
    first_headers = {k.lower(): v for k, v in session.calls[0]["headers"].items()}
    second_headers = {k.lower(): v for k, v in session.calls[1]["headers"].items()}
    assert first_headers["authorization"] == "Bearer secret"
    assert first_headers["cookie"] == "sid=1"
    assert "authorization" not in second_headers
    assert "cookie" not in second_headers
    assert second_headers["x-custom"] == "keep"
