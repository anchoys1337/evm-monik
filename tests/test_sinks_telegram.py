"""Telegram sink: прямой Bot API через aiohttp, 429 → retry_after, ошибки классифицируются."""

from __future__ import annotations

import aiohttp
import pytest

from monitor.alerts.format import ExplorerLinks
from monitor.alerts.sinks.base import SinkError, SinkRateLimited
from monitor.alerts.sinks.telegram import TelegramSink
from monitor.models import Alert
from monitor.settings import TelegramConfig

LINKS = ExplorerLinks(tx="https://etherscan.io/tx/{}", address="https://etherscan.io/address/{}")


def alert() -> Alert:
    return Alert(chain="eth", signal="test_alert", contract="0x" + "ab" * 20, bucket_start=0, metric="m", value=1,
                 tx_hashes=["0x" + "cd" * 32])


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


def make_sink(fake_http, session) -> TelegramSink:
    return TelegramSink(
        cfg=TelegramConfig(bot_token="123:abc", chat_id="-100777"),
        links_for=lambda chain: LINKS,
        session=session,
        api_base=fake_http.url("").rstrip("/"),
    )


async def test_sends_html_message_to_chat(fake_http, session):
    fake_http.queue(200, {"ok": True, "result": {"message_id": 1}})

    await make_sink(fake_http, session).send(alert())

    (req,) = fake_http.requests
    assert req["path"] == "/bot123:abc/sendMessage"
    assert req["json"]["chat_id"] == "-100777"
    assert req["json"]["parse_mode"] == "HTML"
    assert req["json"]["disable_web_page_preview"] is True
    assert "<b>[eth] test_alert</b>" in req["json"]["text"]


async def test_429_raises_rate_limited_with_retry_after_from_body(fake_http, session):
    fake_http.queue(429, {"ok": False, "error_code": 429, "description": "Too Many Requests: retry after 7",
                          "parameters": {"retry_after": 7}})

    with pytest.raises(SinkRateLimited) as info:
        await make_sink(fake_http, session).send(alert())

    assert info.value.retry_after == 7


async def test_400_is_permanent_error(fake_http, session):
    fake_http.queue(400, {"ok": False, "error_code": 400, "description": "Bad Request: chat not found"})

    with pytest.raises(SinkError) as info:
        await make_sink(fake_http, session).send(alert())

    assert info.value.permanent is True
    assert "chat not found" in str(info.value)


async def test_5xx_is_transient_error(fake_http, session):
    fake_http.queue(502, None)

    with pytest.raises(SinkError) as info:
        await make_sink(fake_http, session).send(alert())

    assert info.value.permanent is False


async def test_error_text_never_contains_bot_token(fake_http, session):
    fake_http.queue(404, {"ok": False, "error_code": 404, "description": "Not Found"})

    with pytest.raises(SinkError) as info:
        await make_sink(fake_http, session).send(alert())

    assert "123:abc" not in str(info.value)
