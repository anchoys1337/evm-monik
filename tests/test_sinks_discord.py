"""Discord sink: одна карточка на алерт, 429 с retry_after уважается, webhook URL не утекает в ошибки."""

from __future__ import annotations

import logging

import aiohttp
import pytest

from monitor.alerts.format import ExplorerLinks
from monitor.alerts.sinks.base import SinkError, SinkRateLimited
from monitor.alerts.sinks import discord
from monitor.alerts.sinks.discord import DiscordSink
from monitor.models import Alert, Card
from monitor.settings import DiscordConfig

LINKS = ExplorerLinks(tx="https://etherscan.io/tx/{}", address="https://etherscan.io/address/{}")
WEBHOOK_PATH = "/api/webhooks/123456/SeCrEtToKeN"


def alert(signal: str = "test_alert") -> Alert:
    return Alert(chain="eth", signal=signal, contract="0x" + "ab" * 20, bucket_start=0, metric="m", value=1,
                 tx_hashes=["0x" + "cd" * 32])


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


def make_sink(fake_http, session, colors: dict[str, int] | None = None, push_text_sec: float | None = None) -> DiscordSink:
    return DiscordSink(
        cfg=DiscordConfig(webhook_url=fake_http.url(WEBHOOK_PATH)),
        links_for=lambda chain: LINKS,
        session=session,
        colors={"test_alert": 0x95A5A6} if colors is None else colors,
        networks={"eth": "Ethereum"},
        push_text_sec=push_text_sec,
    )


async def test_posts_one_card_with_the_signal_color_and_network_name(fake_http, session):
    fake_http.queue(200, {"id": "1"})

    assert await make_sink(fake_http, session).send(alert()) is None

    (req,) = fake_http.requests
    assert (req["method"], req["path"]) == ("POST", WEBHOOK_PATH)
    assert req["query"] == {"wait": "true", "with_components": "true"}       # без них нет ни id сообщения, ни кнопок
    (embed,) = req["json"]["embeds"]
    assert req["json"]["content"].startswith("Проверка канала: ") and req["json"]["content"].endswith(" · Ethereum")
    assert embed["color"] == 0x95A5A6


def links_of(request: dict) -> str:
    """Где в сообщении ссылка на контракт: кнопкой или строкой текста."""
    rows = request["json"].get("components") or []
    in_buttons = any("Контракт" == b["label"] for row in rows for b in row["components"])
    in_text = "[Контракт](" in request["json"]["embeds"][0].get("description", "")
    return {(True, False): "кнопка", (False, True): "текст"}[in_buttons, in_text]


async def test_rejected_buttons_become_text_links_until_restart(fake_http, session):
    fake_http.queue(400, {"message": "Invalid Form Body", "code": 50035})
    sink = make_sink(fake_http, session)

    await sink.send(alert())
    await sink.send(alert())

    assert [links_of(r) for r in fake_http.requests] == ["кнопка", "текст", "текст"]


async def test_buttons_stay_when_the_message_is_bad_without_them_too(fake_http, session):
    for _ in range(2):
        fake_http.queue(400, {"message": "Invalid Form Body", "code": 50035})
    sink = make_sink(fake_http, session)

    with pytest.raises(SinkError):
        await sink.send(alert())
    await sink.send(alert())

    assert [links_of(r) for r in fake_http.requests] == ["кнопка", "текст", "кнопка"]


async def test_alert_with_a_card_is_sent_as_that_card(fake_http, session):
    message = alert()
    message.card = Card(kind="минт NFT", title="Hood Pepe Army — 828 из 1 000")

    await make_sink(fake_http, session).send(message)

    body = fake_http.requests[0]["json"]
    assert body["content"] == "Минт NFT: Hood Pepe Army — 828 из 1 000 · Ethereum"
    assert body["embeds"][0]["title"] == "Hood Pepe Army — 828 из 1 000"


async def test_unknown_signal_gets_default_color(fake_http, session):
    fake_http.queue(204, None)

    await make_sink(fake_http, session, colors={}).send(alert("whatever"))

    assert isinstance(fake_http.requests[0]["json"]["embeds"][0]["color"], int)


async def test_429_raises_rate_limited_with_retry_after_from_body(fake_http, session):
    fake_http.queue(429, {"message": "You are being rate limited.", "retry_after": 2.5, "global": False})

    with pytest.raises(SinkRateLimited) as info:
        await make_sink(fake_http, session).send(alert())

    assert info.value.retry_after == 2.5


async def test_4xx_is_permanent_and_5xx_transient(fake_http, session):
    sink = make_sink(fake_http, session)

    fake_http.queue(403, {"message": "Missing Permissions", "code": 50013})
    with pytest.raises(SinkError) as bad:
        await sink.send(alert())
    assert bad.value.permanent is True

    fake_http.queue(503, None)
    with pytest.raises(SinkError) as down:
        await sink.send(alert())
    assert down.value.permanent is False


async def test_error_text_never_contains_webhook_url(fake_http, session):
    fake_http.queue(404, {"message": "Unknown Webhook", "code": 10015})

    with pytest.raises(SinkError) as info:
        await make_sink(fake_http, session).send(alert())

    text = str(info.value)
    assert "SeCrEtToKeN" not in text and "123456" not in text and "webhooks" not in text
    assert "Unknown Webhook" in text


async def test_connection_error_is_transient_without_url(session):
    sink = DiscordSink(
        cfg=DiscordConfig(webhook_url="http://127.0.0.1:1/api/webhooks/1/TOKEN"),
        links_for=lambda chain: LINKS,
        session=session,
        colors={},
    )

    with pytest.raises(SinkError) as info:
        await sink.send(alert())

    assert info.value.permanent is False
    assert "TOKEN" not in str(info.value)


# --- текст нужен только пушу, потом он уходит из сообщения -----------------------------

def patches(fake_http) -> list[tuple[str, dict]]:
    return [(r["path"].removeprefix(WEBHOOK_PATH), r["json"]) for r in fake_http.requests if r["method"] == "PATCH"]


async def test_text_leaves_the_message_after_the_push_and_the_card_stays(fake_http, session):
    fake_http.queue(200, {"id": "7"})
    sink = make_sink(fake_http, session, push_text_sec=0.05)

    await sink.send(alert())
    at_once = len(fake_http.requests)
    await sink.close()                                           # остановка дожидается уборки

    assert at_once == 1 and fake_http.requests[0]["json"]["content"].startswith("Проверка канала: ")
    # Ни embeds, ни components: карточку за это время могли обновить, и старая её не затрёт.
    assert patches(fake_http) == [("/messages/7", {"content": ""})]


async def test_text_stays_when_the_setting_is_off(fake_http, session):
    fake_http.queue(200, {"id": "7"})
    sink = make_sink(fake_http, session, push_text_sec=None)

    await sink.send(alert())
    await sink.close()

    assert patches(fake_http) == []


async def test_cleaning_waits_out_the_rate_limit(fake_http, session, caplog):
    fake_http.queue(200, {"id": "7"})
    fake_http.queue(429, {"message": "You are being rate limited.", "retry_after": 0.01})
    sink = make_sink(fake_http, session, push_text_sec=0.01)

    await sink.send(alert())
    await sink.close()

    assert len(patches(fake_http)) == 2 and caplog.text == ""


@pytest.mark.parametrize(("status", "tries", "warned"), [(503, 3, True), (403, 1, True), (404, 1, False)])
async def test_failed_cleaning_costs_only_an_extra_line(fake_http, session, caplog, status, tries, warned):
    """404 — сообщение уже удалили из канала, убирать нечего."""
    fake_http.queue(200, {"id": "7"})
    for _ in range(5):
        fake_http.queue(status, {"message": "no"})
    sink = make_sink(fake_http, session, push_text_sec=0.01)

    with caplog.at_level(logging.WARNING, logger="monitor.alerts"):
        assert await sink.send(alert()) is None
        await sink.close()

    assert len(patches(fake_http)) == tries
    assert ("текст для пуша остался" in caplog.text) == warned


async def test_stop_does_not_wait_for_a_long_rate_limit(fake_http, session, monkeypatch):
    monkeypatch.setattr(discord, "CLEANING_GRACE_SEC", 0.05)
    fake_http.queue(200, {"id": "7"})
    fake_http.queue(429, {"message": "slow down", "retry_after": 3600})
    sink = make_sink(fake_http, session, push_text_sec=0.01)

    await sink.send(alert())
    await sink.close()

    assert len(patches(fake_http)) == 1
