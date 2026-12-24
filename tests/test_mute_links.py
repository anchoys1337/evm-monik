"""Ссылка «Заглушить»: последняя в строке ссылок, только у адресных контрактов. Канал, отвергший сообщение со ссылкой,
получает его без неё — и дальше ссылка в этот канал не ставится, но только если без неё сообщение прошло."""

from __future__ import annotations

import aiohttp
import pytest

from monitor.alerts.format import MUTE_LABEL, ExplorerLinks, format_discord, format_telegram, mute_url
from monitor.alerts.sinks.base import SinkError, SinkRateLimited
from monitor.alerts.sinks.discord import DiscordSink
from monitor.alerts.sinks.telegram import TelegramSink
from monitor.models import Alert
from monitor.settings import DiscordConfig, TelegramConfig
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига

LINKS = ExplorerLinks(tx="https://etherscan.io/tx/{}", address="https://etherscan.io/address/{}")
BASE = "http://127.0.0.1:8766"
C1 = "0x" + "ab" * 20
ALERT_ID = "c" * 32


def nft_alert(**kwargs) -> Alert:
    return Alert(chain="eth", signal="mint_erc721", contract=C1, bucket_start=0, metric="unique_minters", value=40,
                 links={"OpenSea": "https://opensea.io/collection/x"}, id=ALERT_ID, **kwargs)


def test_mute_url_opens_the_contract_card():
    assert mute_url(BASE, nft_alert()) == f"{BASE}/#/c/eth/{C1}?alert={ALERT_ID}"
    assert mute_url(BASE + "/", nft_alert()) == f"{BASE}/#/c/eth/{C1}?alert={ALERT_ID}"


def test_no_mute_url_without_base_or_for_network_signals():
    assert mute_url(None, nft_alert()) is None
    assert mute_url(BASE, Alert(chain="eth", signal="gas_spike", contract="network", bucket_start=0)) is None


def test_telegram_puts_the_mute_link_last():
    link = mute_url(BASE, nft_alert())

    text = format_telegram(nft_alert(), LINKS, mute_link=link)

    line = next(row for row in text.splitlines() if row.startswith("Ссылки: "))
    assert line == f'Ссылки: <a href="https://opensea.io/collection/x">OpenSea</a> · <a href="{link}">{MUTE_LABEL}</a>'


def test_telegram_mute_link_alone_when_there_are_no_market_links():
    alert = nft_alert()
    alert.links = {}

    text = format_telegram(alert, LINKS, mute_link=mute_url(BASE, alert))

    assert text.count("Ссылки: ") == 1 and f">{MUTE_LABEL}</a>" in text


def test_telegram_without_link_is_unchanged():
    assert MUTE_LABEL not in format_telegram(nft_alert(), LINKS)


def test_telegram_escapes_the_link():
    text = format_telegram(nft_alert(), LINKS, mute_link='http://127.0.0.1:8766/#/c?a=1&b="2"')

    assert 'href="http://127.0.0.1:8766/#/c?a=1&amp;b=&quot;2&quot;"' in text


def button_labels(message: dict) -> list[str]:
    return [b["label"] for row in message.get("components", []) for b in row["components"]]


def test_discord_puts_the_mute_button_last():
    link = mute_url(BASE, nft_alert())

    message = format_discord(nft_alert(), LINKS, color=1, mute_link=link)

    assert button_labels(message) == ["OpenSea", "Контракт", MUTE_LABEL]
    assert message["components"][0]["components"][-1]["url"] == link


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


def telegram(fake_http, session, mute_base: str | None = BASE) -> TelegramSink:
    return TelegramSink(cfg=TelegramConfig(bot_token="123:abc", chat_id="-100"), links_for=lambda chain: LINKS,
                        session=session, api_base=fake_http.url("").rstrip("/"), mute_base=mute_base)


def discord(fake_http, session, mute_base: str | None = BASE) -> DiscordSink:
    return DiscordSink(DiscordConfig(webhook_url=fake_http.url("/webhook")), lambda chain: LINKS, session, colors={},
                       mute_base=mute_base)


def texts(fake_http) -> list[str]:
    return [r["json"]["text"] for r in fake_http.requests]


async def test_telegram_rejecting_the_link_gets_the_message_without_it_and_links_stop(fake_http, session):
    fake_http.queue(400, {"ok": False, "error_code": 400, "description": "Bad Request: wrong HTTP URL"})
    fake_http.queue(200, {"ok": True})
    fake_http.queue(200, {"ok": True})
    sink = telegram(fake_http, session)

    await sink.send(nft_alert())
    await sink.send(nft_alert())

    assert [MUTE_LABEL in t for t in texts(fake_http)] == [True, False, False]


async def test_link_stays_on_when_the_message_fails_without_it_too(fake_http, session):
    fake_http.queue(400, {"ok": False, "error_code": 400, "description": "Bad Request: chat not found"})
    fake_http.queue(400, {"ok": False, "error_code": 400, "description": "Bad Request: chat not found"})
    fake_http.queue(200, {"ok": True})
    sink = telegram(fake_http, session)

    with pytest.raises(SinkError, match="chat not found"):
        await sink.send(nft_alert())
    await sink.send(nft_alert())

    assert [MUTE_LABEL in t for t in texts(fake_http)] == [True, False, True]


async def test_rate_limit_and_server_errors_are_not_blamed_on_the_link(fake_http, session):
    fake_http.queue(429, {"ok": False, "error_code": 429, "parameters": {"retry_after": 1}})
    fake_http.queue(502, None)
    sink = telegram(fake_http, session)

    with pytest.raises(SinkRateLimited):
        await sink.send(nft_alert())
    with pytest.raises(SinkError):
        await sink.send(nft_alert())

    assert [MUTE_LABEL in t for t in texts(fake_http)] == [True, True]


async def test_discord_rejecting_the_link_gets_the_card_without_it(fake_http, session):
    """Отказ со ссылкой «Заглушить» — подозрение на неё, а не на кнопки: остальные кнопки остаются."""
    fake_http.queue(400, {"message": "Invalid Form Body", "code": 50035})
    fake_http.queue(204, None)
    sink = discord(fake_http, session)

    await sink.send(nft_alert())
    await sink.send(nft_alert())

    assert [button_labels(r["json"]) for r in fake_http.requests] == [
        ["OpenSea", "Контракт", MUTE_LABEL], ["OpenSea", "Контракт"], ["OpenSea", "Контракт"]]


async def test_no_base_means_no_link(fake_http, session):
    fake_http.queue(200, {"ok": True})

    await telegram(fake_http, session, mute_base=None).send(nft_alert())

    assert MUTE_LABEL not in texts(fake_http)[0]


async def test_factory_passes_the_base_to_sinks(cfg):
    from monitor.alerts.factory import build_pipeline

    async with aiohttp.ClientSession() as s:
        pipeline = build_pipeline(cfg, s, mute_base=BASE)

    assert [(w.sink.mute.base, w.sink.mute.enabled) for w in pipeline.workers] == [(BASE, True)]
