"""Одна карточка на коллекцию: повтор правит прежнее сообщение, а не шлёт новое.

Новое сообщение — когда есть новость: минт почти разобрали, коллекция ожила после тишины. Обновление уведомления не
присылает, поэтому новость, спрятанная в правку, прошла бы незамеченной.
"""

from __future__ import annotations

import json
import logging

import aiohttp
import pytest
from pydantic import ValidationError

from monitor.alerts.factory import build_pipeline
from monitor.alerts.format import ExplorerLinks
from monitor.alerts.live import LiveCards
from monitor.alerts.sinks.base import EDITED, SinkError, SinkRateLimited
from monitor.alerts.sinks.discord import DiscordSink
from monitor.config_schema import SIGNALS, AlertsConfig
from monitor.models import Alert, Card
from monitor.settings import DiscordConfig
from monitor.store import Store
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига

LINKS = ExplorerLinks(tx="https://etherscan.io/tx/{}", address="https://etherscan.io/address/{}")
WEBHOOK = "/api/webhooks/1/TOKEN"
NFT = "0x" + "ab" * 20
OTHER = "0x" + "cd" * 20
T = 1_797_000_000
REVIVE = 6 * 3600


@pytest.fixture
async def store(tmp_path):
    s = await Store.open(f"sqlite:///{tmp_path / 'm.db'}")
    yield s
    await s.close()


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


def make_sink(fake_http, session, store, *, webhook: str = WEBHOOK, signals=("mint_erc721", "gas_spike"),
              push_text_sec: float | None = 60) -> DiscordSink:
    """push_text_sec — минута: уборка текста (tests/test_sinks_discord.py) в эти тесты не вмешивается."""
    live = LiveCards(store.live_cards, frozenset(signals), revive_after_sec=REVIVE)
    return DiscordSink(DiscordConfig(webhook_url=fake_http.url(webhook)), lambda chain: LINKS, session, colors={}, live=live,
                       push_text_sec=push_text_sec)


def alert(title: str = "HPA — 100 из 1 000", *, at: int = T, stage: int = 0, contract: str = NFT, chain: str = "eth",
          signal: str = "mint_erc721", subject: str | None = None) -> Alert:
    return Alert(chain=chain, signal=signal, contract=contract, bucket_start=at, created_at=at,
                 card=Card(kind="минт NFT", title=title, stage=stage, subject=subject))


def posted(fake_http, message_id: str) -> None:
    fake_http.queue(200, {"id": message_id})


def calls(fake_http) -> list[tuple[str, str]]:
    return [(r["method"], r["path"].removeprefix(WEBHOOK)) for r in fake_http.requests]


async def test_repeat_edits_the_first_message(fake_http, session, store):
    posted(fake_http, "111")
    sink = make_sink(fake_http, session, store)

    first = await sink.send(alert())
    second = await sink.send(alert("HPA — 200 из 1 000", at=T + 300))

    assert (first, second) == (None, EDITED)
    assert calls(fake_http) == [("POST", ""), ("PATCH", "/messages/111")]
    new, edit = fake_http.requests
    assert new["query"] == {"wait": "true", "with_components": "true"}
    assert edit["query"] == {"with_components": "true"}
    assert edit["json"]["embeds"][0]["title"] == "HPA — 200 из 1 000"
    assert new["json"]["content"] == "Минт NFT: HPA — 100 из 1 000 · eth"
    assert edit["json"]["content"] == ""                    # правка пуша не шлёт, и текст над карточкой не нужен
    assert edit["json"]["allowed_mentions"] == {"parse": []}
    assert "footer" not in new["json"]["embeds"][0]
    assert edit["json"]["embeds"][0]["footer"] == {"text": "Обновлено"}


async def test_text_that_is_never_cleaned_follows_the_card(fake_http, session, store):
    posted(fake_http, "111")
    sink = make_sink(fake_http, session, store, push_text_sec=None)

    await sink.send(alert())
    await sink.send(alert("HPA — 200 из 1 000", at=T + 300))

    assert fake_http.requests[1]["json"]["content"] == "Минт NFT: HPA — 200 из 1 000 · eth"


async def test_almost_out_is_news_and_later_updates_edit_the_new_message(fake_http, session, store):
    for message_id in ("111", "222"):
        posted(fake_http, message_id)
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    results = [await sink.send(alert(at=T + 300 * i, stage=stage)) for i, stage in enumerate((1, 1, 0, 1), start=1)]

    assert results == [None, EDITED, EDITED, EDITED]
    assert calls(fake_http) == [("POST", ""), ("POST", "")] + [("PATCH", "/messages/222")] * 3


@pytest.mark.parametrize(("silence", "method"), [(REVIVE, "PATCH"), (REVIVE + 1, "POST")])
async def test_mint_that_came_back_after_silence_is_a_new_message(fake_http, session, store, silence, method):
    posted(fake_http, "111")
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    await sink.send(alert(at=T + silence))

    assert calls(fake_http)[1][0] == method


async def test_silence_counts_from_the_last_update_not_from_the_post(fake_http, session, store):
    posted(fake_http, "111")
    sink = make_sink(fake_http, session, store)

    for i in range(4):
        await sink.send(alert(at=T + i * (REVIVE - 60)))

    assert [method for method, _ in calls(fake_http)] == ["POST", "PATCH", "PATCH", "PATCH"]


async def test_each_collection_chain_signal_and_subject_has_its_own_card(fake_http, session, store):
    for message_id in ("1", "2", "3", "4", "5"):
        posted(fake_http, message_id)
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    await sink.send(alert(contract=OTHER))
    await sink.send(alert(chain="robinhood"))
    await sink.send(alert(signal="gas_spike", contract="network", subject=NFT))
    await sink.send(alert(signal="gas_spike", contract="network", subject=OTHER))
    await sink.send(alert(signal="gas_spike", contract="network", subject=OTHER, at=T + 60))

    assert [method for method, _ in calls(fake_http)] == ["POST"] * 5 + ["PATCH"]
    assert calls(fake_http)[-1][1] == "/messages/5"


async def test_other_signals_always_post(fake_http, session, store):
    """У смарт-мани каждое сообщение — новый кошелёк, это новость сама по себе."""
    posted(fake_http, "1")
    posted(fake_http, "2")
    sink = make_sink(fake_http, session, store)

    for i in range(2):
        assert await sink.send(alert(signal="watchlist_cluster", at=T + i)) is None

    assert calls(fake_http) == [("POST", ""), ("POST", "")]


async def test_cards_survive_a_restart(fake_http, session, store):
    posted(fake_http, "111")

    await make_sink(fake_http, session, store).send(alert())
    await make_sink(fake_http, session, store).send(alert(at=T + 300))

    assert calls(fake_http)[1] == ("PATCH", "/messages/111")


async def test_deleted_message_is_posted_again(fake_http, session, store):
    """Сообщение удалили из канала или сменили вебхук: правка отвечает 404, алерт не теряется."""
    posted(fake_http, "111")
    fake_http.queue(404, {"message": "Unknown Message", "code": 10008})
    posted(fake_http, "222")
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    assert await sink.send(alert(at=T + 300)) is None
    assert await sink.send(alert(at=T + 600)) == EDITED

    assert calls(fake_http) == [("POST", ""), ("PATCH", "/messages/111"), ("POST", ""), ("PATCH", "/messages/222")]
    assert "footer" not in fake_http.requests[2]["json"]["embeds"][0]


@pytest.mark.parametrize("status", [429, 400])
async def test_edit_limit_of_old_messages_skips_one_update(fake_http, session, store, status):
    """30046: сообщение старше часа правили слишком часто. Ждать нельзя — встала бы вся очередь, а новое сообщение
    вернуло бы поток. Пропускается одно обновление, следующее пробует снова."""
    posted(fake_http, "111")
    fake_http.queue(status, {"message": "Maximum number of edits to messages older than 1 hour reached. Try again later",
                             "code": 30046, "retry_after": 900})
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    with pytest.raises(SinkError) as info:
        await sink.send(alert(at=T + 4000))
    after = await sink.send(alert(at=T + 4300))

    assert not isinstance(info.value, SinkRateLimited) and info.value.permanent
    assert after == EDITED
    assert [method for method, _ in calls(fake_http)] == ["POST", "PATCH", "PATCH"]


async def test_skipped_update_is_not_silence(fake_http, session, store):
    posted(fake_http, "111")
    fake_http.queue(429, {"code": 30046, "message": "later"})
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    with pytest.raises(SinkError):
        await sink.send(alert(at=T + REVIVE - 60))

    assert await sink.send(alert(at=T + REVIVE + 60)) == EDITED


async def test_plain_rate_limit_and_server_errors_are_retried_as_edits(fake_http, session, store):
    posted(fake_http, "111")
    fake_http.queue(429, {"message": "You are being rate limited.", "retry_after": 1.5})
    fake_http.queue(503, None)
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    with pytest.raises(SinkRateLimited) as limited:
        await sink.send(alert(at=T + 300))
    with pytest.raises(SinkError) as down:
        await sink.send(alert(at=T + 300))
    await sink.send(alert(at=T + 300))

    assert limited.value.retry_after == 1.5 and not down.value.permanent
    assert [method for method, _ in calls(fake_http)] == ["POST", "PATCH", "PATCH", "PATCH"]


async def test_failed_enrichment_does_not_spoil_a_good_card(fake_http, session, store):
    """Обогащение упало — у алерта нет карточки, только сырые поля. Хорошая карточка в канале остаётся как была."""
    for message_id in ("111", "222"):
        posted(fake_http, message_id)
    sink = make_sink(fake_http, session, store)
    bare = alert(at=T + 300)
    bare.card = None

    await sink.send(alert())
    assert await sink.send(bare) is None
    assert await sink.send(alert(at=T + 600)) == EDITED

    assert calls(fake_http) == [("POST", ""), ("POST", ""), ("PATCH", "/messages/222")]


async def test_answer_without_an_id_means_the_next_one_is_new(fake_http, session, store):
    fake_http.queue(204, None)
    posted(fake_http, "222")
    sink = make_sink(fake_http, session, store)

    await sink.send(alert())
    await sink.send(alert(at=T + 300))

    assert [method for method, _ in calls(fake_http)] == ["POST", "POST"]


async def test_thread_of_the_webhook_is_kept_in_edits(fake_http, session, store):
    posted(fake_http, "111")
    sink = make_sink(fake_http, session, store, webhook=WEBHOOK + "?thread_id=77")

    await sink.send(alert())
    await sink.send(alert(at=T + 300))

    assert [r["query"]["thread_id"] for r in fake_http.requests] == ["77", "77"]
    assert calls(fake_http)[1] == ("PATCH", "/messages/111")


async def test_broken_database_does_not_lose_the_alert(fake_http, session, store, caplog):
    class Broken:
        async def get(self, *args):
            raise RuntimeError("database is locked")

        save = get

    sink = make_sink(fake_http, session, store)
    sink.live = LiveCards(Broken(), frozenset({"mint_erc721"}), revive_after_sec=REVIVE)
    posted(fake_http, "111")

    with caplog.at_level(logging.WARNING, logger="monitor.alerts"):
        assert await sink.send(alert()) is None

    assert calls(fake_http) == [("POST", "")]
    assert "database is locked" in caplog.text


async def test_old_cards_are_removed(store):
    live = LiveCards(store.live_cards, frozenset({"mint_erc721"}), revive_after_sec=REVIVE)
    await live.posted("discord", alert(at=T), "111")
    await live.posted("discord", alert(at=T + 100, contract=OTHER), "222")

    assert await store.live_cards.delete_older_than(T + 100) == 1
    assert await live.current("discord", alert(at=T + 200)) is None
    assert (await live.current("discord", alert(at=T + 200, contract=OTHER))).message_id == "222"


# --- настройка и сборка ------------------------------------------------------------------------------

def test_config_updates_mint_and_gas_cards_and_waits_six_hours(cfg):
    live = cfg.root.alerts.live_cards

    assert (live.signals, live.revive_after_sec) == (["mint_erc721", "gas_spike"], REVIVE)


def test_push_text_stays_long_enough_for_the_phone(cfg):
    assert cfg.root.alerts.push_text_sec == 10
    assert AlertsConfig.model_validate({"push_text_sec": None}).push_text_sec is None
    with pytest.raises(ValidationError, match="push_text_sec"):
        AlertsConfig.model_validate({"push_text_sec": 0})


def test_without_the_setting_every_alert_is_a_new_message():
    assert AlertsConfig().live_cards.signals == []


@pytest.mark.parametrize("signal", ["mint_nft", "watchlist_cluster", "contract_activity"])
def test_only_mint_and_gas_cards_can_be_updated_in_place(signal):
    """Смарт-мани на месте обновлять нельзя: новый кошелёк пришёл бы без уведомления."""
    with pytest.raises(ValidationError, match=signal):
        AlertsConfig.model_validate({"live_cards": {"signals": [signal]}})


def test_every_signal_has_its_color(cfg):
    assert set(cfg.root.alerts.discord_colors) == SIGNALS | {"test_alert"}


async def test_pipeline_gives_the_store_and_network_names_to_discord(cfg, session, store):
    (worker,) = build_pipeline(cfg, session, live_cards=store.live_cards).workers
    (plain,) = build_pipeline(cfg, session).workers

    await worker.sink.live.posted("discord", alert(), "111")

    assert (await store.live_cards.get(("discord", "eth", "mint_erc721", NFT))).message_id == "111"
    assert plain.sink.live is None                          # test-alert: базы нет, сообщение всегда новое
    assert worker.sink.networks == {"eth": "Ethereum", "robinhood": "Robinhood", "arc": "Arc", "ink": "Ink"}
    assert worker.sink.push_text_sec == plain.sink.push_text_sec == 10


async def test_database_remembers_what_the_card_showed(store):
    """Сообщение в канале правится на месте: что стояло в каждой версии, знает только база."""
    sent = alert("HPA — 200 из 1 000", stage=1)
    sent.card.numbers = {"Минт": "FREE"}
    await store.alerts.record(sent)
    await store.alerts.record(Alert(chain="eth", signal="new_pool", contract=NFT, bucket_start=T, created_at=T))

    rows = await store.db.fetchall("SELECT payload FROM alerts ORDER BY signal")
    mint, pool = (json.loads(r["payload"])["card"] for r in rows)
    assert mint == {"kind": "минт NFT", "title": "HPA — 200 из 1 000", "lines": [], "numbers": {"Минт": "FREE"}, "stage": 1}
    assert pool is None
