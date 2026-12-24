"""Пропущенные минты: толпа минтила, алерт не ушёл, а торги пошли.

Bugz (58.6 ETH за декабрь) разошлась за полчаса: в момент всплеска объёма не было, алерт отвергли и больше не
перепроверяли. First Class Frenchies (10.3 ETH) минтили по 10 кошельков за пять минут, и всплеска не было вовсе.
"""

from __future__ import annotations

import dataclasses

import pytest

from monitor.config_schema import DetectorConfig
from monitor.detectors.missed_mints import MissedMintsDetector
from monitor.detectors.token_mint import TokenMintDetector
from monitor.models import Alert, Bucket, Event
from monitor.opensea import CollectionInfo
from tests.test_enrich import chain_runtime
from tests.test_market import TRANSFER, ContractsPool, FakeDex, FakeOpenSea, baselines, market_ctx, store  # noqa: F401 — store: фикстура
from tests.test_nft_volume import Price, volume_filter

NOW = 1_798_000_000
START = NOW // 300 * 300
A, B, C = ("0x" + pair * 20 for pair in ("a1", "b2", "c3"))
ZERO = "0x" + "00" * 32


def info(slug: str, day: float | None, **fields) -> CollectionInfo:
    return CollectionInfo(**{"slug": slug, "name": slug.title(), "volume_24h": day, "volume_total": day,
                             "volume_symbol": "ETH", "standard": "erc721", **fields})


class TopOpenSea(FakeOpenSea):
    def __init__(self, top: list[tuple[str, list[str]]], infos: dict[str, CollectionInfo]):
        super().__init__(infos)
        self._top = top
        self.polls = 0

    async def top(self, chain: str):
        self.polls += 1
        return self._top


def detector(store, opensea, clock=lambda: float(NOW), **params) -> MissedMintsDetector:
    mint = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    return MissedMintsDetector(DetectorConfig(**params), chain_runtime(), store, opensea, mint, clock=clock)


async def minted(store, contract: str, *minters: int, ago_sec: int = 3600, signal: str = "mint_erc721") -> None:
    """Бакеты подряд, первый начался ago_sec назад: сколько разных кошельков минтило в каждом."""
    await store.buckets.upsert([Bucket("eth", contract, signal, START - ago_sec + 300 * i, n, events_count=n, closed=True)
                                for i, n in enumerate(minters)])


async def test_mint_that_sold_out_before_trading_started_is_reported(store):
    await minted(store, A, 40, 312, 8, ago_sec=7200)

    (alert,) = await detector(store, TopOpenSea([("bugz", [A])], {A: info("bugz", 0.31)})).on_tick(1)

    assert alert.key == ("eth", A, "mint_erc721")           # тот же ключ: одна карточка, общие глушение и повторы
    assert (alert.value, alert.bucket_start) == (360, START - 7200 + 600)
    assert alert.bucket_seconds == NOW - (START - 7200)     # «за два часа» — от первого минта до сейчас


@pytest.mark.parametrize(("minters", "ago_sec", "day", "why"), [
    ((19,), 3600, 5.0, "минтеров меньше двадцати"),
    ((6, 6, 6, 6), 3600, 56.8, "WIRED: старая коллекция, минт капает по несколько штук"),
    ((300,), 49 * 3600, 5.0, "минт был раньше, чем двое суток назад"),
    ((300,), 3600, 0.29, "торгуется слабо"),
    ((300,), 3600, None, "OpenSea не дала объёма"),
])
async def test_what_is_not_a_missed_mint(store, minters, ago_sec, day, why):
    await minted(store, A, *minters, ago_sec=ago_sec)

    assert await detector(store, TopOpenSea([("x", [A])], {A: info("x", day)})).on_tick(1) == [], why


async def test_slow_crowd_is_a_mint_too(store):
    await minted(store, A, 7, 7, 6)

    assert len(await detector(store, TopOpenSea([("frenchies", [A])], {A: info("frenchies", 0.3)})).on_tick(1)) == 1


async def test_reported_collection_is_not_repeated(store):
    """У коллекции бывает два контракта: сообщили об одном — о второй раз не пишем."""
    await minted(store, A, 300)
    opensea = TopOpenSea([("bugz", [A, B])], {A: info("bugz", 5.0)})
    await store.alerts.record(Alert(chain="robinhood", signal="mint_erc721", contract=A, bucket_start=0))
    assert len(await detector(store, opensea).on_tick(1)) == 1              # сообщали в другой сети

    await store.alerts.record(Alert(chain="eth", signal="mint_erc721", contract=B, bucket_start=0))
    assert await detector(store, opensea).on_tick(1) == []


async def test_the_minted_contract_of_a_collection_is_taken(store):
    await minted(store, A, 25)
    await minted(store, B, 300)

    (alert,) = await detector(store, TopOpenSea([("two", [A, B])], {A: info("two", 5.0), B: info("two", 5.0)})).on_tick(1)

    assert alert.contract == B


async def test_contract_shared_by_collections_is_not_blamed_for_their_volume(store):
    """OpenSea по адресу отдаёт одну коллекцию: у другой, что живёт на том же контракте, свой объём."""
    await minted(store, A, 300)

    assert await detector(store, TopOpenSea([("shared", [A])], {A: info("other", 5.0)})).on_tick(1) == []


async def test_check_stops_at_the_first_collection_below_the_threshold(store):
    """Топ отсортирован по тому же объёму: дальше только меньше, а каждая проверка — до трёх запросов."""
    for contract in (A, B, C):
        await minted(store, contract, 300)
    opensea = TopOpenSea([("a", [A]), ("b", [B]), ("c", [C])], {A: info("a", 5.0), B: info("b", 0.1), C: info("c", 0.05)})

    alerts = await detector(store, opensea).on_tick(1)

    assert [alert.contract for alert in alerts] == [A]
    assert opensea.asked == [A, B]


async def test_top_is_asked_every_ten_minutes_not_every_tick(store):
    now = [float(NOW)]
    opensea = TopOpenSea([], {})
    d = detector(store, opensea, clock=lambda: now[0])

    for passed in (0, 60, 539, 1):
        now[0] += passed
        await d.on_tick(1)

    assert opensea.polls == 2                               # сразу после старта и через 600 с


async def test_card_says_it_is_already_trading(store):
    """До 300 кошельков: счёт сложен из пятиминуток, и кто минтил в двух, посчитан дважды."""
    await store.events.insert([Event("eth", 1, START - 3600, f"0x{i:064x}", 0, A, TRANSFER, ZERO, "0x" + f"{i + 1:064x}",
                                     "0x" + f"{i + 1:064x}", "0x", None, 0) for i in range(5)])
    await minted(store, A, 300)
    opensea = TopOpenSea([("bugz", [A])], {A: info("bugz", 0.5, name="Bugz", floor_price=0.02, floor_symbol="ETH")})
    d = detector(store, opensea)
    (alert,) = await d.on_tick(1)

    await d.enrich(alert, dataclasses.replace(market_ctx(store, pool=ContractsPool(nft=(A,)), opensea=opensea, dex=FakeDex()),
                                              nft_volume=volume_filter(Price())))

    assert alert.card.kind == "минт NFT, уже торгуется"
    assert alert.card.text()[-1] == "до 300 кошельков за 1 ч 1 мин"
    assert alert.card.numbers["Floor"] == "0.02 ETH" and alert.tx_hashes
