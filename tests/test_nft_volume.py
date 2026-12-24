"""Фильтр NFT-коллекций без вторичного рынка.

Замер на боевой базе за 25 ч (robinhood, mint_erc721): 235 сообщений про 91 коллекцию, торговались на 0.1 ETH и больше
только 20. У GLRTCH Genesis (13.6 ETH через 7 ч) и BoyMeetsHood (12.4 ETH) в момент алерта объём был 0, платные минты
торговались все (9 из 9) — поэтому сначала платный минт проходил без объёма. 2026-09-15 это исключение
отменено: дошёл Frog Riders (eth) с объёмом 0 и ценой 0.00001 ETH за штуку. Само правило «платный проходит» осталось в коде под paid_mint_passes.

С 2026-12-24 — объём за сутки вместо объёма за всё время и ожидание для коллекций, которых OpenSea ещё
не знает: из 40 алертов недели 13 были мусором, 11 из них прошли на продажах прошлых лет, 2 — без данных OpenSea.
"""

from __future__ import annotations

import dataclasses
import logging
import re

import pydantic
import pytest

from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import AssetConfig, DetectorConfig, NftVolumeFilterConfig
from monitor.detectors.enrich import DECIMALS_SELECTOR
from monitor.detectors.token_mint import TokenMintDetector
from monitor.models import Alert, Event
from monitor.nft_volume import NftVolumeFilter
from monitor.opensea import CollectionInfo
from monitor.prices import DECIMALS, LATEST_ROUND_DATA
from monitor.rpc.stats import RpcStats
from monitor.runner import Runner
from tests.test_ingest import FakeChain, make_chain
from tests.test_market import (EMBERCAT, TOKEN, TRANSFER, ContractsPool, FakeDex, FakeOpenSea, activity_detector,
                               baselines, market_ctx, seed_activity, store)  # noqa: F401 — store: фикстура
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига из config.yaml

ZERO = "0x" + "00" * 32
ETH_USD = 2548.05                                          # Chainlink ETH/USD на eth, прочитано 2026-09-14
GLRTCH = "0xda719be13af43757cede32d82f021c13ce29d991"      # GLRTCH Genesis, Robinhood: платный минт
BYTEMINE = "0xfd4908b64b81f176e99a4f07d413a03d92b5b007"    # Bytemine, Robinhood: бесплатный минт

# Живые ответы OpenSea 2026-09-14. GLRTCH — объём в момент алерта (через 7 ч стал 13.6 ETH), Bytemine — через сутки
# после алерта: 0.4006 ETH в /stats при сумме 1265 событий sale 0.4098 ETH, то есть объём — это вторичка.
GLRTCH_AT_ALERT = CollectionInfo(slug="glrtch-genesis", name="GLRTCH Genesis", volume_24h=0.0, volume_total=0.0,
                                 volume_symbol="ETH", standard="erc721")
BYTEMINE_NOW = CollectionInfo(slug="bytemine", name="Bytemine", floor_price=0.00012, floor_symbol="ETH",
                              volume_24h=0.40057933042507804, volume_total=0.40057933042507815, volume_symbol="ETH",
                              standard="erc721")


class Price:
    """Источник цены ETH: считает, сколько раз его спросили."""

    def __init__(self, value: float | None = ETH_USD, error: Exception | None = None):
        self.value = value
        self.error = error
        self.asked = 0

    async def __call__(self) -> float | None:
        self.asked += 1
        if self.error:
            raise self.error
        return self.value


def collection(day: float | None, symbol: str | None = "ETH", total: float = 500.0) -> CollectionInfo:
    """day — объём за сутки. За всё время по умолчанию много: пройти на нём коллекция не должна."""
    return CollectionInfo(slug="bytemine", name="Bytemine", volume_24h=day, volume_total=total, volume_symbol=symbol,
                          standard="erc721")


def volume_filter(price: Price | None = None, **overrides) -> NftVolumeFilter:
    params = dict(min_eth=0.1, min_usd=200.0, signals=frozenset({"mint_erc721", "contract_activity"}),
                  paid_mint_passes=True, eth_usd=price)
    return NftVolumeFilter(**{**params, **overrides})


# --- порог ---------------------------------------------------------------------------------------------

async def test_collection_trading_at_the_threshold_passes_without_asking_the_price():
    price = Price()

    assert await volume_filter(price).reason("mint_erc721", collection(0.1)) is None
    assert price.asked == 0


async def test_collection_without_sales_is_dropped_without_asking_the_price():
    price = Price()

    reason = await volume_filter(price).reason("mint_erc721", collection(0.0))

    assert reason == "объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200"
    assert price.asked == 0


async def test_sales_of_past_years_do_not_count():
    """Hedgies by Quiller Labs, 2026-12-19: 5.78 ETH за всё время и ноль за сутки. Старую коллекцию добирали бесплатно,
    и по общему объёму она прошла."""
    reason = await volume_filter(Price()).reason("mint_erc721", collection(0.0, total=5.78))

    assert reason == "объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200"


async def test_small_volume_worth_200_dollars_passes():
    """«0.1 ETH или $200»: при ETH $2548 долларовый порог ниже — 0.0785 ETH, и 0.08 ETH его проходят."""
    price = Price()

    assert await volume_filter(price).reason("contract_activity", collection(0.08)) is None
    assert price.asked == 1


async def test_small_volume_below_both_thresholds_names_its_dollar_value():
    """Hashbits Monster в момент алерта: 0.0185 ETH."""
    reason = await volume_filter(Price()).reason("mint_erc721", collection(0.0185))

    assert reason == "объём OpenSea за сутки 0.0185 ETH (≈$47.1) — меньше 0.1 ETH и $200"


async def test_without_the_eth_price_only_the_eth_threshold_counts():
    reason = await volume_filter(Price(value=None)).reason("mint_erc721", collection(0.08))

    assert reason == "объём OpenSea за сутки 0.08 ETH — меньше 0.1 ETH (цены ETH нет, порог $200 не проверен)"


async def test_failing_price_source_does_not_break_the_check():
    failing = volume_filter(Price(error=RuntimeError("feed down")))

    assert "цены ETH нет" in await failing.reason("mint_erc721", collection(0.08))
    assert await failing.reason("mint_erc721", collection(0.2)) is None


async def test_missing_price_source_is_not_logged_as_a_failure(caplog):
    """Сеть без фида ETH/USD (запуск только robinhood) — штатная настройка, а не сбой на каждой проверке."""
    caplog.set_level(logging.WARNING, logger="monitor.nft_volume")

    assert "цены ETH нет" in await volume_filter(price=None).reason("mint_erc721", collection(0.08))
    assert caplog.records == []


async def test_without_dollar_threshold_the_price_is_never_asked():
    price = Price()

    reason = await volume_filter(price, min_usd=None).reason("mint_erc721", collection(0.08))

    assert reason == "объём OpenSea за сутки 0.08 ETH — меньше 0.1 ETH"
    assert price.asked == 0


async def test_unknown_volume_is_not_a_reason_to_drop():
    """/stats не ответил — у коллекции есть ссылка и имя, но объёма нет. Сбой OpenSea не должен съесть минты."""
    assert await volume_filter(Price()).reason("mint_erc721", collection(None)) is None


async def test_silent_opensea_does_not_drop_the_alert():
    assert await volume_filter(Price()).reason("mint_erc721", None) is None


async def test_collection_that_opensea_does_not_know_yet_waits():
    """Motes Genesis и MemePit, 2026-12-21. За три месяца таких алертов было 20, ни одна коллекция не набрала 0.3 ETH."""
    strict = volume_filter(Price(), paid_mint_passes=False)

    assert await strict.reason("mint_erc721", None, unknown=True) == "OpenSea ещё не знает эту коллекцию"
    assert await strict.reason("mint_erc20", None, unknown=True) is None                       # сигнал не фильтруется
    assert await volume_filter(Price()).reason("mint_erc721", None, paid_mint=True, unknown=True) is None


async def test_volume_in_another_coin_is_not_compared_with_eth():
    """На наших сетях OpenSea ведёт объём в ETH (92 коллекции из 92). Сеть с другой монетой сравнивать с ETH нельзя."""
    assert await volume_filter(Price()).reason("mint_erc721", collection(0.0, symbol="POL")) is None


async def test_volume_without_symbol_is_taken_as_eth():
    """Как в строке «Объём»: символа нет — ETH."""
    assert await volume_filter(Price()).reason("mint_erc721", collection(0.0, symbol=None)) is not None


async def test_paid_mint_passes_without_sales():
    assert await volume_filter(Price()).reason("mint_erc721", collection(0.0), paid_mint=True) is None


async def test_paid_mint_rule_can_be_turned_off():
    """Вариант «только объём»: paid_mint_passes: false."""
    strict = volume_filter(Price(), paid_mint_passes=False)

    assert await strict.reason("mint_erc721", collection(0.0), paid_mint=True) is not None


async def test_signal_outside_the_filter_is_not_checked():
    only_activity = volume_filter(Price(), signals=frozenset({"contract_activity"}))

    assert await only_activity.reason("mint_erc721", collection(0.0)) is None
    assert await only_activity.reason("contract_activity", collection(0.0)) is not None


# --- mint_erc721 -------------------------------------------------------------------------------------------

PAID_WEI = 8_800_000_000_000_000      # 0.0088 ETH — цена минта HoodMiners Robinhood (живой замер 2026-09-15)


class MintPool(ContractsPool):
    """Транзакция минта с хэшем на «1» стоит PAID_WEI, на «0» — бесплатна."""

    async def call(self, method, params):
        if method == "eth_getTransactionByHash":
            self.calls.append((method, params))
            value = PAID_WEI if params[0].endswith("1") else 0
            return {"hash": params[0], "from": "0x" + "aa" * 20, "value": hex(value)}
        return await super().call(method, params)


async def seed_mints(store, contract: str, paid: int, total: int = 10) -> None:
    """total транзакций минта по одной NFT; у MintPool транзакция с хэшем на «1» стоит PAID_WEI, на «0» — бесплатна."""
    await store.events.insert([
        Event("eth", 1, 1000, f"0x{i:063x}{1 if i < paid else 0}", 0, contract, TRANSFER, ZERO, "0x" + f"{i + 1:064x}",
              "0x" + f"{i + 1:064x}", "0x", None, 0)
        for i in range(total)
    ])


def mint_alert(contract: str) -> Alert:
    return Alert(chain="eth", signal="mint_erc721", contract=contract, bucket_start=900, metric="unique_minters",
                 value=38)


def filtered_ctx(store, pool, opensea, volume: NftVolumeFilter | None = None):
    return dataclasses.replace(market_ctx(store, pool=pool, opensea=opensea, dex=FakeDex()),
                               nft_volume=volume or volume_filter(Price()))


async def test_free_mint_of_collection_without_sales_is_dropped_before_progress_and_name(store):
    """Засечка прогресса — только у ушедшего сообщения, и RPC на имя и счёт за отвергнутым алертом не тратится."""
    await seed_mints(store, GLRTCH, paid=0)
    pool = MintPool(nft=(GLRTCH,))
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10), baselines(store), bucket_seconds=300)

    with pytest.raises(SuppressAlert) as info:
        await det.enrich(mint_alert(GLRTCH), filtered_ctx(store, pool, FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT})))

    assert str(info.value) == "минт FREE; объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200"
    assert await store.mint_progress.get("eth", GLRTCH) is None
    assert {params[0]["data"][:10] for method, params in pool.calls if method == "eth_call"} == {DECIMALS_SELECTOR}


async def test_paid_mint_passes_while_the_collection_has_no_sales(store):
    await seed_mints(store, GLRTCH, paid=10)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = mint_alert(GLRTCH)

    await det.enrich(alert, filtered_ctx(store, MintPool(nft=(GLRTCH,)), FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT})))

    assert alert.details["Минт"] == "0.0088 ETH"
    assert alert.details["Объём"] == "24ч 0 ETH · всего 0 ETH"


async def test_paid_mint_without_sales_is_dropped_when_paid_mints_do_not_pass(store):
    """Frog Riders 2026-09-15: платный минт, объём 0 — не должен приходить."""
    await seed_mints(store, GLRTCH, paid=10)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    strict = volume_filter(Price(), paid_mint_passes=False)

    with pytest.raises(SuppressAlert) as info:
        await det.enrich(mint_alert(GLRTCH), filtered_ctx(store, MintPool(nft=(GLRTCH,)),
                                                          FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT}), strict))

    assert str(info.value) == "минт 0.0088 ETH; объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200"


async def test_mixed_mint_needs_sales_like_a_free_one(store):
    """Пропуск смешанных добавил бы 6 мусорных коллекций за 25 ч и не спас бы ни одной торгующейся."""
    await seed_mints(store, GLRTCH, paid=4)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)

    with pytest.raises(SuppressAlert, match="^" + re.escape("минт 0.0088 ETH, FREE у 6 из 10; объём OpenSea за сутки 0 ETH")):
        await det.enrich(mint_alert(GLRTCH), filtered_ctx(store, MintPool(nft=(GLRTCH,)),
                                                          FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT})))


async def test_free_mint_of_trading_collection_passes(store):
    await seed_mints(store, BYTEMINE, paid=0)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = mint_alert(BYTEMINE)

    await det.enrich(alert, filtered_ctx(store, MintPool(nft=(BYTEMINE,)), FakeOpenSea({BYTEMINE: BYTEMINE_NOW})))

    assert list(alert.details) == ["Floor", "Минт", "Объём"]
    assert alert.details["Объём"] == "24ч 0.401 ETH · всего 0.401 ETH"


async def test_free_mint_passes_when_opensea_is_down(store):
    await seed_mints(store, GLRTCH, paid=0)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = mint_alert(GLRTCH)

    await det.enrich(alert, filtered_ctx(store, MintPool(nft=(GLRTCH,)),
                                         FakeOpenSea(error=RuntimeError("opensea down"))))

    assert alert.details == {"Минт": "FREE"}


async def test_mint_of_collection_unknown_to_opensea_waits(store):
    await seed_mints(store, GLRTCH, paid=0)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)

    with pytest.raises(SuppressAlert) as info:
        await det.enrich(mint_alert(GLRTCH), filtered_ctx(store, MintPool(nft=(GLRTCH,)), FakeOpenSea()))

    assert str(info.value) == "минт FREE; OpenSea ещё не знает эту коллекцию"


async def test_mint_without_payment_check_is_judged_by_volume(store):
    await seed_mints(store, GLRTCH, paid=10)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=0, progress=False), baselines(store), bucket_seconds=300)

    with pytest.raises(SuppressAlert, match="^оплата минта не проверена; объём OpenSea за сутки 0 ETH"):
        await det.enrich(mint_alert(GLRTCH), filtered_ctx(store, MintPool(nft=(GLRTCH,)),
                                                          FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT})))


async def test_mint_is_not_filtered_when_its_signal_is_off_in_the_filter(store):
    await seed_mints(store, GLRTCH, paid=0)
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    only_activity = volume_filter(Price(), signals=frozenset({"contract_activity"}))
    alert = mint_alert(GLRTCH)

    await det.enrich(alert, filtered_ctx(store, MintPool(nft=(GLRTCH,)), FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT}),
                                         only_activity))

    assert alert.details["Минт"] == "FREE"


# --- contract_activity -------------------------------------------------------------------------------------

def activity_alert(contract: str) -> Alert:
    return Alert(chain="eth", signal="contract_activity", contract=contract, bucket_start=900, metric="unique_tx",
                 value=43)


async def test_activity_on_collection_without_sales_is_dropped_before_sender_lookups(store):
    await seed_activity(store, GLRTCH)
    pool = ContractsPool(nft=(GLRTCH,))

    with pytest.raises(SuppressAlert) as info:
        await activity_detector(store).enrich(activity_alert(GLRTCH),
                                              filtered_ctx(store, pool, FakeOpenSea({GLRTCH: GLRTCH_AT_ALERT})))

    assert str(info.value) == "NFT-коллекция без вторички: объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200"
    assert [method for method, _ in pool.calls if method == "eth_getTransactionByHash"] == []


async def test_activity_on_trading_collection_passes(store):
    await seed_activity(store, BYTEMINE)
    alert = activity_alert(BYTEMINE)

    await activity_detector(store).enrich(alert, filtered_ctx(store, ContractsPool(nft=(BYTEMINE,)),
                                                              FakeOpenSea({BYTEMINE: BYTEMINE_NOW})))

    assert list(alert.details)[:2] == ["Floor", "Объём"]
    assert "Отправители (выборка)" in alert.details


async def test_activity_on_token_is_not_judged_by_collection_volume(store):
    await seed_activity(store, TOKEN)
    alert = activity_alert(TOKEN)
    ctx = dataclasses.replace(market_ctx(store, opensea=FakeOpenSea(), dex=FakeDex({TOKEN: EMBERCAT})),
                              nft_volume=volume_filter(Price()))

    await activity_detector(store).enrich(alert, ctx)

    assert alert.details["Рынок"] == "капитализация $472K · объём 24ч $23.3K"


# --- настройка и подключение -------------------------------------------------------------------------------

def test_config_yaml_filters_collections_without_sales(cfg):
    section = cfg.root.nft_volume_filter

    assert section.enabled is True
    assert (section.min_volume_eth, section.min_volume_usd, section.paid_mint_passes) == (0.1, 200, False)
    # watchlist_cluster — Смарт-мани только по коллекциям со вторичкой.
    assert sorted(section.signals) == ["contract_activity", "mint_erc721", "watchlist_cluster"]


def test_filter_is_offered_only_for_signals_that_have_it():
    with pytest.raises(pydantic.ValidationError, match="gas_spike"):
        NftVolumeFilterConfig(signals=["mint_erc721", "gas_spike"])


def test_config_without_the_section_keeps_old_behaviour():
    """Старые конфиги и тесты без секции nft_volume_filter алерты по коллекциям не глушат."""
    assert NftVolumeFilterConfig().enabled is False


class FeedPool:
    """Агрегатор Chainlink ETH/USD: latestRoundData() и decimals(), как у фида WETH в config.yaml."""

    def __init__(self, answer: int = 254_805_000_000, decimals: int = 8):
        self.answer = answer
        self.decimals = decimals
        self.calls: list[str] = []

    async def call(self, method, params):
        assert method == "eth_call"
        data = params[0]["data"]
        self.calls.append(data)
        if data == LATEST_ROUND_DATA:
            return "0x" + "".join(f"{word:064x}" for word in (7, self.answer, 0, 0, 7))
        if data == DECIMALS:
            return "0x" + f"{self.decimals:064x}"
        raise AssertionError(data)


WETH = "0x" + "c0" * 20


def two_chains(cfg, *, eth_feed: bool = True):
    """eth с WETH и фидом ETH/USD в assets (как в config.yaml) и robinhood без фида."""
    eth, robinhood = make_chain("eth"), make_chain("robinhood")
    assets = [AssetConfig(symbol="WETH", address=WETH, decimals=18, feed="0x" + "fe" * 20)] if eth_feed else []
    eth = type(eth)(slug="eth", cfg=eth.cfg.model_copy(update={"weth": WETH, "assets": assets}),
                    rpc_http=eth.rpc_http, rpc_ws=[], ingest=eth.ingest)
    cfg.chains[:] = [eth, robinhood]
    return cfg


def contexts(cfg, pools) -> dict:
    runner = Runner(cfg, store=None, pools=pools, pipeline=None, stats=RpcStats())
    return {engine.chain: engine._ctx for engine in runner.build_engines(session=None)}


async def test_every_chain_gets_the_filter_and_the_eth_price_from_the_eth_feed(cfg):
    """Объём OpenSea в ETH на любой сети, а фид ETH/USD прописан только у eth: robinhood спрашивает цену у него."""
    section = cfg.root.nft_volume_filter
    section.min_volume_eth, section.min_volume_usd, section.paid_mint_passes = 0.25, 500, False
    section.signals = ["contract_activity"]
    feed = FeedPool()
    ctxs = contexts(two_chains(cfg), {"eth": feed, "robinhood": FakeChain(head=1, head_ts=1)})

    robinhood = ctxs["robinhood"].nft_volume
    assert (robinhood.min_eth, robinhood.min_usd, robinhood.paid_mint_passes) == (0.25, 500, False)
    assert robinhood.signals == {"contract_activity"}
    assert ctxs["eth"].nft_volume.min_eth == 0.25
    assert await robinhood.eth_usd() == pytest.approx(ETH_USD)
    assert LATEST_ROUND_DATA in feed.calls


def test_without_an_eth_feed_the_filter_keeps_only_the_eth_threshold(cfg):
    ctxs = contexts(two_chains(cfg, eth_feed=False), {"eth": FeedPool(), "robinhood": FakeChain(head=1, head_ts=1)})

    assert ctxs["robinhood"].nft_volume.eth_usd is None


def test_filter_turned_off_in_config_is_absent(cfg):
    cfg.root.nft_volume_filter.enabled = False

    ctxs = contexts(two_chains(cfg), {"eth": FeedPool(), "robinhood": FakeChain(head=1, head_ts=1)})

    assert ctxs["eth"].nft_volume is None and ctxs["robinhood"].nft_volume is None


def test_filter_without_opensea_warns_that_it_does_nothing(cfg, caplog):
    """Без OPENSEA_API_KEY объёма коллекций нет, и фильтр пропускает всё — об этом нужно сказать при старте."""
    caplog.set_level(logging.WARNING, logger="monitor.runner")

    contexts(two_chains(cfg), {"eth": FeedPool(), "robinhood": FakeChain(head=1, head_ts=1)})

    assert any("nft_volume_filter" in r.getMessage() and "OPENSEA_API_KEY" in r.getMessage() for r in caplog.records)
