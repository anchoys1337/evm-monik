"""S13 identical_deposits: 20+ депозитов одинаковой суммы на один контракт от 10+ отправителей за 15 минут."""

from __future__ import annotations

import pytest

from monitor.config_schema import AssetConfig, DetectorConfig
from monitor.prices import PriceOracle
from monitor.detectors.identical_deposits import IdenticalDepositsDetector
from monitor.dexscreener import TokenMarket
from monitor.models import Event
from monitor.store import Store
from monitor.topics import topic0
from monitor.x_search import address_search

from tests.test_enrich import FakePool, RevertingPool, ctx
from tests.test_new_pool import chain_runtime

TRANSFER = topic0("Transfer")
TOKEN = "0x" + "5f" * 20
SINK = "0x" + "81" * 20
TEN_USDC = "0x" + f"{10_000_000:064x}"          # 10.000000 у токена с шестью знаками
NOW = 1_800_000_000
WINDOW = 900


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def sender(i: int) -> str:
    return "0x" + f"{i:040x}"


def transfer(i: int, *, amount: str = TEN_USDC, to: str = SINK, token: str = TOKEN, ts: int = NOW - 60,
             frm: int | None = None) -> Event:
    return Event("robinhood", ts // 2, ts, f"0x{i:064x}", i % 4, token, TRANSFER, pad(sender(frm if frm is not None else i)),
                 pad(to), None, amount, None, 0)


def native(i: int, *, amount: str = "0xde0b6b3a7640000", to: str = SINK, ts: int = NOW - 60,
           frm: int | None = None) -> Event:
    return Event("robinhood", ts // 2, ts, f"0x{i:064x}", -1, to, "0xb6f6d21b", None, None, None, amount,
                 sender(frm if frm is not None else i), 1)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def seed(store: Store, events: list[Event], last_ts: int = NOW) -> None:
    await store.events.insert(events)
    await store.chain_state.set("robinhood", last_processed_block=last_ts // 2, last_processed_ts=last_ts,
                                head_block=last_ts // 2, head_ts=last_ts)


def oracle(*, known: bool = True) -> PriceOracle:
    """TOKEN — стейбл с шестью знаками: цена берётся 1:1 без RPC."""
    assets = [AssetConfig(symbol="USDG", address=TOKEN, decimals=6, stable=True)] if known else []
    return PriceOracle(assets, pool=None)


def detector(store: Store, *, prices: PriceOracle | None = None, ingest: frozenset[str] = frozenset({"block", "logs"}),
             **params) -> IdenticalDepositsDetector:
    chain = chain_runtime()
    chain = type(chain)(slug="robinhood", cfg=chain.cfg, rpc_http=["x"], rpc_ws=[], ingest=ingest)
    return IdenticalDepositsDetector(DetectorConfig(**params), chain, store, prices=prices or oracle())


async def test_twenty_identical_token_deposits_alert(store):
    await seed(store, [transfer(i) for i in range(20)])

    (a,) = await detector(store).on_tick(head_block=NOW // 2)

    assert a.signal == "identical_deposits" and a.contract == SINK
    assert a.value == 20 and a.metric == "deposits"
    assert a.details["Токен"].startswith(TOKEN[:6])
    assert a.details["Отправителей"] == "20"


async def test_below_the_deposit_threshold_is_silent(store):
    await seed(store, [transfer(i) for i in range(19)])

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_one_wallet_repeating_itself_is_not_coordination(store):
    """Тридцать одинаковых переводов с одного адреса — это бот, а не толпа."""
    await seed(store, [transfer(i, frm=0) for i in range(30)])

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_different_amounts_are_different_groups(store):
    amounts = [TEN_USDC if i % 2 else "0x" + f"{20_000_000:064x}" for i in range(30)]
    await seed(store, [transfer(i, amount=a) for i, a in enumerate(amounts)])

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_deposits_outside_the_window_do_not_count(store):
    old = [transfer(i, ts=NOW - WINDOW - 60) for i in range(15)]
    fresh = [transfer(100 + i) for i in range(15)]
    await seed(store, old + fresh)

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_native_deposits_are_grouped_by_value(store):
    await seed(store, [native(i) for i in range(20)])

    (a,) = await detector(store).on_tick(head_block=NOW // 2)

    assert a.contract == SINK and a.value == 20
    assert a.details["Токен"] == "нативный"


async def test_logs_only_chain_does_not_search_native_deposits(store):
    """Нативный депозит — это транзакция block path. На logs-сети их в базе нет, и запрос был пустым проходом по
    всем событиям окна: на Robinhood при окне в час ~0.9 с каждую минуту, пока ingest ждёт базу."""
    await seed(store, [native(i) for i in range(20)])
    spy = SpyEvents(store.events)
    store.events = spy

    assert await detector(store, ingest=frozenset({"logs"})).on_tick(head_block=NOW // 2) == []
    assert spy.native == [False]


class SpyEvents:
    """Настоящее хранилище событий, но запоминает, просили ли нативные депозиты."""

    def __init__(self, events):
        self._events = events
        self.native: list[bool] = []

    async def deposits_by_recipient(self, *args, **kwargs):
        self.native.append(kwargs.get("native", True))
        return await self._events.deposits_by_recipient(*args, **kwargs)


async def test_zero_amounts_are_ignored(store):
    """Обычные вызовы контракта идут с value = 0: без этого фильтра они слиплись бы в одну огромную группу."""
    await seed(store, [native(i, amount="0x0") for i in range(50)])

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_erc721_transfers_are_ignored(store):
    """У ERC-721 tokenId лежит в топике, а data пустая: считать нечего."""
    events = [transfer(i, amount="0x") for i in range(30)]
    await seed(store, events)

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_thresholds_are_configurable(store):
    await seed(store, [transfer(i) for i in range(12)])

    alerts = await detector(store, min_deposits=10, min_senders=5).on_tick(head_block=NOW // 2)

    assert len(alerts) == 1


async def test_enrich_renders_the_amount_with_symbol_and_decimals(store):
    await seed(store, [transfer(i) for i in range(20)])
    det = detector(store)
    (a,) = await det.on_tick(head_block=NOW // 2)

    await det.enrich(a, ctx(store, FakePool(name="USD Coin", symbol="USDC")))

    assert a.details["Сумма"] == "10 USDC"
    assert len(a.tx_hashes) == 3


async def test_two_sinks_give_two_alerts(store):
    other = "0x" + "82" * 20
    await seed(store, [transfer(i) for i in range(20)] + [transfer(100 + i, to=other) for i in range(20)])

    alerts = await detector(store).on_tick(head_block=NOW // 2)

    assert {a.contract for a in alerts} == {SINK, other}


# --- минимум по сумме ----------------------------------------------------------------------------

async def test_dust_below_the_minimum_is_dropped(store):
    """Реальный случай: 120 переводов по одной единице USDG — это миллионные доли цента, а не депозиты."""
    await seed(store, [transfer(i, amount="0x" + f"{1:064x}") for i in range(60)])

    assert await detector(store, min_amount_usd=0.9).on_tick(head_block=NOW // 2) == []


async def test_amount_at_the_minimum_passes(store):
    await seed(store, [transfer(i, amount="0x" + f"{900_000:064x}") for i in range(60)])   # ровно $0.9

    alerts = await detector(store, min_amount_usd=0.9).on_tick(head_block=NOW // 2)

    assert len(alerts) == 1
    assert alerts[0].details["Сумма"] == "900000"          # до обогащения — сырое значение


async def test_unpriced_token_still_alerts_but_is_marked(store):
    """Токена нет в assets: молча терять событие нельзя, поэтому алерт идёт с пометкой."""
    await seed(store, [transfer(i, amount="0x" + f"{1:064x}") for i in range(60)])

    alerts = await detector(store, min_amount_usd=0.9, prices=oracle(known=False)).on_tick(head_block=NOW // 2)

    assert len(alerts) == 1
    assert alerts[0].details["Сумма в USD"] == "не оценена"


async def test_native_deposits_are_marked_as_unpriced(store):
    """Цены ETH нет — в assets сети нет WETH с фидом: алерт идёт с пометкой, как незнакомый токен."""
    await seed(store, [native(i) for i in range(60)])

    (a,) = await detector(store, min_amount_usd=0.9).on_tick(head_block=NOW // 2)

    assert a.details["Сумма в USD"] == "не оценена"


async def test_priced_amount_is_shown_in_usd(store):
    await seed(store, [transfer(i) for i in range(60)])                                    # 10 USDG

    (a,) = await detector(store, min_amount_usd=0.9).on_tick(head_block=NOW // 2)

    assert a.details["Сумма в USD"] == "$10.00"


async def test_amount_falls_back_to_the_asset_when_the_token_has_no_metadata(store):
    """Нативный USDC на Arc логирует переводы контракт `0xffff…fe`: у него нет symbol() и decimals() (проверено на
    сети 2026-09-18), а сумма — с 18 знаками. Без запасного варианта из assets в сообщение уходило сырое целое."""
    native = "0x" + "ff" * 19 + "fe"
    prices = PriceOracle([AssetConfig(symbol="USDC", address=native, decimals=18, stable=True)], pool=None)
    await seed(store, [transfer(i, token=native, amount="0x" + f"{2 * 10 ** 18:064x}") for i in range(20)])
    d = detector(store, prices=prices)
    (a,) = await d.on_tick(head_block=NOW // 2)

    await d.enrich(a, ctx(store, RevertingPool()))

    assert a.details["Сумма"] == "2 USDC"
    assert a.details["Токен"] == f"{native} (USDC)"
    assert a.details["Сумма в USD"] == "$2.00"


# --- только ETH и стейблкоины ------------------------------------------------
#
# Алерт — только на депозиты в ETH и стейблкоинах. Класс токена определяется адресом
# из конфига сети, а не символом: в боевой базе за неделю были «ꓴS឴឴DT» и «U឵S឵DG» — подделки под стейблы с
# одинаковыми суммами, ровно то, что фильтр по названию пропустил бы.

from pathlib import Path

import yaml

from monitor.config_schema import ChainConfig, RootConfig
from monitor.settings import ChainRuntime

WETH = "0x" + "e0" * 20
WRAPPER = "0x" + "e1" * 20          # обёртка ETH 1:1 из eth_wrappers: Blur Pool на eth, WETH на Robinhood
USDC = "0x" + "5c" * 20
WBTC = "0x" + "b7" * 20             # актив с фидом, но не ETH и не стейбл
MEME = "0x" + "4d" * 20
FEED = "0x" + "fd" * 20
ROOT = Path(__file__).resolve().parent.parent


def sink(n: int) -> str:
    return "0x" + f"{0x900 + n:040x}"


def allowlist_chain(native_symbol: str = "ETH", ingest: frozenset[str] = frozenset({"block", "logs"})) -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Test", block_time_sec=12, poll_interval_sec=12,
                      default_ingest=["block", "logs"], explorer={"tx": "https://e/tx/{}", "address": "https://e/a/{}"},
                      weth=WETH, eth_wrappers=[WRAPPER], native_symbol=native_symbol,
                      assets=[AssetConfig(symbol="USDC", address=USDC, decimals=6, stable=True),
                              AssetConfig(symbol="WBTC", address=WBTC, decimals=8, feed=FEED)])
    return ChainRuntime(slug="robinhood", cfg=cfg, rpc_http=["x"], rpc_ws=[], ingest=ingest)


def eth_and_stables(store: Store, chain: ChainRuntime | None = None, **params) -> IdenticalDepositsDetector:
    chain = chain or allowlist_chain()
    return IdenticalDepositsDetector(DetectorConfig(**{"tokens": ["eth", "stable"], **params}), chain, store,
                                     prices=PriceOracle(chain.cfg.assets, pool=None))


def group(token: str, to: str, first: int, n: int = 20, amount: str = TEN_USDC) -> list[Event]:
    """n депозитов одной суммы от разных адресов. first разводит хэши групп: ключ события — (tx, log_index)."""
    return [transfer(first + i, token=token, to=to, amount=amount) for i in range(n)]


async def test_only_eth_and_stablecoin_deposits_alert(store):
    await seed(store, group(MEME, sink(1), 0) + group(USDC, sink(2), 100) + group(WETH, sink(3), 200)
               + group(WRAPPER, sink(4), 300) + group(WBTC, sink(5), 400))

    alerts = await eth_and_stables(store).on_tick(head_block=NOW // 2)

    assert sorted(a.contract for a in alerts) == [sink(2), sink(3), sink(4)]      # USDC, WETH, обёртка ETH


async def test_stablecoin_group_is_not_crowded_out_by_memecoins(store):
    """Фильтр стоит в запросе к базе, а не после него: иначе пять групп мемкоинов заняли бы все max_groups."""
    memes = [e for k in range(6) for e in group("0x" + f"{0x4d00 + k:040x}", sink(10 + k), 1000 * (k + 1), n=30)]
    await seed(store, memes + group(USDC, sink(2), 100))

    (a,) = await eth_and_stables(store, max_groups=5).on_tick(head_block=NOW // 2)

    assert a.contract == sink(2)


async def test_native_eth_deposits_pass(store):
    await seed(store, [native(i) for i in range(20)])

    (a,) = await eth_and_stables(store).on_tick(head_block=NOW // 2)

    assert a.details["Токен"] == "нативный"


async def test_native_coin_that_is_neither_eth_nor_stable_is_dropped(store):
    await seed(store, [native(i) for i in range(20)])

    assert await eth_and_stables(store, allowlist_chain(native_symbol="POL")).on_tick(head_block=NOW // 2) == []


async def test_native_stablecoin_passes(store):
    """Arc: нативная монета — USDC, она же стейбл в assets."""
    await seed(store, [native(i) for i in range(20)])

    (a,) = await eth_and_stables(store, allowlist_chain(native_symbol="USDC")).on_tick(head_block=NOW // 2)

    assert a.details["Токен"] == "нативный"


async def test_only_stablecoins_when_asked(store):
    await seed(store, group(USDC, sink(2), 100) + group(WETH, sink(3), 200) + [native(500 + i) for i in range(20)])
    chain = allowlist_chain()
    d = IdenticalDepositsDetector(DetectorConfig(tokens=["stable"]), chain, store,
                                  prices=PriceOracle(chain.cfg.assets, pool=None))

    (a,) = await d.on_tick(head_block=NOW // 2)

    assert a.contract == sink(2)


async def test_unknown_token_class_fails_at_start(store):
    with pytest.raises(ValueError, match="memes"):
        eth_and_stables(store, tokens=["eth", "memes"])


async def test_without_the_setting_every_token_passes(store):
    """Старое поведение, если tokens в конфиге нет: новые сети и тесты не обязаны его знать."""
    await seed(store, group(MEME, sink(1), 0))

    (a,) = await detector(store).on_tick(head_block=NOW // 2)

    assert a.contract == sink(1)


def test_real_config_lets_through_only_eth_and_stablecoins():
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))

    def built(slug: str) -> IdenticalDepositsDetector:
        cfg = root.chains[slug]
        chain = ChainRuntime(slug=slug, cfg=cfg, rpc_http=["x"], rpc_ws=[], ingest=frozenset(cfg.default_ingest))
        return IdenticalDepositsDetector(root.detectors["identical_deposits"], chain, None)

    eth = built("eth")
    assert {"0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2",       # WETH
            "0x0000000000a39bb272e79075ade125fd351887ac",       # Blur Pool
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",       # USDC
            "0xdac17f958d2ee523a2206206994597c13d831ec7",       # USDT
            "0x6b175474e89094c44da98b954eedeac495271d0f",       # DAI
            "0x4c9edd5852cd905f086c759e8383e09bff1e68b3",       # USDe
            "0x6c3ea9036406852006290770bedfcaba0e23a0e8"} <= eth.allowed_tokens     # PYUSD
    assert "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599" not in eth.allowed_tokens     # WBTC: фид есть, но не ETH
    assert eth.native_allowed

    robinhood = built("robinhood")
    assert robinhood.allowed_tokens == {"0x5fc5360d0400a0fd4f2af552add042d716f1d168",  # USDG
                                        "0x0bd7d308f8e1639fab988df18a8011f41eacad73"}  # WETH сети (eth_wrappers)

    arc = built("arc")
    assert arc.allowed_tokens == {"0xfffffffffffffffffffffffffffffffffffffffe", "0x3600000000000000000000000000000000000000"}


# --- цена нативного ETH ------------------------------------------------------
#
# Нативные депозиты не оценивались, и порог min_amount_usd на них не действовал: за 14 дней боевой базы прошли пять
# групп дешевле $0.9, вплоть до 361 перевода по 0.000002 ETH. Нативный ETH стоит ровно столько же, сколько WETH
# сети, поэтому цена берётся из фида WETH в assets — тот же запрос, что у депозитов в самом WETH.

from dataclasses import replace

from tests.test_prices import FakePool as FeedPool

ETH_FEED = "0x" + "fe" * 20
ETH_PRICE = 1432_51000000           # $1432.51 у фида с восемью знаками: цена 2026-12-07


def eth_priced(store: Store, chain: ChainRuntime | None = None, **params) -> IdenticalDepositsDetector:
    chain = chain or allowlist_chain()
    assets = [*chain.cfg.assets, AssetConfig(symbol="WETH", address=WETH, decimals=18, feed=ETH_FEED)]
    return IdenticalDepositsDetector(DetectorConfig(**params), chain, store,
                                     prices=PriceOracle(assets, FeedPool(answer=ETH_PRICE)))


async def test_native_eth_is_priced_by_the_weth_feed(store):
    await seed(store, [native(i) for i in range(20)])                     # по 1 ETH

    (a,) = await eth_priced(store).on_tick(head_block=NOW // 2)

    assert a.details["Сумма в USD"] == "$1,432.51"


async def test_native_dust_below_the_minimum_is_dropped(store):
    """0.000002 ETH при ETH по $1432.51 — это $0.003."""
    await seed(store, [native(i, amount=hex(2 * 10**12)) for i in range(20)])

    assert await eth_priced(store, min_amount_usd=0.9).on_tick(head_block=NOW // 2) == []


async def test_native_coin_other_than_eth_is_not_priced_as_weth(store):
    """Цена WETH годится нативной монете, только если это ETH: POL по цене эфира завысил бы сумму в тысячи раз."""
    await seed(store, [native(i) for i in range(20)])

    (a,) = await eth_priced(store, allowlist_chain(native_symbol="POL")).on_tick(head_block=NOW // 2)

    assert a.details["Сумма в USD"] == "не оценена"


# --- горячие кошельки бирж и сервисов ----------------------------------------
#
# За 14 дней 184 из 196 алертов eth дали девять получателей с nonce от 59 тыс. до 10.5 млн: туда биржи и сервисы
# сметают депозитные адреса, и «одинаковая сумма» — это мода огромного разнородного притока (37 тыс. разных сумм за
# 2 ч) или возврат остатка после газа. У остальных получателей nonce 18–2 719 или это контракты.

from monitor.alerts.pipeline import SuppressAlert
from monitor.rpc.errors import RpcUnavailable

HOT_NONCE = 430_581                 # 0x3007…79e7: 33 алерта из 38 за двое суток
QUIET_NONCE = 18                    # 0xa240…8d59: 391 перевод по 5.0015 USDT


class NoncePool(FakePool):
    """Пул обогащения с eth_getTransactionCount; nonce=None — RPC недоступен."""

    def __init__(self, nonce: int | None):
        super().__init__(name="USD Coin", symbol="USDC")
        self.nonce = nonce

    async def call(self, method: str, params: list) -> object:
        if method != "eth_getTransactionCount":
            return await super().call(method, params)
        self.calls.append((method, params))
        if self.nonce is None:
            raise RpcUnavailable("[eth] eth_getTransactionCount: нет доступных endpoint'ов")
        return hex(self.nonce)

    def nonce_calls(self) -> int:
        return sum(1 for method, _ in self.calls if method == "eth_getTransactionCount")


async def deposits_detector(store: Store, **params) -> IdenticalDepositsDetector:
    await seed(store, [transfer(i) for i in range(20)])
    return detector(store, **params)


async def enriched(det: IdenticalDepositsDetector, store: Store, pool: NoncePool):
    """Свежий алерт с тика, прошедший обогащение: обогащение переписывает детали, второй раз его не пройти."""
    (a,) = await det.on_tick(head_block=NOW // 2)
    await det.enrich(a, ctx(store, pool))
    return a


async def test_hot_wallet_recipient_is_suppressed(store):
    det = await deposits_detector(store, max_recipient_nonce=10_000)

    with pytest.raises(SuppressAlert, match="горячий кошелёк.*430 581"):
        await enriched(det, store, NoncePool(HOT_NONCE))


async def test_recipient_below_the_threshold_alerts(store):
    det = await deposits_detector(store, max_recipient_nonce=10_000)

    a = await enriched(det, store, NoncePool(QUIET_NONCE))

    assert a.details["Сумма"] == "10 USDC"


async def test_hot_wallet_verdict_is_remembered(store):
    """Nonce только растёт, поэтому «горячий» — навсегда. Такие кошельки висят в окне сутками, и без кэша каждый
    выход из карантина обогащения стоил бы запроса."""
    det = await deposits_detector(store, max_recipient_nonce=10_000)
    pool = NoncePool(HOT_NONCE)

    for _ in range(2):
        with pytest.raises(SuppressAlert):
            await enriched(det, store, pool)

    assert pool.nonce_calls() == 1


async def test_quiet_recipient_is_asked_again(store):
    """Значение ниже порога не окончательное: получатель, который начал рассылать, отсеется на следующем алерте."""
    det = await deposits_detector(store, max_recipient_nonce=10_000)
    await enriched(det, store, NoncePool(QUIET_NONCE))

    with pytest.raises(SuppressAlert):
        await enriched(det, store, NoncePool(HOT_NONCE))


async def test_unknown_nonce_does_not_suppress(store):
    """Как с has_code: недоступный RPC — не повод молчать."""
    det = await deposits_detector(store, max_recipient_nonce=10_000)

    a = await enriched(det, store, NoncePool(None))

    assert a.details["Сумма"] == "10 USDC"


async def test_without_the_setting_the_nonce_is_not_asked(store):
    det = await deposits_detector(store)
    pool = NoncePool(HOT_NONCE)

    await enriched(det, store, pool)

    assert pool.nonce_calls() == 0


async def test_real_config_prices_native_eth_and_drops_hot_wallets(store):
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))
    cfg = root.chains["eth"]
    chain = ChainRuntime(slug="eth", cfg=cfg, rpc_http=["x"], rpc_ws=[], ingest=frozenset(cfg.default_ingest))
    det = IdenticalDepositsDetector(root.detectors["identical_deposits"], chain, store,
                                    prices=PriceOracle(cfg.assets, FeedPool(answer=ETH_PRICE)))
    await store.events.insert([replace(native(i), chain="eth") for i in range(300)])
    await store.chain_state.set("eth", last_processed_block=NOW // 12, last_processed_ts=NOW, head_block=NOW // 12,
                                head_ts=NOW)

    (a,) = await det.on_tick(head_block=NOW // 12)

    assert a.details["Сумма в USD"] == "$1,432.51"
    assert det.max_recipient_nonce == 10_000


# --- депозит = транзакция, цена за единицу и доля притока ---------------------
#
# Сборка с кошельков одного владельца — не толпа. 8 из 10 алертов S13 за 07–11.12 дал 0x2441…1fc7: 17–62 транзакции в час, в
# каждой ровно 100 переводов USDC с 50–86 адресов и 16–29 разными суммами; самая частая сумма — 12–20% притока.
# Нужна оплата по цене за единицу: 1 USDC за штуку, 5 USDC за пять.

ZERO_TOPIC = "0x" + "0" * 64
COLLECTION = "0x" + "c0" * 20


def batch(tx: int, payers: range, *, amount: str = TEN_USDC, to: str = SINK, token: str = TOKEN,
          ts: int = NOW - 60) -> list[Event]:
    """Одна транзакция сводит на адрес токены с нескольких кошельков — так выглядит сборка 0x2441."""
    return [Event("robinhood", ts // 2, ts, f"0x{tx:064x}", n, token, TRANSFER, pad(sender(p)), pad(to), None, amount,
                  None, 0) for n, p in enumerate(payers)]


def usdg(units: float) -> str:
    return "0x" + f"{round(units * 1_000_000):064x}"


def priced(store: Store, **params) -> IdenticalDepositsDetector:
    """Правила цены с явными параметрами: в коде по умолчанию они выключены — старое поведение."""
    return detector(store, **{"max_multiple": 10, "min_share": 0.8, "max_unit_digits": 4, **params})


def odd(first: int, n: int) -> list[Event]:
    """n депозитов с разными некратными суммами: 7.13, 7.50, 7.87 … USDG."""
    return [transfer(first + i, amount=usdg(7.13 + i * 0.37)) for i in range(n)]


async def test_one_transaction_collecting_from_many_wallets_is_not_a_deposit(store):
    await seed(store, batch(1, range(100, 130)) + batch(2, range(200, 230)))      # 60 переводов с 60 адресов в 2 tx

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_collecting_transaction_does_not_hide_real_deposits(store):
    """Сборка не считается вовсе: депозиты на тот же адрес отдельными транзакциями дают алерт, и доля — среди них."""
    await seed(store, batch(1, range(100, 130)) + [transfer(1000 + i) for i in range(20)])

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.value == 20 and a.details["Отправителей"] == "20"
    assert a.details["Доля притока"] == "100% (20 из 20)"


async def test_burn_is_not_a_deposit(store):
    """Перевод на нулевой адрес — сжигание, а не оплата: на Robinhood таких ~8 тыс. в час среди WETH и USDG."""
    await seed(store, [transfer(i, to="0x" + "0" * 40) for i in range(25)])

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_two_transfers_to_the_address_in_one_transaction_are_not_a_deposit(store):
    """Один плательщик, два перевода на адрес в одной транзакции: сумма взноса неоднозначна, транзакция не считается."""
    split = [e for i in range(20) for e in batch(500 + i, range(i, i + 1)) + batch(500 + i, range(i, i + 1))]
    split = [Event(e.chain, e.block_number, e.block_ts, e.tx_hash, n, e.address, e.topic0, e.topic1, e.topic2, e.topic3,
                   e.data, e.tx_from, e.kind) for n, e in enumerate(split)]
    await seed(store, split)

    assert await detector(store).on_tick(head_block=NOW // 2) == []


async def test_price_multiples_are_one_group(store):
    """Цена 1 USDG за штуку: кто-то берёт одну, кто-то две или пять — это одна цена, а не три группы."""
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(15)] + [transfer(100 + i, amount=usdg(2)) for i in
               range(10)] + [transfer(200 + i, amount=usdg(5)) for i in range(5)])

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.value == 30 and a.details["Сумма"] == "1000000"
    assert a.details["Кратность"] == "×1 — 15 · ×2 — 10 · ×5 — 5"
    assert a.details["Отправителей"] == "30"


async def test_multiple_above_the_limit_is_another_price(store):
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(15)] + [transfer(100 + i, amount=usdg(11))
                                                                          for i in range(10)])

    assert await priced(store, min_share=None).on_tick(head_block=NOW // 2) == []
    (a,) = await priced(store, min_share=None, max_multiple=11).on_tick(head_block=NOW // 2)
    assert a.value == 25


async def test_price_is_the_smallest_frequent_sum_not_the_most_frequent(store):
    """SeaDrop 0x00005ea0…: 0.02 ETH платили 253 раза, 0.01 ETH — 81. Цена — 0.01, а пары по 0.02 — её кратные."""
    await seed(store, [transfer(i, amount=usdg(2)) for i in range(15)] + [transfer(100 + i, amount=usdg(1))
                                                                          for i in range(8)])

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.details["Сумма"] == "1000000"
    assert a.details["Кратность"] == "×1 — 8 · ×2 — 15"


async def test_divisor_absent_among_deposits_is_not_invented(store):
    """3 и 5 USDG без 1 USDG — две разные цены. Общий делитель сливал бы в прайс любые круглые суммы: 0.1, 0.25 и
    0.5 ETH стали бы кратными «цены» 0.05."""
    await seed(store, [transfer(i, amount=usdg(3)) for i in range(12)] + [transfer(100 + i, amount=usdg(5))
                                                                          for i in range(10)])

    assert await priced(store, min_share=None).on_tick(head_block=NOW // 2) == []


async def test_identical_sum_lost_in_a_varied_inflow_is_not_a_price(store):
    """0x2441: самая частая сумма набрала порог, но это малая доля притока, остальное — разные суммы."""
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(20)] + odd(100, 30))

    assert await priced(store).on_tick(head_block=NOW // 2) == []
    (a,) = await priced(store, min_share=None).on_tick(head_block=NOW // 2)        # без доли — как раньше
    assert a.details["Доля притока"] == "40% (20 из 50)"


async def test_price_that_makes_the_share_passes(store):
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(20)] + odd(100, 5))

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.details["Доля притока"] == "80% (20 из 25)"


async def test_share_is_counted_within_one_token(store):
    """Доля — среди депозитов того же токена: другие токены на тот же адрес цену в USDG не размывают."""
    other = "0x" + "77" * 20
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(20)]
               + [transfer(100 + i, token=other, amount=usdg(7.13 + i)) for i in range(40)])

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.details["Доля притока"] == "100% (20 из 20)"


async def test_farm_change_with_many_digits_is_not_a_price(store):
    """0x38d3…50a3: свежие кошельки пересылают остаток после газа — по 0.00098769 ETH. Цену назначают люди, и она
    круглая (1 USDC, 0.0007 ETH); остаток после газа — нет."""
    await seed(store, [native(i, amount=hex(987_690_000_000_000)) for i in range(25)])

    assert await priced(store).on_tick(head_block=NOW // 2) == []
    assert len(await detector(store).on_tick(head_block=NOW // 2)) == 1           # без настройки — как раньше


async def test_price_with_four_significant_digits_passes(store):
    await seed(store, [native(i, amount=hex(1_337_000_000_000_000)) for i in range(25)])      # 0.001337 ETH

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.value == 25 and "Кратность" not in a.details


def nft_mint(tx: int, *, ts: int = NOW - 60) -> Event:
    """ERC-721 Transfer из нуля в той же транзакции: четыре топика, tokenId в topic3, data пустая."""
    return Event("robinhood", ts // 2, ts, f"0x{tx:064x}", 7, COLLECTION, TRANSFER, ZERO_TOPIC, pad(sender(tx)),
                 "0x" + f"{tx:064x}", "0x", None, 0)


def token_mint(tx: int, *, ts: int = NOW - 60) -> Event:
    """ERC-20 из нуля: три топика, сумма в data."""
    return Event("robinhood", ts // 2, ts, f"0x{tx:064x}", 8, COLLECTION, TRANSFER, ZERO_TOPIC, pad(sender(tx)), None,
                 TEN_USDC, None, 0)


async def test_payment_for_an_nft_mint_is_left_to_the_mint_detector(store):
    """SeaDrop и минтеры коллекций: оплата за штуку — кратные одной цены, но это NFT-минт. Его ведёт mint_erc721 с
    фильтром объёма OpenSea; S13 повторил бы алерт и обошёл фильтр."""
    await seed(store, [native(i, amount=hex(10 ** 16)) for i in range(25)] + [nft_mint(i) for i in range(25)])

    assert await priced(store, skip_nft_mints=True).on_tick(head_block=NOW // 2) == []
    assert len(await priced(store).on_tick(head_block=NOW // 2)) == 1            # без настройки — как раньше


async def test_token_mint_paid_by_deposit_stays_with_s13(store):
    """Минт ERC-20 за ETH — не NFT: его никто, кроме S13, не ловит (mint_erc20 выключен)."""
    await seed(store, [native(i, amount=hex(10 ** 16)) for i in range(25)] + [token_mint(i) for i in range(25)])

    (a,) = await priced(store, skip_nft_mints=True).on_tick(head_block=NOW // 2)

    assert a.value == 25


@pytest.mark.parametrize(("mints", "alerts"), [(12, 1), (13, 0)])
async def test_group_is_a_mint_when_most_of_its_transactions_mint(store, mints, alerts):
    """Несколько минтов среди депозитов группу не прячут — только если минтила больше половины транзакций."""
    await seed(store, [native(i, amount=hex(10 ** 16)) for i in range(24)] + [nft_mint(i) for i in range(mints)])

    assert len(await priced(store, skip_nft_mints=True).on_tick(head_block=NOW // 2)) == alerts


def nft_resale(tx: int, *, ts: int = NOW - 60) -> Event:
    """ERC-721 Transfer не из нуля: NFT сменил владельца."""
    return Event("robinhood", ts // 2, ts, f"0x{tx:064x}", 7, COLLECTION, TRANSFER, pad(sender(10_000 + tx)),
                 pad(sender(tx)), "0x" + f"{tx:064x}", "0x", None, 0)


async def test_nft_changing_hands_is_not_a_mint(store):
    """Покупка готового NFT — не минт: mint_erc721 её не ведёт, значит, и S13 отдавать её некому."""
    await seed(store, [native(i, amount=hex(10 ** 16)) for i in range(25)] + [nft_resale(i) for i in range(25)])

    (a,) = await priced(store, skip_nft_mints=True).on_tick(head_block=NOW // 2)

    assert a.value == 25


async def test_senders_are_counted_once_across_the_group(store):
    """Десять кошельков по два раза (1 и 2 USDG) — это десять отправителей, а не двадцать."""
    await seed(store, [transfer(i, amount=usdg(1), frm=i) for i in range(10)]
               + [transfer(100 + i, amount=usdg(2), frm=i) for i in range(10)] + odd(200, 1))

    (a,) = await priced(store, min_senders=10).on_tick(head_block=NOW // 2)
    assert a.details["Отправителей"] == "10"
    assert await priced(store, min_senders=11).on_tick(head_block=NOW // 2) == []


async def test_enrich_names_the_price_its_multiples_and_share(store):
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(15)] + [transfer(100 + i, amount=usdg(2)) for i in
               range(10)] + [transfer(200 + i, amount=usdg(5)) for i in range(5)] + odd(300, 2))
    det = priced(store)
    (a,) = await det.on_tick(head_block=NOW // 2)

    await det.enrich(a, ctx(store, FakePool(name="USD Coin", symbol="USDC")))

    assert a.details["Сумма"] == "1 USDC"
    assert a.headline == "1 USDC ×1–5 · 30 tx · 94% притока"


async def test_enrich_headline_of_identical_sums(store):
    await seed(store, [transfer(i) for i in range(20)])
    det = priced(store)
    (a,) = await det.on_tick(head_block=NOW // 2)

    await det.enrich(a, ctx(store, FakePool(name="USD Coin", symbol="USDC")))

    assert a.headline == "10 USDC · 20 tx · 100% притока"


async def test_enrich_names_the_native_coin(store):
    await seed(store, [native(i, amount=hex(10 ** 16)) for i in range(25)])
    det = priced(store)
    (a,) = await det.on_tick(head_block=NOW // 2)

    await det.enrich(a, ctx(store, FakePool()))

    assert a.details["Сумма"] == "0.01 ETH"
    assert a.headline == "0.01 ETH · 25 tx · 100% притока"


async def test_examples_are_the_latest_deposits(store):
    await seed(store, [transfer(i, ts=NOW - 600 + i) for i in range(25)])

    (a,) = await priced(store).on_tick(head_block=NOW // 2)

    assert a.tx_hashes == [f"0x{i:064x}" for i in (24, 23, 22)]


async def test_largest_groups_take_the_max_groups_slots(store):
    sinks = ["0x" + f"{n:02x}" * 20 for n in (0xa1, 0xa2, 0xa3)]
    await seed(store, [transfer(1000 * (s + 1) + i, to=sink)
                       for s, (sink, n) in enumerate(zip(sinks, (20, 30, 25))) for i in range(n)])

    alerts = await priced(store, max_groups=2).on_tick(head_block=NOW // 2)

    assert [a.contract for a in alerts] == [sinks[1], sinks[2]]


async def test_slots_go_to_the_largest_price_group_not_the_largest_inflow(store):
    """Приток у A больше (40 против 35), но по цене у B больше депозитов (35 против 32): место достаётся B."""
    a_sink, b_sink = "0x" + "a1" * 20, "0x" + "b2" * 20
    await seed(store, [transfer(1000 + i, to=a_sink, amount=usdg(1)) for i in range(32)]
               + [transfer(2000 + i, to=a_sink, amount=usdg(7.13 + i * 0.37)) for i in range(8)]
               + [transfer(3000 + i, to=b_sink) for i in range(35)])

    (a,) = await priced(store, max_groups=1).on_tick(head_block=NOW // 2)

    assert a.contract == b_sink


@pytest.mark.parametrize("params", [{"min_share": 80}, {"min_share": 0}, {"max_multiple": 0}, {"max_unit_digits": 0}])
async def test_price_settings_out_of_range_fail_at_start(store, params):
    """min_share: 80 вместо 0.8 — частая опечатка: с ней правило молча глушило бы всё."""
    with pytest.raises(ValueError, match="identical_deposits"):
        priced(store, **params)


def test_real_config_turns_on_the_price_rules():
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))
    cfg = root.chains["eth"]
    chain = ChainRuntime(slug="eth", cfg=cfg, rpc_http=["x"], rpc_ws=[], ingest=frozenset(cfg.default_ingest))
    det = IdenticalDepositsDetector(root.detectors["identical_deposits"], chain, None)

    assert (det.max_multiple, det.min_share, det.max_unit_digits, det.skip_nft_mints) == (10, 0.8, 4, True)
    assert (det.min_deposits, det.min_senders, det.window_sec) == (300, 20, 3600)


# --- карточка Discord и цена обёртки ETH ------------------------------------------

async def test_card_says_who_paid_how_much_and_where(store):
    await seed(store, [transfer(i, amount=usdg(1)) for i in range(15)] + [transfer(100 + i, amount=usdg(2)) for i in
               range(10)] + [transfer(200 + i, amount=usdg(5)) for i in range(5)] + odd(300, 2))
    det = priced(store)
    (a,) = await det.on_tick(head_block=NOW // 2)

    await det.enrich(a, ctx(store, FakePool(name="USD Coin", symbol="USDC")))

    assert a.card.title == "30 кошельков прислали по 1 USDC ×1–5"
    assert a.card.text()[1] == "Чаще всего ×1 (15), ×2 (10), ×5 (5)"
    assert a.card.text()[0].endswith("за 15 мин. Это 94% его притока")
    assert (a.card.numbers, a.card.address_label) == ({}, "Адрес")
    assert a.card.buttons == {"Искать в X": address_search(a.contract)}


async def test_card_has_no_market_of_the_stablecoin(store):
    """Капитализация USDC и ссылка на его пару ничего не говорят о платежах: на странице есть, в карточке нет."""
    class Dex:
        async def token(self, chain, address):
            return TokenMarket(url="https://dexscreener.com/robinhood/0x1", symbol="USDC", market_cap=1e9, fdv=1e9,
                               volume_24h=1e6)

    await seed(store, [transfer(i) for i in range(20)])
    det = priced(store)
    (a,) = await det.on_tick(head_block=NOW // 2)
    context = ctx(store, FakePool(name="USD Coin", symbol="USDC"))
    context.dexscreener = Dex()

    await det.enrich(a, context)

    assert "DexScreener" in a.links and "DexScreener" not in a.card.buttons


def wrapped_eth(store: Store, price: float | None, **params) -> IdenticalDepositsDetector:
    """Сеть, где WETH есть только в eth_wrappers, а фида цены нет, — как Robinhood."""
    async def eth_usd() -> float | None:
        return price

    return IdenticalDepositsDetector(DetectorConfig(**params), allowlist_chain(), store,
                                     prices=PriceOracle([], pool=None), eth_usd=eth_usd)


async def test_wrapped_eth_without_a_feed_is_priced_as_eth(store):
    await seed(store, group(WRAPPER, sink(1), 0, amount=hex(10**18)) + group(WETH, sink(2), 100, amount=hex(10**17)))

    alerts = await wrapped_eth(store, 1800.0).on_tick(head_block=NOW // 2)

    assert {a.contract: a.details["Сумма в USD"] for a in alerts} == {sink(1): "$1,800.00", sink(2): "$180.00"}


async def test_dust_in_wrapped_eth_is_dropped(store):
    """Robinhood 2026-12-14: 301 платёж по 0.000001 WETH сборщику комиссий OpenSea дошёл до канала как «не оценена»."""
    await seed(store, group(WRAPPER, sink(1), 0, amount=hex(10**12)))

    assert await wrapped_eth(store, 1800.0, min_amount_usd=0.9).on_tick(head_block=NOW // 2) == []
    assert len(await wrapped_eth(store, None, min_amount_usd=0.9).on_tick(head_block=NOW // 2)) == 1    # цены нет — не молчим


async def test_other_tokens_are_not_priced_as_eth(store):
    await seed(store, group(MEME, sink(1), 0, amount=hex(10**18)))

    (a,) = await wrapped_eth(store, 1800.0).on_tick(head_block=NOW // 2)

    assert a.details["Сумма в USD"] == "не оценена"
