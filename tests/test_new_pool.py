"""S3 new_pool: PairCreated/PoolCreated с фабрик из yaml → ждём первый Mint → ликвидность в ETH >= порога → алерт."""

from __future__ import annotations

import pytest

from monitor.config_schema import ChainConfig, DetectorConfig
from monitor.detectors.enrich import EnrichContext
from monitor.detectors.new_pool import NewPoolDetector, parse_pair_created, parse_pool_created
from monitor.etherscan import EtherscanClient
from monitor.models import Event
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import topic0
from tests.test_enrich import FakePool

WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
TOKEN = "0x" + "77" * 20
PAIR = "0x" + "88" * 20
POOL_V3 = "0x" + "99" * 20
FACTORY_V2 = "0x5c69bee701ef814a2b6a3edd4b1652cb9cc5aa6f"
FACTORY_V3 = "0x1f98431c8ad98523631ae4a59f267346ea31f984"
OTHER_FACTORY = "0x" + "66" * 20
PAIR_CREATED = topic0("PairCreated")
POOL_CREATED = topic0("PoolCreated")
MINT_V2 = topic0("Mint_v2")
MINT_V3 = topic0("Mint_v3")
ETH = 10**18


def word(value: int | str) -> str:
    if isinstance(value, str):
        return value[2:].rjust(64, "0")
    return f"{value:064x}"


def addr_topic(address: str) -> str:
    return "0x" + word(address)


def pair_created(token0: str, token1: str, pair: str, factory: str = FACTORY_V2, block: int = 100, tx: str = "0x" + "01" * 32) -> Event:
    return Event("eth", block, block * 12, tx, 0, factory, PAIR_CREATED, addr_topic(token0), addr_topic(token1), None,
                 "0x" + word(pair) + word(1), None, 0)


def pool_created(token0: str, token1: str, pool: str, fee: int = 3000, block: int = 100, tx: str = "0x" + "02" * 32) -> Event:
    return Event("eth", block, block * 12, tx, 0, FACTORY_V3, POOL_CREATED, addr_topic(token0), addr_topic(token1),
                 "0x" + word(fee), "0x" + word(60) + word(pool), None, 0)


def mint_v2(pair: str, amount0: int, amount1: int, block: int = 100, tx: str = "0x" + "03" * 32) -> Event:
    return Event("eth", block, block * 12, tx, 1, pair, MINT_V2, addr_topic("0x" + "ab" * 20), None, None,
                 "0x" + word(amount0) + word(amount1), None, 0)


def mint_v3(pool: str, amount0: int, amount1: int, block: int = 100, tx: str = "0x" + "04" * 32) -> Event:
    return Event("eth", block, block * 12, tx, 1, pool, MINT_V3, addr_topic("0x" + "ab" * 20), "0x" + word(0), "0x" + word(0),
                 "0x" + word("0x" + "ab" * 20) + word(5) + word(amount0) + word(amount1), None, 0)


def chain_runtime(factories: bool = True, weth: str | None = WETH) -> ChainRuntime:
    cfg = ChainConfig(
        chain_id=1, name="Test", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
        explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"}, weth=weth, etherscan_chain_id=1,
        factories=[
            {"name": "uniswap_v2", "kind": "univ2", "address": FACTORY_V2},
            {"name": "uniswap_v3", "kind": "univ3", "address": FACTORY_V3},
        ] if factories else [],
    )
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def detector(store: Store, chain: ChainRuntime | None = None, **cfg) -> NewPoolDetector:
    return NewPoolDetector(DetectorConfig(**{"min_liquidity_eth": 5, "mint_wait_blocks": 50, **cfg}), chain or chain_runtime(), store)


def ctx(store: Store, pool: FakePool | None = None, etherscan: EtherscanClient | None = None) -> EnrichContext:
    return EnrichContext(chain=chain_runtime(), store=store, pool=pool or FakePool(), etherscan=etherscan, tx_links=3,
                         bucket_seconds=300, now=lambda: 1_800_000_000)


# --- парсинг ---------------------------------------------------------------------------------------

def test_parse_pair_created_extracts_tokens_and_pair():
    parsed = parse_pair_created(pair_created(TOKEN, WETH, PAIR))

    assert parsed == (TOKEN, WETH, PAIR)


def test_parse_pool_created_extracts_tokens_fee_and_pool():
    parsed = parse_pool_created(pool_created(WETH, TOKEN, POOL_V3, fee=500))

    assert parsed == (WETH, TOKEN, 500, POOL_V3)


# --- поток событий ---------------------------------------------------------------------------------

async def test_pair_and_mint_in_same_batch_alert_with_liquidity_in_eth(store):
    d = detector(store)

    alerts = await d.on_events([pair_created(TOKEN, WETH, PAIR), mint_v2(PAIR, amount0=10**24, amount1=10 * ETH)])

    (a,) = alerts
    assert a.signal == "new_pool" and a.contract == TOKEN
    assert a.metric == "liquidity_eth" and a.value == pytest.approx(10.0)
    assert a.mean is None and a.z is None
    assert a.tx_hashes == ["0x" + "01" * 32, "0x" + "03" * 32]
    assert a.details["Пул"].startswith(PAIR[:6]) and "uniswap_v2" in a.details["DEX"]
    assert await store.pending_pools.list("eth") == []


async def test_pool_created_and_funded_in_one_tx_is_linked_once(store):
    """Запуск через роутер: PairCreated и Mint в одной транзакции, значит и ссылка на неё в алерте одна."""
    tx = "0x" + "07" * 32
    d = detector(store)

    (a,) = await d.on_events([pair_created(TOKEN, WETH, PAIR, tx=tx), mint_v2(PAIR, 10**24, 10 * ETH, tx=tx)])

    assert a.tx_hashes == [tx]


async def test_lp_adder_is_taken_from_the_mint_tx_not_by_position(store):
    tx = "0x" + "07" * 32
    d = detector(store)
    (alert,) = await d.on_events([pair_created(TOKEN, WETH, PAIR, tx=tx), mint_v2(PAIR, 1, 9 * ETH, tx=tx)])

    await d.enrich(alert, ctx(store, FakePool()))

    assert "0xaaaa" in alert.details["Ликвидность добавил"]


async def test_mint_in_later_batch_uses_pending_from_store(store):
    d = detector(store)

    first = await d.on_events([pair_created(TOKEN, WETH, PAIR)])
    assert first == [] and len(await store.pending_pools.list("eth")) == 1

    fresh = detector(store)  # рестарт: pending переживает
    second = await fresh.on_events([mint_v2(PAIR, amount0=1, amount1=7 * ETH, block=110)])

    assert len(second) == 1 and second[0].value == pytest.approx(7.0)
    assert await store.pending_pools.list("eth") == []


async def test_weth_as_token0_is_handled(store):
    alerts = await detector(store).on_events([pair_created(WETH, TOKEN, PAIR), mint_v2(PAIR, amount0=6 * ETH, amount1=1)])

    assert alerts[0].contract == TOKEN and alerts[0].value == pytest.approx(6.0)


async def test_liquidity_below_threshold_is_dropped_and_pending_consumed(store):
    alerts = await detector(store).on_events([pair_created(TOKEN, WETH, PAIR), mint_v2(PAIR, amount0=1, amount1=4 * ETH)])

    assert alerts == []
    assert await store.pending_pools.list("eth") == []


async def test_pool_without_weth_side_is_ignored(store):
    other = "0x" + "55" * 20

    alerts = await detector(store).on_events([pair_created(TOKEN, other, PAIR), mint_v2(PAIR, 10 * ETH, 10 * ETH)])

    assert alerts == [] and await store.pending_pools.list("eth") == []


async def test_unknown_factory_is_ignored(store):
    alerts = await detector(store).on_events([pair_created(TOKEN, WETH, PAIR, factory=OTHER_FACTORY), mint_v2(PAIR, 1, 10 * ETH)])

    assert alerts == [] and await store.pending_pools.list("eth") == []


async def test_v3_pool_and_mint_v3_amounts(store):
    alerts = await detector(store).on_events([pool_created(WETH, TOKEN, POOL_V3, fee=3000), mint_v3(POOL_V3, amount0=8 * ETH, amount1=5)])

    (a,) = alerts
    assert a.contract == TOKEN and a.value == pytest.approx(8.0)
    assert "uniswap_v3" in a.details["DEX"] and "0.3%" in a.details["DEX"]


async def test_only_first_mint_counts(store):
    d = detector(store)

    alerts = await d.on_events([
        pair_created(TOKEN, WETH, PAIR),
        mint_v2(PAIR, 1, 2 * ETH, tx="0x" + "0a" * 32),
        mint_v2(PAIR, 1, 100 * ETH, block=101, tx="0x" + "0b" * 32),
    ])

    assert alerts == []  # первый Mint — 2 ETH, ниже порога; второй не считается


async def test_pending_expires_after_mint_wait_blocks(store):
    d = detector(store, mint_wait_blocks=50)
    await d.on_events([pair_created(TOKEN, WETH, PAIR, block=100)])

    await d.on_tick(head_block=149)
    assert len(await store.pending_pools.list("eth")) == 1     # 100 + 50 ещё не прошли

    await d.on_tick(head_block=151)
    assert await store.pending_pools.list("eth") == []


async def test_chain_without_factories_or_weth_is_inactive(store):
    assert detector(store, chain=chain_runtime(factories=False)).active is False
    assert detector(store, chain=chain_runtime(weth=None)).active is False
    assert detector(store).active is True


# --- обогащение -------------------------------------------------------------------------------------

async def test_enrich_adds_token_label_verified_and_lp_adder_age(store, fake_http, session_factory=None):
    import aiohttp

    async with aiohttp.ClientSession() as session:
        fake_http.queue(200, {"status": "1", "result": [{"SourceCode": ""}]})                                   # токен не верифицирован
        fake_http.queue(200, {"status": "1", "result": [{"timeStamp": str(1_800_000_000 - 2 * 86400)}]})       # возраст токена
        fake_http.queue(200, {"status": "1", "result": [{"timeStamp": str(1_800_000_000 - 5 * 86400)}]})       # возраст кошелька LP
        client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
        d = detector(store)
        (alert,) = await d.on_events([pair_created(TOKEN, WETH, PAIR), mint_v2(PAIR, 1, 9 * ETH)])

        await d.enrich(alert, ctx(store, FakePool(), etherscan=client))

    assert alert.contract_label == "Pepe (PEPE)"
    assert alert.flags["verified"] == "no" and alert.flags["age"] == "2d"
    assert "0xaaaa" in alert.details["Ликвидность добавил"] and "5d" in alert.details["Ликвидность добавил"]
