"""S4 liquidity_removal: Burn на паре + Sync того же блока → доля снятых резервов; размер в ETH — из Transfer WETH."""

from __future__ import annotations

import pytest

from monitor.config_schema import ChainConfig, DetectorConfig, FactoryConfig
from monitor.detectors.enrich import EnrichContext
from monitor.detectors.liquidity_removal import LiquidityRemovalDetector
from monitor.models import Event
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import topic0
from tests.test_enrich import FakePool

WETH = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
TOKEN = "0x" + "77" * 20
PAIR = "0x" + "88" * 20
OWNER = "0x" + "ab" * 20
BURN = topic0("Burn_v2")
SYNC = topic0("Sync")
TRANSFER = topic0("Transfer")
ETH = 10**18


def word(value: int | str) -> str:
    return value[2:].rjust(64, "0") if isinstance(value, str) else f"{value:064x}"


def pad(address: str) -> str:
    return "0x" + word(address)


def burn(pair: str, amount0: int, amount1: int, block: int = 100, tx: str = "0x" + "01" * 32, idx: int = 4) -> Event:
    return Event("eth", block, block * 12, tx, idx, pair, BURN, pad(OWNER), pad(OWNER), None,
                 "0x" + word(amount0) + word(amount1), None, 0)


def sync(pair: str, reserve0: int, reserve1: int, block: int = 100, tx: str = "0x" + "01" * 32, idx: int = 3) -> Event:
    return Event("eth", block, block * 12, tx, idx, pair, SYNC, None, None, None,
                 "0x" + word(reserve0) + word(reserve1), None, 0)


def transfer(token: str, sender: str, to: str, amount: int, block: int = 100, tx: str = "0x" + "01" * 32,
             idx: int = 1) -> Event:
    return Event("eth", block, block * 12, tx, idx, token, TRANSFER, pad(sender), pad(to), None, "0x" + word(amount),
                 None, 0)


def chain_runtime(weth: str | None = WETH) -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Ethereum", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"}, weth=weth,
                      factories=[FactoryConfig(name="uniswap_v2", kind="univ2", address="0x" + "5c" * 20)])
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


def detector(weth: str | None = WETH, **params) -> LiquidityRemovalDetector:
    cfg = DetectorConfig(enabled=True, **params)
    return LiquidityRemovalDetector(cfg, chain_runtime(weth))


def removal_batch(burned_eth: float, reserve_eth: float, *, burned_token: int = 500, reserve_token: int = 500,
                  block: int = 100, tx: str = "0x" + "01" * 32) -> list[Event]:
    """Полный набор логов снятия ликвидности: Transfer'ы паре, Sync с остатком резервов, Burn."""
    burned_wei, reserve_wei = int(burned_eth * ETH), int(reserve_eth * ETH)
    return [
        transfer(TOKEN, PAIR, OWNER, burned_token, block=block, tx=tx, idx=1),
        transfer(WETH, PAIR, OWNER, burned_wei, block=block, tx=tx, idx=2),
        sync(PAIR, reserve_token, reserve_wei, block=block, tx=tx, idx=3),
        burn(PAIR, burned_token, burned_wei, block=block, tx=tx, idx=4),
    ]


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def test_full_removal_alerts_with_share_and_eth():
    alerts = await detector().on_events(removal_batch(burned_eth=9.0, reserve_eth=0.0, burned_token=1000,
                                                      reserve_token=0))

    assert len(alerts) == 1
    alert = alerts[0]
    assert alert.signal == "liquidity_removal" and alert.metric == "removed_share"
    assert alert.value == pytest.approx(1.0)
    assert alert.contract == TOKEN                      # алерт про токен, пул — в деталях (как в S3)
    assert alert.details["Пул"] == PAIR
    assert "9.000 ETH" in alert.details["Снято"]
    assert alert.tx_hashes == ["0x" + "01" * 32]


async def test_partial_removal_above_threshold_alerts():
    # Снято 6 ETH, в резерве осталось 4 → 60% > 30%.
    alerts = await detector().on_events(removal_batch(burned_eth=6.0, reserve_eth=4.0, burned_token=600,
                                                      reserve_token=400))

    assert len(alerts) == 1
    assert alerts[0].value == pytest.approx(0.6)


async def test_small_share_is_ignored():
    # Снято 2 ETH из 20 → 10% < 30%.
    assert await detector().on_events(removal_batch(burned_eth=2.0, reserve_eth=18.0, burned_token=100,
                                                    reserve_token=900)) == []


async def test_dust_pool_is_ignored_even_at_full_removal():
    assert await detector().on_events(removal_batch(burned_eth=0.2, reserve_eth=0.0)) == []


async def test_removal_without_sync_in_batch_is_skipped():
    events = [e for e in removal_batch(burned_eth=9.0, reserve_eth=0.0) if e.topic0 != SYNC]

    assert await detector().on_events(events) == []


async def test_pair_without_weth_side_is_skipped():
    events = [e for e in removal_batch(burned_eth=9.0, reserve_eth=0.0) if e.address != WETH]

    assert await detector().on_events(events) == []


async def test_two_burns_in_one_block_are_summed():
    tx1, tx2 = "0x" + "01" * 32, "0x" + "02" * 32
    events = [
        transfer(WETH, PAIR, OWNER, 3 * ETH, tx=tx1, idx=1),
        sync(PAIR, 700, 7 * ETH, tx=tx1, idx=2),
        burn(PAIR, 300, 3 * ETH, tx=tx1, idx=3),
        transfer(WETH, PAIR, OWNER, 3 * ETH, tx=tx2, idx=4),
        sync(PAIR, 400, 4 * ETH, tx=tx2, idx=5),
        burn(PAIR, 300, 3 * ETH, tx=tx2, idx=6),
    ]

    alerts = await detector().on_events(events)

    # Суммарно снято 6 ETH, в резерве осталось 4 → 60%, а по отдельности каждый burn дал бы 30% и 43%.
    assert len(alerts) == 1
    assert alerts[0].value == pytest.approx(0.6)
    assert alerts[0].tx_hashes == [tx1, tx2]


async def test_lp_burn_transfer_is_not_mistaken_for_the_pool_token():
    # Первым в снятии идёт Transfer LP-токена, который эмитит сама пара: он не должен считаться токеном пары.
    zero = "0x" + "00" * 20
    events = [transfer(PAIR, PAIR, zero, 1000, idx=0), *removal_batch(burned_eth=9.0, reserve_eth=0.0)]

    alerts = await detector().on_events(events)

    assert [a.contract for a in alerts] == [TOKEN]


async def test_pool_address_is_used_when_token_side_is_unknown():
    events = [e for e in removal_batch(burned_eth=9.0, reserve_eth=0.0) if e.address != TOKEN]

    alerts = await detector().on_events(events)

    assert [a.contract for a in alerts] == [PAIR]


async def test_mint_and_swap_do_not_trigger():
    events = [transfer(WETH, OWNER, PAIR, 10 * ETH), sync(PAIR, 1000, 10 * ETH)]

    assert await detector().on_events(events) == []


async def test_detector_is_inactive_without_weth_address():
    det = detector(weth=None)

    assert det.active is False
    assert await det.on_events(removal_batch(burned_eth=9.0, reserve_eth=0.0)) == []


async def test_thresholds_come_from_config():
    det = detector(min_removed_share=0.9, min_removed_eth=0.1)

    assert await det.on_events(removal_batch(burned_eth=0.5, reserve_eth=0.5, burned_token=500,
                                             reserve_token=500)) == []
    assert len(await det.on_events(removal_batch(burned_eth=0.95, reserve_eth=0.05, burned_token=950,
                                                 reserve_token=50))) == 1


async def test_enrich_adds_token_meta_and_remover(store):
    alerts = await detector().on_events(removal_batch(burned_eth=9.0, reserve_eth=0.0))
    pool = FakePool()
    ctx = EnrichContext(chain=chain_runtime(), store=store, pool=pool, etherscan=None, tx_links=3, bucket_seconds=300,
                        now=lambda: 1_800_000_000)

    await detector().enrich(alerts[0], ctx)

    assert alerts[0].contract_label == "Pepe (PEPE)"
    assert "Ликвидность снял" in alerts[0].details
