"""S9 liquidations (бакет ликвидаций Aave v3) и S10 flash_loan (крупный флеш-займ)."""

from __future__ import annotations

import pytest

from monitor.aggregate.rollup import Rollup
from monitor.baseline.service import BaselineService
from monitor.config_schema import (
    AssetConfig,
    BaselineConfig,
    ChainBaselineConfig,
    ChainConfig,
    DetectorConfig,
)
from monitor.detectors.enrich import EnrichContext
from monitor.detectors.flash_loan import FlashLoanDetector
from monitor.detectors.liquidations import LiquidationsDetector
from monitor.models import Baseline, Bucket, Event
from monitor.prices import PriceOracle
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import topic0
from tests.test_prices import FakePool as PriceFakePool

POOL = "0x" + "aa" * 20
OTHER_POOL = "0x" + "bb" * 20
USDC = "0x" + "11" * 20
WETH = "0x" + "22" * 20
FEED = "0x" + "33" * 20
USER = "0x" + "44" * 20
LIQUIDATION = topic0("LiquidationCall")
FLASH_LOAN = topic0("FlashLoan")
BS = 300


def word(value: int) -> str:
    return f"{value:064x}"


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def assets() -> list[AssetConfig]:
    return [
        AssetConfig(symbol="USDC", address=USDC, decimals=6, stable=True),
        AssetConfig(symbol="WETH", address=WETH, decimals=18, feed=FEED),
    ]


def chain_runtime() -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Ethereum", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"},
                      aave_pools=[POOL], assets=assets())
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


def liquidation(debt_asset: str, debt_to_cover: int, ts: int = 1000, tx: str = "0x" + "01" * 32, idx: int = 0,
                address: str = POOL) -> Event:
    return Event("eth", ts // 12, ts, tx, idx, address, LIQUIDATION, pad(WETH), pad(debt_asset), pad(USER),
                 "0x" + word(debt_to_cover) + word(10**18) + word(0) + word(0), None, 0)


def flash_loan(asset: str, amount: int, ts: int = 1000, tx: str = "0x" + "02" * 32, idx: int = 0,
               address: str = POOL) -> Event:
    initiator = pad("0x" + "55" * 20)[2:]
    return Event("eth", ts // 12, ts, tx, idx, address, FLASH_LOAN, pad("0x" + "66" * 20), pad(asset), word(0),
                 "0x" + initiator + word(amount) + word(0) + word(amount // 1000), None, 0)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


@pytest.fixture
def baselines() -> BaselineService:
    return BaselineService(store=None, cfg=BaselineConfig(), bucket_seconds=BS,
                           chain_modes={"eth": ChainBaselineConfig()})


class PoolWithMeta(PriceFakePool):
    """Цены Chainlink плюс пустые ответы на name()/symbol(), которые спрашивает обогащение алерта."""

    async def call(self, method, params):
        if method == "eth_call" and params[0]["data"][:10] not in ("0x313ce567", "0xfeaf968c"):
            return "0x"
        return await super().call(method, params)


def oracle(pool: PriceFakePool | None = None) -> PriceOracle:
    return PriceOracle(assets(), pool or PriceFakePool(), clock=lambda: 1000.0)


def ctx(store: Store, pool: PriceFakePool) -> EnrichContext:
    return EnrichContext(chain=chain_runtime(), store=store, pool=pool, etherscan=None, tx_links=3,
                         bucket_seconds=BS, now=lambda: 1_800_000_000)


# --- S9: бакеты ликвидаций --------------------------------------------------------------------------

async def test_rollup_counts_liquidations_of_configured_pools(store):
    await store.events.insert([
        liquidation(USDC, 1000, ts=1000, tx="0x" + "01" * 32, idx=0),
        liquidation(USDC, 2000, ts=1010, tx="0x" + "01" * 32, idx=1),      # та же tx — две ликвидации
        liquidation(WETH, 3000, ts=1200, tx="0x" + "03" * 32),
        liquidation(USDC, 4000, ts=1000, tx="0x" + "04" * 32, address=OTHER_POOL),   # чужой пул
    ])
    await store.chain_state.set("eth", last_processed_block=200, last_processed_ts=1500, head_block=200, head_ts=1500)
    rollup = Rollup(store, "eth", BS, activity_mode=None, mint=False, transfer_topic0=topic0("Transfer"),
                    liquidation_pools=[POOL], liquidation_topic0=LIQUIDATION)

    buckets = {(b.contract, b.bucket_start): b for b in (await rollup.tick()).updated if b.signal == "liquidations"}

    # ts 1000 и 1010 попадают в бакет 900, ts 1200 — в следующий; чужой пул не считается вовсе.
    assert buckets[(POOL, 900)].value == 2
    assert buckets[(POOL, 1200)].value == 1
    assert not [key for key in buckets if key[0] == OTHER_POOL]


async def test_rollup_skips_liquidations_without_pools(store):
    await store.events.insert([liquidation(USDC, 1000)])
    await store.chain_state.set("eth", last_processed_block=200, last_processed_ts=1500, head_block=200, head_ts=1500)
    rollup = Rollup(store, "eth", BS, activity_mode=None, mint=False, transfer_topic0=topic0("Transfer"))

    assert (await rollup.tick()).updated == []


def detector_s9(baselines: BaselineService, **cfg) -> LiquidationsDetector:
    params = {"z": 3, "z_noisy": 5, "min_count": 3, **cfg}
    return LiquidationsDetector(DetectorConfig(enabled=True, **params), baselines, BS, oracle())


def bucket(value: float, signal: str = "liquidations", start: int = 900) -> Bucket:
    return Bucket(chain="eth", contract=POOL, signal=signal, bucket_start=start, value=value, events_count=int(value))


def baseline(mean: float, std: float) -> Baseline:
    return Baseline(mean=mean, std=std, n=288, mode="rolling", slot=-1)


def test_liquidation_spike_alerts(baselines):
    alert = detector_s9(baselines).evaluate(bucket(20), baseline(mean=2, std=3))

    assert alert is not None
    assert alert.signal == "liquidations" and alert.metric == "liquidations" and alert.value == 20


def test_few_liquidations_are_silent(baselines):
    assert detector_s9(baselines).evaluate(bucket(2), baseline(mean=0, std=0)) is None


def test_liquidations_need_baseline(baselines):
    assert detector_s9(baselines).evaluate(bucket(50), None) is None


async def test_liquidation_enrich_sums_debt_in_usd(store, baselines):
    await store.events.insert([
        liquidation(USDC, 1_500_000, ts=1000, tx="0x" + "01" * 32, idx=0),      # 1.5 USDC
        liquidation(WETH, 2 * 10**18, ts=1010, tx="0x" + "05" * 32, idx=1),     # 2 WETH по 3000
    ])
    pool = PoolWithMeta(answer=3000 * 10**8)
    det = LiquidationsDetector(DetectorConfig(enabled=True, z=3, min_count=1), baselines, BS, oracle(pool))
    alert = det.evaluate(bucket(10), baseline(mean=0, std=0.5))

    await det.enrich(alert, ctx(store, pool))

    # 1.5 USDC + 2 WETH по 3000 = 6001.5 доллара, в тексте округляется до целых.
    debt = float(alert.details["Долг"].removeprefix("~$").replace(" ", ""))
    assert debt == pytest.approx(6001.5, abs=1)
    assert "WETH" in alert.details["Активы долга"] and "USDC" in alert.details["Активы долга"]
    assert len(alert.tx_hashes) == 2
    assert alert.card.title == "Aave — 10 ликвидаций на $6K"
    assert alert.card.text()[0].startswith("За 5 мин. В долг брали ")


# --- S10: флеш-займы --------------------------------------------------------------------------------

def detector_s10(price_pool: PriceFakePool | None = None, **cfg) -> FlashLoanDetector:
    params = {"min_amount_usd": 1_000_000, **cfg}
    return FlashLoanDetector(DetectorConfig(enabled=True, **params), chain_runtime(), oracle(price_pool))


async def test_large_flash_loan_alerts():
    alerts = await detector_s10().on_events([flash_loan(USDC, 5_000_000 * 10**6)])

    assert len(alerts) == 1
    assert alerts[0].signal == "flash_loan" and alerts[0].contract == USDC
    assert alerts[0].metric == "amount_usd" and alerts[0].value == pytest.approx(5_000_000)
    assert "USDC" in alerts[0].details["Актив"]
    assert alerts[0].tx_hashes == ["0x" + "02" * 32]


async def test_small_flash_loan_is_silent():
    assert await detector_s10().on_events([flash_loan(USDC, 1000 * 10**6)]) == []


async def test_flash_loan_uses_chainlink_for_non_stable():
    pool = PriceFakePool(answer=3000 * 10**8)

    alerts = await detector_s10(pool).on_events([flash_loan(WETH, 1000 * 10**18)])

    assert alerts[0].value == pytest.approx(3_000_000)


async def test_unknown_asset_is_skipped():
    assert await detector_s10().on_events([flash_loan("0x" + "77" * 20, 10**30)]) == []


async def test_flash_loan_from_other_contract_is_ignored():
    assert await detector_s10().on_events([flash_loan(USDC, 5_000_000 * 10**6, address=OTHER_POOL)]) == []


async def test_detector_without_pools_is_inactive():
    cfg = ChainConfig(chain_id=1, name="Ethereum", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"}, assets=assets())
    chain = ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))
    det = FlashLoanDetector(DetectorConfig(enabled=True), chain, oracle())

    assert det.active is False
    assert await det.on_events([flash_loan(USDC, 5_000_000 * 10**6)]) == []
