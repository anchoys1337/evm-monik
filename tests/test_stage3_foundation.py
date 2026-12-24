"""Фундамент этапа 3: сигнатуры событий, конфиг протоколов/активов/пулов Aave, история baseFee."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from monitor.config_schema import RootConfig
from monitor.store import Store
from monitor.topics import ingest_topics, topic0

ROOT = Path(__file__).resolve().parent.parent
AAVE = "0x" + "aa" * 20
PROTOCOL = "0x" + "pp".replace("p", "9") * 20


@pytest.fixture
def root() -> RootConfig:
    return RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def only(root: RootConfig, name: str) -> None:
    for key, detector in root.detectors.items():
        detector.enabled = key == name


# --- сигнатуры -------------------------------------------------------------------------------------

def test_stage3_signatures_are_known():
    for name in ("LiquidationCall", "FlashLoan", "Upgraded", "OwnershipTransferred", "Paused", "Unpaused"):
        assert topic0(name).startswith("0x") and len(topic0(name)) == 66


def test_liquidations_topics_need_aave_pools(root):
    only(root, "liquidations")
    eth = root.chains["eth"]

    assert eth.aave_pools, "в config.yaml должен быть адрес пула Aave для eth"
    assert ingest_topics(root, eth) == [topic0("LiquidationCall")]
    assert ingest_topics(root, root.chains["robinhood"]) == []      # пулов нет — сигнал не поднимается


def test_flash_loan_topics_need_aave_pools(root):
    only(root, "flash_loan")

    assert ingest_topics(root, root.chains["eth"]) == [topic0("FlashLoan")]
    assert ingest_topics(root, root.chains["robinhood"]) == []


def test_admin_topics_need_protocols(root):
    only(root, "admin_events")
    root.chains["eth"].protocols = []

    assert ingest_topics(root, root.chains["eth"]) == []

    root.chains["eth"].protocols = root.chains["eth"].protocols or []


def test_admin_topics_cover_upgrade_ownership_and_pause(root):
    only(root, "admin_events")
    from monitor.config_schema import ProtocolConfig

    root.chains["eth"].protocols = [ProtocolConfig(name="test", address=AAVE)]

    topics = set(ingest_topics(root, root.chains["eth"]))

    assert topics == {topic0("Upgraded"), topic0("OwnershipTransferred"), topic0("Paused"), topic0("Unpaused")}


# --- конфиг ----------------------------------------------------------------------------------------

def test_eth_assets_have_price_source(root):
    assets = root.chains["eth"].assets

    assert assets, "нужны активы для оценки суммы флеш-займа"
    for asset in assets:
        assert asset.stable or asset.feed, f"{asset.symbol}: нужен либо stable, либо Chainlink feed"
        assert asset.decimals > 0


def test_asset_rejects_missing_price_source():
    from pydantic import ValidationError

    from monitor.config_schema import AssetConfig

    with pytest.raises(ValidationError, match="stable|feed"):
        AssetConfig(symbol="X", address="0x" + "11" * 20, decimals=18)


# --- история baseFee -------------------------------------------------------------------------------

async def test_block_gas_roundtrip_and_median(store):
    for i, fee in enumerate([10, 30, 20, 40, 50]):
        await store.block_gas.add("eth", block_number=100 + i, block_ts=1000 + i * 12, base_fee_wei=fee)

    assert await store.block_gas.median_since("eth", since_ts=0) == 30
    assert await store.block_gas.latest("eth") == (104, 50)


async def test_block_gas_median_uses_only_the_window(store):
    await store.block_gas.add("eth", block_number=1, block_ts=1000, base_fee_wei=1000)
    await store.block_gas.add("eth", block_number=2, block_ts=5000, base_fee_wei=10)
    await store.block_gas.add("eth", block_number=3, block_ts=5010, base_fee_wei=20)

    assert await store.block_gas.median_since("eth", since_ts=4000) == 15


async def test_block_gas_is_idempotent_per_block(store):
    await store.block_gas.add("eth", block_number=7, block_ts=1000, base_fee_wei=5)
    await store.block_gas.add("eth", block_number=7, block_ts=1000, base_fee_wei=9)

    assert await store.block_gas.median_since("eth", since_ts=0) == 9


async def test_block_gas_median_is_none_without_history(store):
    assert await store.block_gas.median_since("eth", since_ts=0) is None
    assert await store.block_gas.latest("eth") is None


async def test_block_gas_ttl(store):
    await store.block_gas.add("eth", block_number=1, block_ts=1000, base_fee_wei=5)
    await store.block_gas.add("eth", block_number=2, block_ts=9000, base_fee_wei=7)

    assert await store.block_gas.delete_older_than("eth", 5000) == 1
    assert await store.block_gas.latest("eth") == (2, 7)
