"""Склейка алертов об одном событии: коллекция на минт-ауте не должна давать два сообщения."""

from __future__ import annotations

from monitor.detectors.engine import merge_by_contract
from monitor.models import Alert

C1 = "0x" + "11" * 20
C2 = "0x" + "22" * 20
BUCKET = 1_800_000_000


def alert(signal: str, *, contract: str = C1, bucket: int = BUCKET, value: float = 100, z: float = 5,
          metric: str = "unique_tx") -> Alert:
    return Alert(chain="eth", signal=signal, contract=contract, bucket_start=bucket, metric=metric, value=value, z=z)


def test_single_alert_is_untouched():
    (out,) = merge_by_contract([alert("contract_activity")])

    assert out.signal == "contract_activity"
    assert "Также" not in out.details


def test_two_signals_on_one_contract_become_one_alert():
    merged = merge_by_contract([
        alert("contract_activity", value=304, z=16.8),
        alert("mint_erc721", value=201, z=12.3, metric="unique_minters"),
    ])

    (out,) = merged
    assert out.signal == "mint_erc721" and out.value == 201
    assert "contract_activity" in out.details["Также"]
    assert "304" in out.details["Также"]


def test_also_line_has_no_z_score():
    """z убран из сообщения целиком — и из строки «Также» тоже."""
    (out,) = merge_by_contract([alert("contract_activity", value=44, z=18.3),
                                alert("mint_erc721", value=44, z=18.74, metric="unique_minters")])

    assert out.details["Также"] == "contract_activity: unique_tx 44"


def test_specific_signal_wins_even_with_lower_z():
    """Главным должен быть тот сигнал, что объясняет событие, иначе ключ дедупа будет прыгать между бакетами."""
    merged = merge_by_contract([
        alert("contract_activity", z=99),
        alert("mint_erc721", z=3.1, metric="unique_minters"),
    ])

    assert merged[0].signal == "mint_erc721"


def test_different_contracts_are_not_merged():
    merged = merge_by_contract([alert("contract_activity"), alert("mint_erc721", contract=C2)])

    assert {a.contract for a in merged} == {C1, C2}


def test_different_buckets_are_not_merged():
    merged = merge_by_contract([alert("contract_activity"), alert("mint_erc721", bucket=BUCKET + 300)])

    assert len(merged) == 2


def test_three_signals_all_land_in_the_details():
    merged = merge_by_contract([
        alert("contract_activity", value=10),
        alert("mint_erc721", value=20, metric="unique_minters"),
        alert("mint_erc20", value=30, metric="unique_minters"),
    ])

    (out,) = merged
    also = out.details["Также"]
    assert out.signal in ("mint_erc721", "mint_erc20")          # общий сигнал главным не становится
    others = {"contract_activity", "mint_erc721", "mint_erc20"} - {out.signal}
    assert all(sig in also for sig in others)                   # ни одна метрика не потерялась
    assert also.count(";") == 1                                 # ровно два проигравших


def test_merged_alert_keeps_its_own_tx_links():
    primary = alert("mint_erc721", metric="unique_minters")
    primary.tx_hashes = ["0xaa"]
    secondary = alert("contract_activity")
    secondary.tx_hashes = ["0xbb"]

    (out,) = merge_by_contract([secondary, primary])

    assert out.tx_hashes == ["0xaa"]


# --- движок целиком ------------------------------------------------------------------------------

import pytest

from monitor.aggregate.rollup import Rollup
from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, DetectorConfig, IgnoreRule
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.engine import DetectionEngine
from monitor.detectors.ignore import IgnoreList
from monitor.detectors.token_mint import TokenMintDetector
from monitor.models import Bucket, Event
from monitor.store import Store
from monitor.topics import topic0

BS = 300
T = 288 * BS * 10
TRANSFER = topic0("Transfer")
ZERO = "0x" + "00" * 32


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def seed_minting_collection(store: Store) -> None:
    """40 минтов NFT: даёт и contract_activity (unique_tx), и mint_erc721 (unique_minters) в одном бакете."""
    await store.events.insert([
        Event("eth", (T + 10) // 12, T + 10, f"0x{i:064x}", 0, C1, TRANSFER, ZERO, f"0x{i:064x}", f"0x{i:064x}",
              "0x", None, 0)
        for i in range(40)
    ])
    await store.chain_state.set("eth", last_processed_block=1, last_processed_ts=T + 60, head_block=1, head_ts=T + 60)
    await store.buckets.upsert([
        Bucket("eth", C1, sig, T - i * BS, 1, 1, closed=True, source="import")
        for sig in ("contract_activity", "mint_erc721") for i in range(1, 289)
    ])


def build_engine(store: Store, pipeline, ignore: IgnoreList | None = None) -> DetectionEngine:
    from monitor.detectors.enrich import EnrichContext
    from tests.test_enrich import FakePool, chain_runtime

    baselines = BaselineService(store, BaselineConfig(), bucket_seconds=BS, chain_modes={"eth": ChainBaselineConfig()})
    detectors = [
        ContractActivityDetector(DetectorConfig(z=3, z_noisy=5, min_unique=30), baselines, "logs", BS),
        TokenMintDetector(DetectorConfig(z=3, z_noisy=5, min_unique_minters=20), baselines, BS),
    ]
    rollup = Rollup(store, chain="eth", bucket_seconds=BS, activity_mode="logs", mint=True, transfer_topic0=TRANSFER)
    ctx = EnrichContext(chain=chain_runtime(etherscan_chain_id=None), store=store, pool=FakePool(), etherscan=None,
                        tx_links=3, bucket_seconds=BS, now=lambda: T + 60)
    return DetectionEngine(chain="eth", store=store, rollup=rollup, baselines=baselines, detectors=detectors,
                           pipeline=pipeline, enrich_ctx=ctx, stale_after_sec=None, clock=lambda: T + 60,
                           ignore=ignore)


async def test_minting_collection_gives_one_message_not_two(store):
    from tests.test_engine import FakePipeline

    await seed_minting_collection(store)
    pipeline = FakePipeline()

    alerts = await build_engine(store, pipeline).tick()

    assert len(alerts) == 1 and len(pipeline.submitted) == 1
    (a,) = alerts
    assert a.signal == "mint_erc721"
    assert "contract_activity" in a.details["Также"]


def pool_with_nonce(nonce: int):
    from tests.test_enrich import FakePool

    class NoncePool(FakePool):
        async def call(self, method, params):
            if method == "eth_getTransactionCount":
                return hex(nonce)
            return await super().call(method, params)

    return NoncePool()


async def spike_of_senders(store: Store, senders: int = 40) -> None:
    """Block path: 40 разных кошельков вызвали C1 — это и всплеск S1, и кандидат в кластер свежих кошельков S7."""
    await store.events.insert([
        Event("eth", (T + 10) // 12, T + 10, f"0x{i:064x}", -1, C1, "0x12345678", None, None, None, "0x0",
              f"0x{i + 1:040x}", 1)
        for i in range(senders)
    ])
    await store.chain_state.set("eth", last_processed_block=1, last_processed_ts=T + 60, head_block=1, head_ts=T + 60)
    await store.buckets.upsert([
        Bucket("eth", C1, "contract_activity", T - i * BS, 1, 1, closed=True, source="import") for i in range(1, 289)
    ])


def block_path_engine(store: Store, pool) -> DetectionEngine:
    from monitor.alerts.pipeline import AlertPipeline
    from monitor.detectors.enrich import EnrichContext
    from monitor.detectors.fresh_wallets import FreshWalletClusterDetector
    from tests.test_enrich import chain_runtime

    baselines = BaselineService(store, BaselineConfig(), bucket_seconds=BS, chain_modes={"eth": ChainBaselineConfig()})
    detectors = [
        ContractActivityDetector(DetectorConfig(z=3, z_noisy=5, min_unique=30), baselines, "block", BS),
        FreshWalletClusterDetector(DetectorConfig(min_wallets=8), baselines, BS),
    ]
    rollup = Rollup(store, chain="eth", bucket_seconds=BS, activity_mode="block", mint=False, transfer_topic0=TRANSFER)
    ctx = EnrichContext(chain=chain_runtime(etherscan_chain_id=None), store=store, pool=pool, etherscan=None,
                        tx_links=3, bucket_seconds=BS, now=lambda: T + 60)
    return DetectionEngine(chain="eth", store=store, rollup=rollup, baselines=baselines, detectors=detectors,
                           pipeline=AlertPipeline([], cooldown_sec=1800), enrich_ctx=ctx, stale_after_sec=None,
                           clock=lambda: T + 60)


async def test_rejected_fresh_wallet_candidate_does_not_swallow_the_activity_spike(store):
    """S7 в evaluate — только предфильтр «отправителей не меньше восьми», подтверждает его обогащение. Склеенный с
    S1, он становился главным, и его отказ (SuppressAlert) уносил с собой подтверждённый всплеск активности."""
    await spike_of_senders(store)

    alerts = await block_path_engine(store, pool_with_nonce(100)).tick()      # у всех по сотне исходящих

    assert [a.signal for a in alerts] == ["contract_activity"]


async def test_confirmed_fresh_wallet_cluster_still_arrives(store):
    await spike_of_senders(store)

    alerts = await block_path_engine(store, pool_with_nonce(0)).tick()

    assert sorted(a.signal for a in alerts) == ["contract_activity", "fresh_wallet_cluster"]


async def test_ignored_primary_does_not_swallow_the_allowed_signal(store):
    """Если специальный сигнал в чёрном списке, общий обязан дойти сам, а не исчезнуть вместе с ним."""
    from tests.test_engine import FakePipeline

    await seed_minting_collection(store)
    ignore = IgnoreList([IgnoreRule.model_validate({"address": C1, "signals": ["mint_erc721"]})])
    pipeline = FakePipeline()

    alerts = await build_engine(store, pipeline, ignore=ignore).tick()

    assert [a.signal for a in alerts] == ["contract_activity"]
    assert "Также" not in alerts[0].details
