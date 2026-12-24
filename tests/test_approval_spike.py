"""S5 approval_spike: всплеск уникальных owner, выдавших Approval одному spender'у; флаг «возможный дрейнер»."""

from __future__ import annotations

import pytest

from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, DetectorConfig
from monitor.detectors.approval_spike import ApprovalSpikeDetector
from monitor.detectors.enrich import EnrichContext
from monitor.models import Baseline, Bucket
from monitor.store import Store
from tests.test_enrich import FakePool, chain_runtime

SPENDER = "0x" + "51" * 20


def bucket(value: float, signal: str = "approval_spike", start: int = 3000) -> Bucket:
    return Bucket(chain="eth", contract=SPENDER, signal=signal, bucket_start=start, value=value,
                  events_count=int(value))


def baseline(mean: float, std: float) -> Baseline:
    return Baseline(mean=mean, std=std, n=288, mode="rolling", slot=-1)


@pytest.fixture
def baselines() -> BaselineService:
    return BaselineService(store=None, cfg=BaselineConfig(noise_floor=200, std_floor=1.0), bucket_seconds=300,
                           chain_modes={"eth": ChainBaselineConfig()})


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def detector(baselines: BaselineService, **cfg) -> ApprovalSpikeDetector:
    return ApprovalSpikeDetector(DetectorConfig(**{"z": 3, "z_noisy": 5, "min_unique_owners": 20, **cfg}), baselines,
                                 bucket_seconds=300)


def ctx(store: Store, pool: FakePool) -> EnrichContext:
    return EnrichContext(chain=chain_runtime(etherscan_chain_id=None), store=store, pool=pool, etherscan=None,
                         tx_links=3, bucket_seconds=300, now=lambda: 1_800_000_000)


def test_fires_on_owner_spike_for_spender(baselines):
    alert = detector(baselines).evaluate(bucket(100), baseline(mean=10, std=20))

    assert alert is not None
    assert alert.signal == "approval_spike" and alert.contract == SPENDER
    assert alert.metric == "unique_owners" and alert.value == 100
    assert alert.z == pytest.approx(4.5)


def test_silent_below_min_unique_owners(baselines):
    assert detector(baselines).evaluate(bucket(19), baseline(mean=0, std=0)) is None


def test_silent_below_z_threshold(baselines):
    assert detector(baselines).evaluate(bucket(100), baseline(mean=50, std=20)) is None


def test_silent_without_baseline(baselines):
    assert detector(baselines).evaluate(bucket(1000), None) is None


def test_ignores_other_signals(baselines):
    assert detector(baselines).evaluate(bucket(1000, signal="contract_activity"), baseline(1, 1)) is None


async def test_enrich_flags_contract_spender_without_verification(store, baselines):
    alert = detector(baselines).evaluate(bucket(100), baseline(10, 20))
    pool = FakePool(code="0x6001")

    await detector(baselines).enrich(alert, ctx(store, pool))

    assert alert.flags["spender"] == "контракт"
    # Без ключа Etherscan верификация неизвестна — это не повод объявлять дрейнера.
    assert "verified" not in alert.flags
    assert "дрейнер" not in alert.flags.get("риск", "")


async def test_enrich_marks_eoa_spender_as_possible_drainer(store, baselines):
    alert = detector(baselines).evaluate(bucket(100), baseline(10, 20))
    pool = FakePool(code="0x")

    await detector(baselines).enrich(alert, ctx(store, pool))

    assert alert.flags["spender"] == "EOA"
    assert alert.flags["риск"] == "возможный дрейнер"


async def test_enrich_lists_top_tokens_of_the_bucket(store, baselines):
    from monitor.models import Event
    from monitor.topics import topic0

    token = "0x" + "77" * 20
    events = [
        Event("eth", 10, 3000 + i, f"0x{i:064x}", i, token, topic0("Approval"), "0x" + f"{i:064x}",
              "0x" + SPENDER[2:].rjust(64, "0"), None, "0x", None, 0)
        for i in range(3)
    ]
    await store.events.insert(events)
    alert = detector(baselines).evaluate(bucket(100), baseline(10, 20))

    await detector(baselines).enrich(alert, ctx(store, FakePool()))

    assert token[:10] in alert.details["Токены"]
    assert len(alert.tx_hashes) == 3
