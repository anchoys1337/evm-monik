"""Детекторы S1/S2 на синтетических бакетах: z >= порога и unique >= минимума; молчат без baseline."""

from __future__ import annotations

import pytest

from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, DetectorConfig
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.token_mint import TokenMintDetector
from monitor.models import Baseline, Bucket

C1 = "0x" + "11" * 20


def bucket(value: float, signal: str = "contract_activity", start: int = 3000) -> Bucket:
    return Bucket(chain="eth", contract=C1, signal=signal, bucket_start=start, value=value, events_count=int(value))


def baseline(mean: float, std: float) -> Baseline:
    return Baseline(mean=mean, std=std, n=288, mode="rolling", slot=-1)


@pytest.fixture
def baselines() -> BaselineService:
    return BaselineService(store=None, cfg=BaselineConfig(noise_floor=200, std_floor=1.0), bucket_seconds=300,
                           chain_modes={"eth": ChainBaselineConfig()})


def activity(baselines: BaselineService, mode: str = "logs", **cfg) -> ContractActivityDetector:
    return ContractActivityDetector(DetectorConfig(**{"z": 3, "z_noisy": 5, "min_unique": 30, **cfg}), baselines,
                                    activity_mode=mode, bucket_seconds=300)


def mint(baselines: BaselineService, **cfg) -> TokenMintDetector:
    return TokenMintDetector(DetectorConfig(**{"z": 3, "z_noisy": 5, "min_unique_minters": 20, **cfg}), baselines,
                             bucket_seconds=300)


def test_mint_signals_can_be_narrowed_to_erc721(baselines):
    """Минт взаимозаменяемого токена — это выпуск или оборачивание; NFT-коллекции при этом нужны."""
    det = mint(baselines, signals=["mint_erc721"])

    assert det.signals == ("mint_erc721",)
    assert det.evaluate(bucket(100, signal="mint_erc20"), baseline(mean=1, std=2)) is None
    assert det.evaluate(bucket(100, signal="mint_erc721"), baseline(mean=1, std=2)) is not None


def test_mint_keeps_both_signals_by_default(baselines):
    assert mint(baselines).signals == ("mint_erc20", "mint_erc721")


def test_unknown_mint_signal_is_rejected(baselines):
    """Опечатка в config.yaml должна ронять старт, а не тихо выключать сигнал."""
    with pytest.raises(ValueError, match="mint"):
        mint(baselines, signals=["mint_erc20", "mint_erc999"])


def test_activity_fires_when_z_and_min_unique_pass(baselines):
    alert = activity(baselines).evaluate(bucket(100), baseline(mean=10, std=20))

    assert alert is not None
    assert alert.signal == "contract_activity" and alert.contract == C1
    assert alert.metric == "unique_tx" and alert.value == 100
    assert alert.mean == 10 and alert.std == 20 and alert.z == pytest.approx(4.5)
    assert alert.bucket_start == 3000 and alert.bucket_seconds == 300


def test_activity_block_mode_reports_unique_senders(baselines):
    alert = activity(baselines, mode="block").evaluate(bucket(100), baseline(10, 20))

    assert alert.metric == "unique_senders"


def test_activity_silent_without_baseline(baselines):
    assert activity(baselines).evaluate(bucket(1000), None) is None


def test_activity_silent_below_min_unique_even_with_huge_z(baselines):
    assert activity(baselines).evaluate(bucket(29), baseline(mean=0, std=0)) is None


def test_activity_silent_below_z_threshold(baselines):
    assert activity(baselines).evaluate(bucket(100), baseline(mean=50, std=20)) is None  # z = 2.5


def test_activity_noisy_contract_needs_higher_z(baselines):
    noisy = baseline(mean=1000, std=100)

    assert activity(baselines).evaluate(bucket(1400), noisy) is None        # z = 4 < 5
    assert activity(baselines).evaluate(bucket(1600), noisy) is not None    # z = 6


def test_std_floor_prevents_infinite_z(baselines):
    alert = activity(baselines).evaluate(bucket(40), baseline(mean=1, std=0))

    assert alert is not None and alert.z == pytest.approx(39.0)


def test_activity_ignores_buckets_of_other_signals(baselines):
    assert activity(baselines).evaluate(bucket(100, signal="mint_erc20"), baseline(10, 20)) is None


def test_mint_fires_for_erc20_and_erc721_signals(baselines):
    d = mint(baselines)

    erc20 = d.evaluate(bucket(50, signal="mint_erc20"), baseline(2, 3))
    erc721 = d.evaluate(bucket(50, signal="mint_erc721"), baseline(2, 3))

    assert erc20.signal == "mint_erc20" and erc721.signal == "mint_erc721"
    assert erc20.metric == "unique_minters" and erc20.value == 50


def test_mint_silent_below_min_unique_minters(baselines):
    assert mint(baselines).evaluate(bucket(19, signal="mint_erc20"), baseline(0, 0)) is None


def test_mint_silent_without_baseline(baselines):
    assert mint(baselines).evaluate(bucket(500, signal="mint_erc721"), None) is None


def test_detectors_declare_signals():
    assert ContractActivityDetector.signals == ("contract_activity",)
    assert TokenMintDetector.signals == ("mint_erc20", "mint_erc721")
