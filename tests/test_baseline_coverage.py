"""Baseline считается по фактически наблюдённому окну, а не по номинальным 288 бакетам, плюс чёрный список."""

from __future__ import annotations

import pytest

from monitor.baseline.service import ROLLING_BUCKETS, BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig
from monitor.models import Bucket
from monitor.store import Store

BS = 300
USDT = "0x" + "dd" * 20
OTHER = "0x" + "ee" * 20
HOUR = 3600


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def service(store: Store, mode: str = "rolling", weeks: int = 3) -> BaselineService:
    modes = {"eth": ChainBaselineConfig(mode=mode, weeks=weeks)}
    return BaselineService(store, BaselineConfig(noise_floor=200, std_floor=1.0), BS, modes)


async def fill(store: Store, values: list[float], start: int, contract: str = USDT,
               signal: str = "contract_activity") -> None:
    await store.buckets.upsert([
        Bucket(chain="eth", contract=contract, signal=signal, bucket_start=start + i * BS, value=v,
               events_count=int(v), closed=True)
        for i, v in enumerate(values)
    ])


async def test_mean_uses_observed_window_not_the_nominal_one(store):
    """Два часа наблюдений — среднее по 24 бакетам. Иначе оно занижено в 12 раз, и норма выглядит всплеском."""
    ref = 1_000_000 + 24 * BS
    await fill(store, [500.0] * 24, start=1_000_000)

    baselines = await service(store).compute("eth", "contract_activity", ref)

    assert baselines[USDT].mean == pytest.approx(500.0)
    assert baselines[USDT].n == 24


async def test_normal_load_does_not_look_like_a_spike(store):
    """Регресс на реальный случай: USDT с 618 отправителями при обычных 500 — это не аномалия."""
    ref = 1_000_000 + 24 * BS
    await fill(store, [500.0 + (i % 7 - 3) * 40 for i in range(24)], start=1_000_000)  # обычные колебания ±20%
    svc = service(store)

    baseline = (await svc.compute("eth", "contract_activity", ref))[USDT]

    assert svc.zscore(618, baseline) < 3


async def test_full_window_keeps_nominal_size(store):
    start = 1_000_000
    ref = start + (ROLLING_BUCKETS + 50) * BS
    await fill(store, [10.0] * (ROLLING_BUCKETS + 50), start=start)

    baselines = await service(store).compute("eth", "contract_activity", ref)

    assert baselines[USDT].n == ROLLING_BUCKETS


async def test_contract_silent_while_the_chain_is_watched_counts_zeros(store):
    """Молчание контракта при работающем мониторе — настоящий ноль, и это часть его нормы."""
    ref = 1_000_000 + 24 * BS
    await fill(store, [100.0] * 12, start=1_000_000)                      # цель активна только в первой половине
    await fill(store, [1.0] * 24, start=1_000_000, contract=OTHER)        # сеть наблюдалась все 24 бакета

    baselines = await service(store).compute("eth", "contract_activity", ref)

    assert baselines[USDT].n == 24
    assert baselines[USDT].mean == pytest.approx(50.0)


async def test_gaps_in_observation_are_not_counted_as_zeros(store):
    """Монитор с перерывами: 12 бакетов, разбросанных по суткам, — это 12 наблюдений, а не 288.

    Реальный случай: Universal Router, мост Relay и депозитный контракт Coinbase давали z от 4 до 10 только
    потому, что сумма делилась на номинальные 288 бакетов, хотя монитор наблюдал двенадцать.
    """
    ref = 1_000_000 + ROLLING_BUCKETS * BS
    await store.buckets.upsert([                                   # обычные колебания вокруг 50, иначе std = 0
        Bucket(chain="eth", contract=USDT, signal="contract_activity", bucket_start=1_000_000 + i * 20 * BS,
               value=50.0 + (i % 4 - 1.5) * 8, events_count=50, closed=True)
        for i in range(12)
    ])

    baselines = await service(store).compute("eth", "contract_activity", ref)

    assert baselines[USDT].n == 12
    assert baselines[USDT].mean == pytest.approx(50.0)
    assert service(store).zscore(60, baselines[USDT]) < 3      # 60 при обычных 50 — не аномалия


async def test_hour_of_week_also_uses_observed_weeks(store):
    week = 7 * 86400
    start = 1_000_000
    ref = start + week + 12 * BS
    await fill(store, [20.0] * 12, start=start)
    await fill(store, [20.0] * 12, start=start + week)

    baselines = await service(store, mode="hour_of_week", weeks=3).compute("eth", "contract_activity", ref)

    assert baselines[USDT].n <= 2 * (HOUR // BS)          # наблюдали две недели, а не три
    assert baselines[USDT].mean == pytest.approx(20.0, rel=0.3)
