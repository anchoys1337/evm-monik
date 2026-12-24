"""Бакеты (разреженные, нет строки = 0) и baseline: rolling по 288 бакетам, hour_of_week по слотам, порог истории.

Делитель baseline — число бакетов, которые монитор реально наблюдал, поэтому тесты на полное окно помечают его
наблюдённым (watching). Само это правило проверяет test_baseline_coverage.py.
"""

from __future__ import annotations

import math

import pytest

from monitor.baseline.service import BaselineService, slot_of
from monitor.config_schema import BaselineConfig, ChainBaselineConfig
from monitor.models import Bucket
from monitor.store import Store

BS = 300
DAY = 86400
WEEK = 7 * DAY
C1 = "0x" + "11" * 20
C2 = "0x" + "22" * 20


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def bucket(contract: str, start: int, value: float, closed: bool = True, signal: str = "contract_activity",
           source: str = "live") -> Bucket:
    return Bucket(chain="eth", contract=contract, signal=signal, bucket_start=start, value=value, events_count=int(value),
                  extra={}, closed=closed, source=source)


FILLER = "0x" + "ff" * 20      # посторонний контракт: его бакеты говорят «монитор в это время смотрел»


async def watching(store: Store, start: int, count: int, step: int = BS, signal: str = "contract_activity") -> None:
    """Отметка «монитор наблюдал эти бакеты»: делитель baseline — их число, а не размер окна."""
    await store.buckets.upsert([bucket(FILLER, start + i * step, 0, signal=signal) for i in range(count)])


def service(store: Store, mode: str = "rolling", weeks: int = 3, **cfg) -> BaselineService:
    return BaselineService(store, BaselineConfig(**cfg), bucket_seconds=BS,
                           chain_modes={"eth": ChainBaselineConfig(mode=mode, weeks=weeks)})


# --- репозиторий ---------------------------------------------------------------------------------

async def test_bucket_upsert_and_get(store):
    await store.buckets.upsert([bucket(C1, 300, 5, closed=False)])
    await store.buckets.upsert([bucket(C1, 300, 7, closed=False)])

    b = await store.buckets.get("eth", C1, "contract_activity", 300)
    assert b.value == 7 and b.closed is False and b.source == "live"


async def test_close_buckets_that_ended_before_ts(store):
    await store.buckets.upsert([bucket(C1, 0, 1, closed=False), bucket(C1, 300, 1, closed=False), bucket(C1, 600, 1, closed=False)])

    closed = await store.buckets.close_ended(chain="eth", last_ts=650, bucket_seconds=BS)

    assert closed == 2
    states = {b.bucket_start: b.closed for b in await store.buckets.window("eth", "contract_activity", 0, 900, closed_only=False)}
    assert states == {0: True, 300: True, 600: False}


async def test_window_returns_only_closed_by_default(store):
    await store.buckets.upsert([bucket(C1, 0, 1), bucket(C1, 300, 2, closed=False), bucket(C2, 600, 3)])

    starts = [(b.contract, b.bucket_start) for b in await store.buckets.window("eth", "contract_activity", 0, 900)]

    assert starts == [(C1, 0), (C2, 600)]


async def test_first_bucket_start(store):
    assert await store.buckets.first_start("eth", "contract_activity") is None
    await store.buckets.upsert([bucket(C1, 900, 1), bucket(C2, 300, 1), bucket(C1, 600, 1, signal="mint_erc20")])

    assert await store.buckets.first_start("eth", "contract_activity") == 300


async def test_delete_older_than(store):
    await store.buckets.upsert([bucket(C1, 0, 1), bucket(C1, 300, 1)])

    assert await store.buckets.delete_older_than("eth", 300) == 1


# --- slot «час недели» --------------------------------------------------------------------------

def test_slot_of_is_weekday_times_24_plus_hour_utc():
    # 1970-01-01 00:00 UTC — четверг (weekday 3) → слот 72.
    assert slot_of(0) == 3 * 24
    assert slot_of(3600 * 5) == 3 * 24 + 5
    assert slot_of(4 * DAY) == 0                    # понедельник 00:00
    assert slot_of(4 * DAY + WEEK + 3599) == 0      # та же неделя-позиция, тот же час
    assert slot_of(4 * DAY + 3600) == 1


# --- rolling --------------------------------------------------------------------------------------

async def test_rolling_baseline_treats_missing_buckets_as_zero(store):
    ref = 288 * BS  # оцениваем бакет, окно — 288 бакетов до него
    await watching(store, ref - 288 * BS, 288)
    await store.buckets.upsert([bucket(C1, ref - BS, 288), bucket(C1, ref - 2 * BS, 288)])

    baselines = await service(store).compute("eth", "contract_activity", ref)

    b = baselines[C1]
    assert b.mean == pytest.approx(2.0)          # 576 / 288
    assert b.n == 288
    assert b.std == pytest.approx(math.sqrt((288 * 288 * 2) / 288 - 4.0))


async def test_rolling_baseline_ignores_open_buckets_and_the_evaluated_bucket(store):
    ref = 288 * BS
    await watching(store, ref - 288 * BS, 288)
    await store.buckets.upsert([bucket(C1, ref, 1000), bucket(C1, ref - BS, 288, closed=False), bucket(C1, ref - 2 * BS, 288)])

    b = (await service(store).compute("eth", "contract_activity", ref))[C1]

    assert b.mean == pytest.approx(1.0)


async def test_rolling_baseline_window_is_exactly_24h_before_bucket(store):
    ref = 1000 * BS
    await watching(store, ref - 288 * BS, 288)
    await store.buckets.upsert([bucket(C1, ref - 288 * BS, 288), bucket(C1, ref - 289 * BS, 288_000)])

    b = (await service(store).compute("eth", "contract_activity", ref))[C1]

    assert b.mean == pytest.approx(1.0)


async def test_contract_without_rows_has_no_entry(store):
    baselines = await service(store).compute("eth", "contract_activity", 288 * BS)

    assert baselines == {}


# --- hour_of_week ---------------------------------------------------------------------------------

async def test_hour_of_week_uses_same_slot_in_previous_weeks(store):
    ref = 4 * DAY + 10 * WEEK + 9 * 3600  # понедельник 09:00
    for w in (1, 2, 3):
        await watching(store, ref - w * WEEK, 12)          # все 12 бакетов слота наблюдались
    rows = []
    for w in (1, 2, 3):
        rows.append(bucket(C1, ref - w * WEEK, 36))               # тот же слот, 36 в одном бакете из 12
        rows.append(bucket(C1, ref - w * WEEK + 3600, 999))       # соседний час — другой слот
    await store.buckets.upsert(rows)

    b = (await service(store, mode="hour_of_week", weeks=3).compute("eth", "contract_activity", ref))[C1]

    assert b.n == 36            # 3 недели × 12 бакетов в часе
    assert b.mean == pytest.approx(3.0)
    assert b.slot == slot_of(ref)


async def test_hour_of_week_ignores_data_older_than_weeks(store):
    ref = 4 * DAY + 10 * WEEK + 9 * 3600
    await store.buckets.upsert([bucket(C1, ref - 4 * WEEK, 3600)])

    baselines = await service(store, mode="hour_of_week", weeks=3).compute("eth", "contract_activity", ref)

    assert baselines == {}


# --- достаточно ли истории ------------------------------------------------------------------------

async def test_rolling_history_requires_min_buckets_observed(store):
    svc = service(store, min_buckets=12)
    await watching(store, 0, 11)

    assert await svc.has_history("eth", "contract_activity", now=11 * BS) is False

    await watching(store, 11 * BS, 1)

    assert await svc.has_history("eth", "contract_activity", now=12 * BS) is True


async def test_rolling_history_is_not_satisfied_by_one_old_bucket(store):
    """Перезапуск после простоя: в окне два бакета, статистики по двум точкам нет, а порог считался набранным.

    min_buckets в конфиге описан как «минимум закрытых бакетов истории», но мерилось время от первого бакета
    до now. После суточного перерыва один старый бакет открывал детекторам дорогу, и норма бралась с двух
    наблюдений — ровно та ситуация, в которой монитор заливал алертами после включения.
    """
    svc = service(store, min_buckets=12)
    now = 600 * BS
    await store.buckets.upsert([bucket(C1, 0, 1)])                    # наблюдение двухдневной давности
    await watching(store, now - 2 * BS, 2)

    assert await svc.has_history("eth", "contract_activity", now=now) is False

    await watching(store, now - 12 * BS, 10)                          # добрали час наблюдений подряд

    assert await svc.has_history("eth", "contract_activity", now=now) is True


async def test_hour_of_week_history_requires_min_weeks_of_coverage(store):
    svc = service(store, mode="hour_of_week", min_weeks=3)
    await store.buckets.upsert([bucket(C1, 0, 1)])

    assert await svc.has_history("eth", "contract_activity", now=3 * WEEK - 1) is False
    assert await svc.has_history("eth", "contract_activity", now=3 * WEEK) is True


async def test_no_buckets_means_no_history(store):
    assert await service(store).has_history("eth", "contract_activity", now=10**9) is False


# --- материализация -------------------------------------------------------------------------------

async def test_refresh_writes_baselines_table(store):
    ref = 288 * BS
    await watching(store, ref - 288 * BS, 288)
    await store.buckets.upsert([bucket(C1, ref - BS, 288)])

    await service(store).refresh("eth", "contract_activity", ref)

    row = await store.db.fetchone("SELECT mode, slot, mean, n FROM baselines WHERE chain='eth' AND contract=?", (C1,))
    assert row["mode"] == "rolling" and row["slot"] == -1 and row["mean"] == pytest.approx(1.0) and row["n"] == 288
