"""Расчёт baseline по разреженным бакетам: отсутствующий бакет = 0.

rolling: окно из 288 бакетов (24 ч при 5-минутных) строго до оцениваемого бакета.
hour_of_week: бакеты того же слота «час недели» за последние N недель (12 бакетов на слот в неделю).
Порог истории: покрытие наблюдений по сети/сигналу — от первого закрытого бакета до now.

Делитель — число бакетов, которые монитор реально наблюдал, а не размер окна. Недостающий бакет это не ноль, а
время, когда никто не смотрел, и делить на него нельзя. Считается по сети целиком: бакет есть хоть у одного
контракта — значит смотрели, и молчание остальных в нём это настоящий ноль.

Цена ошибки здесь высокая. Монитор в realtime-режиме работает с перерывами, и на боевых данных окно eth в 164
бакета содержало всего двенадцать наблюдённых. Среднее занижалось в тринадцать раз, и Universal Router, мост
Relay и депозитный контракт Coinbase давали z от 4 до 10 на своей обычной нагрузке. С честным делителем те же
бакеты дают z от -0.1 до 2.1, то есть ниже любого порога.
"""

from __future__ import annotations

import math
from typing import Mapping

from monitor.config_schema import BaselineConfig, ChainBaselineConfig
from monitor.models import Baseline
from monitor.store import Store

DAY = 86400
WEEK = 7 * DAY
ROLLING_BUCKETS = 288


def slot_of(ts: int) -> int:
    """weekday(UTC, Mon=0) * 24 + hour."""
    return (((ts // DAY) + 3) % 7) * 24 + (ts % DAY) // 3600


def _stats(total: float, sq: float, n: int, mode: str, slot: int) -> Baseline:
    mean = total / n
    var = max(sq / n - mean * mean, 0.0)
    return Baseline(mean=mean, std=math.sqrt(var), n=n, mode=mode, slot=slot)


class BaselineService:
    def __init__(self, store: Store, cfg: BaselineConfig, bucket_seconds: int,
                 chain_modes: Mapping[str, ChainBaselineConfig]):
        self._store = store
        self.cfg = cfg
        self._bs = bucket_seconds
        self._modes = dict(chain_modes)

    def mode_of(self, chain: str) -> ChainBaselineConfig:
        return self._modes.get(chain) or ChainBaselineConfig()

    async def compute(self, chain: str, signal: str, ref_start: int) -> dict[str, Baseline]:
        """Baseline всех контрактов сети для бакета, начинающегося в ref_start. Сам бакет в окно не входит."""
        mode = self.mode_of(chain)
        if mode.mode == "hour_of_week":
            slot = slot_of(ref_start)
            nominal = mode.weeks * (3600 // self._bs)
            start = ref_start - mode.weeks * WEEK
            observed = await self._store.buckets.observed_count(chain, signal, start, ref_start, slot=slot)
            n = max(1, min(nominal, observed))
            sums = await self._store.buckets.sums_for_slot(chain, signal, slot, start, ref_start)
            return {c: _stats(s, sq, n, "hour_of_week", slot) for c, (s, sq, _) in sums.items()}
        start = ref_start - ROLLING_BUCKETS * self._bs
        observed = await self._store.buckets.observed_count(chain, signal, start, ref_start)
        n = max(1, min(ROLLING_BUCKETS, observed))
        sums = await self._store.buckets.sums_for_window(chain, signal, start, ref_start)
        return {c: _stats(s, sq, n, "rolling", -1) for c, (s, sq, _) in sums.items()}

    async def has_history(self, chain: str, signal: str, now: int) -> bool:
        """Хватает ли истории, чтобы детекторам с baseline было на что опираться.

        rolling считает наблюдённые бакеты окна, а не время от первого бакета до now: после перерыва в работе
        один старый бакет означал бы «история есть», хотя норма взялась бы с двух точек. hour_of_week остаётся
        на покрытии по времени — там окно это недели, и мерить их бакетами без данных было бы гаданием.
        """
        mode = self.mode_of(chain)
        if mode.mode == "hour_of_week":
            first = await self._store.buckets.first_start(chain, signal)
            return first is not None and now - first >= self.cfg.min_weeks * WEEK
        start = now - ROLLING_BUCKETS * self._bs
        return await self._store.buckets.observed_count(chain, signal, start, now) >= self.cfg.min_buckets

    def is_noisy(self, baseline: Baseline) -> bool:
        return baseline.mean > self.cfg.noise_floor

    def zscore(self, value: float, baseline: Baseline) -> float:
        return (value - baseline.mean) / max(baseline.std, self.cfg.std_floor)

    async def refresh(self, chain: str, signal: str, ref_start: int, now: int | None = None) -> dict[str, Baseline]:
        baselines = await self.compute(chain, signal, ref_start)
        await self._store.baselines.upsert(chain, signal, baselines, now=now)
        return baselines
