"""Движок оценки одной сети: rollup → baseline → детекторы → pipeline.

Оценивается каждый обновлённый бакет, включая открытый (частичное значение <= полного, ложных срабатываний это
не добавляет, зато алерт приходит раньше); повторы гасит cooldown pipeline. Baseline материализуется в таблицу
при закрытии бакета. В live-режиме бакеты старше stale_after_sec пропускаются (после долгого простоя).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict
from typing import Any, Callable

from monitor.aggregate.rollup import Rollup
from monitor.baseline.service import BaselineService
from monitor.detectors.base import BucketDetector, EventDetector
from monitor.detectors.ignore import IgnoreList
from monitor.drops import DropLog
from monitor.models import Alert, Bucket, Event
from monitor.mutes import Blocklist, Verdict
from monitor.store import Store

log = logging.getLogger("monitor.detectors")

# Сигналы, которые говорят только «на контракте что-то происходит». Специальный сигнал говорит, что именно,
# поэтому при склейке главным становится он: иначе ключ дедупа прыгал бы между сигналами от бакета к бакету,
# и cooldown не работал бы.
GENERIC_SIGNALS = ("contract_activity",)


def merge_by_contract(alerts: list[Alert]) -> list[Alert]:
    """Алерты об одном контракте в одном бакете — это одно событие, увиденное с разных сторон.

    Коллекция на минт-ауте даёт и contract_activity, и mint_erc721: два сообщения об одном и том же. Склеиваем
    в одно, метрики проигравших уходят в детали, так что ничего не теряется. Главным остаётся специальный
    сигнал — его обогащение (например доля платных минтов) как раз и объясняет событие.
    """
    groups: dict[tuple[str, str, int], list[Alert]] = defaultdict(list)
    for alert in alerts:
        groups[(alert.chain, alert.contract, alert.bucket_start)].append(alert)

    merged: list[Alert] = []
    for group in groups.values():
        if len(group) == 1:
            merged.append(group[0])
            continue
        group.sort(key=lambda a: (a.signal in GENERIC_SIGNALS, -(a.z or 0.0), a.signal))
        primary, *rest = group
        primary.details["Также"] = "; ".join(f"{a.signal}: {a.metric} {a.value:g}" for a in rest)
        log.info("[%s] %s: склеено с %s", primary.chain, primary.signal, ", ".join(a.signal for a in rest))
        merged.append(primary)
    return merged


class DetectionEngine:
    def __init__(self, chain: str, store: Store, rollup: Rollup, baselines: BaselineService,
                 detectors: list[BucketDetector], pipeline: Any, enrich_ctx: Any, *,
                 stale_after_sec: int | None, clock: Callable[[], float] = time.time,
                 ignore: IgnoreList | None = None, blocklist: Blocklist | None = None, drops: DropLog | None = None):
        self.chain = chain
        self._store = store
        self._rollup = rollup
        self._baselines = baselines
        self._detectors = list(detectors)
        self._pipeline = pipeline
        self._ctx = enrich_ctx
        self._stale_after = stale_after_sec or None
        self._clock = clock
        self._bs = rollup._bs
        self._ignore = ignore or IgnoreList([])
        # Блоклист сети — правила файла, их выключения и глушения со страницы. Без него (replay, старые тесты)
        # действует только статический список.
        self._blocklist = blocklist
        self._drops = drops
        self._silent_signals: set[str] = set()
        self._event_detectors: list[EventDetector] = []
        self._event_alerts: asyncio.Queue[tuple[Alert, EventDetector]] = asyncio.Queue()
        self._unfinished_event_alerts = 0

    def add_event_detector(self, detector: EventDetector) -> None:
        self._event_detectors.append(detector)

    async def on_events(self, events: list[Event]) -> list[Alert]:
        """Обнаружение и отправка подряд, результат — принятые pipeline алерты. Так работает replay: ему важен
        счёт, а не время. В live ингестер зовёт queue_events."""
        submitted: list[Alert] = []
        for alert, detector in await self._detect_events(events):
            if await self._submit(alert, detector):
                submitted.append(alert)
        return submitted

    async def queue_events(self, events: list[Event]) -> None:
        """Live: ингестер ждёт только обнаружения, обогащение и отправку делает run_event_alerts.

        Обогащение ходит в OpenSea (до 15 с), DexScreener (до 10 с) и RPC. Пока ingest ждал его внутри батча,
        росло отставание, а в realtime-режиме отставание сверх max_lag_blocks не догоняется, а пропускается: у
        Robinhood это 600 блоков, минута. Три медленных алерта подряд — и блоки со всеми их алертами потеряны молча.
        Сами детекторы по-прежнему видят батчи строго по очереди: их состояние меняется только здесь.
        """
        for pair in await self._detect_events(events):
            self._unfinished_event_alerts += 1
            self._event_alerts.put_nowait(pair)

    @property
    def pending_event_alerts(self) -> int:
        """Найдены, но ещё не прошли pipeline: ждут в очереди или обогащаются."""
        return self._unfinished_event_alerts

    async def run_event_alerts(self) -> None:
        """Одна задача на сеть: алерты уходят в том порядке, в каком найдены, и не соревнуются за RPC."""
        while True:
            alert, detector = await self._event_alerts.get()
            try:
                await self._submit(alert, detector)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 — один сломанный алерт не должен останавливать остальные
                log.exception("[%s] %s %s: отправка алерта не удалась", self.chain, alert.signal, alert.contract)
            finally:
                self._unfinished_event_alerts -= 1
                self._event_alerts.task_done()

    async def drain_event_alerts(self) -> None:
        await self._event_alerts.join()

    async def _detect_events(self, events: list[Event]) -> list[tuple[Alert, EventDetector]]:
        found: list[tuple[Alert, EventDetector]] = []
        for detector in self._event_detectors:
            try:
                alerts = await detector.on_events(events)
            except Exception:  # noqa: BLE001 — детектор не должен ронять ingest
                log.exception("[%s] детектор %s упал на батче событий", self.chain, detector.name)
                continue
            found.extend((alert, detector) for alert in alerts if not self._blocked(alert))
        return found

    async def on_tick(self, head_block: int) -> list[Alert]:
        submitted: list[Alert] = []
        for detector in self._event_detectors:
            try:
                alerts = await detector.on_tick(head_block)
            except Exception:  # noqa: BLE001
                log.exception("[%s] детектор %s упал в on_tick", self.chain, detector.name)
                continue
            for alert in alerts or []:
                if await self._submit(alert, detector):
                    submitted.append(alert)
        return submitted

    def _verdict(self, alert: Alert) -> Verdict | None:
        if self._blocklist is not None:
            return self._blocklist.verdict(alert.contract, alert.signal)
        if self._ignore.blocks(alert.contract, alert.signal):
            return Verdict("ignore", self._ignore.label_of(alert.contract) or "правило config.yaml")
        return None

    def _blocked(self, alert: Alert) -> bool:
        verdict = self._verdict(alert)
        if verdict is None:
            return False
        if self._drops is not None:
            self._drops.add_alert(alert, verdict.reason, verdict.detail)
        log.debug("[%s] %s %s: %s (%s), алерт не отправлен", self.chain, alert.signal, alert.contract, verdict.reason,
                  verdict.detail)
        return True

    async def _submit(self, alert: Alert, detector: Any) -> bool:
        # Фильтр стоит здесь, а не в детекторах: через _submit проходят и бакетные, и событийные алерты, так что
        # один список закрывает все сигналы сразу и не требует правок в каждом новом детекторе. Здесь же повторная
        # проверка событийных: глушение, добавленное, пока алерт ждал обогащения, срабатывает.
        if self._blocked(alert):
            return False
        if self._pipeline is None:
            log.info("[%s] ALERT (без каналов) %s %s %s=%g", self.chain, alert.signal, alert.contract, alert.metric,
                     alert.value)
            return True
        outcome = await self._pipeline.submit(alert, enrich=self._enricher(detector))
        return outcome is not None

    async def tick(self) -> list[Alert]:
        result = await self._rollup.tick()
        if not result.updated:
            return []
        now = self._clock()
        submitted: list[Alert] = []
        by_signal: dict[str, list[Bucket]] = defaultdict(list)
        for bucket in result.updated:
            by_signal[bucket.signal].append(bucket)

        pending: list[tuple[Alert, Any]] = []
        for signal, buckets in by_signal.items():
            detectors = [d for d in self._detectors if signal in d.signals]
            if not detectors:
                continue
            if not await self._baselines.has_history(self.chain, signal, now=int(result.last_ts)):
                if signal not in self._silent_signals:
                    log.info("[%s] %s: недостаточно истории бакетов, детекторы с baseline молчат", self.chain, signal)
                    self._silent_signals.add(signal)
                detectors = [d for d in detectors if not d.needs_baseline]
                if not detectors:
                    continue
            else:
                self._silent_signals.discard(signal)
            for ref_start in sorted({b.bucket_start for b in buckets}):
                if self._stale_after and now - (ref_start + self._bs) > self._stale_after:
                    log.debug("[%s] %s: бакет %d устарел, пропускаю", self.chain, signal, ref_start)
                    continue
                baselines = await self._baselines.compute(self.chain, signal, ref_start)
                if ref_start in result.closed_starts:
                    await self._store.baselines.upsert(self.chain, signal, baselines)
                for bucket in (b for b in buckets if b.bucket_start == ref_start):
                    baseline = baselines.get(bucket.contract)
                    for detector in detectors:
                        alert = detector.evaluate(bucket, baseline)
                        # Чёрный список и глушение применяются до склейки: иначе запрещённый сигнал, став
                        # главным, унёс бы с собой разрешённый.
                        if alert is not None and not self._blocked(alert):
                            pending.append((alert, detector))

        by_alert = {a.id: d for a, d in pending}
        mergeable = [a for a, d in pending if not d.confirmed_by_enrich]
        candidates = [a for a, d in pending if d.confirmed_by_enrich]
        for alert in merge_by_contract(mergeable) + candidates:
            if await self._submit(alert, by_alert[alert.id]):
                submitted.append(alert)
        return submitted

    def _enricher(self, detector: Any):
        async def enrich(alert: Alert) -> None:
            await detector.enrich(alert, self._ctx)

        return enrich
