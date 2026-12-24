"""Отброшенные алерты: свёртка по часу в памяти и сброс в базу.

Горячий контракт под cooldown пересчитывается каждый тик, и строка на каждое отбрасывание залила бы базу. Поэтому
ключ — (сеть, контракт, сигнал, причина, начало часа), а в нём счётчик, первое и последнее время, последняя деталь.
add() синхронный и не ходит в базу: его зовут движок и pipeline на горячем пути. Сброс — раз в 30 секунд одной
транзакцией; если он не удался, пачка остаётся в памяти до следующей попытки.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Callable

from monitor.models import Alert
from monitor.store.drops import DropRow, DropsRepo

log = logging.getLogger("monitor.drops")

DROP_REASONS = ("ignore", "mute", "cooldown", "quarantine", "suppressed")
HOUR = 3600
MAX_PENDING_KEYS = 50_000
DETAIL_MAX = 300

DropKey = tuple[str, str, str, str, int]


@dataclass
class _Pending:
    count: int
    first_at: int
    last_at: int
    detail: str | None

    def merge(self, other: "_Pending") -> None:
        self.count += other.count
        self.first_at = min(self.first_at, other.first_at)
        if other.last_at >= self.last_at:
            self.last_at = other.last_at
            self.detail = other.detail


class DropLog:
    def __init__(self, repo: DropsRepo | None, *, clock: Callable[[], float] = time.time,
                 max_keys: int = MAX_PENDING_KEYS):
        self._repo = repo
        self._clock = clock
        self._max_keys = max(1, max_keys)
        self._pending: dict[DropKey, _Pending] = {}
        self._minutes: dict[int, dict[str, int]] = {}     # начало минуты → причина → счёт, для «за последний час»
        self._flush_lock = asyncio.Lock()
        self.lost = 0

    @property
    def pending(self) -> int:
        return len(self._pending)

    def add(self, chain: str, contract: str, signal: str, reason: str, detail: str | None = None, *,
            now: float | None = None) -> None:
        ts = int(self._clock() if now is None else now)
        self._count_recent(reason, ts)
        item = _Pending(1, ts, ts, detail[:DETAIL_MAX] if detail else None)
        key = (chain, contract, signal, reason, ts // HOUR * HOUR)
        current = self._pending.get(key)
        if current is not None:
            current.merge(item)
            return
        if len(self._pending) >= self._max_keys:
            if self.lost == 0:
                log.warning("журнал отброшенных: в памяти %d ключей, новые не записываются до сброса", self._max_keys)
            self.lost += 1
            return
        self._pending[key] = item

    def add_alert(self, alert: Alert, reason: str, detail: str | None = None) -> None:
        self.add(alert.chain, alert.contract, alert.signal, reason, detail)

    def _count_recent(self, reason: str, ts: int) -> None:
        minute = ts // 60 * 60
        counts = self._minutes.setdefault(minute, {})
        counts[reason] = counts.get(reason, 0) + 1
        if len(self._minutes) > 90:
            for old in [m for m in self._minutes if m < ts - HOUR - 60]:
                del self._minutes[old]

    def recent(self, now: float | None = None) -> dict[str, int]:
        """Отброшено за последний час по причинам (с точностью до минуты)."""
        cutoff = int(self._clock() if now is None else now) - HOUR
        totals: dict[str, int] = {}
        for minute, counts in self._minutes.items():
            if minute + 60 <= cutoff:
                continue
            for reason, n in counts.items():
                totals[reason] = totals.get(reason, 0) + n
        return totals

    async def flush(self) -> int:
        if self._repo is None or not self._pending:
            return 0
        async with self._flush_lock:
            batch, self._pending = self._pending, {}
            rows = [DropRow(chain, contract, signal, reason, hour, p.count, p.first_at, p.last_at, p.detail)
                    for (chain, contract, signal, reason, hour), p in batch.items()]
            try:
                await self._repo.upsert(rows)
            except BaseException:
                # Пачка возвращается и сливается с тем, что пришло, пока шла неудачная запись.
                for key, item in batch.items():
                    current = self._pending.get(key)
                    if current is None:
                        self._pending[key] = item
                    else:
                        item.merge(current)
                        self._pending[key] = item
                raise
            return len(rows)
