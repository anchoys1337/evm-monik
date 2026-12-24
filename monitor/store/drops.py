"""Журнал отброшенных алертов, свёрнутый по часу (пишет monitor/drops.py)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from monitor.store.db import Database


@dataclass(frozen=True)
class DropRow:
    chain: str
    contract: str
    signal: str
    reason: str
    hour_start: int
    count: int
    first_at: int
    last_at: int
    detail: str | None


class DropsRepo:
    def __init__(self, db: Database):
        self._db = db

    async def upsert(self, rows: Sequence[DropRow]) -> None:
        """Счётчики складываются: пачка из памяти дописывает тот же час, а не заменяет его."""
        if not rows:
            return
        async with self._db.transaction():
            await self._db.executemany(
                """
                INSERT INTO alert_drops (chain, contract, signal, reason, hour_start, count, first_at, last_at, detail)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (chain, contract, signal, reason, hour_start) DO UPDATE SET
                    count = alert_drops.count + excluded.count,
                    first_at = CASE WHEN excluded.first_at < alert_drops.first_at
                                    THEN excluded.first_at ELSE alert_drops.first_at END,
                    last_at = CASE WHEN excluded.last_at > alert_drops.last_at
                                   THEN excluded.last_at ELSE alert_drops.last_at END,
                    detail = CASE WHEN excluded.last_at >= alert_drops.last_at
                                  THEN excluded.detail ELSE alert_drops.detail END
                """,
                [(r.chain, r.contract, r.signal, r.reason, r.hour_start, r.count, r.first_at, r.last_at, r.detail)
                 for r in rows],
            )

    async def delete_older_than(self, cutoff: float) -> int:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM alert_drops WHERE hour_start < ?", (int(cutoff),))
