"""Какое сообщение канала показывает коллекцию сейчас: повтор правит его на месте (monitor/alerts/live.py)."""

from __future__ import annotations

from dataclasses import dataclass

from monitor.store.db import Database

CardKey = tuple[str, str, str, str]      # канал, сеть, сигнал, предмет карточки


@dataclass(frozen=True)
class LiveCard:
    message_id: str
    stage: int
    posted_at: int
    seen_at: int                         # последний алерт о предмете, а не последняя удачная правка


class LiveCardsRepo:
    def __init__(self, db: Database):
        self._db = db

    async def get(self, key: CardKey) -> LiveCard | None:
        row = await self._db.fetchone(
            "SELECT message_id, stage, posted_at, seen_at FROM live_cards "
            "WHERE sink = ? AND chain = ? AND signal = ? AND subject = ?", key)
        if row is None:
            return None
        return LiveCard(row["message_id"], int(row["stage"]), int(row["posted_at"]), int(row["seen_at"]))

    async def save(self, key: CardKey, card: LiveCard) -> None:
        async with self._db.transaction():
            await self._db.execute(
                """
                INSERT INTO live_cards (sink, chain, signal, subject, message_id, stage, posted_at, seen_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (sink, chain, signal, subject) DO UPDATE SET
                    message_id = excluded.message_id, stage = excluded.stage,
                    posted_at = excluded.posted_at, seen_at = excluded.seen_at
                """,
                (*key, card.message_id, card.stage, card.posted_at, card.seen_at),
            )

    async def delete_older_than(self, cutoff: float) -> int:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM live_cards WHERE seen_at < ?", (int(cutoff),))
