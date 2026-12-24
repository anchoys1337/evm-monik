"""Глушение со страницы: таблицы mutes и ignore_overrides."""

from __future__ import annotations

import json
from dataclasses import dataclass

from monitor.store.db import Database


@dataclass(frozen=True)
class Mute:
    id: str
    chain: str
    contract: str
    signals: tuple[str, ...]
    until_ts: int | None            # None — навсегда
    note: str | None
    alert_id: str | None
    created_at: int
    updated_at: int
    removed_at: int | None = None   # снято руками

    def is_active(self, now: float) -> bool:
        return self.removed_at is None and (self.until_ts is None or self.until_ts > now)

    def ended_at(self, now: float) -> int | None:
        """Когда глушение перестало действовать; None — ещё действует."""
        ends = [t for t in (self.removed_at, self.until_ts) if t is not None]
        if self.removed_at is None and (self.until_ts is None or self.until_ts > now):
            return None
        return min(ends)


@dataclass(frozen=True)
class IgnoreOverride:
    chain: str
    contract: str
    note: str | None
    disabled_at: int


def _mute(row) -> Mute:
    return Mute(id=row["id"], chain=row["chain"], contract=row["contract"], signals=tuple(json.loads(row["signals"])),
                until_ts=row["until_ts"], note=row["note"], alert_id=row["alert_id"], created_at=row["created_at"],
                updated_at=row["updated_at"], removed_at=row["removed_at"])


_ACTIVE = "removed_at IS NULL AND (until_ts IS NULL OR until_ts > ?)"


class MutesRepo:
    def __init__(self, db: Database):
        self._db = db

    async def replace(self, mute: Mute) -> list[str]:
        """Новое глушение вместо действующего на тот же контракт: у пары (сеть, контракт) оно одно. → id снятых."""
        async with self._db.transaction():
            rows = await self._db.fetchall(f"SELECT id FROM mutes WHERE chain = ? AND contract = ? AND {_ACTIVE}",
                                           (mute.chain, mute.contract, mute.created_at))
            replaced = [row["id"] for row in rows]
            for mute_id in replaced:
                await self._db.execute("UPDATE mutes SET removed_at = ?, updated_at = ? WHERE id = ?",
                                       (mute.created_at, mute.created_at, mute_id))
            await self._db.execute(
                """
                INSERT INTO mutes (id, chain, contract, signals, until_ts, note, alert_id, created_at, updated_at,
                                   removed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (mute.id, mute.chain, mute.contract, json.dumps(list(mute.signals)), mute.until_ts, mute.note,
                 mute.alert_id, mute.created_at, mute.updated_at, mute.removed_at),
            )
        return replaced

    async def save(self, mute: Mute) -> None:
        """Правка существующего ряда: срок, сигналы, заметка, снятие."""
        async with self._db.transaction():
            await self._db.execute(
                "UPDATE mutes SET signals = ?, until_ts = ?, note = ?, updated_at = ?, removed_at = ? WHERE id = ?",
                (json.dumps(list(mute.signals)), mute.until_ts, mute.note, mute.updated_at, mute.removed_at, mute.id),
            )

    async def get(self, mute_id: str) -> Mute | None:
        row = await self._db.fetchone("SELECT * FROM mutes WHERE id = ?", (mute_id,))
        return _mute(row) if row is not None else None

    async def active(self, now: float) -> list[Mute]:
        rows = await self._db.fetchall(f"SELECT * FROM mutes WHERE {_ACTIVE} ORDER BY created_at DESC", (int(now),))
        return [_mute(row) for row in rows]

    async def ended_since(self, since: float, now: float) -> list[Mute]:
        """История: снятые и истёкшие, закончившиеся не раньше since, свежие сверху."""
        rows = await self._db.fetchall(
            """
            SELECT * FROM mutes
            WHERE (removed_at IS NOT NULL AND removed_at >= ?)
               OR (removed_at IS NULL AND until_ts IS NOT NULL AND until_ts <= ? AND until_ts >= ?)
            ORDER BY COALESCE(removed_at, until_ts) DESC
            """,
            (int(since), int(now), int(since)),
        )
        return [_mute(row) for row in rows]

    async def delete_ended_before(self, cutoff: float) -> int:
        async with self._db.transaction():
            return await self._db.execute(
                "DELETE FROM mutes WHERE (removed_at IS NOT NULL AND removed_at < ?) "
                "OR (removed_at IS NULL AND until_ts IS NOT NULL AND until_ts < ?)",
                (int(cutoff), int(cutoff)),
            )

    async def disable_rule(self, chain: str, contract: str, note: str | None, now: float) -> None:
        async with self._db.transaction():
            await self._db.execute(
                "INSERT INTO ignore_overrides (chain, contract, note, disabled_at) VALUES (?, ?, ?, ?) "
                "ON CONFLICT (chain, contract) DO UPDATE SET note = excluded.note",
                (chain, contract, note, int(now)),
            )

    async def enable_rule(self, chain: str, contract: str) -> bool:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM ignore_overrides WHERE chain = ? AND contract = ?",
                                          (chain, contract)) > 0

    async def overrides(self) -> list[IgnoreOverride]:
        rows = await self._db.fetchall("SELECT * FROM ignore_overrides ORDER BY disabled_at DESC, contract")
        return [IgnoreOverride(chain=row["chain"], contract=row["contract"], note=row["note"],
                               disabled_at=row["disabled_at"]) for row in rows]
