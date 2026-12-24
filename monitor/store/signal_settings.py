"""Интервал повторов по сигналу, заданный со страницы."""

from __future__ import annotations

from monitor.store.db import Database


class SignalSettingsRepo:
    def __init__(self, db: Database):
        self._db = db

    async def all(self) -> dict[str, int]:
        rows = await self._db.fetchall("SELECT signal, repeat_sec FROM signal_settings")
        return {row["signal"]: int(row["repeat_sec"]) for row in rows}

    async def set(self, signal: str, repeat_sec: int, now: float) -> None:
        async with self._db.transaction():
            await self._db.execute(
                "INSERT INTO signal_settings (signal, repeat_sec, updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT (signal) DO UPDATE SET repeat_sec = excluded.repeat_sec, updated_at = excluded.updated_at",
                (signal, int(repeat_sec), int(now)),
            )

    async def delete(self, signal: str) -> bool:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM signal_settings WHERE signal = ?", (signal,)) > 0
