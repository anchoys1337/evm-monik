from __future__ import annotations

import json
import time
from typing import NamedTuple, Sequence

from monitor.models import Baseline, Bucket
from monitor.store.db import Database

# slot «час недели» в SQL: weekday(UTC, Mon=0) * 24 + hour. Целочисленное деление есть и в SQLite, и в Postgres.
SLOT_SQL = "((((bucket_start / 86400) + 3) % 7) * 24 + ((bucket_start % 86400) / 3600))"

_UPSERT = """
INSERT INTO buckets (chain, contract, signal, bucket_start, value, events_count, extra, closed, source, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (chain, contract, signal, bucket_start) DO UPDATE SET
    value = excluded.value,
    events_count = excluded.events_count,
    extra = excluded.extra,
    closed = excluded.closed,
    source = excluded.source,
    updated_at = excluded.updated_at
"""


class Crowd(NamedTuple):
    """Бакеты одного контракта за окно, свёрнутые в строку."""

    contract: str
    total: float            # сумма по бакетам: кошелёк, бывший в двух, посчитан дважды
    peak: float
    first_start: int
    last_start: int


def _row_to_bucket(row) -> Bucket:
    return Bucket(
        chain=row["chain"], contract=row["contract"], signal=row["signal"], bucket_start=row["bucket_start"],
        value=row["value"], events_count=row["events_count"], extra=json.loads(row["extra"]) if row["extra"] else {},
        closed=bool(row["closed"]), source=row["source"],
    )


class BucketsRepo:
    def __init__(self, db: Database):
        self._db = db

    async def upsert(self, buckets: list[Bucket], now: int | None = None) -> None:
        if not buckets:
            return
        now = int(now if now is not None else time.time())
        rows = [
            (b.chain, b.contract, b.signal, b.bucket_start, float(b.value), int(b.events_count),
             json.dumps(b.extra, ensure_ascii=False) if b.extra else None, 1 if b.closed else 0, b.source, now)
            for b in buckets
        ]
        async with self._db.transaction():
            await self._db.executemany(_UPSERT, rows)

    async def get(self, chain: str, contract: str, signal: str, bucket_start: int) -> Bucket | None:
        row = await self._db.fetchone(
            "SELECT * FROM buckets WHERE chain = ? AND contract = ? AND signal = ? AND bucket_start = ?",
            (chain, contract, signal, bucket_start),
        )
        return _row_to_bucket(row) if row else None

    async def close_ended(self, chain: str, last_ts: int, bucket_seconds: int, now: int | None = None) -> int:
        """Закрыть бакеты, чей конец <= last_ts (ingest дошёл до блока с таким timestamp)."""
        now = int(now if now is not None else time.time())
        async with self._db.transaction():
            return await self._db.execute(
                "UPDATE buckets SET closed = 1, updated_at = ? WHERE chain = ? AND closed = 0 AND bucket_start + ? <= ?",
                (now, chain, bucket_seconds, last_ts),
            )

    async def window(self, chain: str, signal: str, start: int, end: int, closed_only: bool = True) -> list[Bucket]:
        sql = "SELECT * FROM buckets WHERE chain = ? AND signal = ? AND bucket_start >= ? AND bucket_start < ?"
        if closed_only:
            sql += " AND closed = 1"
        rows = await self._db.fetchall(sql + " ORDER BY bucket_start, contract", (chain, signal, start, end))
        return [_row_to_bucket(r) for r in rows]

    async def first_open_start(self, chain: str) -> int | None:
        row = await self._db.fetchone("SELECT MIN(bucket_start) AS s FROM buckets WHERE chain = ? AND closed = 0", (chain,))
        return int(row["s"]) if row and row["s"] is not None else None

    async def last_closed_start(self, chain: str) -> int | None:
        row = await self._db.fetchone("SELECT MAX(bucket_start) AS s FROM buckets WHERE chain = ? AND closed = 1", (chain,))
        return int(row["s"]) if row and row["s"] is not None else None

    async def first_start(self, chain: str, signal: str) -> int | None:
        row = await self._db.fetchone(
            "SELECT MIN(bucket_start) AS first FROM buckets WHERE chain = ? AND signal = ? AND closed = 1", (chain, signal)
        )
        return int(row["first"]) if row and row["first"] is not None else None

    async def delete_older_than(self, chain: str, ts: int) -> int:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM buckets WHERE chain = ? AND bucket_start < ?", (chain, ts))

    async def sums_for_window(self, chain: str, signal: str, start: int, end: int) -> dict[str, tuple[float, float, int]]:
        """{contract: (sum, sum of squares, rows)} по закрытым бакетам окна [start, end)."""
        rows = await self._db.fetchall(
            """
            SELECT contract, SUM(value) AS s, SUM(value * value) AS sq, COUNT(*) AS n
            FROM buckets WHERE chain = ? AND signal = ? AND closed = 1 AND bucket_start >= ? AND bucket_start < ?
            GROUP BY contract
            """,
            (chain, signal, start, end),
        )
        return {r["contract"]: (float(r["s"]), float(r["sq"]), int(r["n"])) for r in rows}

    async def crowds(self, chain: str, signal: str, contracts: Sequence[str], since: int) -> dict[str, Crowd]:
        """Сводка бакетов с since, открытый тоже считается. Контракта без бакетов в ответе нет."""
        if not contracts:
            return {}
        rows = await self._db.fetchall(
            "SELECT contract, SUM(value) AS total, MAX(value) AS peak, MIN(bucket_start) AS first_start, "
            "MAX(bucket_start) AS last_start FROM buckets WHERE chain = ? AND signal = ? AND bucket_start >= ? "
            f"AND contract IN ({','.join('?' * len(contracts))}) GROUP BY contract",
            (chain, signal, since, *contracts),
        )
        return {r["contract"]: Crowd(r["contract"], float(r["total"]), float(r["peak"]), int(r["first_start"]),
                                     int(r["last_start"])) for r in rows}

    async def observed_count(self, chain: str, signal: str, start: int, end: int, slot: int | None = None) -> int:
        """Сколько бакетов окна монитор реально наблюдал: число разных bucket_start по всей сети.

        По сети, а не по контракту: если бакет есть хоть у кого-то, значит монитор в это время смотрел, и
        молчание конкретного контракта в этом бакете — настоящий ноль. Если бакета нет ни у кого, монитор не
        работал, и считать это нулём нельзя.
        """
        sql = ("SELECT COUNT(DISTINCT bucket_start) AS n FROM buckets WHERE chain = ? AND signal = ? "
               "AND closed = 1 AND bucket_start >= ? AND bucket_start < ?")
        params: list[object] = [chain, signal, start, end]
        if slot is not None:
            sql += f" AND {SLOT_SQL} = ?"
            params.append(slot)
        row = await self._db.fetchone(sql, tuple(params))
        return int(row["n"]) if row else 0

    async def sums_for_slot(self, chain: str, signal: str, slot: int, start: int, end: int) -> dict[str, tuple[float, float, int]]:
        """То же, но только бакеты нужного слота «час недели»."""
        rows = await self._db.fetchall(
            f"""
            SELECT contract, SUM(value) AS s, SUM(value * value) AS sq, COUNT(*) AS n
            FROM buckets WHERE chain = ? AND signal = ? AND closed = 1 AND bucket_start >= ? AND bucket_start < ?
              AND {SLOT_SQL} = ?
            GROUP BY contract
            """,
            (chain, signal, start, end, slot),
        )
        return {r["contract"]: (float(r["s"]), float(r["sq"]), int(r["n"])) for r in rows}


class BaselinesRepo:
    def __init__(self, db: Database):
        self._db = db

    async def upsert(self, chain: str, signal: str, baselines: dict[str, Baseline], now: int | None = None) -> None:
        if not baselines:
            return
        now = int(now if now is not None else time.time())
        rows = [(chain, contract, signal, b.slot, b.mode, b.mean, b.std, b.n, now) for contract, b in baselines.items()]
        async with self._db.transaction():
            await self._db.executemany(
                """
                INSERT INTO baselines (chain, contract, signal, slot, mode, mean, std, n, computed_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (chain, contract, signal, slot) DO UPDATE SET
                    mode = excluded.mode, mean = excluded.mean, std = excluded.std, n = excluded.n,
                    computed_at = excluded.computed_at
                """,
                rows,
            )

    async def get(self, chain: str, contract: str, signal: str, slot: int) -> Baseline | None:
        row = await self._db.fetchone(
            "SELECT * FROM baselines WHERE chain = ? AND contract = ? AND signal = ? AND slot = ?",
            (chain, contract, signal, slot),
        )
        if row is None:
            return None
        return Baseline(mean=row["mean"], std=row["std"], n=row["n"], mode=row["mode"], slot=row["slot"])
