from __future__ import annotations

from monitor.store.db import Database


class BlockGasRepo:
    """История baseFee для S11. Пишется из ingest по заголовку головы: отдельных запросов не требует."""

    def __init__(self, db: Database):
        self._db = db

    async def add(self, chain: str, block_number: int, block_ts: int, base_fee_wei: int) -> None:
        async with self._db.transaction():
            await self._db.execute(
                "INSERT INTO block_gas (chain, block_number, block_ts, base_fee_wei) VALUES (?, ?, ?, ?) "
                "ON CONFLICT (chain, block_number) DO UPDATE SET "
                "block_ts = excluded.block_ts, base_fee_wei = excluded.base_fee_wei",
                (chain, block_number, block_ts, base_fee_wei),
            )

    async def latest(self, chain: str) -> tuple[int, int] | None:
        row = await self._db.fetchone(
            "SELECT block_number, base_fee_wei FROM block_gas WHERE chain = ? ORDER BY block_number DESC LIMIT 1",
            (chain,),
        )
        return (int(row["block_number"]), int(row["base_fee_wei"])) if row else None

    async def median_since(self, chain: str, since_ts: int) -> float | None:
        """Медиана baseFee за окно. Выборка редкая (одна запись на опрос головы), поэтому считается в памяти."""
        rows = await self._db.fetchall(
            "SELECT base_fee_wei FROM block_gas WHERE chain = ? AND block_ts >= ? ORDER BY base_fee_wei",
            (chain, since_ts),
        )
        if not rows:
            return None
        values = [int(r["base_fee_wei"]) for r in rows]
        mid = len(values) // 2
        return float(values[mid]) if len(values) % 2 else (values[mid - 1] + values[mid]) / 2

    async def base_fees(self, chain: str, blocks: list[int]) -> dict[int, int]:
        """baseFee тех блоков из списка, что попали в историю. Нужен разбору газа: чаевые = цена минус baseFee."""
        if not blocks:
            return {}
        marks = ",".join("?" * len(blocks))
        rows = await self._db.fetchall(
            f"SELECT block_number, base_fee_wei FROM block_gas WHERE chain = ? AND block_number IN ({marks})",
            (chain, *blocks),
        )
        return {int(r["block_number"]): int(r["base_fee_wei"]) for r in rows}

    async def count_since(self, chain: str, since_ts: int) -> int:
        row = await self._db.fetchone(
            "SELECT COUNT(*) AS n FROM block_gas WHERE chain = ? AND block_ts >= ?", (chain, since_ts)
        )
        return int(row["n"]) if row else 0

    async def delete_older_than(self, chain: str, ts: int) -> int:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM block_gas WHERE chain = ? AND block_ts < ?", (chain, ts))
