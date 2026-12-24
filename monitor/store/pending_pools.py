from __future__ import annotations

from dataclasses import dataclass

from monitor.store.db import Database


@dataclass(frozen=True)
class PendingPool:
    chain: str
    pool: str
    dex: str
    factory: str
    token0: str
    token1: str
    fee: int | None
    created_block: int
    created_tx: str
    expires_block: int


class PendingPoolsRepo:
    """S3: пулы, созданные на фабрике и ждущие первый Mint. Переживают рестарт."""

    def __init__(self, db: Database):
        self._db = db

    async def add(self, p: PendingPool) -> None:
        async with self._db.transaction():
            await self._db.execute(
                """
                INSERT INTO pending_pools (chain, pool, dex, factory, token0, token1, fee, created_block, created_tx, expires_block)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (chain, pool) DO UPDATE SET
                    dex = excluded.dex, factory = excluded.factory, token0 = excluded.token0, token1 = excluded.token1,
                    fee = excluded.fee, created_block = excluded.created_block, created_tx = excluded.created_tx,
                    expires_block = excluded.expires_block
                """,
                (p.chain, p.pool, p.dex, p.factory, p.token0, p.token1, p.fee, p.created_block, p.created_tx, p.expires_block),
            )

    async def list(self, chain: str) -> list[PendingPool]:
        rows = await self._db.fetchall("SELECT * FROM pending_pools WHERE chain = ? ORDER BY created_block", (chain,))
        return [PendingPool(**{k: r[k] for k in PendingPool.__dataclass_fields__}) for r in rows]

    async def delete(self, chain: str, pool: str) -> None:
        async with self._db.transaction():
            await self._db.execute("DELETE FROM pending_pools WHERE chain = ? AND pool = ?", (chain, pool))

    async def expire(self, chain: str, head_block: int) -> int:
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM pending_pools WHERE chain = ? AND expires_block < ?", (chain, head_block))
