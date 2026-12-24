from __future__ import annotations

import time
from dataclasses import dataclass

from monitor.store.db import Database


@dataclass(frozen=True)
class ChainState:
    chain: str
    last_processed_block: int
    last_processed_ts: int
    head_block: int | None
    head_ts: int | None
    last_block_hash: str | None
    ingest_started_ts: int
    updated_at: int


class ChainStateRepo:
    def __init__(self, db: Database):
        self._db = db

    async def get(self, chain: str) -> ChainState | None:
        row = await self._db.fetchone("SELECT * FROM chain_state WHERE chain = ?", (chain,))
        if row is None:
            return None
        return ChainState(
            chain=row["chain"],
            last_processed_block=row["last_processed_block"],
            last_processed_ts=row["last_processed_ts"],
            head_block=row["head_block"],
            head_ts=row["head_ts"],
            last_block_hash=row["last_block_hash"],
            ingest_started_ts=row["ingest_started_ts"],
            updated_at=row["updated_at"],
        )

    async def set(self, chain: str, *, last_processed_block: int, last_processed_ts: int, head_block: int | None,
                  head_ts: int | None, last_block_hash: str | None = None, now: int | None = None) -> None:
        now = int(now if now is not None else time.time())
        async with self._db.transaction():
            await self._db.execute(
                """
                INSERT INTO chain_state (chain, last_processed_block, last_processed_ts, head_block, head_ts,
                                         last_block_hash, ingest_started_ts, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (chain) DO UPDATE SET
                    last_processed_block = excluded.last_processed_block,
                    last_processed_ts = excluded.last_processed_ts,
                    head_block = excluded.head_block,
                    head_ts = excluded.head_ts,
                    last_block_hash = excluded.last_block_hash,
                    updated_at = excluded.updated_at
                """,
                (chain, last_processed_block, last_processed_ts, head_block, head_ts, last_block_hash, now, now),
            )
