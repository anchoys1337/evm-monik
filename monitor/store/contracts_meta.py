from __future__ import annotations

import time
from dataclasses import dataclass

from monitor.store.db import Database

_FIELDS = ("has_code", "verified", "name", "symbol", "decimals", "created_block", "created_ts", "creator", "first_tx_ts",
           "etherscan_checked_at")


@dataclass(frozen=True)
class ContractMeta:
    chain: str
    address: str
    has_code: int | None
    verified: int | None
    name: str | None
    symbol: str | None
    decimals: int | None
    created_block: int | None
    created_ts: int | None
    creator: str | None
    first_tx_ts: int | None
    etherscan_checked_at: int | None
    updated_at: int


class ContractsMetaRepo:
    """Бессрочный кэш обогащения: код, verified, name/symbol, возраст."""

    def __init__(self, db: Database):
        self._db = db

    async def get(self, chain: str, address: str) -> ContractMeta | None:
        row = await self._db.fetchone("SELECT * FROM contracts_meta WHERE chain = ? AND address = ?", (chain, address))
        if row is None:
            return None
        return ContractMeta(**{k: row[k] for k in ContractMeta.__dataclass_fields__})

    async def update(self, chain: str, address: str, now: int | None = None, **fields) -> None:
        """Частичное обновление: меняются только переданные поля."""
        unknown = set(fields) - set(_FIELDS)
        if unknown:
            raise ValueError(f"contracts_meta: неизвестные поля {sorted(unknown)}")
        now = int(now if now is not None else time.time())
        cols = list(fields)
        placeholders = ", ".join("?" for _ in cols)
        col_list = ", ".join(cols)
        updates = ", ".join(f"{c} = excluded.{c}" for c in cols)
        sql = (
            f"INSERT INTO contracts_meta (chain, address{', ' + col_list if cols else ''}, updated_at) "
            f"VALUES (?, ?{', ' + placeholders if cols else ''}, ?) "
            f"ON CONFLICT (chain, address) DO UPDATE SET {updates + ', ' if updates else ''}updated_at = excluded.updated_at"
        )
        async with self._db.transaction():
            await self._db.execute(sql, (chain, address, *[fields[c] for c in cols], now))
