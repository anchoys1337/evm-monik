from __future__ import annotations

import time
from dataclasses import dataclass

from monitor.store.db import Database

_FIELDS = ("first_tx_ts", "last_out_ts", "funder", "funded_ts", "nonce", "nonce_ts", "balance_wei", "checked_at")


@dataclass(frozen=True)
class WalletMeta:
    chain: str
    address: str
    first_tx_ts: int | None      # первая транзакция кошелька: возраст (S7)
    last_out_ts: int | None      # последняя исходящая до текущей: спячка (S8)
    funder: str | None           # отправитель первого входящего перевода ETH (S7, «единый источник»)
    funded_ts: int | None
    nonce: int | None            # на момент nonce_ts; кэшируется коротко, растёт со временем
    nonce_ts: int | None
    balance_wei: str | None      # TEXT: баланс не влезает в BIGINT
    checked_at: int | None
    updated_at: int


class WalletsMetaRepo:
    """Кэш свойств кошельков для S7/S8. Неизменяемые факты (первая tx, кто пополнил) кэшируются бессрочно."""

    def __init__(self, db: Database):
        self._db = db

    async def get(self, chain: str, address: str) -> WalletMeta | None:
        row = await self._db.fetchone("SELECT * FROM wallets_meta WHERE chain = ? AND address = ?", (chain, address))
        if row is None:
            return None
        return WalletMeta(**{k: row[k] for k in WalletMeta.__dataclass_fields__})

    async def update(self, chain: str, address: str, now: int | None = None, **fields) -> None:
        unknown = set(fields) - set(_FIELDS)
        if unknown:
            raise ValueError(f"wallets_meta: неизвестные поля {sorted(unknown)}")
        now = int(now if now is not None else time.time())
        cols = list(fields)
        placeholders = ", ".join("?" for _ in cols)
        col_list = ", ".join(cols)
        updates = ", ".join(f"{c} = excluded.{c}" for c in cols)
        sql = (
            f"INSERT INTO wallets_meta (chain, address{', ' + col_list if cols else ''}, updated_at) "
            f"VALUES (?, ?{', ' + placeholders if cols else ''}, ?) "
            f"ON CONFLICT (chain, address) DO UPDATE SET {updates + ', ' if updates else ''}updated_at = excluded.updated_at"
        )
        async with self._db.transaction():
            await self._db.execute(sql, (chain, address, *[fields[c] for c in cols], now))
