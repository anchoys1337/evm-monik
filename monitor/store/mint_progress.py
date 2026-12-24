from __future__ import annotations

import time
from dataclasses import dataclass

from monitor.store.db import Database


@dataclass(frozen=True)
class MintProgress:
    """Засечки минта одной коллекции. supply_method: None — не выяснено, "" — ни один метод не отвечает.
    max_supply: None — не спрашивали, -1 — лимита контракт не отдаёт."""

    chain: str
    contract: str
    first_ts: int
    first_supply: int | None
    last_ts: int
    last_supply: int | None
    last_supply_ts: int | None
    detections: int
    supply_method: str | None
    max_supply: int | None


class MintProgressRepo:
    """Прогресс минта между засечками. Своя таблица, потому что события живут часы, а бакеты — двое суток,
    а «уже было неделю назад» должно переживать и то и другое, и перезапуск монитора."""

    def __init__(self, db: Database):
        self._db = db

    async def get(self, chain: str, contract: str) -> MintProgress | None:
        row = await self._db.fetchone("SELECT * FROM mint_progress WHERE chain = ? AND contract = ?", (chain, contract))
        if row is None:
            return None
        return MintProgress(**{k: row[k] for k in MintProgress.__dataclass_fields__})

    async def record(self, chain: str, contract: str, ts: int, supply: int | None, supply_method: str | None,
                     max_supply: int | None) -> MintProgress | None:
        """Новая засечка. Возвращает состояние до неё: None — это первая засечка коллекции.

        Неизвестный supply (временный отказ RPC) не затирает последний известный: иначе прирост на следующей
        засечке считать было бы не от чего. Время замера supply хранится отдельно от времени засечки.
        """
        async with self._db.transaction():
            previous = await self.get(chain, contract)
            if previous is None:
                await self._db.execute(
                    """
                    INSERT INTO mint_progress (chain, contract, first_ts, first_supply, last_ts, last_supply,
                                               last_supply_ts, detections, supply_method, max_supply, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?)
                    """,
                    (chain, contract, ts, supply, ts, supply, ts if supply is not None else None, supply_method,
                     max_supply, int(time.time())),
                )
                return None
            await self._db.execute(
                """
                UPDATE mint_progress SET
                    last_ts = ?,
                    last_supply = COALESCE(?, last_supply),
                    last_supply_ts = CASE WHEN ? IS NULL THEN last_supply_ts ELSE ? END,
                    detections = detections + 1,
                    supply_method = COALESCE(?, supply_method),
                    max_supply = COALESCE(?, max_supply),
                    updated_at = ?
                WHERE chain = ? AND contract = ?
                """,
                (ts, supply, supply, ts, supply_method, max_supply, int(time.time()), chain, contract),
            )
            return previous
