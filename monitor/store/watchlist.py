from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Collection

from monitor.store.db import Database


@dataclass(frozen=True)
class WalletTouch:
    """Касания одного кошелька в кластере: первое и последнее за окно, сколько всего и хэш последнего."""

    wallet: str
    first_ts: int
    last_ts: int
    touches: int
    tx_hash: str | None


@dataclass(frozen=True)
class WalletCluster:
    """Отслеживаемые кошельки, заходившие в один контракт за окно. tx_hashes — свежие касания первыми."""

    contract: str
    wallets: list[str]
    first_ts: int
    last_ts: int
    touches: int
    tx_hashes: list[str]
    members: tuple[WalletTouch, ...] = ()       # по кошельку, в том же порядке, что wallets

    def only(self, keep: Collection[str]) -> WalletCluster:
        """Тот же кластер без кошельков вне keep: время, счёт касаний и ссылки пересчитаны по оставшимся."""
        members = tuple(m for m in self.members if m.wallet in keep)
        if not members:
            return WalletCluster(self.contract, [], self.first_ts, self.last_ts, 0, [], ())
        return WalletCluster(
            contract=self.contract,
            wallets=[m.wallet for m in members],
            first_ts=min(m.first_ts for m in members),
            last_ts=max(m.last_ts for m in members),
            touches=sum(m.touches for m in members),
            tx_hashes=[m.tx_hash for m in members if m.tx_hash],
            members=members,
        )


@dataclass(frozen=True)
class WatchlistEntry:
    chain: str
    address: str
    label: str | None = None
    source: str | None = None


class WatchlistRepo:
    """S6: список отслеживаемых кошельков (импорт из CSV) и история контрактов, которых они уже касались."""

    def __init__(self, db: Database):
        self._db = db

    async def add(self, entries: list[WatchlistEntry], now: int | None = None) -> int:
        if not entries:
            return 0
        now = int(now if now is not None else time.time())
        rows = [(e.chain, e.address, e.label, e.source, now) for e in entries]
        async with self._db.transaction():
            await self._db.executemany(
                """
                INSERT INTO watchlist (chain, address, label, source, added_at) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (chain, address) DO UPDATE SET
                    label = excluded.label, source = excluded.source, added_at = excluded.added_at
                """,
                rows,
            )
        return len(rows)

    async def list(self, chain: str) -> list[WatchlistEntry]:
        rows = await self._db.fetchall(
            "SELECT chain, address, label, source FROM watchlist WHERE chain = ? ORDER BY address", (chain,)
        )
        return [WatchlistEntry(chain=r["chain"], address=r["address"], label=r["label"], source=r["source"]) for r in rows]

    async def seen_contracts(self, chain: str, address: str) -> set[str]:
        rows = await self._db.fetchall(
            "SELECT contract FROM watchlist_seen WHERE chain = ? AND address = ?", (chain, address)
        )
        return {r["contract"] for r in rows}

    async def touch(self, chain: str, contract: str, wallet: str, ts: int, tx_hash: str | None = None) -> None:
        """Касание контракта отслеживаемым кошельком. first_ts не переписывается, last_ts всегда самое свежее."""
        async with self._db.transaction():
            await self._db.execute(
                """
                INSERT INTO watchlist_touches (chain, contract, wallet, first_ts, last_ts, touches, tx_hash)
                VALUES (?, ?, ?, ?, ?, 1, ?)
                ON CONFLICT (chain, contract, wallet) DO UPDATE SET
                    first_ts = MIN(watchlist_touches.first_ts, excluded.first_ts),
                    last_ts  = MAX(watchlist_touches.last_ts, excluded.last_ts),
                    touches  = watchlist_touches.touches + 1,
                    tx_hash  = CASE WHEN excluded.last_ts >= watchlist_touches.last_ts
                                    THEN excluded.tx_hash ELSE watchlist_touches.tx_hash END
                """,
                (chain, contract, wallet, ts, ts, tx_hash),
            )

    async def clusters(self, chain: str, since: int) -> list[WalletCluster]:
        """Контракты, в которые за окно заходил хотя бы один отслеживаемый кошелёк, с составом кошельков."""
        rows = await self._db.fetchall(
            "SELECT contract, wallet, first_ts, last_ts, touches, tx_hash FROM watchlist_touches "
            "WHERE chain = ? AND last_ts >= ? ORDER BY contract, last_ts DESC",
            (chain, since),
        )
        grouped: dict[str, list] = {}
        for r in rows:
            grouped.setdefault(r["contract"], []).append(r)
        clusters = []
        for contract, items in grouped.items():
            clusters.append(WalletCluster(
                contract=contract,
                wallets=[r["wallet"] for r in items],
                first_ts=min(int(r["first_ts"]) for r in items),
                last_ts=max(int(r["last_ts"]) for r in items),
                touches=sum(int(r["touches"]) for r in items),
                tx_hashes=[r["tx_hash"] for r in items if r["tx_hash"]],
                members=tuple(WalletTouch(r["wallet"], int(r["first_ts"]), int(r["last_ts"]), int(r["touches"]),
                                          r["tx_hash"]) for r in items),
            ))
        clusters.sort(key=lambda c: (-len(c.wallets), c.contract))
        return clusters

    async def prune_touches(self, before: int) -> int:
        """Касания старше окна не нужны: таблица должна оставаться маленькой, её читают каждый тик."""
        async with self._db.transaction():
            removed = await self._db.execute("DELETE FROM watchlist_touches WHERE last_ts < ?", (before,))
        return int(removed or 0)

    async def clear(self, chain: str) -> int:
        """Очистка списка сети. Касания уходят вместе с кошельками: кластеры S14 собираются из watchlist_touches без
        сверки со списком, и удалённые кошельки ещё целое окно давали бы алерты. История первых касаний
        (watchlist_seen) остаётся — так же, как при повторном импорте."""
        async with self._db.transaction():
            removed = await self._db.execute("DELETE FROM watchlist WHERE chain = ?", (chain,))
            await self._db.execute("DELETE FROM watchlist_touches WHERE chain = ?", (chain,))
        return int(removed or 0)

    async def mark_seen(self, chain: str, address: str, contract: str, block: int, ts: int) -> None:
        """Первое касание фиксируется навсегда: повторные вызовы не переписывают блок и время."""
        async with self._db.transaction():
            await self._db.execute(
                "INSERT INTO watchlist_seen (chain, address, contract, first_block, first_ts) VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT (chain, address, contract) DO NOTHING",
                (chain, address, contract, block, ts),
            )
