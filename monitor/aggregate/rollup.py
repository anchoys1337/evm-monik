"""Rollup одной сети.

Каждый тик пересчитывает бакеты от курсора (текущий открытый бакет) до бакета, куда дошёл ingest, одним GROUP BY
на сигнал. Метрики — по unique: tx_hash (S1 logs path), tx_from (S1 block path), получатели mint (S2),
владельцы, выдавшие Approval одному spender'у (S5).
Бакет закрыт, когда ingest обработал блок с timestamp >= конца бакета. Закрытые бакеты не пересчитываются.
Первый тик после старта начинается с самого раннего открытого бакета в БД (или с первого события).
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field

from monitor.models import Bucket
from monitor.store import Store

log = logging.getLogger("monitor.aggregate")

ZERO_TOPIC = "0x" + "00" * 32

_ACTIVITY_SQL = """
SELECT address AS contract, (block_ts / ?) * ? AS b, COUNT(DISTINCT {distinct}) AS v, COUNT(*) AS n
FROM events
WHERE chain = ? AND kind = ? AND block_ts >= ? AND block_ts < ?{calls_only}
GROUP BY address, b
"""

# Транзакция без calldata (селектор пуст) не вызывает у получателя ни одной функции: это перевод монеты.
# Кошелёк или депозитный контракт биржи состоит почти целиком из таких, и считать их активностью контракта
# нельзя ни в значении бакета, ни в его норме. Нативные депозиты для S13 берутся из events напрямую и не
# зависят от этого фильтра.
_CALLS_ONLY = " AND topic0 <> '0x'"

_MINT_SQL = """
SELECT address AS contract, (block_ts / ?) * ? AS b,
       CASE WHEN topic3 IS NULL THEN 'mint_erc20' ELSE 'mint_erc721' END AS sig,
       COUNT(DISTINCT topic2) AS v, COUNT(*) AS n
FROM events
WHERE chain = ? AND kind = 0 AND topic0 = ? AND topic1 = ? AND block_ts >= ? AND block_ts < ?{only}
GROUP BY address, b, sig
"""

# Выключенный вид минтов отсекается в SQL, а не после выборки: тогда он не стоит ни строк в buckets, ни
# материализованных baseline. tokenId лежит в topic3, по его наличию ERC-721 и отличается от ERC-20.
_MINT_ONLY = {"mint_erc20": " AND topic3 IS NULL", "mint_erc721": " AND topic3 IS NOT NULL"}


# S5: бакет привязан к spender (topic2), а не к токену-эмитенту: дрейнер собирает Approval на разных токенах.
# Адрес из 32-байтового топика — последние 40 hex-символов; substr/length/|| работают и в SQLite, и в Postgres.
_APPROVAL_SQL = """
SELECT '0x' || substr(topic2, length(topic2) - 39, 40) AS contract, (block_ts / ?) * ? AS b,
       COUNT(DISTINCT topic1) AS v, COUNT(*) AS n
FROM events
WHERE chain = ? AND kind = 0 AND topic0 = ? AND topic1 IS NOT NULL AND topic2 IS NOT NULL
      AND block_ts >= ? AND block_ts < ?
GROUP BY contract, b
"""


# S9: LiquidationCall эмитит сам пул Aave, поэтому бакет привязан к его адресу; чужие эмитенты не считаются.
_LIQUIDATION_SQL = """
SELECT address AS contract, (block_ts / ?) * ? AS b, COUNT(*) AS v, COUNT(*) AS n
FROM events
WHERE chain = ? AND kind = 0 AND topic0 = ? AND block_ts >= ? AND block_ts < ? AND address IN ({places})
GROUP BY address, b
"""


@dataclass
class RollupResult:
    updated: list[Bucket] = field(default_factory=list)
    closed_starts: set[int] = field(default_factory=set)
    last_ts: int = 0


class Rollup:
    def __init__(self, store: Store, chain: str, bucket_seconds: int, activity_mode: str | None, mint: bool,
                 transfer_topic0: str, approval: bool = False, approval_topic0: str | None = None,
                 liquidation_pools: list[str] | None = None, liquidation_topic0: str | None = None,
                 mint_signals: tuple[str, ...] = ("mint_erc20", "mint_erc721")):
        self._store = store
        self.chain = chain
        self._bs = bucket_seconds
        self._activity_mode = activity_mode  # "block" | "logs" | None
        self._mint = mint
        self._mint_signals = tuple(mint_signals)
        self._transfer = transfer_topic0
        self._approval = approval
        self._approval_topic0 = approval_topic0
        self._liquidation_pools = [p.lower() for p in (liquidation_pools or [])]
        self._liquidation_topic0 = liquidation_topic0
        self._cursor: int | None = None

    async def _initial_start(self, current: int) -> int:
        open_start = await self._store.buckets.first_open_start(self.chain)
        if open_start is not None:
            return min(open_start, current)
        last_closed = await self._store.buckets.last_closed_start(self.chain)
        if last_closed is not None:
            return min(last_closed + self._bs, current)
        min_ts = await self._store.events.min_ts(self.chain)
        if min_ts is not None:
            return min(min_ts // self._bs * self._bs, current)
        return current

    async def _query(self, start: int, end: int) -> list[Bucket]:
        bs = self._bs
        buckets: list[Bucket] = []
        if self._activity_mode:
            kind, distinct = (1, "tx_from") if self._activity_mode == "block" else (0, "tx_hash")
            sql = _ACTIVITY_SQL.format(distinct=distinct, calls_only=_CALLS_ONLY if kind == 1 else "")
            rows = await self._store.db.fetchall(sql, (bs, bs, self.chain, kind, start, end))
            buckets.extend(
                Bucket(chain=self.chain, contract=r["contract"], signal="contract_activity", bucket_start=int(r["b"]),
                       value=float(r["v"]), events_count=int(r["n"]))
                for r in rows
            )
        if self._mint and self._mint_signals:
            only = _MINT_ONLY.get(self._mint_signals[0], "") if len(self._mint_signals) == 1 else ""
            rows = await self._store.db.fetchall(_MINT_SQL.format(only=only),
                                                 (bs, bs, self.chain, self._transfer, ZERO_TOPIC, start, end))
            buckets.extend(
                Bucket(chain=self.chain, contract=r["contract"], signal=r["sig"], bucket_start=int(r["b"]),
                       value=float(r["v"]), events_count=int(r["n"]))
                for r in rows
            )
        if self._approval and self._approval_topic0:
            rows = await self._store.db.fetchall(_APPROVAL_SQL,
                                                 (bs, bs, self.chain, self._approval_topic0, start, end))
            buckets.extend(
                Bucket(chain=self.chain, contract=r["contract"], signal="approval_spike", bucket_start=int(r["b"]),
                       value=float(r["v"]), events_count=int(r["n"]))
                for r in rows
            )
        if self._liquidation_pools and self._liquidation_topic0:
            places = ", ".join("?" for _ in self._liquidation_pools)
            rows = await self._store.db.fetchall(
                _LIQUIDATION_SQL.format(places=places),
                (bs, bs, self.chain, self._liquidation_topic0, start, end, *self._liquidation_pools),
            )
            buckets.extend(
                Bucket(chain=self.chain, contract=r["contract"], signal="liquidations", bucket_start=int(r["b"]),
                       value=float(r["v"]), events_count=int(r["n"]))
                for r in rows
            )
        return buckets

    async def rollup_range(self, start_ts: int, end_ts: int, source: str, now: int | None = None) -> list[Bucket]:
        """Backfill: все бакеты, пересекающие [start_ts, end_ts], закрытыми с указанным source. Крайние могут быть неполными."""
        bs = self._bs
        buckets = await self._query(start_ts // bs * bs, end_ts // bs * bs + bs)
        for b in buckets:
            b.closed = True
            b.source = source
        await self._store.buckets.upsert(buckets, now=now)
        return buckets

    async def tick(self, now: int | None = None) -> RollupResult:
        state = await self._store.chain_state.get(self.chain)
        if state is None:
            return RollupResult()
        last_ts = state.last_processed_ts
        bs = self._bs
        current = last_ts // bs * bs
        start = self._cursor if self._cursor is not None else await self._initial_start(current)
        end = current + bs

        buckets = await self._query(start, end)
        for b in buckets:
            b.closed = b.bucket_start + bs <= last_ts
        now = int(now if now is not None else time.time())
        async with self._store.transaction():
            await self._store.buckets.upsert(buckets, now=now)
            await self._store.buckets.close_ended(self.chain, last_ts, bs, now=now)
        self._cursor = current
        closed_starts = {b.bucket_start for b in buckets if b.closed}
        if buckets:
            log.debug("[%s] rollup: %d бакетов, закрыто %d, окно %d–%d", self.chain, len(buckets), len(closed_starts),
                      start, end)
        return RollupResult(updated=buckets, closed_starts=closed_starts, last_ts=last_ts)
