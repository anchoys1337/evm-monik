from __future__ import annotations

from dataclasses import dataclass
from itertools import groupby
from typing import Any, Collection, Sequence

from monitor.models import Event
from monitor.store.db import Database

_INSERT = """
INSERT INTO events (chain, block_number, block_ts, tx_hash, log_index, address, topic0, topic1, topic2, topic3, data,
                    tx_from, kind)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (chain, tx_hash, log_index) DO UPDATE SET
    block_number = excluded.block_number,
    block_ts = excluded.block_ts,
    address = excluded.address,
    topic0 = excluded.topic0,
    topic1 = excluded.topic1,
    topic2 = excluded.topic2,
    topic3 = excluded.topic3,
    data = excluded.data,
    tx_from = excluded.tx_from,
    kind = excluded.kind
"""


@dataclass(frozen=True)
class DepositAmount:
    amount_hex: str        # сумма как в базе: data лога Transfer или value транзакции
    deposits: int          # сколько депозитов (транзакций) принесли ровно её


@dataclass(frozen=True)
class RecipientDeposits:
    """Приток одного токена на один адрес за окно; депозит — транзакция с одним переводом на адрес."""
    token: str | None      # None — нативная монета
    recipient: str
    key: str               # получатель как в базе: topic2 лога или address транзакции — по нему добирается группа
    deposits: int          # все депозиты этого токена на адрес
    senders: int           # разных плательщиков среди них
    amounts: tuple[DepositAmount, ...]     # самые частые суммы, по убыванию числа депозитов


@dataclass(frozen=True)
class DepositGroup:
    """Депозиты на адрес с суммами из набора (цена и её кратные), посчитанные целиком, а не по частым суммам."""
    deposits: int
    senders: int
    nft_mints: int         # из них транзакций, в которых минтился NFT; 0, если не спрашивали
    tx_hashes: list[str]   # примеры, свежие первыми


_NONZERO = "ltrim(substr(data, 3), '0') <> ''"
_ZERO_TOPIC = "0x" + "0" * 64

# Депозит — транзакция, а не лог. Если в одной транзакции на адрес пришло несколько переводов токена, это сборка или
# пакет, а не взнос одного плательщика: 0x2441…1fc7 получал по 100 переводов USDC с 50–86 адресов в каждой
# транзакции — один владелец сводил свои кошельки, и самая частая из сумм выглядела «одинаковыми депозитами».
# Перевод на нулевой адрес — сжигание, а не оплата (на Robinhood ~8 тыс. в час среди WETH и USDG).
_TOKEN_DEPOSITS = (
    "SELECT address AS token, topic2 AS rcpt, tx_hash, MIN(topic1) AS payer, MIN(data) AS amount FROM events "
    "WHERE chain = ? AND kind = 0 AND topic0 = ? AND block_ts >= ? AND block_ts < ? AND topic2 IS NOT NULL "
    f"AND topic2 <> '{_ZERO_TOPIC}' "
    "{only}AND " + _NONZERO + " GROUP BY address, topic2, tx_hash HAVING COUNT(*) = 1"
)
# Нативный депозит — сама транзакция block path (одна строка kind = 1 на транзакцию). Токен — пустая строка, а не
# NULL: по нему соединяются CTE, а NULL = NULL не истинно.
_NATIVE_DEPOSITS = (
    "SELECT '' AS token, address AS rcpt, tx_hash, tx_from AS payer, data AS amount FROM events "
    "WHERE chain = ? AND kind = 1 AND block_ts >= ? AND block_ts < ? AND tx_from IS NOT NULL AND " + _NONZERO
)
# Получатели с притоком от порога и их самые частые суммы. Порог по всем депозитам — необходимое условие для группы
# (группа — часть притока), поэтому отсекает большинство адресов ещё в базе; цену и долю считает детектор.
_BY_RECIPIENT = """
WITH deposits AS ({deposits}),
totals AS (SELECT token, rcpt, COUNT(*) AS total, COUNT(DISTINCT payer) AS payers FROM deposits
           GROUP BY token, rcpt HAVING COUNT(*) >= ? AND COUNT(DISTINCT payer) >= ?
           ORDER BY COUNT(*) DESC LIMIT ?),
amounts AS (SELECT d.token, d.rcpt, d.amount, COUNT(*) AS n FROM deposits d
            JOIN totals t ON t.token = d.token AND t.rcpt = d.rcpt
            GROUP BY d.token, d.rcpt, d.amount),
ranked AS (SELECT token, rcpt, amount, n,
                  ROW_NUMBER() OVER (PARTITION BY token, rcpt ORDER BY n DESC, amount) AS rk
           FROM amounts)
SELECT r.token, r.rcpt, r.amount, r.n, t.total, t.payers FROM ranked r
JOIN totals t ON t.token = r.token AND t.rcpt = r.rcpt
WHERE r.rk <= ? ORDER BY t.total DESC, r.token, r.rcpt, r.rk
"""
# Минт NFT в той же транзакции: ERC-721 Transfer из нулевого адреса (четыре топика, tokenId в topic3). ERC-20 из нуля
# сюда не попадает — у него три топика, а минт токена за депозит другой сигнал не ловит.
_NFT_MINT = ("EXISTS (SELECT 1 FROM events m WHERE m.chain = ? AND m.tx_hash = d.tx_hash AND m.kind = 0 "
             "AND m.topic0 = ? AND m.topic1 = ? AND m.topic3 IS NOT NULL)")


def _recipients(rows: Sequence[Any]) -> list[RecipientDeposits]:
    """Строки «получатель × частая сумма» (уже по порядку) — в записи по получателю."""
    found: list[RecipientDeposits] = []
    for (token, rcpt), part in groupby(rows, key=lambda r: (r["token"], r["rcpt"])):
        part = list(part)
        found.append(RecipientDeposits(
            token=token or None, recipient=_address_of(rcpt), key=rcpt, deposits=int(part[0]["total"]),
            senders=int(part[0]["payers"]),
            amounts=tuple(DepositAmount(amount_hex=r["amount"], deposits=int(r["n"])) for r in part),
        ))
    return found


def _address_of(topic: str) -> str:
    """Адрес из 32-байтного топика: последние 20 байт."""
    return "0x" + topic[-40:]


class EventsRepo:
    def __init__(self, db: Database):
        self._db = db

    async def insert(self, events: list[Event]) -> None:
        if not events:
            return
        rows = [
            (e.chain, e.block_number, e.block_ts, e.tx_hash, e.log_index, e.address, e.topic0, e.topic1, e.topic2,
             e.topic3, e.data, e.tx_from, e.kind)
            for e in events
        ]
        async with self._db.transaction():
            await self._db.executemany(_INSERT, rows)

    async def count(self, chain: str) -> int:
        row = await self._db.fetchone("SELECT COUNT(*) AS n FROM events WHERE chain = ?", (chain,))
        return int(row["n"]) if row else 0

    async def min_ts(self, chain: str) -> int | None:
        row = await self._db.fetchone("SELECT MIN(block_ts) AS t FROM events WHERE chain = ?", (chain,))
        return int(row["t"]) if row and row["t"] is not None else None

    async def block_numbers(self, chain: str) -> list[int]:
        rows = await self._db.fetchall(
            "SELECT DISTINCT block_number FROM events WHERE chain = ? ORDER BY block_number", (chain,)
        )
        return [int(r["block_number"]) for r in rows]

    async def delete_from_block(self, chain: str, from_block: int) -> int:
        """Откат по реоргу: удалить события блоков >= from_block."""
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM events WHERE chain = ? AND block_number >= ?", (chain, from_block))

    async def delete_older_than(self, chain: str, ts: int) -> int:
        """TTL: удалить события с block_ts < ts."""
        async with self._db.transaction():
            return await self._db.execute("DELETE FROM events WHERE chain = ? AND block_ts < ?", (chain, ts))

    async def deposits_by_recipient(self, chain: str, transfer_topic0: str, start: int, end: int,
                                    min_deposits: int, min_senders: int, *, top_amounts: int = 20,
                                    limit: int = 200, native: bool = True,
                                    tokens: Collection[str] | None = None) -> list[RecipientDeposits]:
        """Адреса, куда за окно [start, end) пришло от min_deposits депозитов от min_senders плательщиков, с их
        top_amounts самыми частыми суммами. Порядок — по числу депозитов.

        Две ветки, потому что депозит выглядит по-разному: у токена это лог Transfer (получатель в topic2, сумма в
        data), у нативной монеты — сама транзакция (получатель в address, сумма в data). Нулевые суммы
        отбрасываются: обычные вызовы контрактов идут с value = 0 и слиплись бы в одну огромную группу.
        native=False — сеть без block path: транзакций в базе нет, и вторая ветка была бы пустым проходом по окну.
        tokens — только эти адреса токенов (None — любые); фильтр в самом запросе, чтобы чужой приток не занимал
        limit. limit — предохранитель: на eth за час от 300 депозитов набирают около десятка адресов.
        """
        found: list[RecipientDeposits] = []
        allowed = sorted(tokens) if tokens is not None else []
        if tokens is None or allowed:
            only = f"AND address IN ({','.join('?' * len(allowed))}) " if tokens is not None else ""
            rows = await self._db.fetchall(
                _BY_RECIPIENT.format(deposits=_TOKEN_DEPOSITS.format(only=only)),
                (chain, transfer_topic0, start, end, *allowed, min_deposits, min_senders, limit, top_amounts),
            )
            found.extend(_recipients(rows))
        if native:
            rows = await self._db.fetchall(
                _BY_RECIPIENT.format(deposits=_NATIVE_DEPOSITS),
                (chain, start, end, min_deposits, min_senders, limit, top_amounts),
            )
            found.extend(_recipients(rows))
        found.sort(key=lambda r: r.deposits, reverse=True)
        return found

    async def deposit_group(self, chain: str, transfer_topic0: str, recipient: RecipientDeposits,
                            amounts: Sequence[str], start: int, end: int, *, nft_mints: bool = False,
                            sample_txs: int = 3) -> DepositGroup:
        """Все депозиты на адрес с суммами из amounts за окно: сколько, от скольких плательщиков, примеры транзакций.

        Частые суммы из deposits_by_recipient не дают разных плательщиков на всю группу — один кошелёк мог платить и
        за одну штуку, и за две. nft_mints=True — ещё и сколько из этих транзакций минтили NFT.
        """
        if not amounts:
            return DepositGroup(deposits=0, senders=0, nft_mints=0, tx_hashes=[])
        marks = ",".join("?" * len(amounts))
        nft = _NFT_MINT if nft_mints else "0"
        nft_params = (chain, transfer_topic0, _ZERO_TOPIC) if nft_mints else ()
        if recipient.token is not None:
            rows = await self._db.fetchall(
                "WITH deposits AS (SELECT tx_hash, MIN(topic1) AS payer, MIN(data) AS amount, MIN(block_ts) AS ts "
                "FROM events WHERE chain = ? AND kind = 0 AND topic0 = ? AND address = ? AND topic2 = ? "
                f"AND block_ts >= ? AND block_ts < ? AND {_NONZERO} GROUP BY tx_hash HAVING COUNT(*) = 1) "
                f"SELECT d.tx_hash, d.payer, d.ts, {nft} AS nft FROM deposits d WHERE d.amount IN ({marks})",
                (chain, transfer_topic0, recipient.token, recipient.key, start, end, *nft_params, *amounts),
            )
        else:
            rows = await self._db.fetchall(
                f"SELECT d.tx_hash, d.tx_from AS payer, d.block_ts AS ts, {nft} AS nft FROM events d "
                "WHERE d.chain = ? AND d.kind = 1 AND d.address = ? AND d.block_ts >= ? AND d.block_ts < ? "
                f"AND d.tx_from IS NOT NULL AND d.data IN ({marks})",
                (*nft_params, chain, recipient.key, start, end, *amounts),
            )
        latest = sorted(rows, key=lambda r: (-int(r["ts"]), r["tx_hash"]))
        return DepositGroup(deposits=len(rows), senders=len({r["payer"] for r in rows}),
                            nft_mints=sum(1 for r in rows if r["nft"]),
                            tx_hashes=[r["tx_hash"] for r in latest[:sample_txs]])
        rows = await self._db.fetchall(
            "SELECT address, data, COUNT(*) AS n, COUNT(DISTINCT tx_from) AS senders FROM events "
            f"WHERE chain = ? AND kind = 1 AND block_ts >= ? AND block_ts < ? AND tx_from IS NOT NULL AND {nonzero} "
            "GROUP BY address, data HAVING n >= ? AND senders >= ? ORDER BY n DESC LIMIT ?",
            (chain, start, end, min_deposits, min_senders, limit),
        )
        for r in rows:
            txs = await self._db.fetchall(
                "SELECT DISTINCT tx_hash FROM events WHERE chain = ? AND kind = 1 AND address = ? AND data = ? "
                "AND block_ts >= ? AND block_ts < ? LIMIT ?",
                (chain, r["address"], r["data"], start, end, sample_txs),
            )
            groups.append(DepositGroup(token=None, recipient=r["address"], amount_hex=r["data"], deposits=int(r["n"]),
                                       senders=int(r["senders"]), tx_hashes=[t["tx_hash"] for t in txs]))

        groups.sort(key=lambda g: g.deposits, reverse=True)
        return groups[:limit]
