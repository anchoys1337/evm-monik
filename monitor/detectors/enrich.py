"""Обогащение алерта после dedup/cooldown: только здесь тратятся RPC и Etherscan. Всё кэшируется в contracts_meta."""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from eth_utils import keccak

from monitor.etherscan import EtherscanClient
from monitor.ingest.chain import RpcLike
from monitor.rpc.errors import RpcError, RpcErrorKind, RpcUnavailable
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import routine_markers, topic0

log = logging.getLogger("monitor.enrich")

NAME_SELECTOR = "0x" + keccak(text="name()").hex()[:8]
SYMBOL_SELECTOR = "0x" + keccak(text="symbol()").hex()[:8]
DECIMALS_SELECTOR = "0x" + keccak(text="decimals()").hex()[:8]
NO_DECIMALS = -1      # «спрашивали, метода нет»: отличает отсутствие от «ещё не спрашивали» (NULL)
ZERO_TOPIC = "0x" + "00" * 32


@dataclass(frozen=True)
class MintPayment:
    """Что минтер отдал за одну NFT в транзакции минта: (монета, сумма) — ETH и/или токены. Пусто — FREE."""

    parts: tuple[tuple[str, float], ...] = ()
    sender: str | None = None           # кто отправил транзакцию: один на всю выборку — это рассылка, а не минт

    @property
    def free(self) -> bool:
        return not self.parts


@dataclass
class EnrichContext:
    chain: ChainRuntime
    store: Store
    pool: RpcLike | None
    etherscan: EtherscanClient | None
    tx_links: int = 3
    bucket_seconds: int = 300
    now: Callable[[], float] = field(default=time.time)
    opensea: Any | None = None           # OpenSeaClient; None — ключа нет или сеть не поддерживается
    dexscreener: Any | None = None       # DexScreenerClient; None — нет HTTP-сессии (тесты) или сети в маппинге
    nft_volume: Any | None = None        # NftVolumeFilter; None — алерты по коллекциям без вторички не глушатся


def _to_int(value) -> int | None:
    """Число из ответа RPC: hex-строка или int; None, если ответа не было."""
    if isinstance(value, str):
        try:
            return int(value, 16)
        except ValueError:
            return None
    return int(value) if isinstance(value, int) else None


def decode_abi_string(data: str | None) -> str | None:
    """Строка из ответа eth_call: динамическая ABI-строка или bytes32 (старые токены вроде MKR)."""
    if not data or not isinstance(data, str) or not data.startswith("0x") or len(data) % 2:
        return None
    try:
        raw = bytes.fromhex(data[2:])
    except ValueError:
        return None
    try:
        if len(raw) == 32:
            return raw.rstrip(b"\x00").decode("utf-8").strip() or None
        if len(raw) >= 64:
            offset = int.from_bytes(raw[:32], "big")
            if offset + 32 > len(raw):
                return None
            length = int.from_bytes(raw[offset:offset + 32], "big")
            return raw[offset + 32:offset + 32 + length].decode("utf-8").strip("\x00").strip() or None
    except UnicodeDecodeError:
        return None
    return None


class Enricher:
    def __init__(self, ctx: EnrichContext):
        self.ctx = ctx
        self._chain = ctx.chain.slug
        self._store = ctx.store

    # --- RPC ------------------------------------------------------------------------------------

    async def _rpc_detailed(self, method: str, params: list[Any]) -> tuple[Any | None, RpcErrorKind | None]:
        """Значение и вид отказа. Вид нужен там, где реверт и недоступность RPC значат разное: первый — это
        ответ «такого метода нет» и его можно запомнить, второй — просто неудача, запоминать нечего."""
        if self.ctx.pool is None:
            return None, None
        try:
            return await self.ctx.pool.call(method, params), None
        except RpcError as exc:
            if exc.kind is RpcErrorKind.FATAL:
                # Реверт name()/symbol() у контракта без этих методов — штатный исход, не проблема RPC.
                log.debug("[%s] обогащение %s: %s", self._chain, method, exc.message)
            else:
                log.warning("[%s] обогащение %s не удалось: %s", self._chain, method, exc)
            return None, exc.kind
        except RpcUnavailable as exc:
            log.warning("[%s] обогащение %s не удалось: %s", self._chain, method, exc)
            return None, None

    async def _rpc(self, method: str, params: list[Any]) -> Any | None:
        value, _ = await self._rpc_detailed(method, params)
        return value

    async def has_code(self, address: str) -> bool:
        meta = await self._store.contracts_meta.get(self._chain, address)
        if meta is not None and meta.has_code is not None:
            return bool(meta.has_code)
        code = await self._rpc("eth_getCode", [address, "latest"])
        if code is None:
            return True  # RPC недоступен: не подавлять алерт из-за неизвестности
        has = bool(code) and code != "0x"
        await self._store.contracts_meta.update(self._chain, address, has_code=int(has))
        return has

    async def token_meta(self, address: str) -> tuple[str | None, str | None]:
        """Имя и символ. В кэше "" — «спрашивали, строки нет», NULL — «ещё не знаем»: отказ RPC не запоминается,
        иначе одна минута недоступности навсегда оставила бы контракт безымянным во всех алертах."""
        meta = await self._store.contracts_meta.get(self._chain, address)
        name = meta.name if meta is not None else None
        symbol = meta.symbol if meta is not None else None
        learned: dict[str, str] = {}
        if name is None:
            name = await self._abi_string(address, NAME_SELECTOR)
            if name is not None:
                learned["name"] = name
        if symbol is None:
            symbol = await self._abi_string(address, SYMBOL_SELECTOR)
            if symbol is not None:
                learned["symbol"] = symbol
        if learned:
            await self._store.contracts_meta.update(self._chain, address, **learned)
        # strip и для кэша: имена с пробелами («Rowdies RH ») закэшированы до того, как их стал резать декодер.
        return ((name or "").strip() or None, (symbol or "").strip() or None)

    async def _abi_string(self, address: str, selector: str) -> str | None:
        """Строка из eth_call. "" — ответ или реверт без строки (это можно запомнить), None — RPC не ответил."""
        raw, kind = await self._rpc_detailed("eth_call", [{"to": address, "data": selector}, "latest"])
        if raw is None and kind is not RpcErrorKind.FATAL:
            return None
        return decode_abi_string(raw) or ""

    async def token_decimals(self, address: str) -> int | None:
        """Знаков после запятой у токена. Кэш бессрочный: у выпущенного токена decimals уже не меняется.

        Отсутствие метода тоже кэшируется (NO_DECIMALS), иначе у каждой NFT-коллекции этот вызов повторялся бы
        на каждом алерте. Но только когда провайдер ответил реверт: временный отказ RPC запоминать нельзя, он
        навсегда пометил бы обычный токен как «без decimals».
        """
        meta = await self._store.contracts_meta.get(self._chain, address)
        if meta is not None and meta.decimals is not None:
            return meta.decimals if meta.decimals != NO_DECIMALS else None
        raw, kind = await self._rpc_detailed("eth_call", [{"to": address, "data": DECIMALS_SELECTOR}, "latest"])
        value: int | None = None
        if isinstance(raw, str) and len(raw) >= 3:
            try:
                parsed = int(raw, 16)
            except ValueError:
                parsed = None
            if parsed is not None and 0 <= parsed <= 77:   # вне этих границ ответ не про токен
                value = parsed
        if value is not None:
            await self._store.contracts_meta.update(self._chain, address, decimals=value)
        elif kind is RpcErrorKind.FATAL or raw is not None:
            await self._store.contracts_meta.update(self._chain, address, decimals=NO_DECIMALS)
        return value

    async def tx_from(self, tx_hash: str) -> str | None:
        tx = await self._rpc("eth_getTransactionByHash", [tx_hash])
        return str(tx["from"]).lower() if isinstance(tx, dict) and tx.get("from") else None

    async def tx_value(self, tx_hash: str) -> int | None:
        return (await self.tx_sender_value(tx_hash))[1]

    async def tx_sender_value(self, tx_hash: str) -> tuple[str | None, int | None]:
        """Отправитель и value транзакции одним запросом. На logs-сети в событиях их нет. None — RPC не ответил."""
        tx = await self._rpc("eth_getTransactionByHash", [tx_hash])
        if not isinstance(tx, dict):
            return None, None
        sender = str(tx["from"]).lower() if tx.get("from") else None
        value = tx.get("value")
        if value is None:
            return sender, None
        return sender, int(value, 16) if isinstance(value, str) else int(value)

    # --- кошельки (S7/S8) -------------------------------------------------------------------------

    async def wallet_nonce(self, address: str) -> int | None:
        """Число исходящих транзакций. Не кэшируется: растёт со временем, а стоит один дешёвый вызов."""
        result = await self._rpc("eth_getTransactionCount", [address, "latest"])
        return _to_int(result)

    async def wallet_balance_wei(self, address: str) -> int | None:
        return _to_int(await self._rpc("eth_getBalance", [address, "latest"]))

    async def wallet_profile(self, address: str) -> tuple[int | None, str | None, int | None]:
        """(первая tx, кто пополнил, когда). Факты неизменяемые, поэтому кэш в wallets_meta бессрочный."""
        meta = await self._store.wallets_meta.get(self._chain, address)
        if meta is not None and meta.first_tx_ts is not None:
            return meta.first_tx_ts, meta.funder, meta.funded_ts
        chain_id = self._etherscan_chain()
        if chain_id is None:
            return None, None, None
        profile = await self.ctx.etherscan.wallet_profile(chain_id, address)
        if profile is None:
            return None, None, None
        first_ts, funder, funded_ts = profile
        if first_ts is not None:
            await self._store.wallets_meta.update(self._chain, address, first_tx_ts=first_ts, funder=funder,
                                                  funded_ts=funded_ts, checked_at=int(self.ctx.now()))
        return first_ts, funder, funded_ts

    async def wallet_last_out_ts(self, address: str, before_ts: int) -> int | None:
        """S8: дата последней исходящей до before_ts. Кэш годится, только если он старше запрошенного момента."""
        meta = await self._store.wallets_meta.get(self._chain, address)
        if meta is not None and meta.last_out_ts is not None and meta.last_out_ts < before_ts:
            return meta.last_out_ts
        chain_id = self._etherscan_chain()
        if chain_id is None:
            return None
        return await self.ctx.etherscan.last_out_ts_before(chain_id, address, before_ts)

    async def bucket_senders(self, contract: str, bucket_start: int, limit: int) -> list[str]:
        """Уникальные отправители транзакций к контракту за бакет (block path)."""
        start, end = self._window(bucket_start)
        rows = await self._store.db.fetchall(
            "SELECT DISTINCT tx_from FROM events WHERE chain = ? AND address = ? AND kind = 1 AND tx_from IS NOT NULL "
            "AND block_ts >= ? AND block_ts < ? LIMIT ?",
            (self._chain, contract, start, end, limit),
        )
        return [r["tx_from"] for r in rows]

    # --- Etherscan -------------------------------------------------------------------------------

    def _etherscan_chain(self) -> int | None:
        if self.ctx.etherscan is None:
            return None
        return self.ctx.chain.cfg.etherscan_chain_id

    async def verified(self, address: str) -> bool | None:
        chain_id = self._etherscan_chain()
        if chain_id is None:
            return None
        meta = await self._store.contracts_meta.get(self._chain, address)
        if meta is not None and meta.verified is not None:
            return bool(meta.verified)
        result = await self.ctx.etherscan.is_verified(chain_id, address)
        if result is None:
            return None
        await self._store.contracts_meta.update(self._chain, address, verified=int(result),
                                                etherscan_checked_at=int(self.ctx.now()))
        return result

    async def first_tx_ts(self, address: str) -> int | None:
        chain_id = self._etherscan_chain()
        if chain_id is None:
            return None
        meta = await self._store.contracts_meta.get(self._chain, address)
        if meta is not None and meta.first_tx_ts is not None:
            return meta.first_tx_ts
        ts = await self.ctx.etherscan.first_tx_ts(chain_id, address)
        if ts is not None:
            await self._store.contracts_meta.update(self._chain, address, first_tx_ts=ts)
        return ts

    async def age_days(self, address: str) -> int | None:
        ts = await self.first_tx_ts(address)
        if ts is None:
            return None
        return max(0, int((self.ctx.now() - ts) // 86400))

    # --- события бакета --------------------------------------------------------------------------

    def _window(self, bucket_start: int) -> tuple[int, int]:
        return bucket_start, bucket_start + self.ctx.bucket_seconds

    async def sample_txs(self, contract: str, bucket_start: int, kind: int, limit: int, mint_only: bool = False) -> list[str]:
        start, end = self._window(bucket_start)
        sql = "SELECT DISTINCT tx_hash FROM events WHERE chain = ? AND address = ? AND kind = ? AND block_ts >= ? AND block_ts < ?"
        params: list[Any] = [self._chain, contract, kind, start, end]
        if mint_only:
            sql += " AND topic0 = ? AND topic1 = ?"
            params += [topic0("Transfer"), ZERO_TOPIC]
        rows = await self._store.db.fetchall(sql + " LIMIT ?", (*params, limit))
        return [r["tx_hash"] for r in rows]

    async def routine_share(self, contract: str, bucket_start: int, kind: int) -> float:
        """Доля бакета, которая является рутиной взаимозаменяемого токена.

        Считается по всем строкам бакета, а не по топ-3: иначе рутина, размазанная по многим топикам, недобирала
        бы до порога. NFT-вариант события исключается по наличию topic3 — там лежит tokenId, которого у ERC-20
        нет. Верно и для Transfer, и для Approval: массовый листинг коллекции — тоже событие, а не оборот.
        """
        start, end = self._window(bucket_start)
        markers = sorted(routine_markers(kind))
        if not markers:
            return 0.0
        expr = f"topic0 IN ({','.join('?' * len(markers))})"
        params: list[Any] = list(markers)
        if kind != 1:
            expr += " AND topic3 IS NULL"
        params += [self._chain, contract, kind, start, end]
        row = await self._store.db.fetchone(
            f"SELECT COUNT(*) AS total, SUM(CASE WHEN {expr} THEN 1 ELSE 0 END) AS routine FROM events "
            "WHERE chain = ? AND address = ? AND kind = ? AND block_ts >= ? AND block_ts < ?",
            tuple(params),
        )
        total = int(row["total"] or 0) if row else 0
        if not total:
            return 0.0
        return int(row["routine"] or 0) / total

    async def mint_stats(self, contract: str, start: int, end: int, sample_txs: int = 3) -> tuple[int, list[str]]:
        """Сколько штук заминчено за окно и хэши самых крупных минтов. Считается по нашим событиям, без запросов."""
        transfer = topic0("Transfer")
        row = await self._store.db.fetchone(
            "SELECT COUNT(*) AS n FROM events WHERE chain = ? AND address = ? AND kind = 0 AND topic0 = ? "
            "AND topic1 = ? AND block_ts >= ? AND block_ts < ?",
            (self._chain, contract, transfer, ZERO_TOPIC, start, end),
        )
        minted = int(row["n"]) if row else 0
        rows = await self._store.db.fetchall(
            "SELECT tx_hash, COUNT(*) AS k FROM events WHERE chain = ? AND address = ? AND kind = 0 AND topic0 = ? "
            "AND topic1 = ? AND block_ts >= ? AND block_ts < ? GROUP BY tx_hash ORDER BY k DESC, tx_hash LIMIT ?",
            (self._chain, contract, transfer, ZERO_TOPIC, start, end, sample_txs),
        )
        return minted, [r["tx_hash"] for r in rows]

    async def mint_price_wei(self, contract: str, start: int, end: int) -> int | None:
        """Цена одной штуки в wei: value транзакции минта, делённое на число заминченных в ней. None — минтов нет.

        Берётся самая крупная транзакция окна: в ней шум от маркетплейсов и мультиколлов влияет меньше всего.
        Стоит один eth_getTransactionByHash на алерт, и только если минты вообще были.
        """
        transfer = topic0("Transfer")
        row = await self._store.db.fetchone(
            "SELECT tx_hash, COUNT(*) AS k FROM events WHERE chain = ? AND address = ? AND kind = 0 AND topic0 = ? "
            "AND topic1 = ? AND block_ts >= ? AND block_ts < ? GROUP BY tx_hash ORDER BY k DESC, tx_hash LIMIT 1",
            (self._chain, contract, transfer, ZERO_TOPIC, start, end),
        )
        if row is None:
            return None
        value = await self.tx_value(row["tx_hash"])
        if value is None:
            return None
        return value // max(1, int(row["k"]))

    async def mint_payments(self, contract: str, tx_hashes: list[str]) -> list[MintPayment]:
        """Оплата минта в транзакциях выборки, за одну NFT. Транзакция с неизвестной ценой пропускается.

        value делится на число NFT, заминченных контрактом в транзакции: за 48 ч в 9 299 транзакциях минтили по 5
        штук сразу (живой замер 2026-09-15). Оплата токеном — его Transfer от отправителя в той же транзакции: у
        Hashbits Monster value = 0, а минтер сжигает 320 000 токенов, и это не FREE. Токен без decimals() оценить
        нельзя — такая транзакция пропускается, а не записывается в бесплатные. RPC — один запрос на транзакцию.
        """
        if not tx_hashes:
            return []
        marks = ",".join("?" * len(tx_hashes))
        transfer = topic0("Transfer")
        minted = {r["tx_hash"]: int(r["n"]) for r in await self._store.db.fetchall(
            f"SELECT tx_hash, COUNT(*) AS n FROM events WHERE chain = ? AND address = ? AND kind = 0 AND topic0 = ? "
            f"AND topic1 = ? AND tx_hash IN ({marks}) GROUP BY tx_hash",
            (self._chain, contract, transfer, ZERO_TOPIC, *tx_hashes),
        )}
        # Переводы взаимозаменяемых токенов (без tokenId в topic3) в тех же транзакциях: кто платил, решает отправитель.
        token_rows = await self._store.db.fetchall(
            f"SELECT tx_hash, address, topic1, data FROM events WHERE chain = ? AND kind = 0 AND topic0 = ? "
            f"AND topic3 IS NULL AND address <> ? AND tx_hash IN ({marks})",
            (self._chain, transfer, contract, *tx_hashes),
        )
        payments: list[MintPayment] = []
        for tx_hash in tx_hashes:
            count = minted.get(tx_hash, 0)
            if not count:
                continue
            sender, value = await self.tx_sender_value(tx_hash)
            if value is None:
                continue
            native = self.ctx.chain.cfg.native_symbol
            parts = [(native, value / 10 ** 18 / count)] if value > 0 else []
            payer = "0x" + sender[2:].rjust(64, "0") if sender else None
            spent: dict[str, int] = {}
            for row in token_rows:
                amount = _to_int(row["data"]) if row["tx_hash"] == tx_hash and row["topic1"] == payer else None
                if amount:
                    spent[row["address"]] = spent.get(row["address"], 0) + amount
            priced = True
            for token, amount in spent.items():
                decimals = await self.token_decimals(token)
                if decimals is None:
                    priced = False
                    break
                _, symbol = await self.token_meta(token)
                parts.append((symbol or f"{token[:6]}…{token[-4:]}", amount / 10 ** decimals / count))
            if priced:
                payments.append(MintPayment(tuple(parts), sender))
        return payments

    async def top_topics(self, contract: str, bucket_start: int, kind: int, limit: int = 3) -> list[tuple[str, float]]:
        start, end = self._window(bucket_start)
        rows = await self._store.db.fetchall(
            "SELECT topic0, COUNT(*) AS n FROM events WHERE chain = ? AND address = ? AND kind = ? AND block_ts >= ? "
            "AND block_ts < ? GROUP BY topic0 ORDER BY n DESC",
            (self._chain, contract, kind, start, end),
        )
        total = sum(int(r["n"]) for r in rows) or 1
        return [(r["topic0"] or "0x", int(r["n"]) / total) for r in rows[:limit]]

    async def spender_approvals(self, spender: str, bucket_start: int, limit: int = 3
                                ) -> tuple[list[tuple[str, float]], list[str]]:
        """S5: топ токенов, по которым spender собрал Approval за бакет, и выборка транзакций."""
        start, end = self._window(bucket_start)
        padded = "0x" + spender[2:].rjust(64, "0")
        params = (self._chain, topic0("Approval"), padded, start, end)
        rows = await self._store.db.fetchall(
            "SELECT address, COUNT(*) AS n FROM events WHERE chain = ? AND kind = 0 AND topic0 = ? AND topic2 = ? "
            "AND block_ts >= ? AND block_ts < ? GROUP BY address ORDER BY n DESC",
            params,
        )
        total = sum(int(r["n"]) for r in rows) or 1
        tokens = [(r["address"], int(r["n"]) / total) for r in rows[:limit]]
        tx_rows = await self._store.db.fetchall(
            "SELECT DISTINCT tx_hash FROM events WHERE chain = ? AND kind = 0 AND topic0 = ? AND topic2 = ? "
            "AND block_ts >= ? AND block_ts < ? LIMIT ?",
            (*params, limit),
        )
        return tokens, [r["tx_hash"] for r in tx_rows]

    # --- общие поля алерта ------------------------------------------------------------------------

    async def apply_contract_meta(self, alert) -> str | None:
        """Имя, верификация и возраст — в алерт. Возвращает имя без символа: для заголовка карточки."""
        name, symbol = await self.token_meta(alert.contract)
        if name and symbol:
            alert.contract_label = f"{name} ({symbol})"
        elif name or symbol:
            alert.contract_label = name or symbol
        verified = await self.verified(alert.contract)
        # Неизвестное не показывается: без ключа Etherscan (и всегда на Robinhood) здесь стояло бы «n/a» в каждом
        # алерте — строка без данных.
        if verified is not None:
            alert.flags["verified"] = "yes" if verified else "no"
        days = await self.age_days(alert.contract)
        if days is not None:
            alert.flags["age"] = f"{days}d"
        return name or symbol
