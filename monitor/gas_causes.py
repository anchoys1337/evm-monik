"""Разбор спайка газа: кто съел газ, что делали его транзакции и что при этом минтилось.

Три вывода из разбора реального спайка x66 на Robinhood (блок 61184090, 2026-09-12), на которых стоит модуль:

1. Ранжировать надо по газу из чеков, а не по числу транзакций. По нашим событиям за те же пять минут в топе были
   USDG и WETH (24 и 20 тысяч транзакций) — лёгкий рыночный поток. По чекам 44% газа съели два безымянных
   контракта: семьдесят тяжёлых транзакций от шестидесяти восьми отправителей.
2. Минт привязывается к эмитенту лога Transfer из 0x0, а не к tx.to: транзакция идёт в лаунчпад или роутер, а
   минтится коллекция. И обёртки нужно отсекать — WETH на Robinhood при оборачивании эмитит Transfer из 0x0, и в
   том спайке «минты» оказались именно им.
3. На Robinhood (Arbitrum-модель) чаевые всегда 0, а baseFee растёт от нагрузки за минуты, а не за блок, поэтому
   берётся выборка блоков по окну до спайка. На eth чаевые есть и показывают газовую войну.

Модуль делится на чистый разбор (`analyze_receipts`, `plan_blocks`) и выборку по сети (`GasSampler`).
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Mapping

from monitor.rpc.errors import RpcError, RpcUnavailable
from monitor.topics import topic0

log = logging.getLogger("monitor.gas_causes")

ZERO_TOPIC = "0x" + "00" * 32


def _int(value: Any) -> int:
    if isinstance(value, str):
        try:
            return int(value, 16)
        except ValueError:
            return 0
    return int(value or 0)


def _address(topic: str) -> str:
    return "0x" + topic[-40:].lower()


def _word(data: str, index: int) -> int:
    body = data[2:] if data.startswith("0x") else data
    chunk = body[index * 64:(index + 1) * 64]
    return int(chunk, 16) if len(chunk) == 64 else 0


@dataclass
class CollectionMints:
    """Что заминтила одна коллекция (эмитент Transfer из 0x0) в выборке."""

    address: str
    nft: bool
    count: int = 0
    minters: set[str] = field(default_factory=set)
    per_tx: dict[str, int] = field(default_factory=dict)      # tx → сколько штук в ней, для цены за штуку
    via: Counter[str] = field(default_factory=Counter)        # через какие контракты шли минт-транзакции


@dataclass
class EntryGas:
    """Контракт, в который шли транзакции (tx.to), и всё, что они сделали."""

    address: str
    gas: int = 0
    txs: int = 0
    failed: int = 0
    senders: set[str] = field(default_factory=set)
    kinds: Counter[str] = field(default_factory=Counter)      # вид активности → сколько транзакций
    mints: Counter[str] = field(default_factory=Counter)      # коллекция → сколько штук через этот контракт
    tips_wei: list[int] = field(default_factory=list)
    tx_hashes: list[str] = field(default_factory=list)        # несколько штук: для селектора и ссылок

    def share(self, total_gas: int) -> float:
        return self.gas / total_gas if total_gas else 0.0


@dataclass
class GasBreakdown:
    blocks: list[int]
    sampled: int
    total_gas: int
    entries: list[EntryGas]
    collections: dict[str, CollectionMints]
    deploys: int = 0
    deploy_gas: int = 0
    # Кто деплоил: волна одного адреса — не запуск (eth 2026-12-09…11: 0x4ce0…98be льёт данные в контракты по 24 КБ).
    deployers: set[str] = field(default_factory=set)
    complete: bool = True          # False — выборка оборвалась (лимит RPC или суточный бюджет)


def plan_blocks(spike_block: int, lookback_sec: float, block_time_sec: float, sample_blocks: int) -> list[int]:
    """Блоки выборки: равномерно по окну lookback_sec, последний — сам блок спайка."""
    span = max(1, round(lookback_sec / block_time_sec))
    n = max(1, min(sample_blocks, span))
    step = span / n
    return sorted({spike_block - round(i * step) for i in range(n)})


MAX_TX_HASHES = 5


def analyze_receipts(receipts_by_block: Mapping[int, list[dict]], base_fees: Mapping[int, int | None],
                     is_wrapper: Callable[[str], bool]) -> GasBreakdown:
    """Чистый разбор чеков: газ по контрактам, виды активности, минты по коллекциям, деплои, чаевые."""
    transfer, single = topic0("Transfer"), topic0("TransferSingle")
    swaps = {topic0("Swap_v2"), topic0("Swap_v3")}
    approval = topic0("Approval")
    wraps = {topic0("Deposit"), topic0("Withdrawal")}

    entries: dict[str, EntryGas] = {}
    collections: dict[str, CollectionMints] = {}
    deployers: set[str] = set()
    total = deploys = deploy_gas = 0

    for block, receipts in receipts_by_block.items():
        base_fee = base_fees.get(block)
        for r in receipts or []:
            gas = _int(r.get("gasUsed"))
            total += gas
            to = (r.get("to") or "").lower()
            if not to:
                deploys += 1
                deploy_gas += gas
                if r.get("from"):
                    deployers.add(r["from"].lower())
                continue
            entry = entries.setdefault(to, EntryGas(address=to))
            entry.gas += gas
            entry.txs += 1
            sender = (r.get("from") or "").lower()
            if sender:
                entry.senders.add(sender)
            tx_hash = r.get("transactionHash") or ""
            if tx_hash and len(entry.tx_hashes) < MAX_TX_HASHES:
                entry.tx_hashes.append(tx_hash)
            if base_fee is not None:
                entry.tips_wei.append(max(0, _int(r.get("effectiveGasPrice")) - base_fee))
            if _int(r.get("status", "0x1")) == 0:
                entry.failed += 1           # газ сожжён, но откаченная транзакция ничего не сделала
                continue

            kinds: set[str] = set()
            logs = r.get("logs") or []
            if not logs:
                kinds.add("без событий")
            for lg in logs:
                emitter = (lg.get("address") or "").lower()
                topics = lg.get("topics") or []
                if not topics:
                    kinds.add("другое")
                    continue
                t0 = topics[0]
                minted_to: str | None = None
                nft = False
                quantity = 1
                if t0 == transfer and len(topics) >= 3 and topics[1] == ZERO_TOPIC:
                    minted_to, nft = _address(topics[2]), len(topics) == 4
                elif t0 == single and len(topics) >= 4 and topics[2] == ZERO_TOPIC:
                    # ERC-1155: data = (id, value), и за одним логом может стоять несколько штук.
                    minted_to, nft = _address(topics[3]), True
                    quantity = max(1, _word(lg.get("data") or "0x", 1))
                if minted_to is not None:
                    if is_wrapper(emitter):
                        kinds.add("wrap")
                        continue
                    kinds.add("минт NFT" if nft else "минт токена")
                    coll = collections.setdefault(emitter, CollectionMints(address=emitter, nft=nft))
                    coll.count += quantity
                    coll.minters.add(minted_to)
                    coll.per_tx[tx_hash] = coll.per_tx.get(tx_hash, 0) + quantity
                    entry.mints[emitter] += quantity
                    continue
                if t0 in swaps:
                    kinds.add("свопы")
                elif t0 == transfer:
                    kinds.add("переводы")
                elif t0 == approval:
                    kinds.add("approve")
                elif t0 in wraps and is_wrapper(emitter):
                    kinds.add("wrap")
                else:
                    kinds.add("другое")
            entry.kinds.update(kinds)
            for coll_address in {(lg.get("address") or "").lower() for lg in logs}:
                if coll_address in collections and tx_hash in collections[coll_address].per_tx:
                    collections[coll_address].via[to] += 1

    ordered = sorted(entries.values(), key=lambda e: (-e.gas, e.address))
    return GasBreakdown(blocks=sorted(receipts_by_block), sampled=len(receipts_by_block), total_gas=total,
                        entries=ordered, collections=collections, deploys=deploys, deploy_gas=deploy_gas,
                        deployers=deployers)


# --- выборка по сети -------------------------------------------------------------------------------

DAY = 86_400
OLDER_THAN_HORIZON = -1       # в contracts_meta.created_block: «старше горизонта поиска», дальше не ищем


class RequestBudget:
    """Суточный лимит запросов на разбор газа. Бюджет RPC — такое же жёсткое требование, как корректность:
    спайк-шторм не должен съесть ingest. Сутки считаются по UTC."""

    def __init__(self, max_per_day: int, clock: Callable[[], float] = time.time):
        self.max_per_day = max(0, int(max_per_day))
        self._clock = clock
        self._day = int(clock() // DAY)
        self.used = 0

    def take(self, n: int = 1) -> bool:
        day = int(self._clock() // DAY)
        if day != self._day:
            self._day, self.used = day, 0
        if self.used + n > self.max_per_day:
            return False
        self.used += n
        return True


class GasSampler:
    """Чеки блоков выборки → GasBreakdown. Паузы между запросами и обрыв на первом отказе.

    Пул RPC общий с ingest, а `pool.call` сам повторяет запрос: три отказа подряд пометили бы endpoint нерабочим
    на пять минут. Поэтому разбор не долбит провайдера, а останавливается и разбирает то, что успел получить.
    Замер на Robinhood: 30 запросов `eth_getBlockReceipts` подряд упёрлись в лимит CU/s Alchemy, 15 с паузой
    0.6 с прошли.
    """

    def __init__(self, chain: str, pool: Any, store: Any, *, block_time_sec: float, sample_blocks: int,
                 lookback_sec: float, pause_sec: float, budget: RequestBudget, is_wrapper: Callable[[str], bool],
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        self.chain = chain
        self._pool = pool
        self._store = store
        self._block_time = block_time_sec
        self._sample_blocks = sample_blocks
        self._lookback = lookback_sec
        self._pause = pause_sec
        self._budget = budget
        self._is_wrapper = is_wrapper
        self._sleep = sleep

    async def breakdown(self, spike_block: int) -> GasBreakdown | None:
        blocks = plan_blocks(spike_block, self._lookback, self._block_time, self._sample_blocks)
        receipts: dict[int, list[dict]] = {}
        complete = True
        for i, block in enumerate(blocks):
            if not self._budget.take():
                log.warning("[%s] разбор газа: суточный бюджет %d запросов исчерпан", self.chain,
                            self._budget.max_per_day)
                complete = False
                break
            if i:
                await self._sleep(self._pause)
            try:
                receipts[block] = await self._pool.call("eth_getBlockReceipts", [hex(block)]) or []
            except (RpcError, RpcUnavailable) as exc:
                log.warning("[%s] разбор газа оборван на блоке %d из-за отказа RPC: %s", self.chain, block, exc)
                complete = False
                break
        if not receipts:
            return None
        base_fees = await self._store.block_gas.base_fees(self.chain, list(receipts))
        result = analyze_receipts(receipts, base_fees, self._is_wrapper)
        result.complete = complete and len(receipts) == len(blocks)
        return result


class ContractAgeProbe:
    """Когда задеплоен контракт: бинарный поиск по eth_getCode на исторических блоках. Кэш в contracts_meta.

    Etherscan есть не у всех сетей (у Robinhood нет), а архивный eth_getCode работает на обеих — проверено.
    Старый контракт стоит один запрос: код уже был на горизонте (неделя назад), искать дальше незачем, и это
    «старше недели» навсегда. Свежий ищется с точностью resolution_sec — около 11 запросов. Интересна как раз
    свежесть, а не точная дата деплоя двухлетнего роутера.
    """

    def __init__(self, chain: str, pool: Any, store: Any, *, block_time_sec: float, horizon_sec: float,
                 resolution_sec: float, budget: RequestBudget, pause_sec: float = 0.15,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        self.chain = chain
        self._pool = pool
        self._store = store
        self._horizon_blocks = max(1, round(horizon_sec / block_time_sec))
        self._resolution_blocks = max(1, round(resolution_sec / block_time_sec))
        self._budget = budget
        self._pause = pause_sec
        self._sleep = sleep

    async def _has_code(self, address: str, block: int) -> bool | None:
        if not self._budget.take():
            return None
        await self._sleep(self._pause)
        try:
            code = await self._pool.call("eth_getCode", [address, hex(block)])
        except (RpcError, RpcUnavailable) as exc:
            log.debug("[%s] возраст %s: eth_getCode на %d не удался: %s", self.chain, address, block, exc)
            return None
        return bool(code) and code not in ("0x", "0x0")

    async def created(self, address: str, head_block: int) -> tuple[int, int | None] | None:
        """(блок, время) деплоя; (OLDER_THAN_HORIZON, None) — старше горизонта; None — узнать не удалось."""
        meta = await self._store.contracts_meta.get(self.chain, address)
        if meta is not None and meta.created_block is not None:
            return (int(meta.created_block), meta.created_ts)
        lo = max(0, head_block - self._horizon_blocks)
        at_horizon = await self._has_code(address, lo)
        if at_horizon is None:
            return None
        if at_horizon:
            await self._store.contracts_meta.update(self.chain, address, created_block=OLDER_THAN_HORIZON)
            return (OLDER_THAN_HORIZON, None)
        # Поиск ниже считает, что на голове код есть. У кошелька его нет нигде, и поиск «нашёл» бы деплой в последние
        # минуты. Не кэшируется: CREATE2-адрес получает транзакции до деплоя, и код у него ещё появится.
        if not await self._has_code(address, head_block):
            return None
        hi = head_block
        while hi - lo > self._resolution_blocks:
            mid = (lo + hi) // 2
            has = await self._has_code(address, mid)
            if has is None:
                return None
            lo, hi = (lo, mid) if has else (mid, hi)
        if not self._budget.take():
            return None
        try:
            header = await self._pool.call("eth_getBlockByNumber", [hex(hi), False])
        except (RpcError, RpcUnavailable):
            return None
        ts = _int(header.get("timestamp")) if isinstance(header, dict) else None
        await self._store.contracts_meta.update(self.chain, address, created_block=hi, created_ts=ts)
        return (hi, ts)
