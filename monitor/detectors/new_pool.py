"""S3 new_pool: PairCreated (UniV2 и форки) / PoolCreated (UniV3) с фабрик из yaml → ждём первый Mint на пуле →
WETH-сторону переводим в ETH → алерт, если ликвидность >= min_liquidity_eth.

Mint-логи всех пулов уже идут в общем потоке ingest (Mint_v2/Mint_v3 входят в фильтр, когда детектор включён),
поэтому точечных запросов не нужно: pending_pools просто помнит, какие пулы ждут первый Mint. Пулы без WETH-стороны
игнорируются (ликвидность в ETH не посчитать). На сети без фабрик или без адреса WETH детектор не запускается.
"""

from __future__ import annotations

import logging

from monitor.alerts.format import short_hash
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.store import PendingPool, Store
from monitor.topics import topic0

log = logging.getLogger("monitor.detectors.new_pool")

WEI = 10**18


def _word(data: str, index: int) -> str | None:
    body = data[2:] if data.startswith("0x") else data
    chunk = body[index * 64:(index + 1) * 64]
    return chunk if len(chunk) == 64 else None


def _address_of(word: str | None) -> str | None:
    return "0x" + word[-40:] if word else None


def parse_pair_created(ev: Event) -> tuple[str, str, str] | None:
    """PairCreated(address indexed token0, address indexed token1, address pair, uint)."""
    token0, token1 = _address_of(ev.topic1[2:] if ev.topic1 else None), _address_of(ev.topic2[2:] if ev.topic2 else None)
    pair = _address_of(_word(ev.data, 0))
    if not (token0 and token1 and pair):
        return None
    return token0, token1, pair


def parse_pool_created(ev: Event) -> tuple[str, str, int, str] | None:
    """PoolCreated(address indexed token0, address indexed token1, uint24 indexed fee, int24 tickSpacing, address pool)."""
    token0, token1 = _address_of(ev.topic1[2:] if ev.topic1 else None), _address_of(ev.topic2[2:] if ev.topic2 else None)
    pool = _address_of(_word(ev.data, 1))
    if not (token0 and token1 and pool and ev.topic3):
        return None
    return token0, token1, int(ev.topic3, 16), pool


def parse_mint_amounts(ev: Event, dex_kind: str) -> tuple[int, int] | None:
    """Mint V2: data = amount0, amount1. Mint V3: data = sender, amount, amount0, amount1."""
    first = 0 if dex_kind == "univ2" else 2
    a0, a1 = _word(ev.data, first), _word(ev.data, first + 1)
    if a0 is None or a1 is None:
        return None
    return int(a0, 16), int(a1, 16)


class NewPoolDetector(EventDetector):
    name = "new_pool"
    signals = ("new_pool",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, bucket_seconds: int = 300):
        super().__init__(cfg)
        self.chain = chain
        self._store = store
        self._bs = bucket_seconds
        self.weth = chain.cfg.weth
        self.factories = {f.address: f for f in chain.cfg.factories}
        self.min_liquidity_eth = float(self.param("min_liquidity_eth", 5))
        self.mint_wait_blocks = int(self.param("mint_wait_blocks", 50))
        self.active = bool(self.factories) and self.weth is not None
        self._pending: dict[str, PendingPool] | None = None
        self._pair_created = topic0("PairCreated")
        self._pool_created = topic0("PoolCreated")
        self._mint_topics = {topic0("Mint_v2"): "univ2", topic0("Mint_v3"): "univ3"}

    async def _pending_map(self) -> dict[str, PendingPool]:
        if self._pending is None:
            self._pending = {p.pool: p for p in await self._store.pending_pools.list(self.chain.slug)}
        return self._pending

    async def on_events(self, events: list[Event]) -> list[Alert]:
        if not self.active:
            return []
        pending = await self._pending_map()
        ordered = sorted(events, key=lambda e: (e.block_number, e.log_index))

        for ev in ordered:
            factory = self.factories.get(ev.address)
            if factory is None:
                continue
            if ev.topic0 == self._pair_created and factory.kind == "univ2":
                parsed = parse_pair_created(ev)
                if parsed is None:
                    continue
                token0, token1, pool = parsed
                fee = None
            elif ev.topic0 == self._pool_created and factory.kind == "univ3":
                parsed = parse_pool_created(ev)
                if parsed is None:
                    continue
                token0, token1, fee, pool = parsed
            else:
                continue
            if self.weth not in (token0, token1):
                log.debug("[%s] new_pool: пул %s без WETH-стороны, пропускаю", self.chain.slug, pool)
                continue
            p = PendingPool(chain=self.chain.slug, pool=pool, dex=factory.name, factory=factory.address, token0=token0,
                            token1=token1, fee=fee, created_block=ev.block_number, created_tx=ev.tx_hash,
                            expires_block=ev.block_number + self.mint_wait_blocks)
            pending[pool] = p
            await self._store.pending_pools.add(p)
            log.info("[%s] new_pool: пул %s (%s) создан в блоке %d, жду первый Mint", self.chain.slug, pool,
                     factory.name, ev.block_number)

        alerts: list[Alert] = []
        for ev in ordered:
            kind = self._mint_topics.get(ev.topic0 or "")
            if kind is None or ev.address not in pending:
                continue
            p = pending.pop(ev.address)
            await self._store.pending_pools.delete(self.chain.slug, ev.address)
            dex_kind = self.factories[p.factory].kind
            amounts = parse_mint_amounts(ev, dex_kind)
            if amounts is None:
                continue
            weth_amount = amounts[0] if p.token0 == self.weth else amounts[1]
            liquidity_eth = weth_amount / WEI
            token = p.token1 if p.token0 == self.weth else p.token0
            if liquidity_eth < self.min_liquidity_eth:
                log.info("[%s] new_pool: %s первый Mint %.3f ETH < %.1f, без алерта", self.chain.slug, p.pool,
                         liquidity_eth, self.min_liquidity_eth)
                continue
            dex = p.dex + (f" {p.fee / 10000:g}%" if p.fee is not None else "")
            alerts.append(Alert(
                chain=self.chain.slug, signal="new_pool", contract=token,
                bucket_start=ev.block_ts // self._bs * self._bs, bucket_seconds=self._bs,
                metric="liquidity_eth", value=liquidity_eth,
                # Запуск через роутер создаёт пару и заливает ликвидность одной транзакцией: дублировать ссылку
                # на неё незачем. Транзакция Mint при этом всегда последняя.
                tx_hashes=list(dict.fromkeys([p.created_tx, ev.tx_hash])),
                details={"Пул": p.pool, "DEX": dex},
            ))
        return alerts

    async def on_tick(self, head_block: int) -> list[Alert]:
        if not self.active:
            return []
        expired = await self._store.pending_pools.expire(self.chain.slug, head_block)
        if expired:
            pending = await self._pending_map()
            for pool in [k for k, p in pending.items() if p.expires_block < head_block]:
                del pending[pool]
            log.info("[%s] new_pool: %d пулов не получили Mint за %d блоков", self.chain.slug, expired,
                     self.mint_wait_blocks)
        return []

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        await en.apply_contract_meta(alert)
        if alert.tx_hashes:
            adder = await en.tx_from(alert.tx_hashes[-1])
            if adder:
                age = await en.age_days(adder)
                text = short_hash(adder) + (f" (age {age}d)" if age is not None else "")
                alert.details["Ликвидность добавил"] = text
