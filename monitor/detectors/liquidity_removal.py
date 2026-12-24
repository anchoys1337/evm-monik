"""S4 liquidity_removal: снятие ликвидности с пары Uniswap V2 (и форков) — доля резервов, снятая за один блок.

Резервы берём из `Sync` того же блока: пара эмитит его сразу после списания, поэтому в нём остаток, а объём до
снятия = остаток + снятое. Никаких запросов состояния не нужно — оба лога уже в потоке ingest.

Размер снятия в ETH — из `Transfer` WETH, которые пара сделала в тех же транзакциях. Он же отсекает пыль:
на любой сети полное снятие из мёртвых пар происходит десятками в час, и без порога в ETH сигнал не читается.
Пары без WETH-стороны пропускаются (оценить снятое нечем) — то же правило, что у S3.
"""

from __future__ import annotations

import logging
from collections import defaultdict
from dataclasses import dataclass, field

from monitor.alerts.format import short_hash
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.topics import topic0

log = logging.getLogger("monitor.detectors.liquidity_removal")

WEI = 10**18


def _word(data: str, index: int) -> str | None:
    body = data[2:] if data.startswith("0x") else data
    chunk = body[index * 64:(index + 1) * 64]
    return chunk if len(chunk) == 64 else None


def _uint(data: str, index: int) -> int | None:
    word = _word(data, index)
    return int(word, 16) if word else None


def _address_of(topic: str | None) -> str | None:
    return "0x" + topic[-40:] if topic else None


def parse_burn(ev: Event) -> tuple[int, int] | None:
    """Burn(address indexed sender, uint amount0, uint amount1, address indexed to)."""
    a0, a1 = _uint(ev.data, 0), _uint(ev.data, 1)
    return None if a0 is None or a1 is None else (a0, a1)


def parse_sync(ev: Event) -> tuple[int, int] | None:
    """Sync(uint112 reserve0, uint112 reserve1) — остаток резервов после операции."""
    r0, r1 = _uint(ev.data, 0), _uint(ev.data, 1)
    return None if r0 is None or r1 is None else (r0, r1)


@dataclass
class _Removal:
    """Снятия по одной паре за один блок: суммируются, иначе rug в двух транзакциях выглядит как два мелких."""

    block_ts: int = 0
    amount0: int = 0
    amount1: int = 0
    txs: list[str] = field(default_factory=list)


def _share(amount: int, remaining: int) -> float:
    total = amount + remaining
    return amount / total if total else 0.0


class LiquidityRemovalDetector(EventDetector):
    name = "liquidity_removal"
    signals = ("liquidity_removal",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, bucket_seconds: int = 300):
        super().__init__(cfg)
        self.chain = chain
        self._bs = bucket_seconds
        self.weth = chain.cfg.weth
        self.min_share = float(self.param("min_removed_share", 0.3))
        self.min_removed_eth = float(self.param("min_removed_eth", 1.0))
        self.active = self.weth is not None
        self._burn = topic0("Burn_v2")
        self._sync = topic0("Sync")
        self._transfer = topic0("Transfer")

    async def on_events(self, events: list[Event]) -> list[Alert]:
        if not self.active:
            return []
        removals: dict[tuple[int, str], _Removal] = {}
        reserves: dict[tuple[int, str], tuple[int, int]] = {}
        weth_out: dict[tuple[str, str], int] = defaultdict(int)   # (tx, пара) → сколько WETH пара отправила
        token_out: dict[tuple[str, str], str] = {}                # (tx, пара) → второй токен пары

        for ev in sorted(events, key=lambda e: (e.block_number, e.log_index)):
            if ev.topic0 == self._burn:
                amounts = parse_burn(ev)
                if amounts is None:
                    continue
                rem = removals.setdefault((ev.block_number, ev.address), _Removal(block_ts=ev.block_ts))
                rem.amount0 += amounts[0]
                rem.amount1 += amounts[1]
                if ev.tx_hash not in rem.txs:
                    rem.txs.append(ev.tx_hash)
            elif ev.topic0 == self._sync:
                parsed = parse_sync(ev)
                if parsed is not None:
                    reserves[(ev.block_number, ev.address)] = parsed   # последний Sync блока — итоговый остаток
            elif ev.topic0 == self._transfer:
                sender = _address_of(ev.topic1)
                amount = _uint(ev.data, 0)
                if sender is None or amount is None:
                    continue
                if ev.address == self.weth:
                    weth_out[(ev.tx_hash, sender)] += amount
                elif ev.address != sender:
                    # Первым при снятии идёт Transfer LP-токена, который эмитит сама пара: это не токен пары.
                    token_out.setdefault((ev.tx_hash, sender), ev.address)

        alerts: list[Alert] = []
        for (block, pair), rem in removals.items():
            remaining = reserves.get((block, pair))
            if remaining is None:
                log.debug("[%s] liquidity_removal: %s блок %d — Burn без Sync, долю не посчитать",
                          self.chain.slug, pair, block)
                continue
            share = max(_share(rem.amount0, remaining[0]), _share(rem.amount1, remaining[1]))
            if share < self.min_share:
                continue
            removed_eth = sum(weth_out.get((tx, pair), 0) for tx in rem.txs) / WEI
            if removed_eth < self.min_removed_eth:
                log.debug("[%s] liquidity_removal: %s снято %.0f%% но лишь %.3f ETH < %.1f, без алерта",
                          self.chain.slug, pair, share * 100, removed_eth, self.min_removed_eth)
                continue
            token = next((token_out[(tx, pair)] for tx in rem.txs if (tx, pair) in token_out), None)
            alerts.append(Alert(
                chain=self.chain.slug, signal="liquidity_removal", contract=token or pair,
                bucket_start=rem.block_ts // self._bs * self._bs, bucket_seconds=self._bs,
                metric="removed_share", value=share, tx_hashes=rem.txs[:3],
                details={"Пул": pair, "Снято": f"{removed_eth:.3f} ETH ({share:.0%} резервов)", "Блок": str(block)},
            ))
        return alerts

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        await en.apply_contract_meta(alert)
        if alert.tx_hashes:
            remover = await en.tx_from(alert.tx_hashes[-1])
            if remover:
                age = await en.age_days(remover)
                alert.details["Ликвидность снял"] = short_hash(remover) + (f" (age {age}d)" if age is not None else "")
