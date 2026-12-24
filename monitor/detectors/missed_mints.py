"""Пропущенные минты: толпа минтила, алерт не ушёл, а торги пошли.

mint_erc721 спрашивает объём, только пока минт даёт всплески: алерт отвергнут, потому что торгов ещё нет, минт
разобрали — и больше о коллекции никто не спросит. За декабрь из 47 коллекций, набравших 1 ETH, так пропали 7: Bugz
(58.6 ETH) разошлась за полчаса, а First Class Frenchies (10.3 ETH) минтили по 10 кошельков за пять минут, и всплеска не
было вовсе.

Раз в POLL_SEC берётся топ сети в OpenSea по объёму за сутки. Коллекция, о которой ещё не писали, приходит обычным
алертом mint_erc721 — с теми же карточкой, глушением и карантином, — если за сутки она наторговала от min_volume_eth,
а за WINDOW_SEC её минтила толпа: от MIN_MINTERS кошельков и от min_peak_minters за пять минут. Пик отсекает старые
коллекции, где минт капает месяцами: у WIRED, QUOTRONS и BLOOP на Ink он 2–6, у настоящих минтов недели 16–23.12 — от 8.
По дате создания их не отличить: Miami Nights создана за 44 дня до минта, Serpix — за 115.

Минтеры берутся из бакетов: события robinhood живут два часа. Кошелёк, минтивший в двух бакетах, посчитан дважды, поэтому
на карточке «до N кошельков».
"""

from __future__ import annotations

import logging
import time
from typing import Any, Callable

from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.token_mint import TokenMintDetector
from monitor.models import Alert, Event
from monitor.nft_volume import day_volume
from monitor.opensea import OpenSeaClient
from monitor.settings import ChainRuntime
from monitor.store import Store

log = logging.getLogger("monitor.detectors.missed_mints")

SIGNAL = "mint_erc721"
POLL_SEC = 600
WINDOW_SEC = 48 * 3600
MIN_MINTERS = 20


class MissedMintsDetector(EventDetector):
    name = "missed_mints"
    signals = (SIGNAL,)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, opensea: OpenSeaClient,
                 mint: TokenMintDetector, clock: Callable[[], float] = time.time):
        super().__init__(cfg)
        self.chain = chain
        self._store = store
        self._opensea = opensea
        self._mint = mint
        self._clock = clock
        self.min_volume_eth = float(self.param("min_volume_eth", 0.3))
        self.min_peak_minters = int(self.param("min_peak_minters", 7))
        self._next_poll = 0.0

    async def on_events(self, events: list[Event]) -> list[Alert]:
        return []

    async def on_tick(self, head_block: int) -> list[Alert]:
        now = self._clock()
        if now < self._next_poll:
            return []
        self._next_poll = now + POLL_SEC
        slug = self.chain.slug
        top = await self._opensea.top(slug)
        crowds = await self._store.buckets.crowds(slug, SIGNAL, [c for _, contracts in top for c in contracts],
                                                  since=int(now) - WINDOW_SEC)
        alerts: list[Alert] = []
        for collection, contracts in top:
            crowd = max((crowds[c] for c in contracts if c in crowds), key=lambda c: c.total, default=None)
            if crowd is None or crowd.total < MIN_MINTERS or crowd.peak < self.min_peak_minters:
                continue
            if await self._reported(contracts):
                continue
            info = await self._opensea.collection(slug, crowd.contract)
            # На общем контракте коллекций несколько, а по адресу OpenSea отдаёт одну: чужой объём не наш.
            volume = day_volume(info) if info is not None and info.slug == collection else None
            if volume is None:
                continue
            if volume < self.min_volume_eth:
                break               # топ отсортирован по этому же объёму: дальше только меньше
            log.info("[%s] missed_mints: %s — %.3g ETH за сутки, минтеров до %d, в пике %d", slug, collection, volume,
                     crowd.total, crowd.peak)
            alerts.append(Alert(chain=slug, signal=SIGNAL, contract=crowd.contract, bucket_start=crowd.last_start,
                                bucket_seconds=int(now) - crowd.first_start, metric="minters_48h", value=crowd.total,
                                facts={"at_most": True}))
        return alerts

    async def _reported(self, contracts: list[str]) -> bool:
        for contract in contracts:
            if await self._store.alerts.count_since((self.chain.slug, contract, SIGNAL), since=0):
                return True
        return False

    async def enrich(self, alert: Alert, ctx: Any) -> None:
        await self._mint.enrich(alert, ctx)
        if alert.card is not None:
            alert.card.kind += ", уже торгуется"
