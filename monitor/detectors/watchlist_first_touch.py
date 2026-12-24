"""S6 watchlist_first_touch: отслеживаемый кошелёк впервые касается контракта, которого нет в его истории.

История — таблица watchlist_seen, она наполняется только этим детектором, поэтому в первые часы после импорта
watchlist «первым» окажется каждое обычное взаимодействие: это ожидаемо, дальше остаются только новые контракты.

На block path кошелёк виден как tx.from, на logs path — как адрес в топиках лога (отправитель или получатель);
контрактом считается tx.to (block path) или эмитент лога (logs path).
"""

from __future__ import annotations

import logging
import time
from typing import Callable

from monitor.alerts.format import short_hash
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.detectors.watchlist_cluster import WATCHLIST_TTL_SEC
from monitor.market import enrich_market
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.store import Store, WatchlistEntry

log = logging.getLogger("monitor.detectors.watchlist")


def _address_of(topic: str | None) -> str | None:
    return "0x" + topic[-40:] if topic else None


class WatchlistFirstTouchDetector(EventDetector):
    name = "watchlist_first_touch"
    signals = ("watchlist_first_touch",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, bucket_seconds: int = 300,
                 clock: Callable[[], float] = time.time):
        super().__init__(cfg)
        self._clock = clock
        self.chain = chain
        self._store = store
        self._bs = bucket_seconds
        self.max_alerts_per_batch = int(self.param("max_alerts_per_batch", 3))
        self._watched: dict[str, WatchlistEntry] | None = None
        self._watched_at = 0.0
        self._seen: dict[str, set[str]] = {}
        self._warned_empty = False

    async def _watchlist(self) -> dict[str, WatchlistEntry]:
        """Список перечитывается раз в WATCHLIST_TTL_SEC: `import-watchlist` — отдельный процесс, и без этого
        залитые кошельки начинали работать только после перезапуска монитора."""
        now = self._clock()
        if self._watched is None or now - self._watched_at >= WATCHLIST_TTL_SEC:
            known = len(self._watched or {})
            entries = await self._store.watchlist.list(self.chain.slug)
            self._watched = {e.address: e for e in entries}
            self._watched_at = now
            if entries and len(entries) != known:
                log.info("[%s] watchlist: %d кошельков", self.chain.slug, len(entries))
        return self._watched

    async def is_active(self) -> bool:
        return bool(await self._watchlist())

    async def _seen_contracts(self, wallet: str) -> set[str]:
        if wallet not in self._seen:
            self._seen[wallet] = await self._store.watchlist.seen_contracts(self.chain.slug, wallet)
        return self._seen[wallet]

    def _wallets_of(self, ev: Event, watched: dict[str, WatchlistEntry]) -> list[str]:
        if ev.kind == 1:
            return [ev.tx_from] if ev.tx_from in watched else []
        found = []
        for topic in (ev.topic1, ev.topic2, ev.topic3):
            address = _address_of(topic)
            if address in watched and address not in found:
                found.append(address)
        return found

    async def on_events(self, events: list[Event]) -> list[Alert]:
        watched = await self._watchlist()
        if not watched:
            if not self._warned_empty:
                log.info("[%s] watchlist пуст, %s молчит: заполните его через import-watchlist", self.chain.slug,
                         self.name)
                self._warned_empty = True
            return []

        alerts: list[Alert] = []
        skipped = 0
        for ev in sorted(events, key=lambda e: (e.block_number, e.log_index)):
            contract = ev.address
            for wallet in self._wallets_of(ev, watched):
                if contract == wallet:
                    continue
                seen = await self._seen_contracts(wallet)
                if contract in seen:
                    continue
                seen.add(contract)
                await self._store.watchlist.mark_seen(self.chain.slug, wallet, contract, block=ev.block_number,
                                                      ts=ev.block_ts)
                if len(alerts) >= self.max_alerts_per_batch:
                    # Свежий watchlist или адрес инфраструктуры дают сотни «первых» касаний подряд: касание
                    # запоминаем (второй раз оно уже не сработает), но канал не заливаем.
                    skipped += 1
                    continue
                entry = watched[wallet]
                label = f"{entry.label} ({short_hash(wallet)})" if entry.label else short_hash(wallet)
                details = {"Кошелёк": label, "Блок": str(ev.block_number)}
                if entry.source:
                    details["Источник"] = entry.source
                alerts.append(Alert(
                    chain=self.chain.slug, signal="watchlist_first_touch", contract=contract,
                    bucket_start=ev.block_ts // self._bs * self._bs, bucket_seconds=self._bs,
                    metric="first_touch", value=1, tx_hashes=[ev.tx_hash], details=details,
                ))
                log.info("[%s] watchlist_first_touch: %s впервые взаимодействует с %s", self.chain.slug, wallet,
                         contract)
        if skipped:
            log.info("[%s] watchlist_first_touch: ещё %d первых касаний в батче записаны без алерта (лимит %d)",
                     self.chain.slug, skipped, self.max_alerts_per_batch)
        return alerts

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        await Enricher(ctx).apply_contract_meta(alert)
        await enrich_market(alert, ctx)          # после кошелька: суть сигнала — кто зашёл, а не куда
