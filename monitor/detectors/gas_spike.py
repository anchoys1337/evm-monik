"""S11 gas_spike: baseFee текущего блока против скользящей медианы за окно, и разбор, кто этот газ съел.

Само обнаружение запросов не делает: baseFee берётся из заголовка головы, который ingest и так читает каждый опрос,
и складывается в таблицу block_gas. Медиана (а не среднее) — чтобы один всплеск не поднимал порог сам себе.

Разбор причин (`causes`) стоит запросов и идёт при обогащении, то есть только для алерта, прошедшего cooldown:
выборка чеков блоков за окно до спайка (monitor/gas_causes.py), затем текст по топ-N контрактам
(monitor/gas_report.py). Все его запросы — чеки, выборочные транзакции, имена, возраст — идут из одного суточного
бюджета `max_requests_per_day`: спайк-шторм не должен съесть ingest.

Спайк без виновника не присылается. Виновник — контракт из топа с
долей газа от `min_culprit_share`, у которого главный вид активности из `cause_kinds` и разных отправителей от
`min_cause_senders`, или такая же волна деплоев. О коллекции, которая уже
приходила минт-алертом, газ не пишет: с 12.12 так повторились 9 предметов из 12.

У сигнала нет контракта: ключ дедупа — (сеть, "network", "gas_spike"), поэтому повтор гасится обычным cooldown.
"""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING, Any, Callable

from monitor.alerts.format import ExplorerLinks
from monitor.alerts.cards import GasCulprit, gas_card
from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import Enricher
from monitor.detectors.ignore import IgnoreList
from monitor.gas_causes import ContractAgeProbe, GasSampler, RequestBudget
from monitor.gas_report import CAUSE_NAMES, GasReport, cause_rule
from monitor.models import Alert, Card, Event
from monitor.settings import ChainRuntime
from monitor.store import Store

if TYPE_CHECKING:
    from monitor.mutes import Blocklist

log = logging.getLogger("monitor.detectors.gas_spike")

NETWORK = "network"      # псевдо-адрес: сигнал про сеть целиком, а не про контракт
GWEI = 10**9


class GasSpikeDetector(EventDetector):
    name = "gas_spike"
    signals = ("gas_spike",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, bucket_seconds: int = 300,
                 clock: Callable[[], float] = time.time, sampler: Any | None = None, age_probe: Any | None = None,
                 blocklist: Blocklist | None = None):
        super().__init__(cfg)
        self.chain = chain
        self._store = store
        self._bs = bucket_seconds
        self._clock = clock
        self.ratio = float(self.param("ratio", 2))
        self.window_sec = int(self.param("window_sec", 3600))
        self.min_samples = int(self.param("min_samples", 20))
        self._last_alert_block: int | None = None
        # Разбор причин: выборка чеков за окно до спайка. На Robinhood чаевых нет и baseFee растёт от нагрузки за
        # минуты, поэтому смотрится окно, а не один блок; на eth в то же окно попадает весь разгон baseFee.
        self.causes = bool(self.param("causes", True))
        self.sample_blocks = int(self.param("sample_blocks", 15))
        self.lookback_sec = float(self.param("lookback_sec", 300))
        self.pause_sec = float(self.param("pause_sec", 0.5))
        self.top = int(self.param("top", 3))
        self.min_culprit_share = float(self.param("min_culprit_share", 0.10))
        # Какой виновник делает спайк сообщением: вид активности и толпа. Без
        # параметров — любой вид и любое число отправителей, как раньше.
        self.cause_kinds = self._cause_kinds(self.param("cause_kinds", None))
        self.min_cause_senders = max(1, int(self.param("min_cause_senders", 1)))
        self.contract_age = bool(self.param("contract_age", True))
        self.age_horizon_days = int(self.param("age_horizon_days", 7))
        self.age_resolution_sec = float(self.param("age_resolution_sec", 300))
        self.budget = RequestBudget(int(self.param("max_requests_per_day", 600)))
        self._sampler = sampler
        self._age_probe = age_probe
        self._ignore = IgnoreList(chain.cfg.ignore)
        # Свёртка «Инфраструктура из ignore» слушается выключений правил со страницы; классификация обёрток — нет:
        # выключенное правило не должно превращать оборачивание WETH в «минт».
        self._blocklist = blocklist

    @staticmethod
    def _cause_kinds(names: list[str] | str | None) -> frozenset[str] | None:
        if names is None:
            return None
        names = [names] if isinstance(names, str) else list(names)
        unknown = sorted(set(names) - set(CAUSE_NAMES))
        if unknown:
            raise ValueError(f"gas_spike.cause_kinds: неизвестные виды {unknown}, есть {list(CAUSE_NAMES)}")
        if not names:
            raise ValueError("gas_spike.cause_kinds пуст: глушился бы каждый разобранный спайк; выключить сигнал — "
                             "enabled: false")
        return frozenset(names)

    async def on_events(self, events: list[Event]) -> list[Alert]:
        return []      # сигнал живёт на заголовках блоков, а не на логах

    async def on_tick(self, head_block: int) -> list[Alert]:
        latest = await self._store.block_gas.latest(self.chain.slug)
        if latest is None:
            return []
        block, base_fee = latest
        if block == self._last_alert_block:
            return []
        now = int(self._clock())
        samples = await self._store.block_gas.count_since(self.chain.slug, now - self.window_sec)
        if samples < self.min_samples:
            log.debug("[%s] gas_spike: истории baseFee %d из %d, молчу", self.chain.slug, samples, self.min_samples)
            return []
        median = await self._store.block_gas.median_since(self.chain.slug, now - self.window_sec)
        if not median:
            return []
        ratio = base_fee / median
        if ratio < self.ratio:
            return []

        self._last_alert_block = block
        log.info("[%s] gas_spike: baseFee %.1f gwei при медиане %.1f (x%.2f)", self.chain.slug, base_fee / GWEI,
                 median / GWEI, ratio)
        alert = Alert(
            chain=self.chain.slug, signal="gas_spike", contract=NETWORK,
            bucket_start=now // self._bs * self._bs, bucket_seconds=self._bs, block=block,
            metric="base_fee_gwei", value=base_fee / GWEI, mean=median / GWEI,
            # Размер спайка — первым в заголовке, причину разбор допишет следом.
            headline=f"газ x{ratio:.2f}",
            details={
                "Отношение к медиане": f"x{ratio:.2f}",
                "Окно": f"{self.window_sec // 60} мин, {samples} блоков",
                "Блок": str(block),
            },
        )
        alert.card = self._card(alert)      # без виновника: таким сообщение и уйдёт, если разбор не удастся
        return [alert]

    def _card(self, alert: Alert, culprit: GasCulprit | None = None) -> Card:
        usual = alert.mean or alert.value
        return gas_card(ratio=alert.value / usual, fee_gwei=alert.value, usual_gwei=usual, culprit=culprit,
                        window_sec=int(self.lookback_sec))

    def _is_wrapper(self, address: str) -> bool:
        """Минт обёртки — это оборачивание монеты, а не минт: WETH и прочая инфраструктура из ignore. NFT LP-позиций —
        тоже: толпа, добавляющая ликвидность, не минтит коллекцию."""
        weth = (self.chain.cfg.weth or "").lower()
        return address == weth or any(self._ignore.blocks(address, s) for s in ("mint_erc20", "mint_erc721"))

    def _folded(self, address: str) -> bool:
        if self._blocklist is not None:
            return self._blocklist.ignored_by_rule(address, "contract_activity")
        return self._ignore.blocks(address, "contract_activity")

    def _sampler_for(self, ctx: Any) -> Any | None:
        if self._sampler is None and ctx.pool is not None:
            self._sampler = GasSampler(self.chain.slug, ctx.pool, ctx.store,
                                       block_time_sec=self.chain.cfg.block_time_sec,
                                       sample_blocks=self.sample_blocks, lookback_sec=self.lookback_sec,
                                       pause_sec=self.pause_sec, budget=self.budget, is_wrapper=self._is_wrapper)
        return self._sampler

    def _age_probe_for(self, ctx: Any) -> Any | None:
        if not self.contract_age:
            return None
        if self._age_probe is None and ctx.pool is not None:
            self._age_probe = ContractAgeProbe(self.chain.slug, ctx.pool, ctx.store,
                                               block_time_sec=self.chain.cfg.block_time_sec,
                                               horizon_sec=self.age_horizon_days * 86400,
                                               resolution_sec=self.age_resolution_sec, budget=self.budget)
        return self._age_probe

    async def enrich(self, alert: Alert, ctx: Any) -> None:
        if not self.causes or alert.block is None:
            return
        sampler = self._sampler_for(ctx)
        breakdown = await sampler.breakdown(alert.block) if sampler is not None else None
        if breakdown is None:
            alert.details["Причины"] = "разбор не удался: RPC не ответил или исчерпан суточный бюджет запросов"
            return
        if not breakdown.entries and not breakdown.deploys:
            alert.details["Причины"] = f"в выборке из {breakdown.sampled} блоков нет транзакций"
            return
        links = ExplorerLinks(tx=self.chain.cfg.explorer.tx, address=self.chain.cfg.explorer.address)
        report = GasReport(chain=self.chain.slug, store=ctx.store, enricher=Enricher(ctx), pool=ctx.pool,
                           budget=self.budget, age_probe=self._age_probe_for(ctx),
                           opensea=getattr(ctx, "opensea", None), address_url=links.address_url, now=ctx.now,
                           top=self.top, lookback_sec=self.lookback_sec, horizon_days=self.age_horizon_days,
                           is_ignored=self._folded,
                           label_of=self._ignore.label_of, min_culprit_share=self.min_culprit_share,
                           dexscreener=getattr(ctx, "dexscreener", None),
                           native_symbol=self.chain.cfg.native_symbol, cause_kinds=self.cause_kinds,
                           min_cause_senders=self.min_cause_senders)
        verdict = await report.fill(alert, breakdown)
        if verdict.cause is None:
            # 2026-09-18 — спайк без виновника не присылать (на eth таких было 60 из 62);
            # 2026-12-11 — виновник только «по типу минта» (за 07–11.12 таких было 4 спайка из 53).
            rule = cause_rule(self.cause_kinds, self.min_cause_senders, self.min_culprit_share)
            raise SuppressAlert(f"спайк без виновника: {verdict.largest}; виновник — {rule}")
        who = verdict.culprit
        if who is not None and who.address and \
                await self._store.alerts.count_since((self.chain.slug, who.address, "mint_erc721"), since=0):
            raise SuppressAlert(f"о коллекции уже был минт-алерт: {verdict.cause}")
        alert.headline = f"{alert.headline} · {verdict.cause}" if alert.headline else verdict.cause
        alert.card = self._card(alert, verdict.culprit)
        log.info("[%s] gas_spike: разбор %d блоков, причина — %s", self.chain.slug, breakdown.sampled, verdict.cause)
