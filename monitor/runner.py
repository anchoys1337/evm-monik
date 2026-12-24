"""run: проверка endpoint'ов, ингестер + движок детекторов на каждую сеть из CHAINS, счётчики RPC, TTL, остановка."""

from __future__ import annotations

import asyncio
import functools
import logging
import sys
import time
import webbrowser
from dataclasses import dataclass
from typing import Awaitable, Callable, Mapping

import aiohttp

from monitor.aggregate.rollup import Rollup
from monitor.alerts.factory import build_pipeline, secrets_of
from monitor.alerts.pipeline import AlertPipeline
from monitor.alerts.repeats import RepeatPolicy
from monitor.baseline.service import DAY, BaselineService
from monitor.config_schema import SIGNALS
from monitor.detectors.admin_events import AdminEventsDetector
from monitor.detectors.approval_spike import ApprovalSpikeDetector
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.dormant_wallet import DormantWalletDetector
from monitor.detectors.engine import DetectionEngine
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.detectors.flash_loan import FlashLoanDetector
from monitor.detectors.fresh_wallets import FreshWalletClusterDetector
from monitor.detectors.gas_spike import GasSpikeDetector
from monitor.detectors.identical_deposits import IdenticalDepositsDetector
from monitor.detectors.inscriptions import InscriptionsDetector
from monitor.detectors.liquidations import LiquidationsDetector
from monitor.detectors.liquidity_removal import LiquidityRemovalDetector
from monitor.detectors.missed_mints import MissedMintsDetector
from monitor.detectors.new_pool import NewPoolDetector
from monitor.detectors.token_mint import MINT_SIGNALS, TokenMintDetector
from monitor.detectors.watchlist_cluster import WatchlistClusterDetector
from monitor.detectors.watchlist_first_touch import WatchlistFirstTouchDetector
from monitor.prices import PriceOracle
from monitor.dexscreener import DexScreenerClient
from monitor.drops import DropLog
from monitor.etherscan import EtherscanClient
from monitor.opensea import OpenSeaClient
from monitor.ingest.chain import ChainIngester, RpcLike
from monitor.logging_setup import redactor
from monitor.mutes import Blocklist, MuteService
from monitor.nft_volume import NftVolumeFilter
from monitor.rpc import RpcPool, RpcStats, web3_endpoint
from monitor.settings import AppConfig, ChainRuntime, SettingsError
from monitor.store import Store
from monitor.store.db import Database
from monitor.topics import ingest_topics, topic0
from monitor.web.console import Console
from monitor.web.logbuffer import LogBuffer
from monitor.web.server import WebServer

log = logging.getLogger("monitor.runner")

TTL_CLEANUP_INTERVAL_SEC = 600
EVENT_ALERTS_DRAIN_SEC = 20      # при остановке: сколько ждать обогащения уже найденных событийных алертов
GAS_RETENTION_SEC = 6 * 3600     # истории baseFee хватает окна S11 с запасом
DROPS_FLUSH_SEC = 30             # журнал отброшенных сбрасывается в базу раз в 30 с
KNOWN_SIGNALS = {"contract_activity", "mint_erc20", "mint_erc721", "approval_spike", "liquidations"}


def build_pools(cfg: AppConfig, stats: RpcStats) -> dict[str, RpcPool]:
    return {
        chain.slug: RpcPool(
            chain.slug,
            [web3_endpoint(url, cfg.root.rpc.timeout_sec, chain.cfg.getlogs_max_blocks) for url in chain.rpc_http],
            cfg.root.rpc,
            stats,
        )
        for chain in cfg.chains
    }


async def verify_chain_ids(chains: list[ChainRuntime], pools: Mapping[str, RpcPool],
                           stats: RpcStats | None = None) -> None:
    """Каждый endpoint опрашивается один раз: eth_chainId обязан совпасть с chain_id из yaml."""
    for chain in chains:
        for endpoint in pools[chain.slug].endpoints:
            try:
                response = await endpoint.transport("eth_chainId", [])
            except Exception as exc:  # noqa: BLE001 — недоступный endpoint не блокирует старт, пул его отсеет
                log.warning("[%s] %s: eth_chainId не удался (%s), endpoint остаётся в пуле", chain.slug,
                            endpoint.label, type(exc).__name__)
                if stats:
                    stats.record(chain.slug, endpoint.label, "eth_chainId", ok=False)
                continue
            if stats:
                stats.record(chain.slug, endpoint.label, "eth_chainId", ok=True)
            result = response.get("result") if isinstance(response, dict) else None
            if not result:
                log.warning("[%s] %s: пустой ответ на eth_chainId", chain.slug, endpoint.label)
                continue
            got = int(result, 16)
            if got != chain.cfg.chain_id:
                raise SettingsError(
                    f"[{chain.slug}] endpoint {endpoint.label} отвечает eth_chainId={got}, а в config.yaml "
                    f"chain_id={chain.cfg.chain_id}. Проверьте {chain.slug.upper()}_RPC_HTTP"
                )
            log.info("[%s] %s: chain_id=%d ok", chain.slug, endpoint.label, got)


def activity_mode_for(cfg: AppConfig, chain: ChainRuntime) -> str | None:
    """S1 считается по block path, если он включён (иначе один контракт алертил бы дважды с разными метриками)."""
    detector = cfg.root.detectors.get("contract_activity")
    if detector is None or not detector.enabled:
        return None
    return "block" if "block" in chain.ingest else "logs"


def mint_enabled(cfg: AppConfig) -> bool:
    return detector_enabled(cfg, "token_mint")


def detector_enabled(cfg: AppConfig, name: str) -> bool:
    detector = cfg.root.detectors.get(name)
    return detector is not None and detector.enabled


def eth_usd_source(chains: list[ChainRuntime],
                   oracles: Mapping[str, PriceOracle]) -> Callable[[], Awaitable[float | None]] | None:
    """Цена 1 ETH в долларах. Объём OpenSea ведётся в ETH на любой сети, а фид Chainlink ETH/USD прописан только там,
    где WETH есть в assets (eth): цена у ETH одна, поэтому robinhood спрашивает её у оракула eth."""
    for chain in chains:
        weth = chain.cfg.weth
        asset = oracles[chain.slug].asset(weth) if weth else None
        if asset is not None:
            return functools.partial(oracles[chain.slug].usd, weth, 10 ** asset.decimals)
    return None


def nft_volume_filter(cfg: AppConfig, oracles: Mapping[str, PriceOracle]) -> NftVolumeFilter | None:
    section = cfg.root.nft_volume_filter
    if not section.enabled:
        return None
    return NftVolumeFilter(min_eth=section.min_volume_eth, min_usd=section.min_volume_usd,
                           signals=frozenset(section.signals), paid_mint_passes=section.paid_mint_passes,
                           eth_usd=eth_usd_source(cfg.chains, oracles))


@dataclass
class ConsoleState:
    """Решения со страницы, которые действуют и без неё: глушения, выключенные правила, интервалы, журнал."""

    blocklists: dict[str, Blocklist]
    mutes: MuteService
    policy: RepeatPolicy
    drops: DropLog


async def open_console_state(cfg: AppConfig, store: Store) -> ConsoleState:
    blocklists = {chain.slug: Blocklist(chain.slug, chain.cfg.ignore) for chain in cfg.chains}
    mutes = MuteService(store.mutes, blocklists)
    await mutes.load()
    saved = await store.signal_settings.all()
    for signal in sorted(set(saved) - SIGNALS):
        log.warning("интервал повторов со страницы для неизвестного сигнала %s пропущен", signal)
    page = {signal: seconds for signal, seconds in saved.items() if signal in SIGNALS}
    for signal, seconds in sorted(page.items()):
        log.info("интервал повторов %s задан со страницы: %d с", signal, seconds)
    alerts = cfg.root.alerts
    policy = RepeatPolicy(cooldown_sec=alerts.cooldown_sec, repeat_cooldown_sec=alerts.repeat_cooldown_sec,
                          config_overrides=alerts.cooldown_overrides, page=page)
    return ConsoleState(blocklists=blocklists, mutes=mutes, policy=policy, drops=DropLog(store.drops))


async def open_reader(db_url: str, store: Store) -> Database:
    """Соединение только на чтение; у базы в памяти второго соединения нет — страница читает через основное."""
    try:
        return await Database.open_readonly(db_url)
    except ValueError:
        return store.db


def open_in_browser(url: str) -> None:
    """В фоне: webbrowser.open бывает медленным, а старт ingest его ждать не должен."""
    future = asyncio.get_running_loop().run_in_executor(None, webbrowser.open, url)

    def report(done: asyncio.Future) -> None:
        if not done.cancelled() and done.exception() is not None:
            log.info("браузер не открылся (%s), страница: %s", done.exception(), url)

    future.add_done_callback(report)


async def flush_drops(drops: DropLog) -> None:
    try:
        await drops.flush()
    except Exception as exc:  # noqa: BLE001 — остановку не держим
        log.warning("журнал отброшенных не сброшен при остановке: %s: %s", type(exc).__name__, exc)


class Runner:
    def __init__(self, cfg: AppConfig, store: Store, pools: Mapping[str, RpcLike], pipeline: AlertPipeline | None,
                 stats: RpcStats, *, event_alerts_drain_sec: float = EVENT_ALERTS_DRAIN_SEC,
                 blocklists: Mapping[str, Blocklist] | None = None, drop_log: DropLog | None = None,
                 mutes: MuteService | None = None, drops_flush_sec: float = DROPS_FLUSH_SEC):
        self.cfg = cfg
        self.store = store
        self.pools = pools
        self.pipeline = pipeline
        self.stats = stats
        self.event_alerts_drain_sec = event_alerts_drain_sec
        self.blocklists = dict(blocklists or {})
        self.drop_log = drop_log
        self.mutes = mutes
        self.drops_flush_sec = drops_flush_sec

    def _price_ttl(self) -> float:
        """Один оракул цен на сеть: TTL берётся у flash_loan, ликвидации пользуются той же ценой."""
        flash = self.cfg.root.detectors.get("flash_loan")
        return float((flash.model_extra or {}).get("price_ttl_sec", 300)) if flash is not None else 300.0

    @staticmethod
    def _log_nft_volume(nft_volume: NftVolumeFilter, opensea: bool) -> None:
        signals = ", ".join(sorted(nft_volume.signals))
        if not opensea:
            log.warning("nft_volume_filter (%s): без OPENSEA_API_KEY объёма коллекций нет — фильтр ничего не глушит",
                        signals)
            return
        bar = f"{nft_volume.min_eth:g} ETH"
        if nft_volume.min_usd is not None:
            bar += f" и ${nft_volume.min_usd:g}" if nft_volume.eth_usd else " (цены ETH нет — доллары не считаются)"
        paid = ", платный минт проходит" if nft_volume.paid_mint_passes else ""
        log.info("nft_volume_filter: %s по коллекциям с объёмом OpenSea за сутки меньше %s глушатся%s", signals, bar, paid)

    def build_ingesters(self, engines: Mapping[str, DetectionEngine] | None = None) -> list[ChainIngester]:
        engines = engines or {}
        return [
            ChainIngester(chain, self.pools[chain.slug], self.store, topics=ingest_topics(self.cfg.root, chain.cfg),
                          on_events=engines[chain.slug].queue_events if chain.slug in engines else None)
            for chain in self.cfg.chains
        ]

    def build_engines(self, session: aiohttp.ClientSession | None,
                      stale_after_sec: int | None | object = ...) -> list[DetectionEngine]:
        root = self.cfg.root
        bs = root.storage.bucket_seconds
        stale_after = root.alerts.stale_after_sec if stale_after_sec is ... else stale_after_sec
        etherscan = None
        if session is not None and self.cfg.etherscan_api_key:
            etherscan = EtherscanClient(session, self.cfg.etherscan_api_key, root.etherscan.base_url, root.etherscan.rps)
        opensea = None
        os_chains = {c.slug: c.cfg.opensea_chain for c in self.cfg.chains if c.cfg.opensea_chain}
        if session is not None and self.cfg.opensea_api_key and os_chains:
            opensea = OpenSeaClient(session, self.cfg.opensea_api_key, os_chains,
                                    floor_ttl_sec=root.opensea.floor_ttl_sec)
            log.info("opensea: floor и картинки для сетей %s", ", ".join(sorted(os_chains)))
        dexscreener = None
        ds_chains = {c.slug: c.cfg.dexscreener_chain for c in self.cfg.chains if c.cfg.dexscreener_chain}
        if session is not None and ds_chains:
            dexscreener = DexScreenerClient(session, ds_chains, ttl_sec=root.dexscreener.ttl_sec)
            log.info("dexscreener: рынок токенов для сетей %s", ", ".join(sorted(ds_chains)))
        chain_modes = {c.slug: c.cfg.baseline for c in self.cfg.chains}
        oracles = {c.slug: PriceOracle(c.cfg.assets, self.pools[c.slug], ttl_sec=self._price_ttl())
                   for c in self.cfg.chains}
        nft_volume = nft_volume_filter(self.cfg, oracles)
        if nft_volume is not None:
            self._log_nft_volume(nft_volume, opensea is not None)
        engines = []
        for chain in self.cfg.chains:
            baselines = BaselineService(self.store, root.baseline, bs, chain_modes)
            activity_mode = activity_mode_for(self.cfg, chain)
            mint = mint_enabled(self.cfg)
            approval = detector_enabled(self.cfg, "approval_spike")
            liquidations = detector_enabled(self.cfg, "liquidations") and bool(chain.cfg.aave_pools)
            prices = oracles[chain.slug]
            detectors = []
            mint_signals = MINT_SIGNALS
            if activity_mode:
                detectors.append(ContractActivityDetector(root.detectors["contract_activity"], baselines, activity_mode, bs))
            if mint:
                token_mint = TokenMintDetector(root.detectors["token_mint"], baselines, bs)
                detectors.append(token_mint)
                # Rollup считает бакеты только для тех видов минтов, которые детектор действительно смотрит.
                mint_signals = token_mint.signals
                if mint_signals != MINT_SIGNALS:
                    log.info("[%s] token_mint: только %s", chain.slug, ", ".join(mint_signals))
            if approval:
                detectors.append(ApprovalSpikeDetector(root.detectors["approval_spike"], baselines, bs))
            if detector_enabled(self.cfg, "fresh_wallet_cluster"):
                if activity_mode == "block":
                    detectors.append(FreshWalletClusterDetector(root.detectors["fresh_wallet_cluster"], baselines, bs))
                else:
                    # S7 читает бакеты contract_activity block path, а Rollup считает их только при включённом S1.
                    missing = [need for need, ok in (("ingest=block", "block" in chain.ingest),
                                                     ("включённый contract_activity", activity_mode is not None)) if not ok]
                    log.info("[%s] fresh_wallet_cluster выключен: нужен %s (считается по tx.from в бакетах contract_activity)",
                             chain.slug, " и ".join(missing))
            if liquidations:
                detectors.append(LiquidationsDetector(root.detectors["liquidations"], baselines, bs, prices))
            rollup = Rollup(self.store, chain.slug, bs, activity_mode, mint, topic0("Transfer"), approval=approval,
                            approval_topic0=topic0("Approval"), mint_signals=mint_signals,
                            liquidation_pools=list(chain.cfg.aave_pools) if liquidations else None,
                            liquidation_topic0=topic0("LiquidationCall"))
            ctx = EnrichContext(chain=chain, store=self.store, pool=self.pools[chain.slug], etherscan=etherscan,
                                tx_links=root.alerts.tx_links, bucket_seconds=bs, opensea=opensea,
                                dexscreener=dexscreener, nft_volume=nft_volume)
            # Один блоклист на сеть: движок и gas_spike видят одни и те же выключения правил со страницы.
            blocklist = self.blocklists.get(chain.slug) or Blocklist(chain.slug, chain.cfg.ignore)
            engine = DetectionEngine(chain.slug, self.store, rollup, baselines, detectors, self.pipeline, ctx,
                                     stale_after_sec=stale_after, blocklist=blocklist, drops=self.drop_log)
            if chain.cfg.ignore:
                log.info("[%s] в списке ignore %d контрактов", chain.slug, len(chain.cfg.ignore))
            new_pool_cfg = root.detectors.get("new_pool")
            if new_pool_cfg is not None and new_pool_cfg.enabled:
                new_pool = NewPoolDetector(new_pool_cfg, chain, self.store, bucket_seconds=bs)
                if new_pool.active:
                    engine.add_event_detector(new_pool)
                else:
                    log.info("[%s] new_pool выключен: нет фабрик или адреса WETH в config.yaml", chain.slug)
            if detector_enabled(self.cfg, "liquidity_removal"):
                removal = LiquidityRemovalDetector(root.detectors["liquidity_removal"], chain, bucket_seconds=bs)
                if removal.active:
                    engine.add_event_detector(removal)
                else:
                    log.info("[%s] liquidity_removal выключен: нет адреса WETH в config.yaml", chain.slug)
            if detector_enabled(self.cfg, "watchlist_first_touch"):
                engine.add_event_detector(
                    WatchlistFirstTouchDetector(root.detectors["watchlist_first_touch"], chain, self.store, bs)
                )
            if detector_enabled(self.cfg, "watchlist_cluster"):
                # RPC нужен подсчёту по действиям: на logs-сети покупка за нативную монету видна только из самой
                # транзакции (отправитель и value). Коллекцию без вторички детектор не предлагает, пока pipeline
                # держит её в карантине, — тот же срок, что у pipeline.
                quarantine = root.alerts.suppress_cooldown_sec
                engine.add_event_detector(
                    WatchlistClusterDetector(root.detectors["watchlist_cluster"], chain, self.store, bs,
                                             tx_facts=Enricher(ctx).tx_sender_value,
                                             recheck_sec=root.alerts.cooldown_sec if quarantine is None else quarantine)
                )
            if detector_enabled(self.cfg, "flash_loan"):
                flash = FlashLoanDetector(root.detectors["flash_loan"], chain, prices, bucket_seconds=bs)
                if flash.active:
                    engine.add_event_detector(flash)
                else:
                    log.info("[%s] flash_loan выключен: в config.yaml нет aave_pools", chain.slug)
            if detector_enabled(self.cfg, "identical_deposits"):
                engine.add_event_detector(IdenticalDepositsDetector(root.detectors["identical_deposits"], chain,
                                                                    self.store, bucket_seconds=bs, prices=prices,
                                                                    eth_usd=eth_usd_source(self.cfg.chains, oracles)))
            if detector_enabled(self.cfg, "missed_mints"):
                if opensea is not None and mint and "mint_erc721" in mint_signals:
                    engine.add_event_detector(MissedMintsDetector(root.detectors["missed_mints"], chain, self.store,
                                                                  opensea, token_mint))
                else:
                    log.info("[%s] missed_mints выключен: нужны OPENSEA_API_KEY и mint_erc721 в token_mint", chain.slug)
            if detector_enabled(self.cfg, "gas_spike"):
                engine.add_event_detector(GasSpikeDetector(root.detectors["gas_spike"], chain, self.store,
                                                           bucket_seconds=bs, blocklist=blocklist))
            if detector_enabled(self.cfg, "inscriptions"):
                if "block" in chain.ingest:
                    engine.add_event_detector(InscriptionsDetector(root.detectors["inscriptions"], chain, self.store,
                                                                   bucket_seconds=bs))
                else:
                    log.info("[%s] inscriptions выключен: нужен ingest=block (calldata приходит с транзакциями блока)",
                             chain.slug)
            if detector_enabled(self.cfg, "admin_events"):
                admin = AdminEventsDetector(root.detectors["admin_events"], chain, bucket_seconds=bs)
                if admin.active:
                    engine.add_event_detector(admin)
                else:
                    log.info("[%s] admin_events выключен: в config.yaml пуст protocols", chain.slug)
            if detector_enabled(self.cfg, "dormant_wallet"):
                if "block" not in chain.ingest:
                    log.info("[%s] dormant_wallet выключен: нужен ingest=block (считается по tx.from)", chain.slug)
                else:
                    dormant = DormantWalletDetector(root.detectors["dormant_wallet"], ctx, bucket_seconds=bs)
                    if dormant.active:
                        engine.add_event_detector(dormant)
                    else:
                        log.info("[%s] dormant_wallet выключен: нужен ETHERSCAN_API_KEY и etherscan_chain_id",
                                 chain.slug)
            engines.append(engine)
        return engines

    async def run(self, stop: asyncio.Event | None = None, session: aiohttp.ClientSession | None = None) -> None:
        stop = stop or asyncio.Event()
        engines = {engine.chain: engine for engine in self.build_engines(session)}
        # Событийные алерты обогащаются своей задачей: ingest не должен ждать OpenSea, DexScreener и RPC.
        senders = [asyncio.create_task(engine.run_event_alerts(), name=f"event-alerts-{engine.chain}")
                   for engine in engines.values()]
        tasks = [asyncio.create_task(ing.run(), name=f"ingest-{ing.slug}") for ing in self.build_ingesters(engines)]
        tasks += [asyncio.create_task(self._engine_loop(engine), name=f"engine-{engine.chain}")
                  for engine in engines.values()]
        tasks.append(asyncio.create_task(self._stats_loop(), name="rpc-stats"))
        tasks.append(asyncio.create_task(self._ttl_loop(), name="events-ttl"))
        if self.drop_log is not None:
            tasks.append(asyncio.create_task(self._drops_loop(), name="drops-flush"))
        try:
            await stop.wait()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            # Ingest уже стоит, новых алертов не будет: найденные дообогащаются и уходят в каналы до остановки.
            await self._drain_event_alerts(list(engines.values()))
            for task in senders:
                task.cancel()
            await asyncio.gather(*senders, return_exceptions=True)

    async def _drain_event_alerts(self, engines: list[DetectionEngine]) -> None:
        waiting = [engine for engine in engines if engine.pending_event_alerts]
        if not waiting:
            return
        try:
            await asyncio.wait_for(asyncio.gather(*(engine.drain_event_alerts() for engine in waiting)),
                                   timeout=self.event_alerts_drain_sec)
        except TimeoutError:
            for engine in waiting:
                if engine.pending_event_alerts:
                    log.warning("[%s] остановка: %d найденных алертов не дождались обогащения за %.0f с и потеряны",
                                engine.chain, engine.pending_event_alerts, self.event_alerts_drain_sec)

    async def _engine_loop(self, engine: DetectionEngine) -> None:
        interval = self.cfg.root.storage.rollup_interval_sec
        while True:
            await asyncio.sleep(interval)
            try:
                alerts = await engine.tick()
                if alerts:
                    log.info("[%s] детекторы: %d алертов за тик", engine.chain, len(alerts))
                state = await self.store.chain_state.get(engine.chain)
                if state is not None and state.head_block is not None:
                    await engine.on_tick(state.head_block)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 — один плохой тик не должен останавливать сеть
                log.exception("[%s] ошибка тика rollup/детекторов", engine.chain)

    async def _stats_loop(self) -> None:
        interval = self.cfg.root.rpc.stats_log_interval_sec
        while True:
            await asyncio.sleep(interval)
            for chain in self.cfg.chains:
                log.info("[%s] %s", chain.slug, self.stats.report(chain.slug))

    async def _ttl_loop(self) -> None:
        while True:
            await asyncio.sleep(TTL_CLEANUP_INTERVAL_SEC)
            try:
                await self.cleanup_events()
                await self.cleanup_buckets()
                await self.cleanup_block_gas()
                await self.cleanup_console()
                await self.cleanup_live_cards()
            except Exception:  # noqa: BLE001 — TTL не должен ронять сервис
                log.exception("TTL-очистка не удалась")

    async def _drops_loop(self) -> None:
        while True:
            await asyncio.sleep(self.drops_flush_sec)
            try:
                await self.drop_log.flush()
            except Exception as exc:  # noqa: BLE001 — пачка остаётся в памяти до следующей попытки
                log.warning("журнал отброшенных не сброшен (%s: %s), повтор через %.0f с", type(exc).__name__, exc,
                            self.drops_flush_sec)

    async def cleanup_console(self, now: float | None = None) -> dict[str, int]:
        """Журнал отброшенных старше web.drops_retention_days и история глушений старше 7 дней."""
        now = now if now is not None else time.time()
        days = self.cfg.root.web.drops_retention_days
        removed = {"drops": await self.store.drops.delete_older_than(now - days * DAY)}
        if self.mutes is not None:
            removed["mutes"] = await self.mutes.cleanup()
        return removed

    async def cleanup_events(self, now: float | None = None) -> dict[str, int]:
        now = now if now is not None else time.time()
        removed: dict[str, int] = {}
        for chain in self.cfg.chains:
            ttl_hours = chain.cfg.events_ttl_hours or self.cfg.root.storage.events_ttl_hours
            cutoff = int(now - ttl_hours * 3600)
            n = await self.store.events.delete_older_than(chain.slug, cutoff)
            removed[chain.slug] = n
            if n:
                log.info("[%s] TTL: удалено %d событий старше %d ч", chain.slug, n, ttl_hours)
        return removed

    async def cleanup_buckets(self, now: float | None = None) -> dict[str, int]:
        """Бакеты нужны на окно baseline: 2 дня для rolling, weeks*7+1 дней для hour_of_week."""
        now = now if now is not None else time.time()
        removed: dict[str, int] = {}
        for chain in self.cfg.chains:
            mode = chain.cfg.baseline
            retention = (mode.weeks * 7 + 1) * DAY if mode.mode == "hour_of_week" else 2 * DAY
            n = await self.store.buckets.delete_older_than(chain.slug, int(now - retention))
            removed[chain.slug] = n
            if n:
                log.info("[%s] retention: удалено %d бакетов старше %d дней", chain.slug, n, retention // DAY)
        return removed

    async def cleanup_live_cards(self, now: float | None = None) -> int:
        """Карточки, которые обновлять уже не будут: после такой тишины следующий алерт уйдёт новым сообщением."""
        now = now if now is not None else time.time()
        return await self.store.live_cards.delete_older_than(now - self.cfg.root.alerts.live_cards.revive_after_sec)

    async def cleanup_block_gas(self, now: float | None = None) -> dict[str, int]:
        now = now if now is not None else time.time()
        removed: dict[str, int] = {}
        for chain in self.cfg.chains:
            removed[chain.slug] = await self.store.block_gas.delete_older_than(chain.slug,
                                                                              int(now - GAS_RETENTION_SEC))
        return removed


async def run_command(cfg: AppConfig, *, web: bool = True, stop: asyncio.Event | None = None) -> int:
    stats = RpcStats()
    pools = build_pools(cfg, stats)
    try:
        await verify_chain_ids(cfg.chains, pools, stats)
    except SettingsError as exc:
        print(f"Ошибка конфигурации: {exc}", file=sys.stderr)
        for pool in pools.values():
            await pool.close()
        return 2

    web_cfg = cfg.root.web
    use_web = web and web_cfg.enabled
    store = await Store.open(cfg.db_url)
    logs: LogBuffer | None = None
    reader: Database | None = None
    server: WebServer | None = None
    try:
        state = await open_console_state(cfg, store)
        if use_web:
            logs = LogBuffer(web_cfg.log_lines, secrets_of(cfg))
            logging.getLogger().addHandler(logs)
        async with aiohttp.ClientSession() as session:
            console = None
            if use_web:
                reader = await open_reader(cfg.db_url, store)
                console = Console(cfg=cfg, reader=reader, mutes=state.mutes, policy=state.policy,
                                  settings=store.signal_settings, drops=state.drops, logs=logs, stats=stats,
                                  port=web_cfg.port)
                server = WebServer(console, web_cfg.port, redact=redactor(secrets_of(cfg)))
                try:
                    # Порт до каналов и ingest: занят — почти всегда это второй экземпляр, который слал бы дубли.
                    await server.start()
                except OSError as exc:
                    server = None
                    log.error("страница: 127.0.0.1:%d занят (%s). Похоже, монитор уже запущен — второй экземпляр "
                              "слал бы дубли. Остановите первый или запустите с --no-web", web_cfg.port, exc)
                    return 2
            mute_base = f"http://127.0.0.1:{server.port}" if server is not None and web_cfg.mute_links else None
            pipeline = build_pipeline(cfg, session, last_sent=await store.alerts.last_sent(),
                                      on_accepted=store.alerts.record, repeat_count=store.alerts.count_since,
                                      policy=state.policy, on_dropped=state.drops.add_alert,
                                      on_delivered=store.alerts.set_delivery, mute_base=mute_base,
                                      live_cards=store.live_cards)
            if console is not None:
                console.pipeline = pipeline
            await pipeline.start()
            runner = Runner(cfg, store, pools, pipeline, stats, blocklists=state.blocklists, drop_log=state.drops,
                            mutes=state.mutes)
            log.info("старт: сети=%s каналы=%s db=%s etherscan=%s страница=%s", ",".join(c.slug for c in cfg.chains),
                     ",".join(pipeline.sink_names), cfg.db_url, "on" if cfg.etherscan_api_key else "off",
                     server.url if server is not None else "выключена")
            if server is not None and web_cfg.open_browser:
                open_in_browser(server.url)
            try:
                await runner.run(stop, session=session)
            finally:
                log.info("остановка: страница, журнал отброшенных, каналы, БД и RPC")
                if server is not None:
                    await server.stop()
                    server = None
                await flush_drops(state.drops)
                await pipeline.stop()
    finally:
        if server is not None:
            await server.stop()
        if reader is not None and reader is not store.db:
            await reader.close()
        if logs is not None:
            logging.getLogger().removeHandler(logs)
        await store.close()
        for pool in pools.values():
            await pool.close()
    return 0
