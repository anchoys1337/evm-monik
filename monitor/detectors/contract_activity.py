"""S1 contract_activity: уникальных tx (logs path) или уникальных отправителей (block path) к контракту за бакет.

Обогащение: топ-3 topic0 / селекторов, выборка tx (для logs path — отправители 5 tx через getTransactionByHash),
name/symbol, verified, возраст. На block path цель-EOA подавляется (eth_getCode с кэшем) — только при срабатывании,
проверка каждого tx.to стоила бы ~1.4M запросов в сутки.

Там же подавляется рутина ERC-20. Бакет, целиком состоящий из transfer/transferFrom/approve, говорит только о
том, что держатели двигали токен или готовились его продать: с самим контрактом ничего не произошло, а
отклонение от его нормы — это рыночный оборот, а не событие. Правило селекторное, поэтому работает на любом
токене и не требует знать адреса заранее. Порог `max_routine_share`; смешанный трафик (рутина плюс вызовы
протокола) проходит.

Алерт по NFT-коллекции без вторичного рынка тоже подавляется (monitor/nft_volume.py).
"""

from __future__ import annotations

from monitor.alerts.format import short_hash
from monitor.alerts.pipeline import SuppressAlert
from monitor.baseline.service import BaselineService
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import BucketDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.market import apply_market, market_of
from monitor.models import Alert, Baseline, Bucket


class ContractActivityDetector(BucketDetector):
    name = "contract_activity"
    signals = ("contract_activity",)

    def __init__(self, cfg: DetectorConfig, baselines: BaselineService, activity_mode: str, bucket_seconds: int):
        super().__init__(cfg, baselines, bucket_seconds)
        self.activity_mode = activity_mode
        self.metric = "unique_senders" if activity_mode == "block" else "unique_tx"

    def evaluate(self, bucket: Bucket, baseline: Baseline | None) -> Alert | None:
        return self.zscore_alert(bucket, baseline, min_unique=float(self.param("min_unique", 30)), metric=self.metric)

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        kind = 1 if self.activity_mode == "block" else 0
        if kind == 1 and not await en.has_code(alert.contract):
            raise SuppressAlert("цель — EOA, а не контракт")

        txs = await en.sample_txs(alert.contract, alert.bucket_start, kind=kind, limit=max(ctx.tx_links, 5))
        alert.tx_hashes = txs
        routine = await en.routine_share(alert.contract, alert.bucket_start, kind)
        limit = float(self.param("max_routine_share", 0.9))
        if routine >= limit:
            raise SuppressAlert(f"{routine:.0%} бакета — рутина ERC-20, а не работа с контрактом")
        # Рынок — после дешёвых проверок: за алертом, отвергнутым как EOA или рутина, во внешние API не ходим. Но до
        # выборки отправителей: коллекцию без вторички фильтр отбрасывает, и пять запросов RPC за ней не нужны.
        market = await market_of(ctx, alert.contract)
        if ctx.nft_volume is not None:
            reason = await ctx.nft_volume.reason(alert.signal, market.collection)
            if reason:
                raise SuppressAlert(f"NFT-коллекция без вторички: {reason}")
        top = await en.top_topics(alert.contract, alert.bucket_start, kind=kind)
        if top:
            label = "Топ селекторов" if kind == 1 else "Топ topic0"
            alert.details[label] = " · ".join(f"{t[:10]} {share:.0%}" for t, share in top)
        if kind == 0:
            senders = [s for h in txs[:5] if (s := await en.tx_from(h))]
            if senders:
                alert.details["Отправители (выборка)"] = ", ".join(short_hash(s) for s in dict.fromkeys(senders))
        await en.apply_contract_meta(alert)
        apply_market(alert, market, first=True)
