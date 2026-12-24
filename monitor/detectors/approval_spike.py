"""S5 approval_spike: всплеск уникальных owner, выдавших Approval одному spender'у за бакет.

Бакет привязан к spender, а не к токену: дрейнер собирает разрешения на разных токенах, и по каждому токену
в отдельности всплеск может остаться незаметным.

Обогащение (не фильтр): есть ли у spender код, верифицирован ли он, возраст. EOA-spender или неверифицированный
контракт помечаются «возможный дрейнер» — нормальный spender это роутер или маркетплейс с открытым кодом.
"""

from __future__ import annotations

from monitor.config_schema import DetectorConfig
from monitor.baseline.service import BaselineService
from monitor.detectors.base import BucketDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Baseline, Bucket


class ApprovalSpikeDetector(BucketDetector):
    name = "approval_spike"
    signals = ("approval_spike",)

    def __init__(self, cfg: DetectorConfig, baselines: BaselineService, bucket_seconds: int):
        super().__init__(cfg, baselines, bucket_seconds)

    def evaluate(self, bucket: Bucket, baseline: Baseline | None) -> Alert | None:
        return self.zscore_alert(bucket, baseline, min_unique=float(self.param("min_unique_owners", 20)),
                                 metric="unique_owners")

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        has_code = await en.has_code(alert.contract)
        alert.flags["spender"] = "контракт" if has_code else "EOA"
        await en.apply_contract_meta(alert)
        if not has_code or alert.flags.get("verified") == "no":
            alert.flags["риск"] = "возможный дрейнер"

        tokens, txs = await en.spender_approvals(alert.contract, alert.bucket_start, limit=max(ctx.tx_links, 3))
        alert.tx_hashes = txs
        if tokens:
            alert.details["Токены"] = " · ".join(f"{token[:10]} {share:.0%}" for token, share in tokens)
