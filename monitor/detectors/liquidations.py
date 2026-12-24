"""S9 liquidations: всплеск ликвидаций Aave v3 за бакет по сравнению с обычным для этого пула уровнем.

Событие `LiquidationCall` эмитит сам пул, поэтому бакет привязан к адресу пула из `chains.<slug>.aave_pools`.
Сумма покрытого долга считается в обогащении: по логам того же бакета, с ценами из config.yaml (стейблы 1:1,
остальное — Chainlink). Активы без описания в конфиге в сумму не попадают и перечислены отдельно.
"""

from __future__ import annotations

from collections import defaultdict

from monitor.alerts.cards import liquidations_card
from monitor.baseline.service import BaselineService
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import BucketDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Baseline, Bucket
from monitor.prices import PriceOracle
from monitor.topics import topic0


def _word(data: str, index: int) -> int | None:
    body = data[2:] if data.startswith("0x") else data
    chunk = body[index * 64:(index + 1) * 64]
    return int(chunk, 16) if len(chunk) == 64 else None


def _address_of(topic: str | None) -> str | None:
    return "0x" + topic[-40:] if topic and len(topic) >= 42 else None


def parse_liquidation(topic2: str | None, data: str) -> tuple[str, int] | None:
    """LiquidationCall(collateralAsset, debtAsset, user, debtToCover, liquidatedCollateral, liquidator, receiveAToken).

    Индексированы первые три параметра, поэтому debtAsset — topic2, а debtToCover — первое слово data.
    """
    asset = _address_of(topic2)
    debt = _word(data, 0)
    return (asset, debt) if asset and debt is not None else None


class LiquidationsDetector(BucketDetector):
    name = "liquidations"
    signals = ("liquidations",)

    def __init__(self, cfg: DetectorConfig, baselines: BaselineService, bucket_seconds: int, prices: PriceOracle):
        super().__init__(cfg, baselines, bucket_seconds)
        self.prices = prices
        self._topic0 = topic0("LiquidationCall")

    def evaluate(self, bucket: Bucket, baseline: Baseline | None) -> Alert | None:
        return self.zscore_alert(bucket, baseline, min_unique=float(self.param("min_count", 3)), metric="liquidations")

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        start, end = alert.bucket_start, alert.bucket_start + alert.bucket_seconds
        rows = await ctx.store.db.fetchall(
            "SELECT tx_hash, topic2, data FROM events WHERE chain = ? AND address = ? AND topic0 = ? "
            "AND block_ts >= ? AND block_ts < ? ORDER BY block_number, log_index",
            (alert.chain, alert.contract, self._topic0, start, end),
        )

        total_usd = 0.0
        by_asset: dict[str, int] = defaultdict(int)
        unknown: set[str] = set()
        txs: list[str] = []
        for row in rows:
            if row["tx_hash"] not in txs:
                txs.append(row["tx_hash"])
            parsed = parse_liquidation(row["topic2"], row["data"] or "0x")
            if parsed is None:
                continue
            asset_address, debt = parsed
            asset = self.prices.asset(asset_address)
            if asset is None:
                unknown.add(asset_address)
                continue
            by_asset[asset.symbol] += debt
            usd = await self.prices.usd(asset_address, debt)
            if usd is not None:
                total_usd += usd

        alert.tx_hashes = txs[:max(ctx.tx_links, 3)]
        if total_usd:
            alert.details["Долг"] = f"~${total_usd:,.0f}".replace(",", " ")
        assets = [symbol for symbol, _ in sorted(by_asset.items(), key=lambda kv: -kv[1])[:3]]
        if assets:
            alert.details["Активы долга"] = " · ".join(assets)
        if unknown:
            alert.details["Активы вне config.yaml"] = str(len(unknown))
        await en.apply_contract_meta(alert)
        alert.card = liquidations_card(count=int(alert.value), debt_usd=total_usd, assets=assets,
                                       window_sec=alert.bucket_seconds)
