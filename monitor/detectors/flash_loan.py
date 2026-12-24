"""S10 flash_loan: флеш-займ Aave v3 на сумму от min_amount_usd.

Событие `FlashLoan(target, initiator, asset, amount, interestRateMode, premium, referralCode)` — индексированы
target, asset и referralCode, поэтому актив берётся из topic2, а сумма — второе слово data (первое занимает
initiator). Активы без описания в config.yaml пропускаются: оценить сумму нечем, а гадать хуже, чем промолчать.

Baseline не нужен — порог абсолютный и задан в долларах.
"""

from __future__ import annotations

import logging

from monitor.alerts.format import short_hash
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Event
from monitor.prices import PriceOracle
from monitor.settings import ChainRuntime
from monitor.topics import topic0

log = logging.getLogger("monitor.detectors.flash_loan")


def _word(data: str, index: int) -> int | None:
    body = data[2:] if data.startswith("0x") else data
    chunk = body[index * 64:(index + 1) * 64]
    return int(chunk, 16) if len(chunk) == 64 else None


def _address_of(topic: str | None) -> str | None:
    return "0x" + topic[-40:] if topic and len(topic) >= 42 else None


def parse_flash_loan(ev: Event) -> tuple[str, str | None, int] | None:
    """(актив, инициатор, сумма в единицах токена)."""
    asset = _address_of(ev.topic2)
    initiator = _address_of("0x" + (ev.data[2:66] if len(ev.data) > 66 else ""))
    amount = _word(ev.data, 1)
    if asset is None or amount is None:
        return None
    return asset, initiator, amount


class FlashLoanDetector(EventDetector):
    name = "flash_loan"
    signals = ("flash_loan",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, prices: PriceOracle, bucket_seconds: int = 300):
        super().__init__(cfg)
        self.chain = chain
        self.prices = prices
        self._bs = bucket_seconds
        self.min_amount_usd = float(self.param("min_amount_usd", 1_000_000))
        self._pools = {p for p in chain.cfg.aave_pools}
        self.active = bool(self._pools)
        self._topic0 = topic0("FlashLoan")

    async def on_events(self, events: list[Event]) -> list[Alert]:
        if not self.active:
            return []
        alerts: list[Alert] = []
        for ev in sorted(events, key=lambda e: (e.block_number, e.log_index)):
            if ev.topic0 != self._topic0 or ev.address not in self._pools:
                continue
            parsed = parse_flash_loan(ev)
            if parsed is None:
                continue
            asset_address, initiator, amount = parsed
            asset = self.prices.asset(asset_address)
            if asset is None:
                log.debug("[%s] flash_loan: актив %s не описан в config.yaml, пропускаю", self.chain.slug,
                          asset_address)
                continue
            usd = await self.prices.usd(asset_address, amount)
            if usd is None or usd < self.min_amount_usd:
                continue

            details = {
                "Актив": f"{asset.symbol} ({amount / 10 ** asset.decimals:,.2f})".replace(",", " "),
                "Пул": ev.address,
                "Блок": str(ev.block_number),
            }
            if initiator:
                details["Инициатор"] = short_hash(initiator)
            alerts.append(Alert(
                chain=self.chain.slug, signal="flash_loan", contract=asset_address,
                bucket_start=ev.block_ts // self._bs * self._bs, bucket_seconds=self._bs,
                metric="amount_usd", value=usd, tx_hashes=[ev.tx_hash], details=details,
                contract_label=asset.symbol,
            ))
            log.info("[%s] flash_loan: %s на ~$%.0f", self.chain.slug, asset.symbol, usd)
        return alerts

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        if alert.tx_hashes:
            sender = await en.tx_from(alert.tx_hashes[0])
            if sender:
                alert.details["Отправитель tx"] = short_hash(sender)
