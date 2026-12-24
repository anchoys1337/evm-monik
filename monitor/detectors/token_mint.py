"""S2 token_mint: Transfer с from = 0x0. ERC-20 (3 топика) → mint_erc20, ERC-721 (4 топика) → mint_erc721.
Метрика — уникальных получателей за бакет. Для ERC-721 при срабатывании — цена минта за штуку по выборке tx.

Два вида минтов включаются раздельно (`signals` в config.yaml), потому что стоят они разного. У взаимозаменяемого
токена минт — это выпуск или оборачивание: у обёртки нативной монеты сотня «минтеров» за бакет это норма, а не
событие. У NFT-коллекции минт — это раздача или продажа, то есть как раз то, что нужно видеть.

Минт коллекции без вторичного рынка подавляется (monitor/nft_volume.py; с 2026-09-15
и платный — paid_mint_passes: false в config.yaml; с 2026-12-24 — и коллекция, которой OpenSea ещё не знает).
"""

from __future__ import annotations

from monitor.alerts.cards import ALMOST_OUT_PCT, collection_name, mint_card
from monitor.alerts.pipeline import SuppressAlert
from monitor.baseline.service import BaselineService
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import BucketDetector
from monitor.detectors.enrich import EnrichContext, Enricher, MintPayment
from monitor.market import Market, apply_market, compact, market_of
from monitor.mint_link import mint_link
from monitor.mint_progress import apply_mint_progress
from monitor.models import Alert, Baseline, Bucket

MINT_SIGNALS = ("mint_erc20", "mint_erc721")


def mint_price_text(payments: list[MintPayment]) -> str | None:
    """«0.00001 ETH», «FREE», «0.00001–0.0001 ETH», «0.0088 ETH, FREE у 1 из 4» — цена одной NFT.
    None — ни одной транзакции с известной ценой."""
    if not payments:
        return None
    free = sum(1 for payment in payments if payment.free)
    if free == len(payments):
        return "FREE"
    amounts: dict[str, list[float]] = {}
    for payment in payments:
        for coin, amount in payment.parts:
            amounts.setdefault(coin, []).append(amount)
    prices = []
    for coin, values in amounts.items():
        low, high = compact(min(values)), compact(max(values))
        prices.append(f"{low} {coin}" if low == high else f"{low}–{high} {coin}")
    text = " · ".join(prices)
    return f"{text}, FREE у {free} из {len(payments)}" if free else text


def _insert_after(details: dict[str, str], anchor: str, key: str, value: str) -> dict[str, str]:
    """key сразу за anchor, а без anchor — первой строкой."""
    if anchor not in details:
        return {key: value, **details}
    out: dict[str, str] = {}
    for k, v in details.items():
        out[k] = v
        if k == anchor:
            out[key] = value
    return out


class TokenMintDetector(BucketDetector):
    name = "token_mint"
    signals = MINT_SIGNALS

    def __init__(self, cfg: DetectorConfig, baselines: BaselineService, bucket_seconds: int):
        super().__init__(cfg, baselines, bucket_seconds)
        # Прогресс минта NFT между засечками (monitor/mint_progress.py): «первая засечка» или «уже было» и сколько
        # заминчено из скольких. У ERC-20 минт — выпуск, прогресса у него нет.
        self.progress = bool(self.param("progress", True))
        # С какой доли минт «почти разобрали»: карточка при этом не обновляется, а приходит новым сообщением.
        self.almost_out_pct = float(self.param("almost_out_pct", ALMOST_OUT_PCT))
        if not 0 < self.almost_out_pct <= 100:
            raise ValueError(f"token_mint.almost_out_pct: процент от 0 до 100, задано {self.almost_out_pct:g}")
        wanted = self.param("signals", None)
        if wanted is None:
            return
        unknown = [s for s in wanted if s not in MINT_SIGNALS]
        if unknown:
            raise ValueError(f"token_mint.signals: неизвестные сигналы {unknown}; известны {list(MINT_SIGNALS)}")
        self.signals = tuple(s for s in MINT_SIGNALS if s in wanted)

    def evaluate(self, bucket: Bucket, baseline: Baseline | None) -> Alert | None:
        return self.zscore_alert(bucket, baseline, min_unique=float(self.param("min_unique_minters", 20)),
                                 metric="unique_minters")

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        sample = int(self.param("erc721_sample_txs", 10)) if alert.signal == "mint_erc721" else 0
        limit = max(ctx.tx_links, sample, 5)
        txs = await en.sample_txs(alert.contract, alert.bucket_start, kind=0, limit=limit, mint_only=True)
        alert.tx_hashes = txs
        payments = await en.mint_payments(alert.contract, txs[:sample]) if sample else []
        price = mint_price_text(payments)
        market = await market_of(ctx, alert.contract)
        await self._drop_without_secondary(alert, ctx, market, price,
                                           paid=bool(payments) and not any(p.free for p in payments))
        own_name = await en.apply_contract_meta(alert)
        # Floor сразу под прогрессом, «Минт» сразу под floor, объём коллекции — за ним: цена минта против floor —
        # первое, что сравнивают, а объём отвечает уже на следующий вопрос — есть ли кому продать.
        apply_market(alert, market, first=True)
        if price is not None:
            alert.details = _insert_after(alert.details, "Floor", "Минт", price)
        if alert.signal != "mint_erc721":
            return
        view = await apply_mint_progress(alert, ctx) if self.progress else None
        crowd = len({payment.sender for payment in payments if payment.sender}) != 1
        mint = await mint_link(ctx.opensea, market.collection, view=view, crowd=crowd)
        alert.card = mint_card(name=collection_name(market.collection, own_name, alert.contract),
                               address=alert.contract, minters=int(alert.value), window_sec=alert.bucket_seconds,
                               price=price, info=market.collection, view=view, almost_pct=self.almost_out_pct,
                               mint=mint, at_most=alert.facts.get("at_most", False))

    @staticmethod
    async def _drop_without_secondary(alert: Alert, ctx: EnrichContext, market: Market, price: str | None, *,
                                      paid: bool) -> None:
        """Коллекция без вторички до канала не доходит (monitor/nft_volume.py). Проверка стоит до имени и засечки
        прогресса: за отвергнутым алертом RPC не тратится, а «прошлая засечка» остаётся сообщением, которое ушло."""
        if ctx.nft_volume is None:
            return
        reason = await ctx.nft_volume.reason(alert.signal, market.collection, paid_mint=paid, unknown=market.unknown)
        if reason:
            payment = f"минт {price}" if price else "оплата минта не проверена"
            raise SuppressAlert(f"{payment}; {reason}")
