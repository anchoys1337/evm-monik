"""S7 fresh_wallet_cluster: контракт, который в одном бакете вызвали N свежих кошельков.

Свежий = мало исходящих транзакций (nonce <= max_nonce) и возраст меньше суток. Порог абсолютный, baseline не
нужен: сигнал не про отклонение от нормы, а про сам факт кластера.

Самый дорогой сигнал этапа 2: nonce нужен по каждому отправителю, поэтому расход ограничен трижды — потолком
кошельков на алерт, кэшем (несвежий кошелёк не переспрашивается никогда, свежий — в пределах nonce_ttl_sec) и
бюджетом запросов в скользящем окне. Исчерпав окно, детектор молчит до следующего.

Проверять свежесть каждого отправителя в потоке нельзя — это запрос на кошелёк. Поэтому дешёвый фильтр (сколько
всего уникальных отправителей в бакете) стоит в evaluate, а сами проверки — в enrich, то есть уже после
dedup/cooldown и не чаще раза в cooldown на контракт. Число проверяемых кошельков ограничено сверху.
"""

from __future__ import annotations

import logging
from collections import Counter

from monitor.alerts.format import short_hash
from monitor.alerts.pipeline import SuppressAlert
from monitor.baseline.service import BaselineService
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import BucketDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Baseline, Bucket

log = logging.getLogger("monitor.detectors.fresh_wallets")


class FreshWalletClusterDetector(BucketDetector):
    name = "fresh_wallet_cluster"
    signals = ("contract_activity",)      # те же бакеты S1 (block path), но со своим, абсолютным правилом
    needs_baseline = False
    confirmed_by_enrich = True            # свежесть кошельков известна только после проверки nonce

    def __init__(self, cfg: DetectorConfig, baselines: BaselineService, bucket_seconds: int):
        super().__init__(cfg, baselines, bucket_seconds)
        self.min_wallets = int(self.param("min_wallets", 8))
        self.max_nonce = int(self.param("max_nonce", 3))
        self.max_age_hours = float(self.param("max_age_hours", 24))
        self.max_checked_wallets = int(self.param("max_checked_wallets", 20))
        self.nonce_ttl_sec = float(self.param("nonce_ttl_sec", 600))
        self.max_checks_per_window = int(self.param("max_checks_per_window", 40))
        self.window_sec = float(self.param("window_sec", 300))
        self._window_started = 0.0
        self._checks_in_window = 0
        self.same_funder_min = int(self.param("same_funder_min", 3))

    def evaluate(self, bucket: Bucket, baseline: Baseline | None) -> Alert | None:
        if bucket.signal not in self.signals or bucket.value < self.min_wallets:
            return None
        return Alert(
            chain=bucket.chain, signal="fresh_wallet_cluster", contract=bucket.contract,
            bucket_start=bucket.bucket_start, bucket_seconds=self.bucket_seconds, metric="fresh_wallets",
            value=bucket.value,
        )

    def _take_check_budget(self, now: float) -> bool:
        """Один запрос nonce из бюджета окна. False — окно исчерпано, проверять дальше нельзя."""
        if now - self._window_started >= self.window_sec:
            self._window_started = now
            self._checks_in_window = 0
        if self._checks_in_window >= self.max_checks_per_window:
            return False
        self._checks_in_window += 1
        return True

    async def _nonce(self, en: Enricher, ctx: EnrichContext, wallet: str) -> int | None:
        """Кэш nonce: «уже не свежий» — навсегда (nonce только растёт), «свежий» — на nonce_ttl_sec.

        Соседние бакеты одного контракта обычно приводят тех же отправителей, а без кэша каждый из них стоил бы
        отдельного запроса на каждом тике rollup.
        """
        meta = await ctx.store.wallets_meta.get(ctx.chain.slug, wallet)
        if meta is not None and meta.nonce is not None:
            if meta.nonce > self.max_nonce:
                return meta.nonce
            if meta.nonce_ts is not None and ctx.now() - meta.nonce_ts < self.nonce_ttl_sec:
                return meta.nonce
        if not self._take_check_budget(ctx.now()):
            return None
        nonce = await en.wallet_nonce(wallet)
        if nonce is not None:
            await ctx.store.wallets_meta.update(ctx.chain.slug, wallet, nonce=nonce, nonce_ts=int(ctx.now()))
        return nonce

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        senders = await en.bucket_senders(alert.contract, alert.bucket_start, limit=self.max_checked_wallets)
        max_age_sec = self.max_age_hours * 3600

        fresh: list[str] = []
        for sender in senders:
            nonce = await self._nonce(en, ctx, sender)
            if nonce is None or nonce > self.max_nonce:
                continue
            first_ts, _, _ = await en.wallet_profile(sender)
            if first_ts is not None and ctx.now() - first_ts > max_age_sec:
                continue          # без Etherscan возраст неизвестен: свежесть решается по одному nonce
            fresh.append(sender)

        if len(fresh) < self.min_wallets:
            if self._checks_in_window >= self.max_checks_per_window:
                raise SuppressAlert(f"бюджет проверок исчерпан ({self.max_checks_per_window} за "
                                    f"{self.window_sec:.0f} с), контракт не проверен полностью")
            raise SuppressAlert(f"свежих кошельков {len(fresh)} из {len(senders)}, нужно {self.min_wallets}")

        alert.value = len(fresh)
        alert.details["Свежих кошельков"] = f"{len(fresh)} из {len(senders)} проверенных"
        alert.details["Кошельки"] = ", ".join(short_hash(w) for w in fresh[:5])

        funders: Counter[str] = Counter()
        for w in fresh:
            _, funder, _ = await en.wallet_profile(w)
            if funder:
                funders[funder] += 1
        if funders:
            funder, count = funders.most_common(1)[0]
            if count >= self.same_funder_min:
                alert.flags["единый источник"] = f"{short_hash(funder)} (кошельков: {count})"

        alert.tx_hashes = await en.sample_txs(alert.contract, alert.bucket_start, kind=1, limit=ctx.tx_links)
        await en.apply_contract_meta(alert)
        log.info("[%s] fresh_wallet_cluster: %s — %d свежих кошельков из %d", alert.chain, alert.contract, len(fresh),
                 len(senders))
