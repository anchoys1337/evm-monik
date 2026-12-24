"""S8 dormant_wallet: кошелёк, который не отправлял транзакций больше года, снова что-то подписал.

Только block path: нужен tx.from, а на logs path его нет. Сигнал выключен по умолчанию — в отличие от остальных,
он требует запроса на каждый проверяемый кошелёк, а не на срабатывание.

Порядок проверок выбран по цене: сначала баланс (обычный RPC, отсекает почти всех), затем Etherscan за датой
последней исходящей. На батч приходится не больше max_checks_per_batch кошельков, повторная проверка одного и
того же кошелька — не чаще recheck_hours. Поэтому сигнал выборочный: он ловит не все пробуждения, а те, что
попали в лимит.
"""

from __future__ import annotations

import logging

from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Event

log = logging.getLogger("monitor.detectors.dormant_wallet")

WEI = 10**18
DAY = 86400


class DormantWalletDetector(EventDetector):
    name = "dormant_wallet"
    signals = ("dormant_wallet",)

    def __init__(self, cfg: DetectorConfig, ctx: EnrichContext, bucket_seconds: int = 300):
        super().__init__(cfg)
        self.ctx = ctx
        self.chain = ctx.chain
        self._bs = bucket_seconds
        self.dormant_days = int(self.param("dormant_days", 365))
        self.min_balance_eth = float(self.param("min_balance_eth", 10))
        self.max_checks_per_batch = int(self.param("max_checks_per_batch", 5))
        self.recheck_hours = float(self.param("recheck_hours", 24))
        # Дата последней исходящей приходит только из Etherscan: без ключа или на сети без него сигнал невозможен.
        self.active = ctx.etherscan is not None and chain_supports(ctx)

    async def on_events(self, events: list[Event]) -> list[Alert]:
        if not self.active:
            return []
        en = Enricher(self.ctx)
        now = int(self.ctx.now())
        checks = 0
        alerts: list[Alert] = []
        seen: set[str] = set()

        for ev in sorted(events, key=lambda e: (e.block_number, e.log_index)):
            if ev.kind != 1 or not ev.tx_from or ev.tx_from in seen:
                continue
            wallet = ev.tx_from
            seen.add(wallet)

            meta = await self.ctx.store.wallets_meta.get(self.chain.slug, wallet)
            if meta is not None:
                if meta.last_out_ts is not None and ev.block_ts - meta.last_out_ts <= self.dormant_days * DAY:
                    continue      # известно, что кошелёк был активен недавно
                if meta.checked_at is not None and now - meta.checked_at < self.recheck_hours * 3600:
                    continue

            if checks >= self.max_checks_per_batch:
                break
            checks += 1

            balance = await en.wallet_balance_wei(wallet)
            if balance is None or balance < self.min_balance_eth * WEI:
                await self.ctx.store.wallets_meta.update(self.chain.slug, wallet, checked_at=now)
                continue

            last_out = await en.wallet_last_out_ts(wallet, before_ts=ev.block_ts)
            await self.ctx.store.wallets_meta.update(self.chain.slug, wallet, last_out_ts=ev.block_ts, checked_at=now,
                                                     balance_wei=str(balance))
            if last_out is None:
                continue          # исходящих раньше не было: это новый кошелёк, а не проснувшийся
            dormant_days = (ev.block_ts - last_out) / DAY
            if dormant_days < self.dormant_days:
                continue

            eth = balance / WEI
            alerts.append(Alert(
                chain=self.chain.slug, signal="dormant_wallet", contract=wallet,
                bucket_start=ev.block_ts // self._bs * self._bs, bucket_seconds=self._bs,
                metric="dormant_days", value=dormant_days, tx_hashes=[ev.tx_hash],
                details={"Баланс": f"{eth:.1f} ETH", "Последняя исходящая": f"{dormant_days:.0f} дней назад",
                         "Обратился к": ev.address},
            ))
            log.info("[%s] dormant_wallet: %s молчал %.0f дней, баланс %.1f ETH", self.chain.slug, wallet,
                     dormant_days, eth)
        return alerts


def chain_supports(ctx: EnrichContext) -> bool:
    return ctx.chain.cfg.etherscan_chain_id is not None
