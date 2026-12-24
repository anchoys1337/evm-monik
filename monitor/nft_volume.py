"""Алерты по NFT-коллекциям без вторичного рынка.

Жалоба: много уведомлений о мусорных коллекциях без объёма на вторичке. Замер на боевой базе за 25 ч (robinhood,
mint_erc721): 235 сообщений про 91 коллекцию, торговались на 0.1 ETH и больше только 20. Фильтр по одному объёму
резал лучших: у GLRTCH Genesis (13.6 ETH через 7 ч) и BoyMeetsHood (12.4 ETH) в момент алерта объём был 0 — вторичка
начинается после старта минта. Платные минты торговались все (9 из 9), бесплатные — 10 из 77. Отсюда правило:
- алерт проходит при объёме OpenSea за сутки от min_eth или от min_usd. До 2026-12-24 смотрелся объём за всё время, и за
  неделю 16–23.12 из 40 алертов 11 прошли на продажах прошлых лет: старые коллекции кто-то добирал бесплатно, за сутки
  у них было около нуля (Hedgies — 5.78 ETH всего). Кого фильтр отверг, пока торгов не было, а минт уже разобрали,
  находит monitor/detectors/missed_mints.py;
- коллекция, о которой OpenSea ответила «не знаю», ждёт (тоже 2026-12-24): за три месяца таких алертов было 20, и ни одна
  не набрала 0.3 ETH;
- paid_mint_passes: платный минт (все проверенные транзакции оплачены) проходит без объёма. Так было с 2026-09-14,
  а с 2026-09-15 это отменено (в config.yaml false): дошёл Frog Riders — платный, но по 0.00001 ETH за
  штуку и с объёмом 0. contract_activity оплату минта не видит, у него всегда только объём.

Объём OpenSea — это вторичка (у Bytemine /stats 0.4006 ETH при сумме 1265 продаж 0.4098 ETH; у платных минтов в него
частично входит и выручка минта) и всегда в ETH, поэтому доллары считаются по цене ETH. Нет данных — алерт проходит:
OpenSea не ответила, объём не в ETH. Иначе её сбой молча съел бы все минты. Нет цены ETH — действует только порог в ETH.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Awaitable, Callable

from monitor.market import coin, usd
from monitor.opensea import CollectionInfo

log = logging.getLogger("monitor.nft_volume")

ETH_SYMBOLS = frozenset({"ETH", "WETH"})


def day_volume(info: CollectionInfo) -> float | None:
    """Объём за сутки в ETH. None — OpenSea его не дала или ведёт в другой монете: с порогом сравнивать нечего."""
    return info.volume_24h if (info.volume_symbol or "ETH").upper() in ETH_SYMBOLS else None


@dataclass(frozen=True)
class NftVolumeFilter:
    min_eth: float
    min_usd: float | None = None
    signals: frozenset[str] = frozenset()
    paid_mint_passes: bool = True
    eth_usd: Callable[[], Awaitable[float | None]] | None = None      # цена 1 ETH в долларах; None — источника нет

    async def reason(self, signal: str, collection: CollectionInfo | None, *, paid_mint: bool = False,
                     unknown: bool = False) -> str | None:
        """Почему алерт не нужен: «объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200». None — алерт проходит.

        unknown — это NFT, и OpenSea ответила, что такой коллекции не знает."""
        if signal not in self.signals or (paid_mint and self.paid_mint_passes):
            return None
        if collection is None:
            return "OpenSea ещё не знает эту коллекцию" if unknown else None
        volume = day_volume(collection)
        if volume is None or volume >= self.min_eth:
            return None
        text = f"объём OpenSea за сутки {coin(volume)} ETH"
        if self.min_usd is None:
            return f"{text} — меньше {coin(self.min_eth)} ETH"
        if volume > 0:                  # у нуля долларов нет: цену за ним не спрашиваем
            price = await self._price()
            if price is None:
                return f"{text} — меньше {coin(self.min_eth)} ETH (цены ETH нет, порог {usd(self.min_usd)} не проверен)"
            if volume * price >= self.min_usd:
                return None
            text += f" (≈{usd(volume * price)})"
        return f"{text} — меньше {coin(self.min_eth)} ETH и {usd(self.min_usd)}"

    async def _price(self) -> float | None:
        if self.eth_usd is None:
            return None
        try:
            return await self.eth_usd()
        except Exception as exc:  # noqa: BLE001 — цена не стоит алерта: остаётся порог в ETH
            log.warning("цена ETH для фильтра коллекций не получена: %s: %s", type(exc).__name__, exc)
            return None
