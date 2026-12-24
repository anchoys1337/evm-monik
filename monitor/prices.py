"""Оценка суммы токена в долларах для S9 и S10.

Стейблы считаются 1:1 и не стоят ни одного запроса. Для остальных активов берётся агрегатор Chainlink из
config.yaml: `latestRoundData()` даёт цену, `decimals()` — её масштаб (у большинства USD-фидов 8, но не у всех,
поэтому спрашиваем, а не предполагаем). Цена живёт `ttl_sec`, decimals фида — до перезапуска.

Актив, которого нет в config.yaml, не оценивается: детекторы в этом случае молчат, а не додумывают сумму.
"""

from __future__ import annotations

import logging
import time
from typing import Any, Callable, Protocol

from monitor.config_schema import AssetConfig

log = logging.getLogger("monitor.prices")

LATEST_ROUND_DATA = "0xfeaf968c"
DECIMALS = "0x313ce567"
INT256_SIGN_BIT = 1 << 255
UINT256 = 1 << 256


class RpcLike(Protocol):
    async def call(self, method: str, params: list[Any]) -> Any: ...


def _word(data: str, index: int) -> int | None:
    body = data[2:] if data.startswith("0x") else data
    chunk = body[index * 64:(index + 1) * 64]
    if len(chunk) != 64:
        return None
    return int(chunk, 16)


def _to_signed(value: int) -> int:
    return value - UINT256 if value & INT256_SIGN_BIT else value


class PriceOracle:
    def __init__(self, assets: list[AssetConfig], pool: RpcLike | None, ttl_sec: float = 300,
                 clock: Callable[[], float] = time.time):
        self._assets = {a.address.lower(): a for a in assets}
        self._pool = pool
        self._ttl = ttl_sec
        self._clock = clock
        self._price: dict[str, tuple[float, float]] = {}    # фид → (цена, время)
        self._feed_decimals: dict[str, int] = {}

    def asset(self, address: str) -> AssetConfig | None:
        return self._assets.get(address.lower())

    async def usd(self, address: str, raw_amount: int) -> float | None:
        """Сумма в долларах или None, если актив неизвестен либо цену не удалось получить."""
        asset = self.asset(address)
        if asset is None:
            return None
        amount = raw_amount / (10 ** asset.decimals)
        if asset.stable:
            return amount
        price = await self._price_of(asset)
        return None if price is None else amount * price

    async def _call(self, to: str, data: str) -> str | None:
        if self._pool is None:
            return None
        try:
            result = await self._pool.call("eth_call", [{"to": to, "data": data}, "latest"])
        except Exception as exc:  # noqa: BLE001 — цена не критична, алерт уйдёт без суммы
            log.debug("цена: eth_call %s не удался (%s)", data[:10], type(exc).__name__)
            return None
        return result if isinstance(result, str) else None

    async def _price_of(self, asset: AssetConfig) -> float | None:
        feed = asset.feed
        if feed is None:
            return None
        now = self._clock()
        cached = self._price.get(feed)
        if cached is not None and now - cached[1] < self._ttl:
            return cached[0]

        raw = await self._call(feed, LATEST_ROUND_DATA)
        answer = _word(raw, 1) if raw else None
        if answer is None:
            return None
        answer = _to_signed(answer)
        if answer <= 0:
            log.debug("цена %s: фид вернул %s", asset.symbol, answer)
            return None

        decimals = await self._decimals_of(feed)
        if decimals is None:
            return None
        price = answer / (10 ** decimals)
        self._price[feed] = (price, now)
        return price

    async def _decimals_of(self, feed: str) -> int | None:
        if feed in self._feed_decimals:
            return self._feed_decimals[feed]
        raw = await self._call(feed, DECIMALS)
        decimals = _word(raw, 0) if raw else None
        if decimals is None or decimals > 36:
            return None
        self._feed_decimals[feed] = decimals
        return decimals
