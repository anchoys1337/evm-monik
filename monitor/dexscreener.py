"""DexScreener: рынок токена — капитализация, объём за сутки и ссылка на самую ликвидную пару.

Один запрос на токен: `GET /token-pairs/v1/{chainId}/{tokenAddress}` (лимит 300 в минуту, ключ не нужен) отдаёт
все пары, в которых токен участвует. Проверено живьём 2026-09-13:
- идентификатор сети свой: `ethereum` для mainnet, `robinhood` для Robinhood Chain (соответствие — в config.yaml,
  `chains.<slug>.dexscreener_chain`);
- у NFT-коллекции пар нет — пустой список;
- у USDG пары только чужие (SIRIUS/USDG), и `marketCap` в них — капитализация SIRIUS ($1.3M). Поэтому рынок
  берётся только из пар, где токен базовый: иначе капитализация была бы чужой.

Объём за сутки — сумма по всем парам токена: каждая сделка в любой из них — оборот этого токена. Кэш на `ttl_sec`,
отказ сети и 429 не кэшируются, а 429 ставит все запросы на минутную паузу.
"""

from __future__ import annotations

import logging
import math
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping

import aiohttp

log = logging.getLogger("monitor.dexscreener")

DEFAULT_BASE_URL = "https://api.dexscreener.com"
USER_AGENT = "evm-activity-monitor/1.0"
RATE_LIMIT_PAUSE_SEC = 60.0
MAX_CACHE = 10_000


@dataclass(frozen=True)
class TokenMarket:
    url: str                      # самая ликвидная пара, где токен базовый
    symbol: str | None
    market_cap: float | None      # None — DexScreener не знает циркулирующего предложения
    fdv: float | None
    volume_24h: float | None      # сумма по всем парам токена; None — объёма нет ни в одной


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def _positive(value: Any) -> float | None:
    number = _number(value)
    return number if number is not None and number > 0 else None


def _address(token: Any) -> str:
    return str(token.get("address") or "").lower() if isinstance(token, dict) else ""


def _field(pair: dict, name: str, key: str) -> float | None:
    section = pair.get(name)
    return _number(section.get(key)) if isinstance(section, dict) else None


def parse_market(body: Any, address: str) -> TokenMarket | None:
    """Ответ /token-pairs/v1 → рынок токена. None — у токена нет пары, где он базовый, или ответ не разобрать."""
    if not isinstance(body, list):
        return None
    pairs = [p for p in body if isinstance(p, dict)]
    base = [p for p in pairs if _address(p.get("baseToken")) == address
            and isinstance(p.get("url"), str) and p["url"].startswith("https://")]
    if not base:
        return None
    best = max(base, key=lambda p: _field(p, "liquidity", "usd") or 0.0)
    volumes = [v for p in pairs if (v := _field(p, "volume", "h24")) is not None]
    symbol = best["baseToken"].get("symbol")
    return TokenMarket(
        url=best["url"],
        symbol=symbol if isinstance(symbol, str) and symbol else None,
        market_cap=_positive(best.get("marketCap")),
        fdv=_positive(best.get("fdv")),
        volume_24h=sum(volumes) if volumes else None,
    )


class DexScreenerClient:
    def __init__(self, session: aiohttp.ClientSession, chains: Mapping[str, str], base_url: str = DEFAULT_BASE_URL,
                 ttl_sec: float = 600, clock: Callable[[], float] = time.monotonic, timeout_sec: float = 10):
        self._session = session
        self._chains = dict(chains)
        self._base = base_url.rstrip("/")
        self._ttl = ttl_sec
        self._clock = clock
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self._cache: dict[tuple[str, str], tuple[TokenMarket | None, float]] = {}
        self._paused_until = 0.0

    def chain_of(self, chain: str) -> str | None:
        return self._chains.get(chain)

    async def token(self, chain: str, address: str) -> TokenMarket | None:
        """Рынок токена. None — сети нет в маппинге, у токена нет своей пары или DexScreener сейчас не ответил."""
        ds_chain = self.chain_of(chain)
        if not ds_chain:
            return None
        key = (chain, address.lower())
        cached = self._cache.get(key)
        now = self._clock()
        if cached is not None and now - cached[1] < self._ttl:
            return cached[0]
        if now < self._paused_until:
            return cached[0] if cached else None
        status, body = await self._get(f"/token-pairs/v1/{ds_chain}/{key[1]}")
        if status is None or status >= 500:
            return cached[0] if cached else None      # временный отказ: старое значение лучше пустого
        market = parse_market(body, key[1]) if status == 200 else None
        if len(self._cache) >= MAX_CACHE:
            self._cache.clear()
        self._cache[key] = (market, now)
        return market

    async def _get(self, path: str) -> tuple[int | None, Any]:
        """(статус, тело). Статус None — запрос не состоялся или упёрся в лимит: такое не кэшируется."""
        now = self._clock()
        headers = {"accept": "application/json", "user-agent": USER_AGENT}
        try:
            async with self._session.get(f"{self._base}{path}", headers=headers, timeout=self._timeout) as response:
                status = response.status
                try:
                    body = await response.json(content_type=None)
                except (aiohttp.ContentTypeError, ValueError):
                    body = None
        except aiohttp.ClientError as exc:
            log.debug("dexscreener %s: %s", path, type(exc).__name__)
            return None, None
        except TimeoutError:
            log.debug("dexscreener %s: timeout", path)
            return None, None
        if status == 429:
            self._paused_until = now + RATE_LIMIT_PAUSE_SEC
            log.warning("dexscreener: лимит запросов, пауза %.0f с", RATE_LIMIT_PAUSE_SEC)
            return None, None
        if status != 200:
            log.debug("dexscreener %s: HTTP %d", path, status)
        return status, body
