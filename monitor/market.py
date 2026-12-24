"""Рынок контракта в алерте: NFT-коллекция — OpenSea, токен — DexScreener.

Что откуда берётся:
- OpenSea (ссылка, X, floor, картинка) — во всех алертах по NFT-коллекциям, и под floor — объём коллекции за сутки
  и за всё время (строка «Объём»);
- DexScreener (ссылка, капитализация, объём за сутки) — везде, где контракт — токен со своей парой.

Коллекцией считается то, что OpenSea знает под стандартом erc721/erc1155 (или без стандарта), если на цепи у
контракта нет decimals() больше нуля: OpenSea заводит «коллекции» и на ERC-20, у WETH и USDT там «erc721». Такой
контракт идёт в DexScreener как токен. У NFT пар на DexScreener нет, поэтому для коллекции DexScreener не
спрашивается вовсе.

Любой отказ внешнего API — это алерт без строки рынка, но не потерянный алерт.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from monitor.alerts.format import is_address
from monitor.dexscreener import TokenMarket
from monitor.models import Alert
from monitor.opensea import CollectionInfo

log = logging.getLogger("monitor.market")

NFT_STANDARDS = frozenset({"erc721", "erc1155"})


@dataclass(frozen=True)
class Market:
    standard: str | None = None                # стандарт контракта по OpenSea, если OpenSea его знает
    collection: CollectionInfo | None = None   # NFT-коллекция в OpenSea
    token: TokenMarket | None = None           # токен со своей парой в DexScreener
    unknown: bool = False                      # OpenSea ответила, что контракта не знает; её сбой — False


def compact(value: float) -> str:
    """143K, 10.2, 0.00085: трёх значащих цифр хватает, чтобы решить, смотреть или нет. Без экспоненты."""
    # Порог чуть ниже тысячи: 999 600 округляется до «1000K», а должно стать «1M».
    for suffix, size in (("T", 1e12), ("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(value) >= size * 0.9995:
            return f"{value / size:.3g}{suffix}"
    return format(Decimal(f"{value:.3g}").normalize(), "f")


def usd(value: float) -> str:
    """$472K, $23.3K, $1.3M."""
    if abs(value) < 0.01:
        return "<$0.01" if value > 0 else "$0"
    return f"${compact(value)}"


def coin(value: float) -> str:
    """Сумма в монете без экспоненты: floor 8e-05 пишется как 0.00008. Шести значащих цифр для цены хватает."""
    return format(Decimal(f"{value:.6g}").normalize(), "f")


def volume_text(info: CollectionInfo) -> str | None:
    """«24ч 10.2 ETH · всего 143K ETH». Монета — своя у объёма: floor бывает в USDG, а объём OpenSea считает в ETH."""
    symbol = info.volume_symbol or "ETH"
    parts = []
    if info.volume_24h is not None:
        parts.append(f"24ч {compact(info.volume_24h)} {symbol}")
    if info.volume_total is not None:
        parts.append(f"всего {compact(info.volume_total)} {symbol}")
    return " · ".join(parts) or None


def market_text(token: TokenMarket) -> str | None:
    parts = []
    if token.market_cap is not None:
        parts.append(f"капитализация {usd(token.market_cap)}")
    elif token.fdv is not None:
        parts.append(f"FDV {usd(token.fdv)}")        # без циркулирующего предложения капитализации нет
    if token.volume_24h is not None:
        parts.append(f"объём 24ч {usd(token.volume_24h)}")
    return " · ".join(parts) or None


async def collection_of(ctx: Any, address: str) -> CollectionInfo | None:
    client = getattr(ctx, "opensea", None)
    if client is None or not is_address(address):
        return None
    try:
        return await client.collection(ctx.chain.slug, address)
    except Exception as exc:  # noqa: BLE001 — внешний сервис не должен мешать алерту
        log.warning("[%s] opensea %s: %s: %s", ctx.chain.slug, address, type(exc).__name__, exc)
        return None


async def token_market_of(ctx: Any, address: str) -> TokenMarket | None:
    client = getattr(ctx, "dexscreener", None)
    if client is None or not is_address(address):
        return None
    try:
        return await client.token(ctx.chain.slug, address)
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] dexscreener %s: %s: %s", ctx.chain.slug, address, type(exc).__name__, exc)
        return None


async def market_of(ctx: Any, address: str) -> Market:
    """Что известно о рынке контракта. Для NFT-коллекции DexScreener не спрашивается."""
    if not is_address(address):
        return Market()
    info = await collection_of(ctx, address)
    standard = info.standard if info is not None else None
    if info is not None and (standard is None or standard in NFT_STANDARDS):
        if not await _fungible(ctx, address):
            return Market(standard=standard, collection=info)
        standard = "erc20"
    client = getattr(ctx, "opensea", None)
    return Market(standard=standard, token=await token_market_of(ctx, address),
                  unknown=info is None and client is not None and client.unknown(ctx.chain.slug, address))


async def _fungible(ctx: Any, address: str) -> bool:
    """Взаимозаменяемый токен, сколько бы OpenSea ни называл его коллекцией.

    OpenSea заводит «коллекции» и на крупные ERC-20: на WETH и USDT он отвечает `contract_standard: erc721`
    (проверено 2026-09-13). Контракт честнее: decimals() больше нуля есть только у токена. У всех 15 коллекций из
    алертов вызов ревертит; у CryptoPunks-подобных NFT бывает decimals = 0, их это правило не задевает. Ответ
    кэшируется навсегда, так что это один eth_call на контракт. RPC недоступен — остаётся слово OpenSea.
    """
    if getattr(ctx, "pool", None) is None or getattr(ctx, "store", None) is None:
        return False
    from monitor.detectors.enrich import Enricher   # здесь, а не вверху: детекторы сами импортируют market

    try:
        return bool(await Enricher(ctx).token_decimals(address))
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] decimals %s: %s: %s", ctx.chain.slug, address, type(exc).__name__, exc)
        return False


def apply_market(alert: Alert, market: Market, *, first: bool = False, floor: bool = True,
                 token_detail: str = "Рынок") -> None:
    """Ссылки — в alert.links, floor или капитализация — строкой в details (первой при first)."""
    fields: dict[str, str] = {}
    info = market.collection
    if info is not None:
        if info.opensea_url:
            alert.links.setdefault("OpenSea", info.opensea_url)
        if info.twitter_url:
            alert.links.setdefault("X", info.twitter_url)
        if info.image_url and not alert.image_url:
            alert.image_url = info.image_url
        if floor and info.floor_price is not None:
            fields["Floor"] = f"{coin(info.floor_price)} {info.floor_symbol or 'ETH'}"
        volume = volume_text(info) if floor else None
        if volume:
            fields["Объём"] = volume
    elif market.token is not None:
        alert.links.setdefault("DexScreener", market.token.url)
        text = market_text(market.token)
        if text:
            fields[token_detail] = text
    if fields:
        alert.details = {**fields, **alert.details} if first else {**alert.details, **fields}


async def enrich_market(alert: Alert, ctx: Any, *, first: bool = False) -> Market:
    market = await market_of(ctx, alert.contract)
    apply_market(alert, market, first=first)
    return market
