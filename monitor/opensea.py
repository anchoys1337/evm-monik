"""OpenSea API v2: коллекция по адресу контракта, floor price, картинка и ссылки.

Три запроса на новую коллекцию, все проверены живьём 2026-09-12:
- `GET /chain/{chain}/contract/{address}` → slug коллекции (`hash-cats`), стандарт, имя;
- `GET /collections/{slug}` → image_url, opensea_url, twitter_username, total_supply;
- `GET /collections/{slug}/stats` → total.floor_price и его символ; объём за всё время (total.volume) и за сутки
  (intervals, элемент с interval = one_day), у объёма своя монета volume_symbol (проверено живьём 2026-09-13).

И один на алерт о минте: `GET /drops/{slug}` → идёт ли минт на самой OpenSea и для кого; 404 — минтят в другом месте
(проверено живьём 2026-12-22, monitor/mint_link.py).

Объём OpenSea ведёт в ETH и при floor в USDG: сделки в USDG он пересчитывает (OnchainTCG на Robinhood — 143 продажи
на 770.5 USDG, ни одной в ETH, объём 0.351 ETH). `sales` из того же ответа с событиями продаж расходится в разы
(CASH PENGU: 6 080 за сутки при 562 событиях sale, HoodHammi: 242 при ни одном — похоже, туда входят минты),
поэтому число продаж в алерты не идёт.

Идентификатор сети у OpenSea свой: `ethereum` для mainnet, `robinhood` для Robinhood Chain (сеть поддерживается,
проверено запросом `/chains`). Соответствие слагов задаётся в config.yaml (`chains.<slug>.opensea_chain`), сеть
без него не спрашивается вовсе.

Раз в 10 минут на сеть — `GET /collections/top`: коллекции по объёму за сутки с адресами контрактов, самих объёмов в
ответе нет (проверено живьём 2026-12-24: порядок совпадает с one_day из /stats, monitor/detectors/missed_mints.py).

Кэш: slug живёт до перезапуска, профиль — час (автор вписывает X и сайт уже после минта), floor и объём — один запрос
stats на `floor_ttl_sec`.
Ответ «такого контракта нет» тоже помнится, иначе каждый алерт по контракту вне OpenSea стоил бы запрос. Ключ уходит
только в заголовке `x-api-key` и не пишется в логи ни на каком уровне.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Any, Callable, Mapping

import aiohttp

from monitor.alerts.sinks.base import read_json

log = logging.getLogger("monitor.opensea")

DEFAULT_BASE_URL = "https://api.opensea.io/api/v2"
# Cloudflare у OpenSea отклоняет запросы без осмысленного User-Agent (проверено: 403 error 1010).
USER_AGENT = "evm-activity-monitor/1.0"
RATE_LIMIT_PAUSE_SEC = 60.0
MISS_TTL_SEC = 600.0                # короче карантина отвергнутого алерта: к перепроверке «не знаю» обязано устареть
PROFILE_TTL_SEC = 3600.0
# shortcut: первые 100 коллекций сети; на eth сотая торгует ~0.3 ETH в сутки, при более живом рынке нужна вторая страница
TOP_LIMIT = 100
PUBLIC_STAGE = "public_sale"        # остальные стадии дропа (signed_presale) — по вайтлисту


@dataclass(frozen=True)
class CollectionInfo:
    slug: str
    name: str | None = None
    image_url: str | None = None
    opensea_url: str | None = None
    twitter_url: str | None = None
    total_supply: int | None = None
    floor_price: float | None = None
    floor_symbol: str | None = None
    standard: str | None = None       # contract_standard из /chain/{chain}/contract: erc721, erc1155, erc20
    volume_24h: float | None = None
    volume_total: float | None = None
    volume_symbol: str | None = None
    project_url: str | None = None    # сайт из профиля: пишет владелец коллекции, OpenSea его не проверяет


@dataclass(frozen=True)
class Drop:
    """Минт на самой OpenSea."""

    minting: bool                     # идёт прямо сейчас
    allowlist: bool                   # идёт, но только для кошельков из списка
    upcoming: bool                    # перерыв между стадиями: следующая назначена
    sold_out: bool


@dataclass(frozen=True)
class _Stats:
    """То, что меняется со сделками и живёт в кэше floor_ttl_sec: один запрос /stats на всё."""

    floor_price: float | None = None
    floor_symbol: str | None = None
    volume_24h: float | None = None
    volume_total: float | None = None
    volume_symbol: str | None = None


def _volume(value: Any) -> float | None:
    """Объём из ответа. Ноль — не пропуск: у свежей коллекции без вторичного рынка это и есть ответ."""
    return float(value) if isinstance(value, (int, float)) and value >= 0 else None


def _count(value: Any) -> int:
    """Число штук: в ответе о дропе оно строкой. 0 — неизвестно или лимита нет."""
    return int(value) if isinstance(value, (str, int)) and str(value).isdigit() else 0


def _drop_of(body: Mapping[str, Any]) -> Drop:
    stage = body.get("active_stage")
    kind = stage.get("stage_type") if isinstance(stage, dict) else None
    # У разобранной коллекции active_stage остаётся в ответе: идёт ли минт, говорит только is_minting.
    minting = body.get("is_minting") is True
    minted, limit = _count(body.get("total_supply")), _count(body.get("max_supply"))
    return Drop(minting=minting, allowlist=minting and kind not in (None, PUBLIC_STAGE),
                upcoming=isinstance(body.get("next_stage"), dict), sold_out=0 < limit <= minted)


class OpenSeaClient:
    def __init__(self, session: aiohttp.ClientSession, api_key: str, chains: Mapping[str, str],
                 base_url: str = DEFAULT_BASE_URL, floor_ttl_sec: float = 600,
                 clock: Callable[[], float] = time.monotonic, timeout_sec: float = 15):
        self._session = session
        self._key = api_key
        self._chains = dict(chains)
        self._base = base_url.rstrip("/")
        self._floor_ttl = floor_ttl_sec
        self._clock = clock
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self._slug: dict[tuple[str, str], tuple[str | None, float]] = {}
        self._standard: dict[tuple[str, str], str | None] = {}
        self._meta: dict[str, tuple[CollectionInfo, float]] = {}
        self._stats: dict[str, tuple[_Stats, float]] = {}
        self._drops: dict[str, tuple[Drop | None, float]] = {}
        self._paused_until = 0.0

    def chain_of(self, chain: str) -> str | None:
        return self._chains.get(chain)

    async def _get(self, path: str) -> tuple[int | None, dict[str, Any]]:
        """(статус, тело). Статус None — запрос не состоялся: отказ сети, таймаут, 429 или пауза после него."""
        now = self._clock()
        if now < self._paused_until:
            return None, {}
        headers = {"accept": "application/json", "x-api-key": self._key, "user-agent": USER_AGENT}
        try:
            async with self._session.get(f"{self._base}{path}", headers=headers, timeout=self._timeout) as response:
                status = response.status
                data = await read_json(response)
        except aiohttp.ClientError as exc:
            log.debug("opensea %s: %s", path, type(exc).__name__)
            return None, {}
        except TimeoutError:
            log.debug("opensea %s: timeout", path)
            return None, {}
        if status == 429:
            self._paused_until = now + RATE_LIMIT_PAUSE_SEC
            log.warning("opensea: лимит запросов, пауза %.0f с", RATE_LIMIT_PAUSE_SEC)
            return None, {}
        if status not in (200, 404):
            log.warning("opensea %s: HTTP %d", path, status)
        return status, data

    async def _slug_of(self, os_chain: str, chain: str, address: str) -> str | None:
        key = (chain, address.lower())
        cached = self._slug.get(key)
        if cached is not None and (cached[0] is not None or self._clock() - cached[1] < MISS_TTL_SEC):
            return cached[0]
        status, body = await self._get(f"/chain/{os_chain}/contract/{address.lower()}")
        # «Не знаю» — только 404 с кодом NOT_FOUND. Сбой, мёртвый ключ и переезд API (404 PATH_NOT_FOUND) — не ответ.
        if status != 200 and not (status == 404 and "NOT_FOUND" in (body.get("codes") or ())):
            return None
        slug = body.get("collection")
        slug = slug if isinstance(slug, str) and slug else None
        standard = body.get("contract_standard")
        self._standard[key] = standard.lower() if isinstance(standard, str) and standard else None
        self._slug[key] = (slug, self._clock())
        return slug

    def unknown(self, chain: str, address: str) -> bool:
        """OpenSea ответила, что контракта не знает. Не ответила или сети у неё нет — False."""
        slug, asked_at = self._slug.get((chain, address.lower()), ("", 0.0))
        return slug is None and self._clock() - asked_at < MISS_TTL_SEC

    async def _meta_of(self, slug: str) -> CollectionInfo | None:
        cached = self._meta.get(slug)
        now = self._clock()
        if cached is not None and now - cached[1] < PROFILE_TTL_SEC:
            return cached[0]
        status, body = await self._get(f"/collections/{slug}")
        if status != 200 or not body:
            return cached[0] if cached is not None else None
        twitter = body.get("twitter_username")
        info = CollectionInfo(
            slug=slug,
            name=body.get("name") or None,
            image_url=body.get("image_url") or None,
            opensea_url=body.get("opensea_url") or None,
            twitter_url=f"https://x.com/{twitter}" if twitter else None,
            total_supply=int(body["total_supply"]) if isinstance(body.get("total_supply"), (int, float)) else None,
            project_url=body.get("project_url") or None,
        )
        self._meta[slug] = (info, now)
        return info

    async def _stats_of(self, slug: str) -> _Stats:
        cached = self._stats.get(slug)
        now = self._clock()
        if cached is not None and now - cached[1] < self._floor_ttl:
            return cached[0]
        _, body = await self._get(f"/collections/{slug}/stats")
        total = body.get("total")
        if not isinstance(total, dict):
            return cached[0] if cached else _Stats()
        price = total.get("floor_price")
        price = float(price) if isinstance(price, (int, float)) and price > 0 else None
        intervals = body.get("intervals") if isinstance(body.get("intervals"), list) else []
        # Сутки ищутся по имени, а не по позиции: порядок one_day/seven_day/thirty_day никто не обещал.
        day = next((i for i in intervals if isinstance(i, dict) and i.get("interval") == "one_day"), {})
        stats = _Stats(
            floor_price=price,
            floor_symbol=total.get("floor_price_symbol") or None,
            volume_24h=_volume(day.get("volume")),
            volume_total=_volume(total.get("volume")),
            volume_symbol=total.get("volume_symbol") or None,
        )
        self._stats[slug] = (stats, now)
        return stats

    async def collection(self, chain: str, address: str) -> CollectionInfo | None:
        """Всё, что OpenSea знает о коллекции контракта. None — сети нет в маппинге или контракта нет в OpenSea."""
        os_chain = self.chain_of(chain)
        if not os_chain:
            return None
        slug = await self._slug_of(os_chain, chain, address)
        if slug is None:
            return None
        info = await self._meta_of(slug)
        if info is None:
            return None
        stats = await self._stats_of(slug)
        return CollectionInfo(slug=info.slug, name=info.name, image_url=info.image_url,
                              opensea_url=info.opensea_url, twitter_url=info.twitter_url,
                              total_supply=info.total_supply, floor_price=stats.floor_price,
                              floor_symbol=stats.floor_symbol, standard=self._standard.get((chain, address.lower())),
                              volume_24h=stats.volume_24h, volume_total=stats.volume_total,
                              volume_symbol=stats.volume_symbol, project_url=info.project_url)

    async def top(self, chain: str) -> list[tuple[str, list[str]]]:
        """Коллекции сети от большего объёма за сутки к меньшему: (slug, контракты в этой сети). Пусто — OpenSea не
        ответила или сети у неё нет."""
        os_chain = self.chain_of(chain)
        if not os_chain:
            return []
        _, body = await self._get(f"/collections/top?sort_by=one_day_volume&chains={os_chain}&limit={TOP_LIMIT}")
        return [(item["collection"], [contract["address"].lower() for contract in item.get("contracts") or ()
                                      if contract["chain"] == os_chain])
                for item in body.get("collections") or ()]

    async def drop(self, slug: str) -> Drop | None:
        """Минт коллекции на OpenSea. None — его там нет или OpenSea не ответила.

        Живёт столько же, сколько floor, и «нет» тоже: стадии сменяются по ходу минта, а дроп у новой коллекции
        появляется позже неё самой.
        """
        now = self._clock()
        cached = self._drops.get(slug)
        if cached is not None and now - cached[1] < self._floor_ttl:
            return cached[0]
        status, body = await self._get(f"/drops/{slug}")
        if status not in (200, 404):              # отказ сети — не ответ «минта нет»
            return cached[0] if cached is not None else None
        drop = _drop_of(body) if status == 200 else None
        self._drops[slug] = (drop, now)
        return drop
