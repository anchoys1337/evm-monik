"""Где минтят: ссылка на минт в карточке.

Минт на OpenSea — кнопка ведёт туда, минт в другом месте — на сайт проекта. Замер 2026-12-22 по 75 коллекциям из
алертов за 12 дней:
- у 34 минт шёл на OpenSea (`GET /drops/{slug}`). Его страница — вкладка Mint, `/collection/<slug>/overview`: просто
  ссылка на коллекцию открывает вторичку. 18 из 34 в момент алерта пускали только по вайтлисту, об этом говорит кнопка;
- остальные минтят на своём контракте. Точной страницы минта никто не отдаёт, есть сайт из профиля коллекции. Его
  пишет владелец, и там может стоять фишинг, поэтому на кнопке виден домен;
- RENGA, Bad Bunnz и спам-коллекции рассылает сам владелец: все минты выборки — от одного отправителя. Минтить там
  нечего, и кнопка называется «Сайт».
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

if TYPE_CHECKING:
    from monitor.mint_progress import MintProgressView
    from monitor.opensea import CollectionInfo, Drop

log = logging.getLogger("monitor.mint_link")

HOST_MAX = 32
# Владельцы пишут в поле «сайт» и такое: ссылку на твиттер, на код контракта, на саму OpenSea. Минта там нет.
NOT_MINT_SITES = ("opensea.io", "x.com", "twitter.com", "t.me", "telegram.me", "discord.gg", "discord.com",
                  "instagram.com", "facebook.com", "tiktok.com", "youtube.com", "youtu.be", "reddit.com", "medium.com",
                  "github.com", "etherscan.io", "blockscout.com")


@dataclass(frozen=True)
class MintLink:
    label: str
    url: str
    on_opensea: bool = False


def _site(url: str | None) -> str | None:
    """Домен сайта. Кириллица в нём видна как xn--…: так поддельная «оpensea.io» не притворится настоящей."""
    try:
        parts = urlsplit(url or "")
        host = (parts.hostname or "").rstrip(".").encode("idna").decode().removeprefix("www.")
    except ValueError:                          # битый адрес или имя, каких не бывает
        return None
    if parts.scheme not in ("http", "https") or "." not in host or host.rpartition(".")[2].isdigit():
        return None                             # не сайт, localhost или голый IP
    if any(host == name or host.endswith(f".{name}") for name in NOT_MINT_SITES):
        return None
    return host


async def _drop(opensea: Any, slug: str) -> Drop | None:
    if opensea is None:
        return None
    try:
        return await opensea.drop(slug)
    except Exception as exc:  # noqa: BLE001 — кнопка не стоит самого алерта
        log.warning("дроп %s: %s: %s", slug, type(exc).__name__, exc)
        return None


async def mint_link(opensea: Any, info: CollectionInfo | None, *, view: MintProgressView | None = None,
                    crowd: bool = True) -> MintLink | None:
    """Кнопка минта. None — всё разобрали или ссылки никто не знает.

    view — счёт с контракта, если он есть; crowd=False — все минты сделал один отправитель, то есть это рассылка.
    """
    if info is None:
        return None
    if view is not None and view.supply is not None and view.max_supply and view.supply >= view.max_supply:
        return None
    drop = await _drop(opensea, info.slug)
    if drop is not None and drop.sold_out:
        return None
    if drop is not None and info.opensea_url and (drop.minting or drop.upcoming):
        label = "Минт на OpenSea (вайтлист)" if drop.allowlist else "Минт на OpenSea"
        return MintLink(label, f"{info.opensea_url.rstrip('/')}/overview", on_opensea=True)
    host = _site(info.project_url)
    if host is None:
        return None
    # Режется начало: чей это сайт, говорит конец домена.
    shown = host if len(host) <= HOST_MAX else f"…{host[1 - HOST_MAX:]}"
    return MintLink(f"{'Минт' if crowd else 'Сайт'}: {shown}", info.project_url)
