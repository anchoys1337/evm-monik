"""Кнопка минта: минт на OpenSea — ссылка туда, минт в другом месте — на сайт проекта.

Случаи — из живого замера 2026-12-22 по 75 коллекциям из алертов: THUG OF WAR, Primals, strays, RENGA, The Gobblers.
"""

from __future__ import annotations

import logging

import pytest

from monitor.mint_link import MintLink, mint_link
from monitor.mint_progress import MintProgressView
from monitor.opensea import CollectionInfo, Drop

TOW = CollectionInfo(slug="thug-of-war", opensea_url="https://opensea.io/collection/thug-of-war")
STRAYS = CollectionInfo(slug="straysnft", opensea_url="https://opensea.io/collection/straysnft",
                        project_url="https://straysnft.com")
SITE = MintLink("Минт: straysnft.com", "https://straysnft.com")


def drop(*, minting: bool = True, allowlist: bool = False, upcoming: bool = False, sold_out: bool = False) -> Drop:
    return Drop(minting=minting, allowlist=allowlist, upcoming=upcoming, sold_out=sold_out)


class FakeOpenSea:
    def __init__(self, answer: Drop | None = None, error: Exception | None = None):
        self.answer = answer
        self.error = error
        self.asked: list[str] = []

    async def drop(self, slug: str) -> Drop | None:
        self.asked.append(slug)
        if self.error:
            raise self.error
        return self.answer


def view(supply: int | None, limit: int | None) -> MintProgressView:
    return MintProgressView(previous=None, now=0, supply=supply, max_supply=limit)


def with_site(url: str | None) -> CollectionInfo:
    return CollectionInfo(slug="x", opensea_url="https://opensea.io/collection/x", project_url=url)


async def test_opensea_mint_leads_to_the_mint_tab():
    """Просто /collection/<slug> открывает вторичку: минт живёт на соседней вкладке."""
    opensea = FakeOpenSea(drop())

    link = await mint_link(opensea, TOW)

    assert link == MintLink("Минт на OpenSea", "https://opensea.io/collection/thug-of-war/overview", on_opensea=True)
    assert opensea.asked == ["thug-of-war"]


async def test_allowlist_mint_says_so():
    """18 из 34 дропов в момент алерта шли по вайтлисту: без пометки ссылка вела бы туда, где заминтить нельзя."""
    assert (await mint_link(FakeOpenSea(drop(allowlist=True)), TOW)).label == "Минт на OpenSea (вайтлист)"


async def test_break_between_stages_is_still_opensea():
    link = await mint_link(FakeOpenSea(drop(minting=False, upcoming=True)), STRAYS)

    assert (link.label, link.on_opensea) == ("Минт на OpenSea", True)


async def test_sold_out_collection_has_no_mint_button():
    assert await mint_link(FakeOpenSea(drop(minting=False, sold_out=True)), STRAYS) is None


@pytest.mark.parametrize(("supply", "limit", "gone"), [
    (1430, 1430, True), (1431, 1430, True), (1429, 1430, False), (1430, None, False), (None, 1430, False)])
async def test_our_own_count_also_knows_that_everything_is_minted(supply, limit, gone):
    opensea = FakeOpenSea()

    link = await mint_link(opensea, STRAYS, view=view(supply, limit))

    assert link == (None if gone else SITE)
    assert opensea.asked == ([] if gone else ["straysnft"])          # за разобранной коллекцией запрос не тратится


async def test_mint_outside_opensea_leads_to_the_project_site():
    assert await mint_link(FakeOpenSea(None), STRAYS) == SITE


async def test_finished_drop_that_is_not_sold_out_leads_to_the_site():
    """Дроп на OpenSea закрыт, а минты идут: значит, в другом месте."""
    assert await mint_link(FakeOpenSea(drop(minting=False)), STRAYS) == SITE


async def test_airdrop_is_not_called_a_mint():
    """RENGA, Bad Bunnz: владелец сам рассылает NFT, минтить на сайте нечего."""
    assert (await mint_link(FakeOpenSea(None), STRAYS, crowd=False)).label == "Сайт: straysnft.com"
    assert (await mint_link(FakeOpenSea(drop()), STRAYS, crowd=False)).label == "Минт на OpenSea"


@pytest.mark.parametrize("url", [
    None, "", "https://", "https://[broken", "javascript:alert(1)", "ftp://straysnft.com", "straysnft.com",
    "https://opensea.io/collection/ape-gang-society/overview", "https://x.com/newageegg?s=11", "https://www.twitter.com/a",
    "https://etherscan.io/address/0x8cc10dc38403e9132129a2677526d20dd7e02f27#code",
    "https://robinhoodchain.blockscout.com/address/0x1", "https://discord.gg/abc", "https://t.me/abc",
    "http://localhost:8766/", "http://127.0.0.1:8766/#/c/eth/0x1", "http://[::1]:8766/", "https://a..b/",
])
async def test_profile_link_that_is_not_a_mint_site_gives_no_button(url):
    assert await mint_link(FakeOpenSea(None), with_site(url)) is None


@pytest.mark.parametrize(("url", "label"), [
    ("https://www.badbunnz.com/", "Минт: badbunnz.com"),
    ("http://WAGPEPE.xyz:80/mint", "Минт: wagpepe.xyz"),
    ("https://opensea.io@evil.xyz/mint", "Минт: evil.xyz"),
    ("https://myopensea.io/", "Минт: myopensea.io"),
    ("https://\u043epensea.io/mint", "Минт: xn--pensea-vqf.io"),               # кириллическая «о»
    ("https://4663-4338cd826b34ccf3bd6b09c3c8d1a1794eb1400a-0.abxfs.app/", "Минт: …9c3c8d1a1794eb1400a-0.abxfs.app"),
])
async def test_button_shows_where_it_really_leads(url, label):
    """Ссылку в профиль пишет владелец коллекции: по домену видно подделку, а у длинного важен его конец."""
    link = await mint_link(FakeOpenSea(None), with_site(url))

    assert (link.label, link.url, link.on_opensea) == (label, url, False)


async def test_silent_opensea_does_not_cost_the_card(caplog):
    with caplog.at_level(logging.WARNING, logger="monitor.mint_link"):
        assert await mint_link(FakeOpenSea(error=RuntimeError("opensea down")), STRAYS) == SITE

    assert "opensea down" in caplog.text


async def test_nothing_is_known_without_a_collection():
    assert await mint_link(None, None) is None
    assert await mint_link(None, STRAYS) == SITE
