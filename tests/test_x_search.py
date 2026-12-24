"""Кнопка «Искать в X»: аккаунта проекта никто не знает, и ссылка ведёт на свежие посты о нём.

После волны ink-20 INKS: в сети нет ни сайта, ни X, и куда идти, из карточки не понять.
"""

from __future__ import annotations

from urllib.parse import parse_qs, urlsplit

import pytest

from monitor.alerts.format import DISCORD_BUTTON_URL_MAX, short_hash
from monitor.x_search import address_search, collection_search, inscription_search

NFT = "0x" + "ab" * 20


def query(url: str) -> str:
    """Что окажется в строке поиска X. Вкладка — «Последние»: у минта, которому час, популярных постов ещё нет."""
    parts = urlsplit(url)
    params = parse_qs(parts.query)
    assert (parts.scheme, parts.netloc, parts.path, params["f"]) == ("https", "x.com", "/search", ["live"])
    (text,) = params["q"]
    return text


def test_collection_is_searched_by_name_and_by_address():
    """Имя Junk само по себе — просто слово, поэтому рядом с ним ищется mint или nft."""
    assert query(collection_search("Junk", NFT)) == f'("Junk" (mint OR nft)) OR {NFT}'


@pytest.mark.parametrize("name", [None, "", "  ", short_hash(NFT)])
def test_unnamed_collection_is_searched_by_address(name):
    assert query(collection_search(name, NFT)) == NFT


def test_note_in_brackets_is_not_a_part_of_the_name():
    """На OpenSea — «Cubist Hoods (Genesis BMT Collection)», а в постах пишут просто Cubist Hoods."""
    assert collection_search("Cubist Hoods (Genesis BMT Collection)", NFT) == collection_search("Cubist Hoods", NFT)
    assert query(collection_search("(b)", NFT)) == f'("(b)" (mint OR nft)) OR {NFT}'


def test_name_cannot_rewrite_the_query():
    """Имя пишет автор коллекции: кавычка в нём закрыла бы фразу, а дальше пошли бы его операторы."""
    assert query(collection_search('A" OR from:scam "B', NFT)) == f'("A OR from:scam B" (mint OR nft)) OR {NFT}'


def test_link_fits_a_discord_button():
    """Эмодзи в адресе занимает 12 символов. Ссылку длиннее 512 Discord не примет — остаётся поиск по адресу."""
    url = collection_search("🐸" * 60, NFT)

    assert len(url) <= DISCORD_BUTTON_URL_MAX and query(url) == NFT


def test_payments_are_searched_by_the_recipient():
    assert query(address_search(NFT)) == NFT


@pytest.mark.parametrize(("protocol", "tick", "expected"), [
    ("ink-20", "INKS", '$INKS OR ("INKS" ("ink-20" OR ink20))'),
    ("ink-20", "$INKS", '$INKS OR ("INKS" ("ink-20" OR ink20))'),
    ("facet", "eths", '$eths OR ("eths" "facet")'),
    ("erc-20", "2100", '"2100" ("erc-20" OR erc20)'),                  # число — не кэштег
    ("ink-20", "铭文", '"铭文" ("ink-20" OR ink20)'),
    ("ink-20", "0xf09f90b8", '("ink-20" OR ink20)'),                   # эмодзи: hex его байт никто не пишет
])
def test_inscription_is_searched_by_cashtag_and_by_protocol(protocol, tick, expected):
    assert query(inscription_search(protocol, tick)) == expected
