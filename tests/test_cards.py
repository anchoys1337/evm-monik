"""Карточка сообщения: что, сколько, почём — без внутренностей детектора.

Числа — из боевых алертов 10–19.12.2026: Hood Pepe Army, Pixelateids, Bad Bunnz, ChatEVM, 300 платежей по 1 USDG.
"""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

import pytest

from monitor.alerts.cards import (
    GasCulprit,
    WalletView,
    admin_card,
    cluster_card,
    deposits_card,
    gas_card,
    inscription_card,
    liquidations_card,
    mint_card,
    volume_number,
)
from monitor.mint_link import MintLink
from monitor.mint_progress import MintProgressView
from monitor.models import Card
from monitor.opensea import CollectionInfo
from monitor.store.mint_progress import MintProgress
from monitor.wallet_actions import Deal, WalletActions
from monitor.x_search import address_search, collection_search

NOW = 1_797_000_000
HOUR = 3600
ARMY = "0x" + "ab" * 20


def text(card: Card) -> list[str]:
    """Строки карточки как их видит человек: неразрывный пробел — это пробел."""
    return [line.replace("\u00a0", " ") for line in card.text()]


def seen(supply: int | None, *, first_supply: int | None = 79, first_ago: int = 45 * 60, last_ago: int = 300,
         limit: int | None = 1000) -> MintProgressView:
    previous = MintProgress(chain="robinhood", contract="0xhpa", first_ts=NOW - first_ago, first_supply=first_supply,
                            last_ts=NOW - last_ago, last_supply=789, last_supply_ts=NOW - last_ago, detections=13,
                            supply_method="totalSupply()", max_supply=limit)
    return MintProgressView(previous=previous, now=NOW, supply=supply, max_supply=limit)


def first(supply: int | None, limit: int | None = 1000) -> MintProgressView:
    return MintProgressView(previous=None, now=NOW, supply=supply, max_supply=limit)


HPA = CollectionInfo(slug="hood-pepe-army", name="Hood Pepe Army", opensea_url="https://opensea.io/collection/hood-pepe-army",
                     twitter_url="https://x.com/hpa", floor_price=0.077, floor_symbol="ETH", volume_24h=0.712,
                     volume_total=0.712, volume_symbol="ETH")


def hpa_card(view: MintProgressView | None, **kwargs) -> Card:
    return mint_card(**{"name": "Hood Pepe Army", "address": ARMY, "minters": 50, "window_sec": 300,
                        "price": "0.0088 ETH", "info": HPA, "view": view, **kwargs})


# --- минт ------------------------------------------------------------------------------------------

@pytest.mark.parametrize(("minters", "said"), [(353, "до 353 кошельков за 5 мин"), (21, "до 21 кошелька за 5 мин")])
def test_mint_card_with_an_upper_bound_of_wallets_says_so(minters, said):
    assert text(hpa_card(None, minters=minters, at_most=True)) == [said]


def test_mint_card_says_what_how_much_and_for_how_much():
    card = hpa_card(seen(828))

    assert card.kind == "минт NFT"
    assert card.title.replace("\u00a0", " ") == "Hood Pepe Army — 828 из 1 000"
    assert text(card) == ["🟩🟩🟩🟩🟩🟩🟩🟩⬜⬜ 83%", "50 кошельков за 5 мин · +749 шт за 45 мин"]
    assert card.numbers == {"Минт": "0.0088 ETH", "Floor": "0.077 ETH", "Объём": "0.712 ETH"}
    assert card.url == "https://opensea.io/collection/hood-pepe-army"
    assert card.buttons == {"OpenSea": "https://opensea.io/collection/hood-pepe-army", "X": "https://x.com/hpa"}


@pytest.mark.parametrize(("mint", "labels"), [
    (MintLink("Минт на OpenSea", "https://opensea.io/collection/hood-pepe-army/overview", on_opensea=True),
     ["Минт на OpenSea", "X"]),                                               # вторая кнопка туда же не нужна
    (MintLink("Минт: hpa.xyz", "https://hpa.xyz"), ["Минт: hpa.xyz", "OpenSea", "X"]),
])
def test_mint_button_goes_first(mint, labels):
    cards = [hpa_card(seen(828), mint=mint),
             cluster_card(name="HPA", address=ARMY, wallets=[wallet("кит 1", minted=minted(1))], total=1, native="ETH",
                          price=None, info=HPA, view=None, mint=mint),
             gas_card(ratio=2, fee_gwei=1, usual_gwei=0.5, culprit=culprit(info=HPA, mint=mint), window_sec=300)]

    for card in cards:
        assert list(card.buttons) == labels and card.buttons[mint.label] == mint.url
        assert card.url == "https://opensea.io/collection/hood-pepe-army"


@pytest.mark.parametrize(("info", "labels"), [
    (replace(HPA, twitter_url=None), ["OpenSea", "Искать в X"]),
    (None, ["Искать в X"]),                                                   # OpenSea о коллекции не знает
])
def test_unknown_x_account_becomes_a_search(info, labels):
    """Замер 2026-12-23: у 24 из 68 коллекций из алертов OpenSea не знает аккаунта X."""
    cards = [hpa_card(seen(828), info=info),
             cluster_card(name="Hood Pepe Army", address=ARMY, wallets=[wallet("кит 1", minted=minted(1))], total=1,
                          native="ETH", price=None, info=info, view=None),
             gas_card(ratio=2, fee_gwei=1, usual_gwei=0.5, window_sec=300,
                      culprit=culprit(address=ARMY, name="Hood Pepe Army", info=info))]

    for card in cards:
        assert list(card.buttons) == labels
        assert card.buttons["Искать в X"] == collection_search("Hood Pepe Army", ARMY)


def test_mint_card_has_no_detector_words():
    card = hpa_card(seen(828))

    everything = " ".join([card.kind, card.title, *text(card), *card.numbers, *card.numbers.values()])
    for word in ("unique", "засечк", "повтор", "tx", "0x", "z="):
        assert word not in everything, word


def test_first_mint_message_says_the_mint_is_new_and_has_no_growth():
    card = hpa_card(first(79), minters=32)

    assert card.kind == "новый минт NFT"
    assert text(card) == ["🟩⬜⬜⬜⬜⬜⬜⬜⬜⬜ 8%", "32 кошелька за 5 мин"]


def test_mint_that_came_back_says_how_long_it_was_silent():
    assert hpa_card(seen(828, last_ago=7 * HOUR)).kind == "минт NFT, снова после 7 ч тишины"
    assert hpa_card(seen(828, last_ago=HOUR - 1)).kind == "минт NFT"


@pytest.mark.parametrize(("supply", "stage", "kind"), [
    (899, 0, "минт NFT"),
    (900, 1, "минт NFT, почти разобрали"),
    (999, 1, "минт NFT, почти разобрали"),
    (1000, 1, "минт NFT, разобрали"),
])
def test_stage_grows_when_the_mint_is_almost_out(supply, stage, kind):
    card = hpa_card(seen(supply))

    assert (card.stage, card.kind) == (stage, kind)


def test_almost_out_wins_over_new():
    """Первое сообщение о коллекции, которую почти разобрали: важнее, что она кончается."""
    card = hpa_card(first(950))

    assert (card.stage, card.kind) == (1, "минт NFT, почти разобрали")


def test_almost_out_threshold_is_a_setting():
    assert hpa_card(seen(828), almost_pct=80).stage == 1


@pytest.mark.parametrize(("supply", "limit", "shown"), [
    (9_996, 10_000, "99%"),       # округление не должно объявлять минт законченным
    (10_000, 10_000, "100%"),
    (5, 10_000, "меньше 1%"),
    (0, 10_000, "0%"),
])
def test_percent_never_rounds_to_the_ends(supply, limit, shown):
    card = hpa_card(seen(supply, first_supply=supply, limit=limit))

    assert text(card)[0].split(" ", 1)[1] == shown


def test_open_edition_shows_the_count_without_a_bar():
    card = hpa_card(seen(1417, first_supply=1239, first_ago=5520, limit=None))

    assert card.title.replace("\u00a0", " ") == "Hood Pepe Army — заминчено 1 417"
    assert text(card) == ["50 кошельков за 5 мин · +178 шт за 1 ч 32 мин"]
    assert card.stage == 0


def test_unknown_supply_leaves_the_name_alone():
    """Контракт счёт не отдаёт или RPC молчит: строки «не знаем» в карточке нет."""
    for view in (None, first(None), seen(None)):
        card = hpa_card(view)

        assert card.title == "Hood Pepe Army"
        assert text(card) == ["50 кошельков за 5 мин"]


def test_no_growth_without_a_starting_point_or_when_nothing_was_minted():
    assert "+" not in text(hpa_card(seen(828, first_supply=None)))[1]
    assert "+" not in text(hpa_card(seen(79)))[1]


def test_numbers_are_only_those_that_are_known():
    empty = CollectionInfo(slug="x")

    assert hpa_card(seen(828), price=None, info=None).numbers == {}
    assert hpa_card(seen(828), price="FREE", info=empty).numbers == {"Минт": "FREE"}
    assert hpa_card(seen(828), info=None).url is None


@pytest.mark.parametrize(("day", "total", "shown"), [
    (0.712, 0.712, "0.712 ETH"),                       # молодая коллекция: сутки и есть всё время
    (0.263, 1760.0, "0.263 ETH за 24 ч\n1.76K всего"),
    (None, 1.8, "1.8 ETH"),
    (0.5, None, "0.5 ETH за 24 ч"),
    (0.0, 0.0, "0 ETH"),
    (None, None, None),
])
def test_volume_is_one_number_when_day_equals_total(day, total, shown):
    info = CollectionInfo(slug="x", volume_24h=day, volume_total=total, volume_symbol="ETH")

    assert volume_number(info) == shown


def test_long_or_multiline_name_keeps_the_numbers_visible():
    card = hpa_card(seen(828), name="Very\nlong   name " + "x" * 300)

    assert "\n" not in card.title and card.title.startswith("Very long name")
    assert card.title.replace("\u00a0", " ").endswith("… — 828 из 1 000") and len(card.title) < 120


# --- смарт-мани ------------------------------------------------------------------------------------

def wallet(label: str, *, new: bool = False, **deals: Deal) -> WalletView:
    return WalletView(label=label, url=f"https://explorer/{label}", new=new, actions=WalletActions(**deals))


def minted(count: int) -> Deal:
    return Deal(count=count)


def test_cluster_card_names_our_wallets_and_marks_the_new_one():
    wallets = [wallet("alicenft", new=True, minted=minted(1)), wallet("user42.eth", minted=minted(5)),
               wallet("exampletrader1", minted=minted(1)), wallet("carol.eth", minted=minted(1)),
               wallet("oliver.eth", minted=minted(1))]

    card = cluster_card(name="Hood Pepe Army", address=ARMY, wallets=wallets, total=5, native="ETH",
                        price="0.0088 ETH", info=HPA, view=seen(679))

    assert card.kind == "смарт-мани"
    assert card.title == "Hood Pepe Army — 5 наших кошельков"
    assert text(card) == ["Минтят: alicenft (новый), user42.eth ×5, exampletrader1, carol.eth, oliver.eth",
                          "Заминчено 679 из 1 000 (68%)"]
    assert card.numbers == {"Минт": "0.0088 ETH", "Floor": "0.077 ETH", "Объём": "0.712 ETH"}
    spans = {span.text: span for span in card.lines[0]}
    assert spans["alicenft (новый)"].bold and not spans["user42.eth"].bold
    assert spans["user42.eth"].url == "https://explorer/user42.eth"


def test_everyone_is_new_in_the_first_message_so_nobody_is_marked():
    wallets = [wallet("a", new=True, minted=minted(1)), wallet("b", new=True, minted=minted(3))]

    card = cluster_card(name="X", address=ARMY, wallets=wallets, total=2, native="ETH", price=None, info=None, view=None)

    assert card.title == "X — 2 наших кошелька"
    assert text(card) == ["Минтят: a, b ×3"]


def test_purchases_and_sales_carry_their_price():
    bid = Deal()
    bid.add(1, 330_000_000_000_000_000, True, via_bid=True)
    sale = Deal()
    sale.add(2, 500_000_000_000_000_000, False)
    wallets = [wallet("buyer", bought=bid), wallet("seller", sold=sale)]

    card = cluster_card(name="Lil Pudgys", address=ARMY, wallets=wallets, total=2, native="ETH", price=None, info=None,
                        view=None)

    assert text(card) == ["Купили: buyer по 0.33 ETH", "Продали: seller ×2 по ~0.5 ETH"]


def test_wallets_with_unknown_actions_are_still_named():
    wallets = [WalletView("a", None, False, None), WalletView("b", None, True, None)]

    card = cluster_card(name="X", address=ARMY, wallets=wallets, total=13, native="ETH", price=None, info=None, view=None)

    assert card.title == "X — 13 наших кошельков"
    assert text(card) == ["Кошельки: a, b (новый) и ещё 11"]


@pytest.mark.parametrize(("n", "words"), [(1, "1 наш кошелёк"), (3, "3 наших кошелька"), (11, "11 наших кошельков"),
                                          (21, "21 наш кошелёк")])
def test_cluster_title_declines_the_noun(n, words):
    card = cluster_card(name="X", address=ARMY, wallets=[], total=n, native="ETH", price=None, info=None, view=None)

    assert card.title == f"X — {words}"


# --- газ -------------------------------------------------------------------------------------------

CHATEVM = CollectionInfo(slug="chatevm", name="ChatEVM", opensea_url="https://opensea.io/collection/chatevm",
                         floor_price=0.00349, floor_symbol="ETH", volume_24h=0.47, volume_total=0.48, volume_symbol="ETH")


def culprit(**kwargs) -> GasCulprit:
    return GasCulprit(**{"address": "0x7fd7", "name": "ChatEVM", "kind": "минт NFT", "share": 50, "count": 36,
                         "wallets": 21, "price": "FREE", "info": CHATEVM, **kwargs})


def test_gas_card_is_the_size_the_reason_and_the_market():
    card = gas_card(ratio=4.18, fee_gwei=0.35, usual_gwei=0.0837, culprit=culprit(), window_sec=300)

    assert card.kind == "газ"
    assert card.title == "Газ ×4.2 — минт ChatEVM"
    assert text(card) == ["0.35 gwei вместо обычных 0.084", "Минт занял 50% газа: 36 шт, 21 кошелёк за 5 мин"]
    assert card.numbers == {"Минт": "FREE", "Floor": "0.00349 ETH", "Объём": "0.47 ETH за 24 ч\n0.48 всего"}
    assert (card.address, card.subject, card.stage) == ("0x7fd7", "0x7fd7", 0)
    assert card.url == "https://opensea.io/collection/chatevm"
    assert card.buttons == {"OpenSea": card.url, "Искать в X": collection_search("ChatEVM", "0x7fd7")}


def test_gas_that_grew_five_times_is_a_new_stage():
    """Обновление карточки не присылает уведомления, поэтому газ ×10 не должен молча заменить собой ×2."""
    stages = [gas_card(ratio=r, fee_gwei=1, usual_gwei=0.1, culprit=culprit(), window_sec=300).stage
              for r in (2.0, 4.99, 5.0, 10.73)]

    assert stages == [0, 0, 1, 1]


def test_gas_card_for_a_token_mint_and_for_other_reasons():
    token = gas_card(ratio=2.93, fee_gwei=2.46, usual_gwei=0.84, window_sec=300,
                     culprit=culprit(name="0x0000…e69d", kind="минт токена", share=29, count=40, wallets=35, price=None,
                                     info=None))
    swaps = gas_card(ratio=3.0, fee_gwei=12.34, usual_gwei=4.1, window_sec=300,
                     culprit=culprit(name="0x6505…40dc", kind="свопы", share=21, count=120, wallets=80, price=None,
                                     info=None))
    deploys = gas_card(ratio=2.5, fee_gwei=1, usual_gwei=0.4, window_sec=300,
                       culprit=culprit(address=None, name=None, kind="деплои контрактов", share=34, count=60, wallets=12,
                                       price=None, info=None))

    assert token.title == "Газ ×2.9 — минт токена 0x0000…e69d"
    assert text(token)[1] == "Минт занял 29% газа: 40 минтов, 35 кошельков за 5 мин"
    assert swaps.title == "Газ ×3 — свопы 0x6505…40dc"
    assert text(swaps) == ["12 gwei вместо обычных 4.1", "Свопы заняли 21% газа: 120 транзакций, 80 кошельков за 5 мин"]
    assert deploys.title == "Газ ×2.5 — деплои контрактов"
    assert text(deploys)[1] == "Деплои контрактов заняли 34% газа: 60 транзакций, 12 кошельков за 5 мин"
    assert deploys.subject == "network"
    # Свопы и деплои постом о минте не объяснить.
    assert list(token.buttons) == ["Искать в X"] and swaps.buttons == deploys.buttons == {}


def test_gas_card_says_when_the_numbers_are_only_a_sample():
    card = gas_card(ratio=2.0, fee_gwei=1, usual_gwei=0.5, culprit=culprit(partial=True), window_sec=300)

    assert text(card)[1] == "Минт занял 50% газа: от 36 шт, от 21 кошелька за 5 мин"


@pytest.mark.parametrize(("kind", "title", "line"), [
    ("переводы", "переводы X", "Переводы заняли"), ("approve", "разрешения X", "Разрешения заняли"),
    ("wrap", "оборачивание X", "Оборачивание заняло"), ("без событий", "вызовы X", "Вызовы заняли"),
    ("другое", "вызовы X", "Вызовы заняли"),
])
def test_gas_card_names_every_kind_of_activity(kind, title, line):
    card = gas_card(ratio=2.0, fee_gwei=1, usual_gwei=0.5, window_sec=300,
                    culprit=culprit(name="X", kind=kind, price=None, info=None))

    assert card.title == f"Газ ×2 — {title}" and text(card)[1].startswith(line)


def test_gas_card_without_a_reason():
    card = gas_card(ratio=2.31, fee_gwei=0.35, usual_gwei=0.15, culprit=None, window_sec=300)

    assert card.title == "Газ ×2.3"
    assert text(card) == ["0.35 gwei вместо обычных 0.15", "Причину узнать не удалось"]
    assert (card.numbers, card.subject, card.address) == ({}, "network", None)
    assert card.stage == 0
    assert gas_card(ratio=5.0, fee_gwei=1, usual_gwei=0.2, culprit=None, window_sec=300).stage == 1


def test_gas_price_never_has_an_exponent():
    card = gas_card(ratio=2.0, fee_gwei=0.000000007, usual_gwei=0.0000000035, culprit=None, window_sec=300)

    assert text(card)[0] == "0.000000007 gwei вместо обычных 0.0000000035"


# --- одинаковые платежи ----------------------------------------------------------------------------

def test_deposits_card_with_one_price():
    card = deposits_card(amount="1 USDG", senders=300, share=0.9967, multiples=((1, 300),), window_sec=3600,
                         address=ARMY, label=None)

    assert card.kind == "одинаковые платежи"
    assert card.title == "300 кошельков прислали по 1 USDG"
    assert text(card) == ["На адрес 0xabab…abab за час. Это 100% его притока"]
    assert (card.numbers, card.address_label) == ({}, "Адрес")
    # Адрес, куда просят прислать деньги, публикуют в самом посте о минте.
    assert card.buttons == {"Искать в X": address_search(ARMY)}


def test_deposits_card_with_multiples_shows_the_most_frequent():
    card = deposits_card(amount="1 USDC", senders=98, share=0.86, window_sec=3600, address=ARMY,
                         label="fee-collector", multiples=((1, 206), (2, 43), (3, 7), (4, 20), (5, 9), (10, 5)))

    assert card.title == "98 кошельков прислали по 1 USDC ×1–10"
    assert text(card) == ["На fee-collector (0xabab…abab) за час. Это 86% его притока",
                          "Чаще всего ×1 (206), ×2 (43), ×4 (20)"]


@pytest.mark.parametrize(("senders", "words"), [(21, "21 кошелёк прислал"), (22, "22 кошелька прислали"),
                                                (1205, "1 205 кошельков прислали")])
def test_deposits_title_declines_the_verb(senders, words):
    card = deposits_card(amount="1 USDC", senders=senders, share=1, multiples=((1, senders),), window_sec=900,
                         address=ARMY, label=None)

    assert card.title.replace("\u00a0", " ") == f"{words} по 1 USDC"
    assert " за 15 мин." in text(card)[0]


# --- редкие сигналы --------------------------------------------------------------------------------

def test_liquidations_card():
    card = liquidations_card(count=313, debt_usd=58_749_850.0, assets=["DAI", "WETH", "USDT"], window_sec=300)

    assert (card.kind, card.title) == ("ликвидации", "Aave — 313 ликвидаций на $58.7M")
    assert text(card) == ["За 5 мин. В долг брали DAI, WETH, USDT"]


def test_liquidations_card_without_a_price():
    card = liquidations_card(count=3, debt_usd=0.0, assets=[], window_sec=300)

    assert card.title == "Aave — 3 ликвидации"
    assert text(card) == ["За 5 мин"]


def inks_card(**kwargs) -> Card:
    """Волна INKS 2026-12-23, второй алерт: награда за минт уже упала, выпуска в сети нет."""
    return inscription_card(**{"protocol": "ink-20", "tick": "INKS", "miners": 108, "txs": 2283, "minutes": 60,
                               "minted": Decimal(4_522_000), "minted_min": 64, "reward": "1500", "before": "2000",
                               "limit": None, "price": "FREE", "mined": True, "tx": "0xaa", "search": "https://x.com/s",
                               **kwargs})


def test_inscription_card_says_what_it_is_and_how_much_is_minted():
    card = inks_card()

    assert (card.kind, card.title) == ("инскрипции", "ink-20 INKS — 108 майнеров за 1 ч")
    assert text(card) == ["Токен записан текстом в транзакциях, контракта нет. Минт — майнинг, платится только газ",
                          "Заминчено ≈4.52M INKS за 1 ч 4 мин · сейчас 1 500 за минт (было 2 000)"]
    assert (card.numbers, card.buttons) == ({"Минт": "FREE"}, {"Искать в X": "https://x.com/s"})
    assert (card.tx, card.address) == ("0xaa", None)


@pytest.mark.parametrize(("kwargs", "line"), [
    ({"limit": "21000000", "before": None}, "Заминчено ≈4.52M из 21M INKS (22%) за 1 ч 4 мин · 1 500 за минт"),
    ({"minted": Decimal("12.50"), "minted_min": 1, "reward": "0.5", "before": None},
     "Заминчено ≈12.5 INKS за 1 мин · 0.5 за минт"),
    ({"minted": Decimal(10**24), "before": None},                                       # суммы с 18 знаками, как в wei
     "Заминчено ≈1 000 000 000 000 000 000 000 000 INKS за 1 ч 4 мин · 1 500 за минт"),
    ({"minted": None, "reward": None, "before": None}, "2 283 минта за 1 ч"),           # amt в calldata нет
    ({"minted": None, "reward": "lots", "before": None}, "2 283 минта за 1 ч · lots за минт"),
    ({"limit": "0", "before": None}, "Заминчено ≈4.52M INKS за 1 ч 4 мин · 1 500 за минт"),
])
def test_inscription_supply_line(kwargs, line):
    assert text(inks_card(**kwargs))[1] == line


@pytest.mark.parametrize(("mined", "price", "how"), [
    (False, "FREE", "Минт — транзакция с таким текстом, платится только газ"),
    (True, "0.0004 ETH", "Минт — майнинг"),
])
def test_inscription_card_says_how_it_is_minted(mined, price, how):
    card = inks_card(mined=mined, price=price)

    assert text(card)[0] == f"Токен записан текстом в транзакциях, контракта нет. {how}"
    assert card.numbers == {"Минт": price}


@pytest.mark.parametrize(("event", "detail", "title", "lines"), [
    ("Upgraded", "0x1111…2222", "Aave v3 — обновлён код контракта", ["Новая имплементация 0x1111…2222"]),
    ("OwnershipTransferred", "0x1111…2222 → 0x3333…4444", "Aave v3 — сменился владелец", ["0x1111…2222 → 0x3333…4444"]),
    ("Paused", None, "Aave v3 — поставлен на паузу", []),
    ("Unpaused", None, "Aave v3 — снят с паузы", []),
])
def test_admin_card(event, detail, title, lines):
    card = admin_card(protocol="Aave v3", event=event, detail=detail, tx="0xaa")

    assert (card.kind, card.title, text(card), card.tx) == ("админ-событие", title, lines, "0xaa")
