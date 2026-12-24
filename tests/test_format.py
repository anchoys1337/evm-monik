"""Один Alert → текст Telegram (HTML) и карточка Discord; обрезка по лимитам без падений."""

from __future__ import annotations

import json

import pytest

from monitor.alerts.format import MUTE_LABEL, SIGNAL_NAMES, ExplorerLinks, format_discord, format_telegram
from monitor.config_schema import SIGNALS
from monitor.models import Alert, Card, Span

LINKS = ExplorerLinks(tx="https://etherscan.io/tx/{}", address="https://etherscan.io/address/{}")
CONTRACT = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"


def make_alert(**overrides) -> Alert:
    base = dict(
        chain="eth",
        signal="contract_activity",
        contract=CONTRACT,
        bucket_start=1_756_814_700,  # 2025-09-02 12:05:00 UTC
        metric="unique_tx",
        value=812,
        mean=120.5,
        std=40.2,
        z=17.2,
        tx_hashes=[f"0x{i:064x}" for i in range(1, 6)],
        flags={"verified": "yes", "age": "3y"},
        details={"top_topic0": "0xddf252ad 60% · 0x8c5be1e5 30%"},
        contract_label="WETH",
    )
    base.update(overrides)
    return Alert(**base)


def test_telegram_contains_title_contract_link_and_metric():
    text = format_telegram(make_alert(), LINKS)

    assert "<b>[eth] contract_activity</b>" in text
    assert f'<a href="https://etherscan.io/address/{CONTRACT}">' in text
    assert "WETH" in text
    assert "Метрика: unique_tx = 812" in text.splitlines()
    assert "verified=yes" in text


def test_alert_shows_no_baseline_statistics_and_no_bucket():
    """Mean, std, z и бакет — внутренности детектора, в сообщении они не нужны.
    Время события и так видно: у сообщения есть своя отметка времени."""
    alert = make_alert()

    text = format_telegram(alert, LINKS)
    message = format_discord(alert, LINKS, color=1)

    for rendered in (text, json.dumps(message, ensure_ascii=False)):
        assert "mean" not in rendered and "std" not in rendered and "17.2" not in rendered
        assert "Бакет" not in rendered and "2025-09-02 12:05" not in rendered


def test_telegram_escapes_html_in_labels_and_details():
    text = format_telegram(make_alert(contract_label="<b>&evil", details={"note": "a<b"}), LINKS)

    assert "<b>&evil" not in text
    assert "&lt;b&gt;&amp;evil" in text
    assert "a&lt;b" in text


def test_telegram_limits_tx_links():
    text = format_telegram(make_alert(), LINKS, tx_links=3)

    assert text.count("etherscan.io/tx/") == 3
    assert "0x0000…0001" in text or "0x00000000…00000001" in text


def test_telegram_without_baseline_shows_value_only():
    text = format_telegram(make_alert(mean=None, std=None, z=None), LINKS)

    assert "unique_tx = 812" in text
    assert "mean" not in text and " z " not in text


def test_telegram_truncates_to_max_len_without_breaking_tags():
    huge = make_alert(details={f"k{i}": "x" * 900 for i in range(20)})

    text = format_telegram(huge, LINKS, max_len=4096)

    assert len(text) <= 4096
    assert text.count("<a ") == text.count("</a>")
    assert text.count("<b>") == text.count("</b>")
    assert "<b>[eth] contract_activity</b>" in text


# --- Discord: карточка -------------------------------------------

def nft_card(**overrides) -> Card:
    return Card(**{
        "kind": "минт NFT", "title": "Hood Pepe Army — 828 из 1 000", "url": "https://opensea.io/collection/hpa",
        "lines": [(Span("🟩🟩⬜ 83%"),), (Span("50 кошельков за 5 мин"),)],
        "numbers": {"Минт": "0.0088 ETH", "Floor": "0.077 ETH"},
        "buttons": {"OpenSea": "https://opensea.io/collection/hpa", "X": "https://x.com/hpa"}, **overrides})


def embed_of(message: dict) -> dict:
    (embed,) = message["embeds"]
    return embed


def buttons_of(message: dict) -> list[tuple[str, str]]:
    (row,) = message["components"]
    assert row["type"] == 1 and all((b["type"], b["style"]) == (2, 5) for b in row["components"])   # кнопки-ссылки
    return [(b["label"], b["url"]) for b in row["components"]]


def test_discord_card_shape():
    message = format_discord(make_alert(card=nft_card()), LINKS, color=0x9B59B6, network="Ethereum")

    assert message["content"] == ("Минт NFT: Hood Pepe Army — 828 из 1 000 · минт 0.0088 ETH · floor 0.077 ETH · "
                                  "Ethereum")
    assert embed_of(message) == {
        "author": {"name": "Минт NFT · Ethereum"},
        "title": "Hood Pepe Army — 828 из 1 000",
        "url": "https://opensea.io/collection/hpa",
        "color": 0x9B59B6,
        "description": "🟩🟩⬜ 83%\n50 кошельков за 5 мин",
        "fields": [{"name": "Минт", "value": "0.0088 ETH", "inline": True},
                   {"name": "Floor", "value": "0.077 ETH", "inline": True}],
    }
    assert buttons_of(message) == [("OpenSea", "https://opensea.io/collection/hpa"), ("X", "https://x.com/hpa"),
                                   ("Контракт", f"https://etherscan.io/address/{CONTRACT}")]


@pytest.mark.parametrize(("kind", "title", "line", "heading"), [
    ("минт NFT, почти разобрали", "HPA — 912 из 1 000", "Минт NFT, почти разобрали: HPA — 912 из 1 000 · Robinhood",
     "Минт NFT, почти разобрали · Robinhood"),
    ("смарт-мани", "HPA — 5 наших кошельков", "Смарт-мани: HPA — 5 наших кошельков · Robinhood", "Смарт-мани · Robinhood"),
    ("газ", "Газ ×4.2 — минт ChatEVM", "Газ ×4.2 — минт ChatEVM · Robinhood", "Robinhood"),      # не «Газ: Газ ×4.2»
])
def test_text_for_the_push_repeats_what_the_card_says(kind, title, line, heading):
    """Уведомление на телефоне показывает только текст сообщения: у голой карточки пуш был пустым.
    После пуша строка из сообщения уходит, поэтому тип и сеть стоят и в карточке."""
    message = format_discord(make_alert(card=nft_card(kind=kind, title=title, numbers={})), LINKS, color=1,
                             network="Robinhood")

    assert message["content"] == line
    assert embed_of(message)["author"] == {"name": heading}


def test_message_without_the_text_is_the_card_alone():
    """Правка пуша не шлёт, а строка над карточкой — повтор её же слов."""
    message = format_discord(make_alert(card=nft_card()), LINKS, color=1, push_text=False)

    assert message["content"] == ""
    assert embed_of(message)["author"] == {"name": "Минт NFT · eth"}


@pytest.mark.parametrize(("numbers", "line"), [
    ({"Минт": "FREE", "Floor": "0.0035 ETH", "Объём": "0.47 ETH за 24 ч\n0.48 всего"}, "HPA · минт FREE · floor 0.0035 ETH · eth"),
    ({"Floor": "0.077 ETH"}, "HPA · floor 0.077 ETH · eth"),
    ({"Минт": "0.0088 ETH, FREE у 1 из 4"}, "HPA · минт 0.0088 ETH, FREE у 1 из 4 · eth"),
    ({"Объём": "1.8 ETH"}, "HPA · eth"),
])
def test_push_has_the_mint_price_and_the_floor(numbers, line):
    """Решать по пушу, не открывая Discord. Неизвестного числа в строке нет, объём —
    только в карточке. Сеть последняя: уведомление обрезается с конца."""
    message = format_discord(make_alert(card=nft_card(title="HPA", numbers=numbers)), LINKS, color=1)

    assert message["content"] == f"Минт NFT: {line}"


def test_collection_name_cannot_ping_or_plant_a_link():
    """Имя коллекции пишет её автор. В тексте сообщения, в отличие от карточки, @everyone пингует, а ссылка живая."""
    evil = "@everyone [claim](https://evil.xyz) http://evil.xyz *x* <@123>"

    message = format_discord(make_alert(card=nft_card(title=evil)), LINKS, color=1)

    assert message["allowed_mentions"] == {"parse": []}
    assert "://" not in message["content"] and "](" not in message["content"].replace("\\]", "")
    assert "\\*x\\*" in message["content"] and "<@123>" not in message["content"]


def test_discord_card_drops_what_the_user_called_noise():
    """Хэши, метрика, «повтор ×N», флаги и детали остаются в алерте — для страницы и Telegram, но не для карточки."""
    alert = make_alert(card=nft_card(), repeat=10, details={"Прогресс": "уже было · засечка №14"})

    rendered = json.dumps(format_discord(alert, LINKS, color=1), ensure_ascii=False)

    for noise in ("/tx/", "unique_tx", "повтор", "засечка", "verified", "contract_activity"):
        assert noise not in rendered, noise
    assert "повтор ×10" in format_telegram(alert, LINKS)


def test_discord_card_says_when_it_was_updated():
    """У нового сообщения есть своё время; у обновлённого оно старое, поэтому время обновления пишется внизу."""
    alert = make_alert(card=nft_card(), created_at=1_797_000_000)

    fresh, updated = (embed_of(format_discord(alert, LINKS, color=1, updated=u)) for u in (False, True))

    assert "timestamp" not in fresh and "footer" not in fresh
    assert updated["footer"] == {"text": "Обновлено"} and updated["timestamp"] == "2026-12-11T14:40:00+00:00"


def test_discord_lines_are_escaped_and_spans_become_markdown():
    lines = [(Span("Минтят: "), Span("mi*ke_ (новый)", "https://explorer/0x1_(a)", bold=True), Span(", "),
              Span("plain_[name]"))]

    embed = embed_of(format_discord(make_alert(card=nft_card(lines=lines, numbers={"Минт": "1 *_* ETH"})), LINKS, color=1))

    assert embed["description"] == ("Минтят: **[mi\\*ke\\_ (новый)](https://explorer/0x1_%28a%29)**, "
                                    "plain\\_\\[name\\]")
    assert embed["fields"][0]["value"] == "1 \\*\\_\\* ETH"


def test_discord_title_links_to_the_contract_when_the_card_has_no_url():
    embed = embed_of(format_discord(make_alert(card=nft_card(url=None)), LINKS, color=1))

    assert embed["url"] == f"https://etherscan.io/address/{CONTRACT}"


def test_discord_network_signal_without_a_culprit_has_no_links():
    message = format_discord(make_alert(contract="network", card=nft_card(url=None, buttons={})), LINKS, color=1)

    assert "url" not in embed_of(message) and "components" not in message


def test_discord_contract_button_follows_the_card():
    """У газа контракт алерта — «network», а кнопка ведёт на виновника; у платежей получатель — просто адрес."""
    other = "0x" + "12" * 20
    card = nft_card(buttons={}, address=other, address_label="Адрес", tx="0x" + "ab" * 32)

    message = format_discord(make_alert(contract="network", card=card), LINKS, color=1)

    assert buttons_of(message) == [("Адрес", f"https://etherscan.io/address/{other}"),
                                   ("Транзакция", "https://etherscan.io/tx/0x" + "ab" * 32)]


def test_discord_buttons_fit_the_limits():
    many = {f"b{i}": f"https://example.com/{i}" for i in range(7)}
    bad = {"js": "javascript:alert(1)", "long": "https://example.com/" + "a" * 500, "L" * 100: "https://example.com/ok"}

    assert len(buttons_of(format_discord(make_alert(card=nft_card(buttons=many)), LINKS, color=1))) == 5
    labels = [label for label, _ in buttons_of(format_discord(make_alert(card=nft_card(buttons=bad)), LINKS, color=1))]
    assert labels == ["L" * 80, "Контракт"]


def test_discord_mute_button_is_last_and_survives_the_limit():
    many = {f"b{i}": f"https://example.com/{i}" for i in range(7)}

    message = format_discord(make_alert(card=nft_card(buttons=many)), LINKS, color=1, mute_link="http://127.0.0.1:8766/#/c")

    found = buttons_of(message)
    assert len(found) == 5 and found[-1] == (MUTE_LABEL, "http://127.0.0.1:8766/#/c")


def test_discord_without_buttons_keeps_the_links_as_text():
    """Канал кнопки не принял — ссылки не теряются, а уходят строкой под карточкой."""
    message = format_discord(make_alert(card=nft_card()), LINKS, color=1, buttons=False)

    assert "components" not in message
    assert embed_of(message)["description"].splitlines()[-1] == (
        "[OpenSea](https://opensea.io/collection/hpa) · [X](https://x.com/hpa) · "
        f"[Контракт](https://etherscan.io/address/{CONTRACT})")


def test_discord_card_respects_limits():
    card = nft_card(title="T" * 400, kind="k" * 400, lines=[(Span("y_" * 700),) for _ in range(30)],
                    numbers={f"n{i}" * 200: "z*" * 900 for i in range(30)})

    message = format_discord(make_alert(card=card), LINKS, color=1, buttons=False, updated=True)
    embed = embed_of(message)

    assert len(embed["title"]) <= 256 and len(message["content"]) <= 300        # длиннее уведомление не покажет
    assert len(embed["description"]) <= 4096 and len(embed["fields"]) <= 25
    assert all(len(f["value"]) <= 1024 and len(f["name"]) <= 256 for f in embed["fields"])
    assert len(embed["author"]["name"]) <= 256
    total = (len(embed["title"]) + len(embed["footer"]["text"]) + len(embed["author"]["name"])
             + len(embed.get("description", "")) + sum(len(f["name"]) + len(f["value"]) for f in embed["fields"]))
    assert total <= 6000
    assert "[OpenSea](https://opensea.io/collection/hpa)" in embed["description"]     # ссылки режутся последними


def test_first_line_counts_towards_the_total_limit():
    """В общие 6000 знаков Discord складывает и её: не посчитать — получить отказ на весь алерт."""
    card = nft_card(title="T", kind="k" * 300, lines=[(Span("y" * 4000),)], numbers={"a": "z" * 1000, "b": "z" * 900})

    embed = embed_of(format_discord(make_alert(card=card), LINKS, color=1))

    assert [f["name"] for f in embed["fields"]] == ["a"]
    assert len(embed["author"]["name"]) + len(embed["title"]) + len(embed["description"]) + 1001 <= 6000


def test_alert_without_a_card_still_gets_a_short_one():
    """Выключенные сигналы и неудачное обогащение своей карточки не имеют: имя, суть и первые детали."""
    alert = make_alert(headline="812 tx", details={f"k{i}": f"v{i}\nещё" for i in range(9)},
                       links={"DexScreener": "https://dexscreener.com/x"})

    message = format_discord(alert, LINKS, color=1, network="Ethereum")

    embed = embed_of(message)
    assert message["content"] == "Активность контракта: WETH — 812 tx · Ethereum"
    assert embed["title"] == "WETH — 812 tx"
    assert embed["description"].splitlines() == [f"k{i}: v{i} ещё" for i in range(6)]
    assert [label for label, _ in buttons_of(message)] == ["DexScreener", "Контракт"]


def test_alert_without_a_card_details_or_name():
    bare = make_alert(details={}, contract_label=None)
    network = make_alert(details={}, contract_label=None, contract="network", signal="gas_spike")

    first, second = (format_discord(a, LINKS, color=1) for a in (bare, network))

    assert (embed_of(first)["title"], embed_of(first)["description"]) == ("0xc02a…6cc2", "unique\\_tx = 812")
    assert (second["content"], embed_of(second)["title"]) == ("Газ: eth · eth", "eth")


def test_every_signal_has_a_human_name():
    assert SIGNALS | {"test_alert"} <= set(SIGNAL_NAMES)


def test_discord_embed_carries_collection_thumbnail():
    """Картинка коллекции — превью в embed: S14 показывает, во что зашли кошельки, а не только адрес."""
    a = Alert(chain="eth", signal="watchlist_cluster", contract="0x" + "ab" * 20, bucket_start=0,
              metric="watchlist_wallets", value=2)
    a.image_url = "https://img/hashcats.svg"

    embed = embed_of(format_discord(a, LINKS, color=0x123456))

    assert embed["thumbnail"] == {"url": "https://img/hashcats.svg"}


def test_discord_embed_has_no_thumbnail_without_image():
    a = Alert(chain="eth", signal="contract_activity", contract="0x" + "ab" * 20, bucket_start=0, metric="m", value=1)

    assert "thumbnail" not in embed_of(format_discord(a, LINKS, color=0x123456))


# --- ссылки на рынок: OpenSea, X, DexScreener ------------------------------------------------------

def test_telegram_renders_links_as_anchors_right_after_contract():
    alert = make_alert(links={"OpenSea": "https://opensea.io/collection/hash-cats", "X": "https://x.com/hashcats_rh"})

    lines = format_telegram(alert, LINKS).splitlines()

    at = next(i for i, line in enumerate(lines) if line.startswith("Контракт:"))
    assert lines[at + 1] == ('Ссылки: <a href="https://opensea.io/collection/hash-cats">OpenSea</a> · '
                             '<a href="https://x.com/hashcats_rh">X</a>')


def test_telegram_escapes_link_url_and_label():
    alert = make_alert(links={"<b>": 'https://dexscreener.com/robinhood/0x1?a=1&b="2"'})

    text = format_telegram(alert, LINKS)

    assert '<a href="https://dexscreener.com/robinhood/0x1?a=1&amp;b=&quot;2&quot;">&lt;b&gt;</a>' in text


def test_links_survive_telegram_truncation():
    """Ссылка на рынок — то, ради чего открывают сообщение: при нехватке места теряются детали, а не она."""
    huge = make_alert(details={f"k{i}": "x" * 900 for i in range(20)},
                      links={"DexScreener": "https://dexscreener.com/robinhood/0x1"})

    text = format_telegram(huge, LINKS, max_len=1000)

    assert len(text) <= 1000
    assert '<a href="https://dexscreener.com/robinhood/0x1">DexScreener</a>' in text


def test_only_web_links_are_rendered():
    alert = make_alert(links={"bad": "javascript:alert(1)", "OpenSea": "https://opensea.io/collection/x"})

    text = format_telegram(alert, LINKS)
    message = format_discord(alert, LINKS, color=1)

    assert "javascript" not in text and "javascript" not in json.dumps(message)
    assert "OpenSea</a>" in text and ("OpenSea", "https://opensea.io/collection/x") in buttons_of(message)


def test_telegram_limit_counts_utf16_units():
    """Telegram считает длину в UTF-16: 🟩 из полоски прогресса весит два. По числу символов текст влезал бы, а Telegram
    отверг бы его — и алерт не дошёл бы."""
    alert = make_alert(details={f"p{i}": "🟩" * 450 for i in range(8)})

    text = format_telegram(alert, LINKS)

    assert len(text.encode("utf-16-le")) // 2 <= 4096
    assert "🟩" in text                                   # лишнее выброшено, но не всё
