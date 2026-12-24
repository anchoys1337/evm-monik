"""S15 inscriptions: майнинг инскрипций — транзакции с текстом «data:,{json}» в calldata, без контракта и логов.

Живой случай 2026-12-07: EQC-20 QNTM — 28 тыс. транзакций самому себе от 1 871 адреса в пиковый час, ни один
сигнал монитора не сработал: все они считают по контракту, а здесь его нет.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from monitor.alerts.format import ExplorerLinks, format_discord, format_telegram
from monitor.config_schema import DetectorConfig
from monitor.detectors.inscriptions import InscriptionsDetector
from monitor.inscriptions import MAX_TEXT_BYTES, calldata_text, parse_inscription, quantity
from monitor.ingest.normalize import tx_to_event
from monitor.models import Alert, Event
from monitor.store import Store
from monitor.x_search import inscription_search

from tests.test_new_pool import chain_runtime

# Calldata реального минта: tx 0xfe16940a…c4f1, блок 26 579 344 — отправитель и получатель один и тот же адрес.
QNTM = ('data:,{"p":"eqc-20","op":"mint","tick":"QNTM","amt":"1000","anchor":26579251,'
        '"qnonce":"9918fffc991d844b99240b139929b17e"}')
QNTM_HEX = ("0x646174613a2c7b2270223a226571632d3230222c226f70223a226d696e74222c227469636b223a22514e544d222c22616d74223a"
            "2231303030222c22616e63686f72223a32363537393235312c22716e6f6e6365223a223939313866666663393931643834346239"
            "393234306231333939323962313765227d")
NOW = 1_796_650_000
DATA_SELECTOR = "0x64617461"         # «data» — так селектор минта лежит в events.topic0


def miner(i: int) -> str:
    return "0x" + f"{i + 1:040x}"


def mint(i: int, *, ts: int = NOW, text: str | None = QNTM, frm: int | None = None, wei: int = 0) -> Event:
    """Транзакция самому себе с инскрипцией, как её отдаёт block path."""
    sender = miner(frm if frm is not None else i)
    return Event("eth", ts // 12, ts, f"0x{ts:032x}{i:032x}", -1, sender, DATA_SELECTOR, None, None, None, hex(wei),
                 sender, 1, inscription=text)


def mints(n: int, *, start: int = 0, ts: int = NOW, step: int = 0, text: str = QNTM, wei: int = 0) -> list[Event]:
    return [mint(start + k, ts=ts + k * step, text=text, wei=wei) for k in range(n)]


def ticked(tick: str) -> str:
    return QNTM.replace('"QNTM"', f'"{tick}"')


def paying(amount: str) -> str:
    return QNTM.replace('"1000"', f'"{amount}"')


def lines(alert: Alert) -> list[str]:
    return [line.replace("\u00a0", " ") for line in alert.card.text()]


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def detector(store: Store, **params) -> InscriptionsDetector:
    return InscriptionsDetector(DetectorConfig(**{"min_miners": 50, **params}), chain_runtime(), store)


# --- разбор calldata ---------------------------------------------------------------------------------------------

def test_real_qntm_calldata_is_an_eqc20_mint():
    ins = parse_inscription(calldata_text(QNTM_HEX))

    assert (ins.protocol, ins.op, ins.tick, ins.amt) == ("eqc-20", "mint", "QNTM", "1000")
    assert ins.key == "eqc-20:qntm"
    assert ins.fields == ("p", "op", "tick", "amt", "anchor", "qnonce")


def test_ordinary_calls_have_no_inscription_text():
    assert calldata_text("0xa9059cbb" + "00" * 64) is None
    assert calldata_text("0x") is None


def test_broken_hex_after_data_prefix_is_not_text():
    assert calldata_text("0x646174613a2c7bzz") is None


def test_calldata_text_is_capped():
    """Целиком держать в памяти батча нечего: токен-инскрипция — пара сотен байт, картинки по 100 КБ не нужны."""
    text = calldata_text("0x646174613a2c" + "41" * (MAX_TEXT_BYTES * 2))

    assert len(text.encode()) == MAX_TEXT_BYTES


@pytest.mark.parametrize("head", ["data:application/json,", "data:text/plain;rule=esip6,", "data:;rule=esip6,"])
def test_media_type_in_the_data_uri_does_not_matter(head):
    ins = parse_inscription(head + '{"p":"erc-20","op":"mint","tick":"eths","amt":"1000"}')

    assert (ins.protocol, ins.tick) == ("erc-20", "eths")


def test_percent_encoded_json_is_read():
    ins = parse_inscription("data:,%7B%22p%22%3A%22erc-20%22%2C%22op%22%3A%22mint%22%2C%22tick%22%3A%22gwei%22%7D")

    assert (ins.protocol, ins.op, ins.tick, ins.amt) == ("erc-20", "mint", "gwei", None)


@pytest.mark.parametrize("text", [
    None,
    "hello",
    "data:,hello world",
    "data:image/png;base64,iVBORw0KGgo=",
    'data:,["p","op"]',
    'data:,{"p":"erc-20","op":"mint"}',
    'data:,{"p":"erc-20","op":"mint","tick":7}',
    'data:,{"p":"!!!","op":"mint","tick":"eths"}',
    'data:,{"p":"erc-20","op":"mint","tick":"eths"',
    'data:,{"p":"erc-20","op":"mint","tick":"   "}',
])
def test_not_a_token_inscription(text):
    assert parse_inscription(text) is None


def test_deeply_nested_json_is_not_an_inscription():
    """Без защиты json.loads падает RecursionError и роняет весь батч детектора. calldata режется до 4 КБ, где
    Python 3.14 ещё отвечает ValueError, но сама функция принимает любой текст. Не в parametrize: pytest кладёт id
    с параметром в переменную окружения, а Windows не пускает туда строку длиннее 32 767 символов."""
    assert parse_inscription('data:,{"p":' + "[" * 200_000) is None


def test_hostile_tick_is_cleaned_for_messages():
    """Тикер пишет кто угодно: в сообщение он попадает без разметки, ссылок и упоминаний."""
    ins = parse_inscription(ticked("@everyone [x](https://evil)‮"))

    assert ins.tick == "everyonexhttpsevil"
    assert ins.key == "eqc-20:everyonexhttpsevil"


def test_emoji_tick_keeps_a_distinct_key():
    ins = parse_inscription(ticked("🐸"))

    assert ins.tick == "0xf09f90b8"


def test_deploy_limits_are_read():
    ins = parse_inscription('data:,{"p":"eqc-20","op":"deploy","tick":"QNTM","max":"21000000","lim":"1000"}')

    assert (ins.op, ins.max, ins.lim) == ("deploy", "21000000", "1000")


INKS = ('data:,{"p":"ink-20","op":"mint","tick":"INKS","amt":"2000","anchor":64532908,'
        '"cnonce":"83b4103083b4c8de83b64c6783b66758"}')       # первый минт волны: Ink, tx 0xeaaa919c…7be5


@pytest.mark.parametrize(("text", "mined"), [
    (QNTM, True), (INKS, True),
    ('data:,{"p":"pow-20","op":"mint","tick":"x","anchor":1,"nonce":"7"}', True),
    # Голый nonce ethscriptions ставят, чтобы два минта не совпали байт в байт, — это не майнинг.
    ('data:,{"p":"erc-20","op":"mint","tick":"x","amt":"1","nonce":"7"}', False),
    ('data:,{"p":"erc-20","op":"mint","tick":"x","id":"7","amt":"1"}', False),
])
def test_mining_is_seen_by_the_proof_in_calldata(text, mined):
    assert parse_inscription(text).mined is mined


@pytest.mark.parametrize(("value", "number"), [("2000", 2000), ("0.5", Decimal("0.5")), ("1e30", None), ("-5", None),
                                               ("lots", None), ("", None), (None, None), ("٣", None)])
def test_quantity_is_a_plain_number(value, number):
    assert quantity(value) == number


# --- нормализация --------------------------------------------------------------------------------------------------

def raw_tx(input_hex: str) -> dict:
    sender = "0x943f6d539d42883c3155f67afe42f99226238781"
    return {"hash": "0x" + "ab" * 32, "blockNumber": hex(26579344), "from": sender, "to": sender, "value": "0x0",
            "input": input_hex}


def test_block_path_keeps_the_inscription_text():
    ev = tx_to_event("eth", raw_tx(QNTM_HEX), block_ts=NOW)

    assert ev.inscription == QNTM
    assert ev.topic0 == DATA_SELECTOR and ev.address == ev.tx_from


def test_ordinary_transaction_carries_no_inscription():
    assert tx_to_event("eth", raw_tx("0xa9059cbb" + "00" * 64), block_ts=NOW).inscription is None


# --- детектор ------------------------------------------------------------------------------------------------------

async def test_fifty_miners_in_an_hour_alert(store):
    (a,) = await detector(store).on_events(mints(50, ts=NOW - 32 * 60, step=39))

    assert (a.chain, a.signal, a.contract) == ("eth", "inscriptions", "eqc-20:qntm")
    assert (a.metric, a.value) == ("miners", 50)
    assert a.headline == "eqc-20 QNTM · 50 майнеров за 32 мин"
    assert a.contract_label == "eqc-20 · QNTM"
    assert a.details["Майнеры"] == "50 адресов, 50 tx за 32 мин"
    assert a.details["За минт"] == "1000 QNTM"
    assert a.details["Поля calldata"] == "p, op, tick, amt, anchor, qnonce"
    assert a.window_start == NOW - 32 * 60 and a.bucket_seconds == 3600
    assert len(a.tx_hashes) == 3 and a.tx_hashes[0] == mint(49, ts=NOW - 32 * 60 + 49 * 39).tx_hash


async def test_forty_nine_miners_stay_silent(store):
    assert await detector(store).on_events(mints(49)) == []


async def test_one_bot_with_thousands_of_mints_is_not_a_wave(store):
    """Фон до волны: один адрес слал до 2 тыс. таких транзакций в час."""
    events = [mint(k, frm=k % 2) for k in range(2000)]

    assert await detector(store).on_events(events) == []


async def test_miners_older_than_the_window_do_not_count(store):
    det = detector(store)
    await det.on_events(mints(30, ts=NOW))

    assert await det.on_events(mints(30, start=100, ts=NOW + 3601)) == []


async def test_miners_are_counted_across_batches(store):
    det = detector(store)
    await det.on_events(mints(30, ts=NOW))

    (a,) = await det.on_events(mints(20, start=100, ts=NOW + 600))
    assert a.value == 50 and a.details["Майнеры"] == "50 адресов, 50 tx за 10 мин"


async def test_wave_is_reported_again_only_when_miners_double(store):
    det = detector(store)
    assert len(await det.on_events(mints(50))) == 1

    assert await det.on_events(mints(49, start=50, ts=NOW + 60)) == []
    (a,) = await det.on_events(mints(1, start=99, ts=NOW + 120))
    assert a.value == 100
    assert a.details["Майнеры"].endswith("(было 50, вдвое больше)")


async def test_reported_level_survives_restart(store):
    """Окно в памяти после перезапуска пустое, а прошлый уровень берётся из таблицы alerts: та же волна не
    присылается заново с 50 майнеров."""
    await store.alerts.record(Alert(chain="eth", signal="inscriptions", contract="eqc-20:qntm", bucket_start=NOW - 600,
                                    metric="miners", value=80))
    det = detector(store)

    assert await det.on_events(mints(159)) == []
    (a,) = await det.on_events(mints(1, start=159, ts=NOW + 1))
    assert a.value == 160


async def test_level_is_forgotten_after_renotify_period(store):
    det = detector(store, renotify_after_sec=7200)
    assert len(await det.on_events(mints(50))) == 1

    (a,) = await det.on_events(mints(50, start=1000, ts=NOW + 7201))
    assert a.value == 50


async def test_ticks_are_counted_separately(store):
    det = detector(store)

    assert await det.on_events(mints(30) + mints(30, start=30, text=ticked("OTHR"))) == []


async def test_tick_case_does_not_split_a_wave(store):
    (a,) = await detector(store).on_events(mints(25) + mints(25, start=25, text=ticked("qntm")))

    assert a.value == 50 and a.contract == "eqc-20:qntm"


async def test_only_mints_count(store):
    transfer = QNTM.replace('"op":"mint"', '"op":"transfer"')

    assert await detector(store).on_events(mints(60, text=transfer)) == []


async def test_deploy_limits_are_shown_with_the_wave(store):
    det = detector(store)
    deploy = 'data:,{"p":"eqc-20","op":"deploy","tick":"QNTM","max":"21000000","lim":"1000"}'
    await det.on_events([mint(10_000, ts=NOW - 600, text=deploy)])

    (a,) = await det.on_events(mints(50))
    assert a.details["Деплой"] == "max 21000000 · lim 1000"


async def test_events_without_inscriptions_are_ignored(store):
    det = detector(store)
    plain = [mint(k, text=None) for k in range(60)]
    log = Event("eth", 1, NOW, "0x" + "cd" * 32, 0, miner(0), "0xddf252ad" + "00" * 28, None, None, None, "0x", None, 0)

    assert await det.on_events([*plain, log]) == []
    assert det.tracked == 0


async def test_expired_ticks_are_forgotten(store):
    det = detector(store)
    await det.on_events(mints(10))

    await det.on_events([mint(500, ts=NOW + 3601, text=None)])
    assert det.tracked == 0


async def test_hostile_tick_reaches_channels_as_plain_text(store):
    (a,) = await detector(store).on_events(mints(50, text=ticked("@everyone [x](https://evil)")))
    links = ExplorerLinks(tx="https://e/tx/{}", address="https://e/address/{}")

    message = format_discord(a, links, color=0)
    (embed,) = message["embeds"]
    shown = message["content"] + embed["title"] + embed["description"]
    assert "@" not in shown and "](" not in shown and "://evil" not in shown
    assert "@everyone" not in format_telegram(a, links)


# --- карточка: что это, сколько заминчено, где искать ------------------------------

DEPLOY = 'data:,{"p":"eqc-20","op":"deploy","tick":"QNTM","max":"21000000","lim":"1000"}'


async def test_card_says_what_it_is_how_much_is_minted_and_where_to_look(store):
    det = detector(store)
    await det.on_events([mint(10_000, ts=NOW - 600, text=DEPLOY)])

    (a,) = await det.on_events(mints(50, step=12))

    assert a.card.title == "eqc-20 QNTM — 50 майнеров за 10 мин"
    assert lines(a) == ["Токен записан текстом в транзакциях, контракта нет. Минт — майнинг, платится только газ",
                        "Заминчено ≈50K из 21M QNTM (меньше 1%) за 10 мин · 1 000 за минт"]
    assert a.card.numbers == {"Минт": "FREE"} and a.card.tx == a.tx_hashes[0]
    assert a.card.buttons == a.links == {"Искать в X": inscription_search("eqc-20", "QNTM")}
    assert a.details["Выпуск"] == a.card.text()[1]


async def test_reward_that_has_dropped_is_shown_with_the_old_one(store):
    """INKS 2026-12-23: в 14:02 награда упала с 2000 до 1500, а последний минт по 2000 пришёл ещё в 14:05."""
    amounts = ["2000"] * 100 + ["1500"] * 19 + ["2000"]

    (a,) = await detector(store, min_miners=120).on_events(
        [mint(k, ts=NOW + k, text=paying(amount)) for k, amount in enumerate(amounts)])

    assert lines(a)[1] == "Заминчено ≈230K QNTM за 2 мин · сейчас 1 500 за минт (было 2 000)"
    assert a.details["За минт"] == "1500 QNTM (было 2000)"


async def test_old_reward_is_the_last_one_not_the_most_common(store):
    """Награда падает ступенями: после второй смены «было» — это 1 500, а не 2 000, которых за час больше всего."""
    amounts = ["5"] + ["2000"] * 100 + ["1500"] * 45 + ["1000"] * 30

    (a,) = await detector(store, min_miners=len(amounts)).on_events(
        [mint(k, ts=NOW + k, text=paying(amount)) for k, amount in enumerate(amounts)])

    assert a.details["За минт"] == "1000 QNTM (было 1500)"


async def test_a_lone_first_amount_is_not_an_old_reward(store):
    """Проверочный минт автора — не прошлая награда."""
    amounts = ["5"] + ["1000"] * 40

    (a,) = await detector(store, min_miners=len(amounts)).on_events(
        [mint(k, ts=NOW + k, text=paying(amount)) for k, amount in enumerate(amounts)])

    assert a.details["За минт"] == "1000 QNTM"


async def test_a_few_odd_amounts_do_not_change_the_reward(store):
    amounts = (["1000"] * 9 + ["7"]) * 10

    (a,) = await detector(store, min_miners=100).on_events(
        [mint(k, text=paying(amount)) for k, amount in enumerate(amounts)])

    assert a.details["За минт"] == "1000 QNTM"


async def test_total_is_counted_from_the_first_mint_not_from_the_window(store):
    det = detector(store, window_sec=600)
    await det.on_events(mints(30))

    (a,) = await det.on_events(mints(50, start=100, ts=NOW + 700))

    assert a.value == 50
    assert lines(a)[1] == "Заминчено ≈80K QNTM за 12 мин · 1 000 за минт"


async def test_total_ignores_a_rare_absurd_amount(store):
    """Индексер такой минт не зачтёт, а один «999999999999» затёр бы весь счёт."""
    events = mints(150) + [mint(500, text=paying("999999999999"))]

    (a,) = await detector(store, min_miners=151).on_events(events)

    assert lines(a)[1].startswith("Заминчено ≈150K QNTM ")


async def test_mints_without_an_amount_are_counted_in_pieces(store):
    text = 'data:,{"p":"facet","op":"mint","tick":"cats","id":"7"}'

    (a,) = await detector(store).on_events(mints(51, text=text, step=12))

    assert lines(a) == ["Токен записан текстом в транзакциях, контракта нет. Минт — транзакция с таким текстом, "
                        "платится только газ", "51 минт за 10 мин"]
    assert "За минт" not in a.details


async def test_paid_mint_shows_its_price(store):
    (a,) = await detector(store).on_events(mints(50, wei=4 * 10**14))

    assert a.card.numbers == {"Минт": "0.0004 ETH"}
    assert lines(a)[0].endswith("Минт — майнинг")


async def test_the_first_deploy_is_the_real_one(store):
    """Повторный деплой того же тикера индексеры не признают: чужой «выпуск 5» не должен подменить настоящий."""
    det = detector(store)
    await det.on_events([mint(10_000, ts=NOW - 600, text=DEPLOY),
                         mint(10_001, ts=NOW - 500, text=DEPLOY.replace("21000000", "5"))])

    (a,) = await det.on_events(mints(50))

    assert a.details["Деплой"] == "max 21000000 · lim 1000"


async def test_memory_about_old_ticks_is_bounded(store, monkeypatch):
    monkeypatch.setattr("monitor.detectors.inscriptions.TOKENS_MAX", 2)
    det = detector(store)
    await det.on_events([mint(10_000, ts=NOW - 600, text=DEPLOY), mint(1, text=ticked("AAA")),
                         mint(2, text=ticked("BBB"))])

    (a,) = await det.on_events(mints(50))

    assert "Деплой" not in a.details            # о самом давнем забыли, счёт пошёл заново
    assert lines(a)[1] == "Заминчено ≈50K QNTM за 1 мин · 1 000 за минт"


async def test_a_tick_that_is_still_minted_is_not_forgotten(store, monkeypatch):
    monkeypatch.setattr("monitor.detectors.inscriptions.TOKENS_MAX", 2)
    det = detector(store)
    await det.on_events([mint(10_000, ts=NOW - 600, text=DEPLOY), mint(1, text=ticked("AAA")), mint(2),
                         mint(3, text=ticked("BBB"))])

    (a,) = await det.on_events(mints(50, start=100))

    assert a.details["Деплой"] == "max 21000000 · lim 1000"


async def test_junk_amounts_do_not_grow_the_memory(store, monkeypatch):
    monkeypatch.setattr("monitor.detectors.inscriptions.AMOUNTS_MAX", 1)

    (a,) = await detector(store).on_events(mints(40) + mints(10, start=40, text=paying("7777")))

    assert lines(a)[1].startswith("Заминчено ≈40K QNTM ")
