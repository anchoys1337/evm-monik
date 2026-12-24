"""Карточки Discord: у каждого сигнала — свой короткий вид.

Было до 35 строк на сообщение: хэши, `unique_minters`, «засечка №14», блок и выборка газа, адрес токена целиком. За 10
дней пришло 335 таких сообщений. В карточке остаётся то, по чему решают, открывать ли коллекцию: что это, сколько
заминчено, цена минта, floor, объём и ссылки-кнопки. Всё убранное лежит в Alert.details и видно на странице монитора.

Функции здесь — только текст: готовые числа на входе, Card на выходе, без запросов и без разметки канала. Неизвестное
не пишется вовсе, никаких «n/a».
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import TYPE_CHECKING, Iterable, Sequence

from monitor.alerts.format import short_hash
from monitor.inscriptions import quantity
from monitor.market import coin, compact, usd
from monitor.mint_progress import duration, progress_bar
from monitor.models import Card, Span
from monitor.text import plural
from monitor.x_search import X_SEARCH, address_search, collection_search

if TYPE_CHECKING:
    from monitor.mint_link import MintLink
    from monitor.mint_progress import MintProgressView
    from monitor.opensea import CollectionInfo
    from monitor.wallet_actions import WalletActions

NBSP = "\u00a0"
NAME_MAX = 80                   # длинное имя коллекции не должно вытеснить цифру из заголовка
SILENCE_SEC = 3600              # минт, молчавший дольше, вернулся: об этом говорит первая строка карточки
ALMOST_OUT_PCT = 90.0
BIG_GAS_RATIO = 5.0
TOP_MULTIPLES = 3
NETWORK = "network"             # предмет карточки газа без контракта-виновника
PLACEHOLDER_NAMES = ("Unidentified contract", "Untitled Collection")     # так OpenSea зовёт коллекции без имени

# Вид активности из разбора газа (monitor/gas_report.py) → слово для заголовка и начало строки о доле.
GAS_KINDS = {
    "минт NFT": ("минт", "Минт занял"),
    "минт токена": ("минт токена", "Минт занял"),
    "свопы": ("свопы", "Свопы заняли"),
    "wrap": ("оборачивание", "Оборачивание заняло"),
    "approve": ("разрешения", "Разрешения заняли"),
    "переводы": ("переводы", "Переводы заняли"),
    "деплои контрактов": ("деплои контрактов", "Деплои контрактов заняли"),
}
CALLS = ("вызовы", "Вызовы заняли")
MINT_GAS = ("минт NFT", "минт токена")
WALLETS = ("кошелёк", "кошелька", "кошельков")


# --- мелочи ----------------------------------------------------------------------------------------

def number(n: int) -> str:
    """1000 → «1 000»; пробел неразрывный, чтобы число не переносилось посередине."""
    return f"{n:,}".replace(",", NBSP)


def tidy(name: str, limit: int = NAME_MAX) -> str:
    """Имя из контракта или OpenSea одной строкой и не длиннее limit."""
    name = " ".join(name.split())
    return name if len(name) <= limit else name[:limit - 1].rstrip() + "…"


def counted(n: int, forms: tuple[str, str, str], *, at_least: bool = False, at_most: bool = False) -> str:
    """«21 кошелёк», «36 кошельков»; at_least — «от 21 кошелька»: посчитана только часть; at_most — «до 21 кошелька»:
    кто-то посчитан дважды."""
    if at_least or at_most:
        return f"{'от' if at_least else 'до'} {number(n)} {forms[1] if plural(n, *forms) == forms[0] else forms[2]}"
    return f"{number(n)} {plural(n, *forms)}"


def real_name(info: CollectionInfo | None) -> str | None:
    """Имя из OpenSea, если оно настоящее."""
    name = info.name if info is not None else None
    return None if name is None or name.startswith(PLACEHOLDER_NAMES) else name


def collection_name(info: CollectionInfo | None, own: str | None, address: str) -> str:
    """Имя коллекции для людей: из OpenSea — его и ищут, потом name() контракта, потом короткий адрес."""
    return real_name(info) or own or short_hash(address)


def percent(supply: int | Decimal, limit: int | Decimal) -> str:
    """Доля минта. К краям не округляется: 9 996 из 10 000 — это ещё не 100%, а 5 — уже не ноль."""
    if supply >= limit:
        return "100%"
    share = 100 * supply / limit
    if 0 < share < 1:
        return "меньше 1%"
    return f"{min(99, round(share))}%"


def gwei(value: float) -> str:
    """Газ двумя значащими цифрами и без экспоненты: 0.35, 0.084, 2.5, 12."""
    if value >= 10:
        return number(round(value))
    return format(Decimal(f"{value:.2g}").normalize(), "f")


def line(*parts: str | Span) -> tuple[Span, ...]:
    return tuple(part if isinstance(part, Span) else Span(part) for part in parts)


def volume_number(info: CollectionInfo) -> str | None:
    """Объём OpenSea. У молодой коллекции сутки и есть всё время — одно число вместо двух одинаковых."""
    day, total, symbol = info.volume_24h, info.volume_total, info.volume_symbol or "ETH"
    if day is None and total is None:
        return None
    if day is None:
        return f"{compact(total)} {symbol}"
    if total is None:
        return f"{compact(day)} {symbol} за 24 ч"
    if compact(day) == compact(total):
        return f"{compact(total)} {symbol}"
    return f"{compact(day)} {symbol} за 24 ч\n{compact(total)} всего"


def market_numbers(price: str | None, info: CollectionInfo | None) -> dict[str, str]:
    """Минт против floor — первое, что сравнивают; объём отвечает, есть ли кому продать."""
    numbers: dict[str, str] = {}
    if price:
        numbers["Минт"] = price
    if info is not None:
        if info.floor_price is not None:
            numbers["Floor"] = f"{coin(info.floor_price)} {info.floor_symbol or 'ETH'}"
        volume = volume_number(info)
        if volume:
            numbers["Объём"] = volume
    return numbers


def market_buttons(info: CollectionInfo | None, mint: MintLink | None = None,
                   search: str | None = None) -> dict[str, str]:
    """Минт — первой кнопкой. Если он на OpenSea, вторая кнопка туда же не нужна: вторичка — соседняя вкладка, и на неё
    ведёт заголовок карточки. search — ссылка на поиск в X: она встаёт на место неизвестного аккаунта."""
    buttons = {mint.label: mint.url} if mint is not None else {}
    if info is not None and info.opensea_url and not (mint is not None and mint.on_opensea):
        buttons["OpenSea"] = info.opensea_url
    if info is not None and info.twitter_url:
        buttons["X"] = info.twitter_url
    elif search:
        buttons[X_SEARCH] = search
    return buttons


# --- минт ------------------------------------------------------------------------------------------

def mint_card(*, name: str, address: str, minters: int, window_sec: int, price: str | None,
              info: CollectionInfo | None, view: MintProgressView | None, almost_pct: float = ALMOST_OUT_PCT,
              mint: MintLink | None = None, at_most: bool = False) -> Card:
    supply = view.supply if view is not None else None
    limit = view.max_supply if view is not None else None
    previous = view.previous if view is not None else None
    title, lines, stage, kind = tidy(name), [], 0, "минт NFT"
    if supply is not None and limit:
        title += f" — {number(supply)} из {number(limit)}"
        lines.append(line(f"{progress_bar(supply, limit)} {percent(supply, limit)}"))
        stage = int(100 * supply / limit >= almost_pct)
    elif supply is not None:
        title += f" — заминчено {number(supply)}"

    if stage:
        kind += ", разобрали" if supply >= limit else ", почти разобрали"
    elif view is not None and previous is None:
        kind = "новый минт NFT"
    elif previous is not None and view.now - previous.last_ts >= SILENCE_SEC:
        kind += f", снова после {duration(view.now - previous.last_ts)} тишины"

    facts = f"{counted(minters, WALLETS, at_most=at_most)} за {duration(window_sec)}"
    if previous is not None and supply is not None and previous.first_supply is not None \
            and supply > previous.first_supply:
        facts += f" · +{number(supply - previous.first_supply)} шт за {duration(view.now - previous.first_ts)}"
    lines.append(line(facts))
    return Card(kind=kind, title=title, url=info.opensea_url if info is not None else None, lines=lines,
                numbers=market_numbers(price, info),
                buttons=market_buttons(info, mint, collection_search(name, address)), stage=stage)


# --- смарт-мани ------------------------------------------------------------------------------------

@dataclass(frozen=True)
class WalletView:
    label: str
    url: str | None
    new: bool                           # в прошлых сообщениях об этом контракте его не называли
    actions: WalletActions | None       # что сделал с коллекцией; None — разобрать не удалось


def _named(wallet: WalletView, note: str, mark: bool) -> list[Span]:
    fresh = mark and wallet.new
    label = tidy(wallet.label, 40) + (" (новый)" if fresh else "")
    return [Span(label, wallet.url, bold=fresh), *([Span(note)] if note else [])]


def _joined(head: str, items: Iterable[list[Span]]) -> tuple[Span, ...]:
    spans = [Span(head)]
    for i, item in enumerate(items):
        spans += [*([Span(", ")] if i else []), *item]
    return tuple(spans)


def cluster_card(*, name: str, address: str, wallets: Sequence[WalletView], total: int, native: str,
                 price: str | None, info: CollectionInfo | None, view: MintProgressView | None,
                 mint: MintLink | None = None) -> Card:
    """total — сколько наших кошельков в коллекции всего; wallets — те из них, кого показываем."""
    # Когда новые все, это первое сообщение: помечать каждого незачем.
    mark = any(not wallet.new for wallet in wallets)
    lines: list[tuple[Span, ...]] = []
    done: set[int] = set()
    for verb, action in (("Минтят", "minted"), ("Купили", "bought"), ("Продали", "sold")):
        items = []
        for i, wallet in enumerate(wallets):
            deal = getattr(wallet.actions, action) if wallet.actions is not None else None
            if deal is None or not deal.count:
                continue
            done.add(i)
            note = f" ×{deal.count}" if deal.count > 1 else ""
            # Цена минта у всех одна и стоит отдельным числом, у сделок — у каждого своя.
            items.append(_named(wallet, note + ("" if action == "minted" else deal.price(native)), mark))
        if items:
            lines.append(_joined(f"{verb}: ", items))
    rest = [_named(wallet, "", mark) for i, wallet in enumerate(wallets) if i not in done]
    if rest:
        lines.append(_joined("Ещё: " if lines else "Кошельки: ", rest))
    if lines and total > len(wallets):
        lines[-1] += (Span(f" и ещё {total - len(wallets)}"),)
    if view is not None and view.supply is not None:
        of_limit = f" из {number(view.max_supply)} ({percent(view.supply, view.max_supply)})" if view.max_supply else ""
        lines.append(line(f"Заминчено {number(view.supply)}{of_limit}"))
    ours = plural(total, "наш кошелёк", "наших кошелька", "наших кошельков")
    return Card(kind="смарт-мани", title=f"{tidy(name)} — {total} {ours}",
                url=info.opensea_url if info is not None else None, lines=lines, numbers=market_numbers(price, info),
                buttons=market_buttons(info, mint, collection_search(name, address)))


# --- газ -------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class GasCulprit:
    """Кто съел газ: контракт из разбора чеков (monitor/gas_report.py) или волна деплоев — тогда адреса нет."""

    address: str | None
    name: str | None
    kind: str                           # вид активности из разбора: «минт NFT», «минт токена», «свопы»
    share: int                          # % газа выборки
    count: int                          # штук у минта NFT, минтов у токена, иначе — транзакций
    wallets: int
    price: str | None = None
    info: CollectionInfo | None = None
    partial: bool = False               # числа — из выборки блоков, а не из всего окна: на деле не меньше
    mint: MintLink | None = None


def _eaten(who: GasCulprit, window_sec: int) -> str:
    _, verb = GAS_KINDS.get(who.kind, CALLS)
    if who.kind == "минт NFT":
        forms = ("шт", "шт", "шт")
    elif who.kind == "минт токена":
        forms = ("минт", "минта", "минтов")
    else:
        forms = ("транзакция", "транзакции", "транзакций")
    count = counted(who.count, forms, at_least=who.partial)
    wallets = counted(who.wallets, WALLETS, at_least=who.partial)
    return f"{verb} {who.share}% газа: {count}, {wallets} за {duration(window_sec)}"


def gas_card(*, ratio: float, fee_gwei: float, usual_gwei: float, culprit: GasCulprit | None, window_sec: int,
             big_ratio: float = BIG_GAS_RATIO) -> Card:
    size = f"{ratio:.1f}".rstrip("0").rstrip(".")
    title = f"Газ ×{size}"
    lines = [line(f"{gwei(fee_gwei)} gwei вместо обычных {gwei(usual_gwei)}")]
    if culprit is None:
        lines.append(line("Причину узнать не удалось"))
        return Card(kind="газ", title=title, lines=lines, subject=NETWORK, stage=int(ratio >= big_ratio))
    title += f" — {GAS_KINDS.get(culprit.kind, CALLS)[0]}" + (f" {tidy(culprit.name)}" if culprit.name else "")
    lines.append(line(_eaten(culprit, window_sec)))
    # О минте пишут в X, свопы и разрешения там не объяснят.
    search = (collection_search(culprit.name, culprit.address)
              if culprit.address and culprit.kind in MINT_GAS else None)
    return Card(kind="газ", title=title, url=culprit.info.opensea_url if culprit.info is not None else None,
                lines=lines, numbers=market_numbers(culprit.price, culprit.info),
                buttons=market_buttons(culprit.info, culprit.mint, search), address=culprit.address,
                subject=culprit.address or NETWORK,
                stage=int(ratio >= big_ratio))


# --- одинаковые платежи ----------------------------------------------------------------------------

def deposits_card(*, amount: str, senders: int, share: float, multiples: Sequence[tuple[int, int]], window_sec: int,
                  address: str, label: str | None) -> Card:
    """Кому платят, видно только по адресу, а его публикуют в самом посте о минте — отсюда поиск в X."""
    recipient = short_hash(address)
    sent = plural(senders, "кошелёк прислал", "кошелька прислали", "кошельков прислали")
    title = f"{number(senders)} {sent} по {amount}"
    many = len(multiples) > 1
    if many:
        title += f" ×1–{max(k for k, _ in multiples)}"
    where = f"{tidy(label, 40)} ({recipient})" if label else f"адрес {recipient}"
    window = "час" if window_sec == 3600 else duration(window_sec)
    lines = [line(f"На {where} за {window}. Это {round(100 * share)}% его притока")]
    if many:
        top = sorted(multiples, key=lambda m: (-m[1], m[0]))[:TOP_MULTIPLES]
        lines.append(line("Чаще всего " + ", ".join(f"×{k} ({number(n)})" for k, n in top)))
    return Card(kind="одинаковые платежи", title=title, lines=lines, address_label="Адрес",
                buttons={X_SEARCH: address_search(address)})


# --- редкие сигналы --------------------------------------------------------------------------------

def liquidations_card(*, count: int, debt_usd: float, assets: Sequence[str], window_sec: int) -> Card:
    title = f"Aave — {number(count)} {plural(count, 'ликвидация', 'ликвидации', 'ликвидаций')}"
    if debt_usd:
        title += f" на {usd(debt_usd)}"
    text = f"За {duration(window_sec)}"
    if assets:
        text += f". В долг брали {', '.join(assets)}"
    return Card(kind="ликвидации", title=title, lines=[line(text)])


def _units(value: str | Decimal) -> str:
    """Количество из calldata: «2000» → «2 000», «0.50» → «0.5». Не число — как написано."""
    size = quantity(value) if isinstance(value, str) else value
    if size is None:
        return tidy(str(value), 40)
    return number(int(size)) if size == size.to_integral_value() else format(size.normalize(), "f")


def _about(size: Decimal) -> str:
    """4 640 000 → «4.64M». Числа на триллионы триллионов бывают, когда amt пишут с 18 знаками, — они целиком."""
    return compact(float(size)) if size < 10**15 else number(int(size))


def inscription_card(*, protocol: str, tick: str, miners: int, txs: int, minutes: int, minted: Decimal | None,
                     minted_min: int, reward: str | None, before: str | None, limit: str | None, price: str,
                     mined: bool, search: str, tx: str | None) -> Card:
    """minted — сколько заявлено минтами за minted_min минут, с первого минта, который видел монитор; «≈» — потому что
    часть индексер не зачтёт (у QNTM — каждый пятый минт). reward и before — награда за минт сейчас и прежняя; limit —
    выпуск из деплоя, если он есть в сети; mined — минт майнится.

    Первая строка — что это такое: по одному «ink-20 INKS — 54 майнера» этого не понять.
    """
    tick = tidy(tick, 40)
    title = (f"{tidy(protocol, 30)} {tick} — {counted(miners, ('майнер', 'майнера', 'майнеров'))} "
             f"за {duration(minutes * 60)}")
    how = "майнинг" if mined else "транзакция с таким текстом"
    if price == "FREE":
        how += ", платится только газ"
    cap = quantity(limit)
    if minted is None:
        facts = f"{counted(txs, ('минт', 'минта', 'минтов'))} за {duration(minutes * 60)}"
    elif cap:
        facts = (f"Заминчено ≈{_about(minted)} из {_about(cap)} {tick} ({percent(minted, cap)}) "
                 f"за {duration(minted_min * 60)}")
    else:
        facts = f"Заминчено ≈{_about(minted)} {tick} за {duration(minted_min * 60)}"
    if reward and before:
        facts += f" · сейчас {_units(reward)} за минт (было {_units(before)})"
    elif reward:
        facts += f" · {_units(reward)} за минт"
    return Card(kind="инскрипции", title=title,
                lines=[line(f"Токен записан текстом в транзакциях, контракта нет. Минт — {how}"), line(facts)],
                numbers={"Минт": price}, buttons={X_SEARCH: search}, tx=tx)


ADMIN_EVENTS = {
    "Upgraded": "обновлён код контракта",
    "OwnershipTransferred": "сменился владелец",
    "Paused": "поставлен на паузу",
    "Unpaused": "снят с паузы",
}


def admin_card(*, protocol: str, event: str, detail: str | None, tx: str | None) -> Card:
    text = f"Новая имплементация {detail}" if event == "Upgraded" and detail else detail
    return Card(kind="админ-событие", title=f"{tidy(protocol)} — {ADMIN_EVENTS.get(event, event)}",
                lines=[line(text)] if text else [], tx=tx)

