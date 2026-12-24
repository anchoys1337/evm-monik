"""Прогресс минта NFT-коллекции: первая засечка или «уже было», сколько заминчено из скольких и прирост.

Засечка — алерт по коллекции (mint_erc721 или смарт-мани S14). Прогресс общий на коллекцию: засечки обоих сигналов
идут в одну таблицу mint_progress и никогда не сбрасываются: «уже было» даже
через неделю тишины, с тем, сколько коллекция молчала.

Сколько заминчено, спрашивается у самого контракта. Стандарта нет, поэтому методы перебираются и тот, что ответил,
запоминается (проверено на сети): у Rowdies RH totalSupply() = 170 и maxSupply() = 7500, у Hashcats totalSupply()
ревертит, а totalMinted() = 7637. OpenSea как запасной источник намеренно не используется: его total_supply у
Hashcats был 4980 при 7637 на контракте, и прирост между засечками из разных источников был бы мусором.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from eth_utils import keccak

from monitor.rpc.errors import RpcError, RpcErrorKind, RpcUnavailable
from monitor.store.mint_progress import MintProgress

log = logging.getLogger("monitor.mint_progress")

SUPPLY_METHODS = ("totalSupply()", "totalMinted()")
# Лимит коллекции: самые частые имена геттера. Перебор стоит до трёх запросов на засечку, обычно один.
MAX_SUPPLY_METHODS = ("maxSupply()", "MAX_SUPPLY()", "collectionSize()")
NO_METHOD = ""            # supply_method: ни один метод не отвечает — больше не спрашиваем
NO_MAX = -1               # max_supply: лимита контракт не отдаёт
SANE_MAX = 10 ** 9        # «без лимита» контракты часто отдают uint256.max
BAR_CELLS = 10
# ▓ и ░ в шрифте Discord сливались в одну серую полосу (живой алерт Antares). Эмодзи одинаково читаются в Telegram и
# Discord; полоса — отдельной строкой под цифрами.
BAR_FILLED = "🟩"
BAR_EMPTY = "⬜"


def _selector(signature: str) -> str:
    return "0x" + keccak(text=signature).hex()[:8]


class SupplyReader:
    def __init__(self, pool: Any):
        self._pool = pool

    async def _uint(self, address: str, signature: str) -> tuple[int | None, bool]:
        """(значение, метода_нет). Реверт и пустой ответ — метода нет; таймаут — неизвестно, кэшировать нельзя."""
        if self._pool is None:
            return None, False
        try:
            raw = await self._pool.call("eth_call", [{"to": address, "data": _selector(signature)}, "latest"])
        except RpcError as exc:
            return None, exc.kind is RpcErrorKind.FATAL
        except RpcUnavailable:
            return None, False
        if not isinstance(raw, str) or len(raw) < 66:
            return None, True
        try:
            return int(raw[2:66], 16), False
        except ValueError:
            return None, True

    async def supply(self, address: str, cached_method: str | None) -> tuple[int | None, str | None]:
        """(заминчено, метод). Метод None — узнать не удалось сейчас, в следующий раз спросим снова."""
        if cached_method == NO_METHOD:
            return None, NO_METHOD
        methods = (cached_method,) if cached_method else SUPPLY_METHODS
        for method in methods:
            value, absent = await self._uint(address, method)
            if value is not None and value >= SANE_MAX:
                value, absent = None, True      # миллиард штук — не NFT (ERC-20 или мусор), да и в SQLite не влезет
            if value is not None:
                return value, method
            if not absent:
                return None, None
        return (None, None) if cached_method else (None, NO_METHOD)

    async def max_supply(self, address: str, cached: int | None, supply: int | None) -> int | None:
        """Лимит коллекции. None — узнать не удалось сейчас.

        Читается на каждой засечке: владельцы меняют его по ходу минта. За двое суток (20–22.12.2026) из 14 коллекций
        одна подняла лимит с 1000 до 2512, другая урезала с 4444 до 1430. Запомненный — запасной, если RPC молчит."""
        if cached == NO_MAX:
            return cached
        for method in MAX_SUPPLY_METHODS:
            value, absent = await self._uint(address, method)
            if value is not None:
                if 0 < value < SANE_MAX and (supply is None or value >= supply):
                    return value
                continue            # ноль, uint256.max или меньше уже заминченного — это не лимит
            if not absent:
                return cached if cached is not None and cached >= (supply or 0) else None
        return NO_MAX


@dataclass(frozen=True)
class MintProgressView:
    previous: MintProgress | None     # состояние до этой засечки; None — первая засечка
    now: int
    supply: int | None
    max_supply: int | None            # только настоящий лимит; «нет» и «не знаем» — None


async def observe_mint(store: Any, pool: Any, chain: str, contract: str, now: int) -> MintProgressView:
    """Засечка: прочитать supply, записать в mint_progress и вернуть вид для текста."""
    previous = await store.mint_progress.get(chain, contract)
    reader = SupplyReader(pool)
    supply, method = await reader.supply(contract, previous.supply_method if previous else None)
    cached_max = previous.max_supply if previous else None
    max_supply = await reader.max_supply(contract, cached_max, supply) if supply is not None else cached_max
    await store.mint_progress.record(chain, contract, ts=now, supply=supply, supply_method=method,
                                     max_supply=max_supply)
    return MintProgressView(previous=previous, now=now, supply=supply,
                            max_supply=max_supply if max_supply is not None and max_supply > 0 else None)


# --- текст -----------------------------------------------------------------------------------------

def _n(value: int) -> str:
    return f"{value:,}".replace(",", " ")


def _num(value: int) -> str:
    return ("−" if value < 0 else "") + _n(abs(value))


def _signed(value: int) -> str:
    return ("+" if value >= 0 else "−") + _n(abs(value))


def _pct(supply: int, max_supply: int) -> str:
    text = f"{100 * supply / max_supply:.1f}".rstrip("0").rstrip(".")
    return f"{text}%"


def progress_bar(supply: int, max_supply: int) -> str:
    filled = min(BAR_CELLS, round(BAR_CELLS * supply / max_supply))
    if supply > 0 and filled == 0:
        filled = 1
    return BAR_FILLED * filled + BAR_EMPTY * (BAR_CELLS - filled)


def duration(seconds: float) -> str:
    seconds = max(0, int(seconds))
    if seconds < 60:
        return "меньше минуты"
    if seconds < 3600:
        return f"{seconds // 60} мин"
    if seconds < 86400:
        hours, minutes = divmod(seconds // 60, 60)
        return f"{hours} ч" + (f" {minutes} мин" if minutes else "")
    days, rest = divmod(seconds, 86400)
    hours = rest // 3600
    return f"{days} дн" + (f" {hours} ч" if hours else "")


def format_progress(view: MintProgressView) -> tuple[str, str]:
    """(заголовок, текст). Заголовок короткий — по нему решают, открывать ли сообщение."""
    supply, max_supply, prev = view.supply, view.max_supply, view.previous
    of_max = f" / {_n(max_supply)} ({_pct(supply, max_supply)})" if supply is not None and max_supply else ""
    bar = progress_bar(supply, max_supply) if of_max else ""
    short = ""
    if supply is not None:
        short = f"{supply}/{max_supply} ({round(100 * supply / max_supply)}%)" if max_supply else f"заминчено {supply}"

    if prev is None:
        headline = "первая засечка" + (f" · {short}" if short else "")
        if supply is None:
            return headline, "первая засечка · сколько заминчено, контракт не отдаёт"
        if not max_supply:
            return headline, f"первая засечка · заминчено {_n(supply)}, лимит контракт не отдаёт"
        return headline, f"первая засечка · заминчено {_n(supply)}{of_max}\n{bar}"

    headline = "уже было" + (f" · {short}" if short else "")
    seen = f"первая {duration(view.now - prev.first_ts)} назад"
    if prev.detections > 1:             # на второй засечке прошлая и есть первая — второй раз то же время
        seen += f", прошлая {duration(view.now - prev.last_ts)} назад"
    lines = [f"уже было · засечка №{prev.detections + 1} · {seen}"]
    if supply is not None:
        moved = prev.first_supply is not None and prev.first_supply != supply
        start = f"{_n(prev.first_supply)} → {_n(supply)}" if moved else f"заминчено {_n(supply)}"
        lines.append(start + of_max)
        if bar:
            lines.append(bar)
        growth = []
        if prev.first_supply is not None:
            elapsed = view.now - prev.first_ts
            delta = supply - prev.first_supply
            rate = f" (~{_num(round(delta / (elapsed / 3600)))}/ч)" if elapsed >= 60 and delta else ""
            growth.append(f"{_signed(delta)} с первой засечки за {duration(elapsed)}{rate}")
        # «С прошлой» только если после первой засечки был ещё замер: иначе это та же цифра, что «с первой».
        if prev.last_supply is not None and prev.last_supply_ts is not None and prev.last_supply_ts > prev.first_ts:
            growth.append(f"{_signed(supply - prev.last_supply)} с прошлой за {duration(view.now - prev.last_supply_ts)}")
        if growth:
            lines.append(" · ".join(growth))
    return headline, "\n".join(lines)


async def apply_mint_progress(alert: Any, ctx: Any, *, first: bool = True) -> MintProgressView | None:
    """Засечка коллекции в алерте: поле «Прогресс» и короткая версия в заголовке. Возвращает вид засечки.

    first — поле первым (минт: прогресс и есть суть); иначе — в конец уже собранных полей (S14: суть — кошельки).
    Засечка пишется только из обогащения, а оно идёт после cooldown: «прошлая» — это сообщение, которое ушло.
    Любой отказ здесь — только минус строка: сам алерт важнее прогресса.
    """
    try:
        view = await observe_mint(ctx.store, ctx.pool, ctx.chain.slug, alert.contract, now=int(ctx.now()))
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] прогресс минта %s не посчитан: %s: %s", ctx.chain.slug, alert.contract,
                    type(exc).__name__, exc)
        return None
    headline, text = format_progress(view)
    alert.details = {"Прогресс": text, **alert.details} if first else {**alert.details, "Прогресс": text}
    if not alert.headline:
        alert.headline = headline
    return view
