"""Инскрипции в calldata: текст «data:<тип>,<данные>» в транзакции (ethscriptions, eqc-20 и подобные).

Минт такого токена — не вызов контракта, а транзакция (обычно самому себе) с JSON в calldata, например
data:,{"p":"eqc-20","op":"mint","tick":"QNTM","amt":"1000"}. Балансы считает внешний индексер: в сети нет ни
контракта, ни логов, поэтому сигналы по контрактам такую волну не видят (EQC-20 QNTM, 2026-12-07).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal
from urllib.parse import unquote

DATA_PREFIX = b"data:"
HEX_PREFIX = "0x" + DATA_PREFIX.hex()       # 0x646174613a; в events.topic0 от него остаётся селектор 0x64617461
# Токен-инскрипция — пара сотен байт. Длиннее — картинки и документы: держать их текст в памяти батча незачем.
MAX_TEXT_BYTES = 4096
NAME_MAX = 24           # протокол и тикер
VALUE_MAX = 32          # amt, max, lim
FIELDS_MAX = 12         # имён полей JSON в сообщении
_NUMBER = re.compile(r"\d+(\.\d+)?", re.ASCII)


def calldata_text(input_hex: str) -> str | None:
    """Текст calldata, если она начинается с «data:», иначе None. Не длиннее MAX_TEXT_BYTES байт."""
    if input_hex[:len(HEX_PREFIX)].lower() != HEX_PREFIX:
        return None
    body = input_hex[2:2 + 2 * MAX_TEXT_BYTES]
    body = body[:len(body) // 2 * 2]
    try:
        raw = bytes.fromhex(body)
    except ValueError:
        return None
    return raw.decode("utf-8", errors="replace")


def _clean(value: str, limit: int) -> str:
    """Только буквы, цифры и «-.$»: тикер пишет кто угодно, а в сообщение не должны пройти разметка, ссылки,
    упоминания и управляющие символы (в том числе разворот строки U+202E)."""
    return "".join(ch for ch in value if ch.isalnum() or ch in "-.$")[:limit]


def _tick(value: str) -> str:
    """Тикер для показа и ключа. Если от него ничего не осталось (эмодзи), — hex его байт: иначе все такие тикеры
    слились бы в одну волну."""
    return _clean(value, NAME_MAX) or "0x" + value.encode("utf-8", errors="replace").hex()[:16]


def _value(value: object) -> str | None:
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        return None
    return _clean(str(value), VALUE_MAX) or None


def quantity(value: str | None) -> Decimal | None:
    """Число из amt, max или lim. None — не число: в calldata можно написать что угодно."""
    return Decimal(value) if value and _NUMBER.fullmatch(value) else None


@dataclass(frozen=True)
class Inscription:
    protocol: str               # «eqc-20»: очищенный, в нижнем регистре
    op: str                     # mint | deploy | transfer …, в нижнем регистре
    tick: str                   # «QNTM»: очищенный, регистр как в calldata
    amt: str | None = None
    max: str | None = None
    lim: str | None = None
    fields: tuple[str, ...] = ()        # имена полей JSON по порядку: anchor и qnonce выдают майнинг (PoW)

    @property
    def key(self) -> str:
        """Ключ волны. Регистр тикера не различается, как и в BRC-20."""
        return f"{self.protocol}:{self.tick.lower()}"

    @property
    def mined(self) -> bool:
        """К минту приложено доказательство работы: qnonce (QNTM), cnonce (INKS). Голый nonce — не признак: его ставят,
        чтобы два одинаковых минта не совпали байт в байт."""
        names = {name.lower() for name in self.fields}
        return any(name.endswith("nonce") for name in names - {"nonce"}) or {"nonce", "anchor"} <= names


def parse_inscription(text: str | None) -> Inscription | None:
    """Токен-инскрипция из текста calldata: JSON с полями p, op и tick. Картинки, произвольный текст и base64 — None:
    тип данных не смотрится, base64 и так не начинается с «{»."""
    if not text or not text.startswith("data:"):
        return None
    payload = text[len("data:"):].partition(",")[2].strip()     # без запятой — пусто, и дальше None
    if not payload.startswith("{"):
        payload = unquote(payload).strip()      # RFC 2397 допускает процентное кодирование
        if not payload.startswith("{"):
            return None
    try:
        obj = json.loads(payload)
    except (ValueError, RecursionError):        # RecursionError — «[[[[…» в чужом calldata
        return None
    if not isinstance(obj, dict):
        return None
    p, op, tick = obj.get("p"), obj.get("op"), obj.get("tick")
    if not (isinstance(p, str) and isinstance(op, str) and isinstance(tick, str)) or not tick.strip():
        return None
    protocol = _clean(p, NAME_MAX).lower()
    action = _clean(op, NAME_MAX).lower()
    if not protocol or not action:
        return None
    fields = tuple(name for name in (_clean(str(k), NAME_MAX) for k in list(obj)[:FIELDS_MAX]) if name)
    return Inscription(protocol=protocol, op=action, tick=_tick(tick), amt=_value(obj.get("amt")),
                       max=_value(obj.get("max")), lim=_value(obj.get("lim")), fields=fields)
