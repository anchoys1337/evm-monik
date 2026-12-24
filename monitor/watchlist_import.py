"""import-watchlist: список отслеживаемых кошельков из CSV → таблица watchlist (S6).

Формат: address[,label][,source]. Регистр адреса не важен, приводится к нижнему. Повторный импорт обновляет
метку и источник, историю касаний (watchlist_seen) не трогает.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

from monitor.store import Store, WatchlistEntry

_ADDRESS_RE = re.compile(r"^0[xX][0-9a-fA-F]{40}$")   # экспорт из блок-эксплорера бывает и в верхнем регистре


class ImportError_(Exception):
    """Ошибка формата CSV: сообщение указывает строку и причину."""


@dataclass
class ImportReport:
    rows: int


async def import_watchlist(store: Store, chain: str, path: Path) -> ImportReport:
    # utf-8-sig: Excel на Windows пишет «CSV UTF-8» с BOM, и без него первой колонкой была бы «﻿address».
    with Path(path).open(encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        if "address" not in (reader.fieldnames or []):
            raise ImportError_(f"{path}: нет колонки address (ожидаются address[,label][,source])")

        entries: list[WatchlistEntry] = []
        for line_no, row in enumerate(reader, start=2):
            address = (row.get("address") or "").strip()
            if not _ADDRESS_RE.match(address):
                raise ImportError_(f"строка {line_no}: неверный адрес {address!r}")
            label = (row.get("label") or "").strip() or None
            source = (row.get("source") or "").strip() or None
            entries.append(WatchlistEntry(chain=chain, address=address.lower(), label=label, source=source))

    await store.watchlist.add(entries)
    return ImportReport(rows=len(entries))
