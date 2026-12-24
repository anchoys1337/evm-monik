"""Последние записи лога для страницы.

Handler на root-логгере рядом с консольным: те же записи, та же редакция секретов (RedactingFormatter), включая
трейсбек. Номер записи растёт всегда, поэтому страница догружает новое по after=<номер> и не теряет строки, даже
когда буфер переполнен.
"""

from __future__ import annotations

import logging
import threading
from collections import deque
from typing import Any, Iterable

from monitor.logging_setup import RedactingFormatter

HANDLER_NAME = "monitor-web-log"
LEVELS = {"DEBUG": 10, "INFO": 20, "WARNING": 30, "ERROR": 40, "CRITICAL": 50}


class LogBuffer(logging.Handler):
    def __init__(self, capacity: int = 1000, secrets: Iterable[str | None] = ()):
        super().__init__()
        self.name = HANDLER_NAME
        self.setFormatter(RedactingFormatter("%(message)s", secrets=secrets))
        self._items: deque[dict[str, Any]] = deque(maxlen=max(1, capacity))
        self._seq = 0
        # Пишут из любого потока (aiosqlite, web3), читает event loop страницы.
        self._guard = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            text = self.format(record)
        except Exception:  # noqa: BLE001 — буфер страницы не имеет права ронять монитор
            return
        with self._guard:
            self._seq += 1
            self._items.append({"seq": self._seq, "ts": record.created, "level": record.levelname,
                                "logger": record.name, "text": text})

    @property
    def last_seq(self) -> int:
        with self._guard:
            return self._seq

    def since(self, after: int = 0, *, limit: int = 1000, level: str | None = None) -> list[dict[str, Any]]:
        """Записи новее after, не ниже level; при избытке — последние limit."""
        minimum = LEVELS.get((level or "").upper(), 0)
        with self._guard:
            items = [dict(i) for i in self._items if i["seq"] > after and LEVELS.get(i["level"], 0) >= minimum]
        return items[-limit:] if limit > 0 else items
