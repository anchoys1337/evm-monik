"""Логирование: формат с префиксом сети в сообщениях, LOG_LEVEL из .env, редакция секретов.

Секреты (bot token, webhook URL, RPC URL с ключами) заменяются на *** в готовой строке лога, включая трейсбеки.
web3/aiohttp принудительно не ниже WARNING: web3 в DEBUG печатает полный URI endpoint'а вместе с ключом.
"""

from __future__ import annotations

import logging
import sys
from typing import Callable, Iterable

_HANDLER_NAME = "monitor-stderr"
_NOISY_LOGGERS = ("web3", "aiohttp", "asyncio", "urllib3", "websockets")


def redactor(secrets: Iterable[str | None]) -> Callable[[str], str]:
    """Замена секретов на *** в готовом тексте. Длинные первыми: токен внутри URL не оставит хвостов после замены
    самого URL. Одна функция на лог, ошибки доставки и ответы страницы."""
    ordered = sorted({s for s in secrets if s}, key=len, reverse=True)

    def redact(text: str) -> str:
        for secret in ordered:
            text = text.replace(secret, "***")
        return text

    return redact


class RedactingFormatter(logging.Formatter):
    def __init__(self, fmt: str | None = None, datefmt: str | None = None, secrets: Iterable[str | None] = ()):
        super().__init__(fmt, datefmt)
        self._redact = redactor(secrets)

    def format(self, record: logging.LogRecord) -> str:
        return self._redact(super().format(record))


def setup_logging(level: str, secrets: Iterable[str | None] = ()) -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        if getattr(handler, "name", None) == _HANDLER_NAME:
            root.removeHandler(handler)

    handler = logging.StreamHandler(sys.stderr)
    handler.name = _HANDLER_NAME
    handler.setFormatter(RedactingFormatter(
        "%(asctime)s %(levelname)-7s %(name)s %(message)s", "%Y-%m-%d %H:%M:%S", secrets=secrets,
    ))
    root.addHandler(handler)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    for name in _NOISY_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
