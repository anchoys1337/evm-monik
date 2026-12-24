"""Классификация ошибок RPC.

RATE_LIMIT / TRANSIENT — вина endpoint'а: ротируем и копим счётчик unhealthy.
RANGE_TOO_LARGE / TOO_MANY_RESULTS — вина нашего запроса eth_getLogs: делим диапазон.
FATAL — ошибка в самом запросе (невалидные параметры, нет метода, реверт или сбой EVM в eth_call): ротация не поможет.
"""

from __future__ import annotations

from enum import Enum
from typing import Any

import aiohttp


class RpcErrorKind(str, Enum):
    RATE_LIMIT = "rate_limit"
    RANGE_TOO_LARGE = "range_too_large"
    TOO_MANY_RESULTS = "too_many_results"
    TRANSIENT = "transient"
    FATAL = "fatal"


class RpcError(Exception):
    def __init__(self, kind: RpcErrorKind, method: str, endpoint: str, message: str, code: int | None = None):
        super().__init__(f"{kind.value}: {method} @ {endpoint}: {message}")
        self.kind = kind
        self.method = method
        self.endpoint = endpoint
        self.message = message
        self.code = code


class RpcUnavailable(Exception):
    """Все endpoint'ы пула либо unhealthy, либо отказали в этом вызове."""


# Порядок проверки важен: сообщение Alchemy про размер ответа содержит и «block range».
_TOO_MANY_RESULTS = (
    "more than 10000 results",
    "query returned more than",
    "response size exceeded",
    "too many results",
    "result set too large",
    "log response size",
    "response too large",
    "query timeout exceeded",
    "too many logs",        # dRPC: «query returns too many logs, narrow your filter: 20000»
    "narrow your filter",
    "exceeds max results",  # dRPC, вторая формулировка: «query exceeds max results 20000, retry with the range a-b»
)
_RANGE_TOO_LARGE = (
    "block range",
    "blocks range",
    "range too large",
    "range is too large",
    "maximum block range",
    "exceed maximum block",
    "block span",
    "specify an address",   # publicnode: topic-only getLogs разрешён лишь на узком диапазоне
)
_RATE_LIMIT = (
    "rate limit",
    "rate limited",
    "too many requests",
    "request rate",
    "requests per second",
    "capacity exceeded",
    "quota",
    "compute units",
    "cu exceeded",
)
# Реверт — свойство вызова (name() у контракта без name()), а не endpoint'а: без ротации и без штрафа.
_REVERT = ("execution reverted", "reverted")
# Остановка EVM (out of gas, недопустимый опкод, стек, прыжок) — тоже свойство вызова: CREATE2-деплойер 0x4e59…956c
# принимает calldata name() за init code и падает на любом узле, а с повторами пула это три ошибки подряд — Alchemy
# уходил в unhealthy при мёртвом запасном eth-endpoint'е (2026-12-08…10). Голый префикс reth «EVM error:» не годится:
# им же reth отдаёт сбой своей БД во время исполнения, а это вина endpoint'а.
_EVM_HALT = (
    # geth/erigon: «out of gas», «invalid opcode: INVALID», «stack underflow (0 <=> 2)», «invalid jump destination»;
    # переполнение стека geth пишет как «stack limit reached 1024 (1023)»
    "out of gas", "invalid opcode", "stack underflow", "stack limit reached", "invalid jump",
    # reth: out of gas текстом («out of gas: invalid operand to an opcode: 550000000»), прочие остановки — именем
    # варианта («EVM error: StackUnderflow»)
    "opcodenotfound", "invalidfeopcode", "stackunderflow", "stackoverflow", "invalidjump",
)
_FATAL_CODES = {-32700, -32600, -32601, -32602, 3}
_RATE_LIMIT_CODES = {-32029, -32005}


def classify_rpc_error(error: dict[str, Any]) -> RpcErrorKind:
    """Классификация объекта `error` из JSON-RPC ответа. Текст проверяется раньше кода: коды у провайдеров расходятся."""
    message = str(error.get("message", "")).lower()
    code = error.get("code")
    if any(marker in message for marker in _TOO_MANY_RESULTS):
        return RpcErrorKind.TOO_MANY_RESULTS
    if any(marker in message for marker in _RANGE_TOO_LARGE):
        return RpcErrorKind.RANGE_TOO_LARGE
    if any(marker in message for marker in _REVERT + _EVM_HALT):
        return RpcErrorKind.FATAL
    if any(marker in message for marker in _RATE_LIMIT):
        return RpcErrorKind.RATE_LIMIT
    if code in _RATE_LIMIT_CODES:
        return RpcErrorKind.RATE_LIMIT
    if code in _FATAL_CODES:
        return RpcErrorKind.FATAL
    return RpcErrorKind.TRANSIENT


def classify_exception(exc: BaseException, method: str | None = None) -> RpcErrorKind:
    """Классификация исключения транспорта (aiohttp / asyncio)."""
    if isinstance(exc, aiohttp.ClientResponseError):
        if exc.status == 429:
            return RpcErrorKind.RATE_LIMIT
        if exc.status == 403 and method == "eth_getLogs":
            return RpcErrorKind.RANGE_TOO_LARGE  # publicnode: широкий диапазон без адреса → 403, а не JSON-RPC error
    return RpcErrorKind.TRANSIENT


def describe_exception(exc: BaseException) -> str:
    """Короткое описание без URL: str(ClientResponseError) содержит адрес endpoint'а вместе с ключом."""
    if isinstance(exc, aiohttp.ClientResponseError):
        return f"HTTP {exc.status}"
    text = str(exc)
    return f"{type(exc).__name__}: {text[:160]}" if text else type(exc).__name__
