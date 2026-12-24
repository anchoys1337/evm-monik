"""Один RPC endpoint: транспорт, состояние здоровья, собственный лимит диапазона eth_getLogs.

Транспорт свой, а не из web3, по одной причине: web3 поднимает исключение по HTTP-статусу и выбрасывает тело
ответа. Провайдеры же кладут в тело самое важное — почему запрос отвергнут. Alchemy на бесплатном тарифе
отвечает на широкий eth_getLogs кодом 400 и текстом «up to a 10 block range», и без тела это выглядело бы
безымянной ошибкой, из-за которой диапазон ужимался бы вслепую.
"""

from __future__ import annotations

import re
from typing import Any, Awaitable, Callable
from urllib.parse import urlsplit

import aiohttp

Transport = Callable[[str, list[Any]], Awaitable[dict[str, Any]]]
Closer = Callable[[], Awaitable[None]]

# Сколько подряд полных чанков eth_getLogs должно пройти, чтобы удвоить ужатый лимит обратно.
GETLOGS_GROW_AFTER = 10

_RANGE_HINT = re.compile(r"(?:up to|limited to|maximum of|max)\s+a?\s*(\d{1,6})\s*[- ]?block", re.IGNORECASE)


def parse_range_hint(message: str) -> int | None:
    """Сколько блоков провайдер разрешает за один eth_getLogs, если он это прямо написал."""
    match = _RANGE_HINT.search(message or "")
    if not match:
        return None
    value = int(match.group(1))
    return value if value > 0 else None


def host_of(url: str) -> str:
    """Метка endpoint'а для логов и счётчиков: только host. Ключи провайдеров живут в пути URL."""
    try:
        return urlsplit(url).hostname or "unknown"
    except ValueError:
        return "unknown"


class Endpoint:
    def __init__(self, url: str, transport: Transport, getlogs_max_blocks: int,
                 closer: Closer | None = None, label: str | None = None):
        self.url = url
        self.transport = transport
        self.getlogs_max_blocks = max(1, int(getlogs_max_blocks))
        self.configured_getlogs_max_blocks = self.getlogs_max_blocks
        self._getlogs_ok_streak = 0
        self._provider_capped = False
        self.label = label or host_of(url)
        self.consecutive_errors = 0
        self.unhealthy_until = 0.0
        self._closer = closer

    def is_healthy(self, now: float) -> bool:
        return now >= self.unhealthy_until

    def mark_ok(self) -> None:
        self.consecutive_errors = 0

    def mark_error(self, now: float, threshold: int, cooldown_sec: float) -> bool:
        """Возвращает True, если endpoint только что стал unhealthy."""
        self.consecutive_errors += 1
        if self.consecutive_errors >= threshold:
            self.unhealthy_until = now + cooldown_sec
            self.consecutive_errors = 0
            return True
        return False

    def shrink_getlogs_range(self, floor: int = 1) -> int:
        """Половина текущего лимита, но не ниже пола. Пол при этом не может поднять лимит: если провайдер уже
        назвал более узкий диапазон, он остаётся в силе."""
        floor = max(1, min(floor, self.getlogs_max_blocks))
        self.getlogs_max_blocks = max(floor, self.getlogs_max_blocks // 2)
        self._getlogs_ok_streak = 0
        return self.getlogs_max_blocks

    def set_getlogs_range(self, blocks: int) -> int:
        """Лимит, названный самим провайдером: подбирать его делением пополам незачем, и расти обратно он не должен."""
        self.getlogs_max_blocks = max(1, min(int(blocks), self.configured_getlogs_max_blocks))
        self._getlogs_ok_streak = 0
        self._provider_capped = True
        return self.getlogs_max_blocks

    def note_getlogs_ok(self, span: int) -> int | None:
        """Успешный чанк на span блоков. Возвращает новый лимит, если ужатый лимит только что вырос."""
        if self._provider_capped or self.getlogs_max_blocks >= self.configured_getlogs_max_blocks:
            return None
        if span < self.getlogs_max_blocks:
            return None
        self._getlogs_ok_streak += 1
        if self._getlogs_ok_streak < GETLOGS_GROW_AFTER:
            return None
        self._getlogs_ok_streak = 0
        self.getlogs_max_blocks = min(self.getlogs_max_blocks * 2, self.configured_getlogs_max_blocks)
        return self.getlogs_max_blocks

    async def close(self) -> None:
        if self._closer is not None:
            await self._closer()

    def __repr__(self) -> str:
        return f"Endpoint({self.label}, getlogs_max_blocks={self.getlogs_max_blocks})"


def http_endpoint(url: str, timeout_sec: float, getlogs_max_blocks: int) -> Endpoint:
    """Endpoint поверх aiohttp: сырой JSON-RPC без ретраев и middleware, с чтением тела при любом статусе."""
    timeout = aiohttp.ClientTimeout(total=timeout_sec)
    state: dict[str, aiohttp.ClientSession] = {}

    def session() -> aiohttp.ClientSession:
        current = state.get("session")
        if current is None or current.closed:
            current = aiohttp.ClientSession(timeout=timeout)
            state["session"] = current
        return current

    async def transport(method: str, params: list[Any]) -> dict[str, Any]:
        payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        async with session().post(url, json=payload) as response:
            try:
                body = await response.json(content_type=None)
            except (aiohttp.ContentTypeError, ValueError):
                body = None
            # Ошибка в теле информативнее статуса: провайдеры пишут туда лимиты диапазона и причины отказа.
            if isinstance(body, dict) and ("result" in body or "error" in body):
                return body
            response.raise_for_status()
            return body if isinstance(body, dict) else {"result": body}

    async def closer() -> None:
        current = state.get("session")
        if current is not None and not current.closed:
            await current.close()

    return Endpoint(url=url, transport=transport, getlogs_max_blocks=getlogs_max_blocks, closer=closer)


# Историческое имя: пул строится через эту функцию.
web3_endpoint = http_endpoint
