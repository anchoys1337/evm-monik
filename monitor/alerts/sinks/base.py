from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from typing import Any, Awaitable, Callable

import aiohttp

from monitor.alerts.format import mute_url
from monitor.models import Alert

log = logging.getLogger("monitor.alerts")

EDITED = "edited"       # ответ Sink.send: новое сообщение не ушло, обновлено прежнее


class SinkError(Exception):
    """Ошибка доставки. permanent=True — повтор бессмысленен (4xx кроме 429)."""

    def __init__(self, message: str, *, permanent: bool = False, status: int | None = None):
        super().__init__(message)
        self.permanent = permanent
        self.status = status


class SinkRateLimited(SinkError):
    """429: подождать retry_after секунд и повторить."""

    def __init__(self, retry_after: float, message: str = "rate limited"):
        super().__init__(message, permanent=False, status=429)
        self.retry_after = max(0.0, float(retry_after))


class Sink(ABC):
    name: str = "sink"
    mute: MuteLinks | None = None      # ссылка «Заглушить», если канал её ставит

    @abstractmethod
    async def send(self, alert: Alert) -> str | None:
        """Доставить один алерт. EDITED — обновлено прежнее сообщение. Бросает SinkRateLimited / SinkError."""

    async def close(self) -> None:
        return None


class MuteLinks:
    """Ссылка «Заглушить» в сообщениях одного канала.

    Неизвестно, примет ли канал ссылку на 127.0.0.1. Сообщение со ссылкой, отвергнутое постоянной ошибкой (4xx,
    кроме 429), уходит ещё раз без неё. Прошло — ссылка для канала выключается до перезапуска: алерт из-за неё не
    теряется и не отправляется дважды. Не прошло и без ссылки — виновата не она, ссылка остаётся.
    """

    def __init__(self, sink: str, base: str | None):
        self._sink = sink
        self.base = base
        self.enabled = base is not None

    async def send(self, alert: Alert, post: Callable[[str | None], Awaitable[str | None]]) -> str | None:
        link = mute_url(self.base, alert) if self.enabled else None
        if link is None:
            return await post(None)
        try:
            return await post(link)
        except SinkRateLimited:
            raise
        except SinkError as exc:
            if not exc.permanent or exc.status == 429:
                raise
            log.warning("sink %s: сообщение со ссылкой «Заглушить» отвергнуто (%s), отправляю без ссылки", self._sink,
                        exc)
            outcome = await post(None)
            self.enabled = False
            log.warning("sink %s: канал не принимает ссылку «Заглушить», до перезапуска она не ставится", self._sink)
            return outcome


async def read_json(response: aiohttp.ClientResponse) -> dict[str, Any]:
    """Тело ответа как dict; пустое или не-JSON тело → {}."""
    try:
        data = await response.json(content_type=None)
    except Exception:  # noqa: BLE001 — любое тело, которое не JSON
        return {}
    return data if isinstance(data, dict) else {}
