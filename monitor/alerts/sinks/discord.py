"""Discord: карточка на webhook через aiohttp — новое сообщение или правка прежнего.

Пуш на телефоне берёт только текст сообщения, а карточку не показывает. Поэтому новое сообщение уходит со строкой
текста, и через push_text_sec она убирается: пуш её уже показал, а в канале остаётся одна карточка (правка
без embeds и components карточку и кнопки не трогает — проверено живьём).

`wait=true` нужен, чтобы получить id сообщения для будущих правок, `with_components=true` — чтобы вебхук канала принял
кнопки-ссылки. Лимиты: 30 запросов/мин на webhook (пауза между отправками — в worker'е), 429 → retry_after из тела.
Webhook URL не попадает ни в логи, ни в текст ошибок: сообщения содержат только HTTP-статус и ответ Discord.
"""

from __future__ import annotations

import asyncio
from typing import Any, Callable, Mapping

import aiohttp
from yarl import URL

from monitor.alerts.format import ExplorerLinks, format_discord
from monitor.alerts.live import LiveCards
from monitor.alerts.sinks.base import EDITED, MuteLinks, Sink, SinkError, SinkRateLimited, log, read_json
from monitor.models import Alert
from monitor.settings import DiscordConfig

DEFAULT_COLOR = 0x7289DA
EDIT_LIMIT_CODE = 30046         # «Maximum number of edits to messages older than 1 hour reached»
CLEANING_TRIES = 3
CLEANING_GRACE_SEC = 5.0        # сколько остановка ждёт уборку сверх push_text_sec


class DiscordSink(Sink):
    name = "discord"

    def __init__(self, cfg: DiscordConfig, links_for: Callable[[str], ExplorerLinks],
                 session: aiohttp.ClientSession, colors: dict[str, int], *, networks: Mapping[str, str] | None = None,
                 timeout_sec: float = 20, mute_base: str | None = None, live: LiveCards | None = None,
                 push_text_sec: float | None = None):
        """push_text_sec — сколько текст для пуша остаётся в сообщении; None — остаётся навсегда."""
        self._url = URL(cfg.webhook_url)
        self._links_for = links_for
        self._session = session
        self._colors = colors
        self.networks = dict(networks or {})
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self._buttons = True
        self.mute = MuteLinks(self.name, mute_base)
        self.live = live
        self.push_text_sec = push_text_sec
        self._cleaning: set[asyncio.Task] = set()

    async def send(self, alert: Alert) -> str | None:
        return await self.mute.send(alert, lambda link: self._deliver(alert, link))

    async def _deliver(self, alert: Alert, mute_link: str | None) -> str | None:
        card = await self.live.current(self.name, alert) if self.live is not None else None
        if card is not None:
            try:
                await self._send(alert, mute_link, card.message_id)
            except SinkError as exc:
                if not exc.permanent:
                    raise
                if exc.status == 429:
                    await self.live.seen(self.name, alert, card)
                    raise
                # Сообщение удалили или сменили вебхук. Новое сообщение дойдёт, а если нет — ошибка будет его.
                log.warning("sink %s: прежняя карточка не обновилась (%s), отправляю новую", self.name, exc)
            else:
                await self.live.seen(self.name, alert, card)
                return EDITED
        message_id = (await self._send(alert, mute_link)).get("id")
        if message_id:
            self._clean_later(str(message_id))
            if self.live is not None:
                await self.live.posted(self.name, alert, str(message_id))
        return None

    def _clean_later(self, message_id: str) -> None:
        """Отдельной задачей: очередь алертов не ждёт, пока дойдёт пуш."""
        if self.push_text_sec is None:
            return
        task = asyncio.create_task(self._clean(message_id, self.push_text_sec), name=f"discord-clean-{message_id}")
        self._cleaning.add(task)
        task.add_done_callback(self._cleaning.discard)

    async def _clean(self, message_id: str, delay: float) -> None:
        """Убрать текст. Не вышло — над карточкой осталась лишняя строка, алерт уже доставлен."""
        for _ in range(CLEANING_TRIES):
            await asyncio.sleep(delay)
            try:
                await self._call("PATCH", self._message_url(message_id), {}, {"content": ""})
                return
            except SinkError as exc:
                if exc.status == 404:           # сообщение уже удалили из канала
                    return
                error = exc
                if exc.permanent:
                    break
                delay = exc.retry_after if isinstance(exc, SinkRateLimited) else delay
        log.warning("sink %s: текст для пуша остался над карточкой: %s", self.name, error)

    async def close(self) -> None:
        """Остановка сразу после отправки (перезапуск, test-alert): дождаться уборки, следом закроют сессию."""
        if not self._cleaning:
            return
        _, late = await asyncio.wait(set(self._cleaning), timeout=(self.push_text_sec or 0) + CLEANING_GRACE_SEC)
        for task in late:
            task.cancel()
        await asyncio.gather(*late, return_exceptions=True)

    async def _send(self, alert: Alert, mute_link: str | None, message_id: str | None = None) -> dict[str, Any]:
        """Отвергнутые кнопки не стоят алерта: он уходит ещё раз со ссылками текстом, и если дошёл — кнопок нет до
        перезапуска. При ссылке «Заглушить» сначала подозревается она (MuteLinks)."""
        try:
            return await self._request(alert, mute_link, message_id, self._buttons)
        except SinkError as exc:
            if exc.status != 400 or not self._buttons or mute_link is not None:
                raise
            rejected = str(exc)
        data = await self._request(alert, None, message_id, buttons=False)
        self._buttons = False
        log.warning("sink %s: кнопки отвергнуты (%s), до перезапуска ссылки идут текстом", self.name, rejected)
        return data

    async def _request(self, alert: Alert, mute_link: str | None, message_id: str | None, buttons: bool) -> dict[str, Any]:
        message = format_discord(
            alert, self._links_for(alert.chain), color=self._colors.get(alert.signal, DEFAULT_COLOR),
            network=self.networks.get(alert.chain), mute_link=mute_link, buttons=buttons, updated=message_id is not None,
            push_text=message_id is None or self.push_text_sec is None,        # правка пуша не шлёт
        )
        if message_id is None:
            return await self._call("POST", self._url, {"wait": "true", "with_components": "true"}, message)
        return await self._call("PATCH", self._message_url(message_id), {"with_components": "true"}, message)

    def _message_url(self, message_id: str) -> URL:
        """У вебхука ветки в адресе есть ?thread_id=…: без него правка сообщение не найдёт."""
        return self._url.joinpath("messages", message_id).with_query(self._url.query)

    async def _call(self, method: str, url: URL, query: dict[str, str], message: dict[str, Any]) -> dict[str, Any]:
        try:
            async with self._session.request(method, url, params=query, json=message, timeout=self._timeout) as response:
                status = response.status
                data = await read_json(response)
                retry_header = response.headers.get("Retry-After")
        except aiohttp.ClientError as exc:
            raise SinkError(f"discord: {type(exc).__name__}", permanent=False) from None
        except TimeoutError:
            raise SinkError("discord: timeout", permanent=False) from None

        if status in (200, 204):
            return data
        text = str(data.get("message", ""))[:200]
        if data.get("code") == EDIT_LIMIT_CODE:
            # Не обычный 429: ждать здесь — остановить очередь всех алертов. Теряется одно обновление чисел.
            raise SinkError(f"discord: правка карточки старше часа отложена: {text}", permanent=True, status=429)
        if status == 429:
            retry_after = data.get("retry_after")
            if retry_after is None:
                retry_after = retry_header if retry_header is not None else 5
            raise SinkRateLimited(float(retry_after), f"discord 429: {text}")
        raise SinkError(f"discord HTTP {status}: {text}", permanent=400 <= status < 500, status=status)
