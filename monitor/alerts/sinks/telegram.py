"""Telegram: прямой вызов Bot API sendMessage через aiohttp. Токен никогда не попадает в текст ошибок."""

from __future__ import annotations

from typing import Callable

import aiohttp

from monitor.alerts.format import ExplorerLinks, format_telegram
from monitor.alerts.sinks.base import MuteLinks, Sink, SinkError, SinkRateLimited, read_json
from monitor.models import Alert
from monitor.settings import TelegramConfig

DEFAULT_API_BASE = "https://api.telegram.org"


class TelegramSink(Sink):
    name = "telegram"

    def __init__(self, cfg: TelegramConfig, links_for: Callable[[str], ExplorerLinks],
                 session: aiohttp.ClientSession, tx_links: int = 3, api_base: str = DEFAULT_API_BASE,
                 timeout_sec: float = 20, mute_base: str | None = None):
        self._cfg = cfg
        self._links_for = links_for
        self._session = session
        self._tx_links = tx_links
        self._url = f"{api_base}/bot{cfg.bot_token}/sendMessage"
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self.mute = MuteLinks(self.name, mute_base)

    async def send(self, alert: Alert) -> None:
        await self.mute.send(alert, lambda link: self._post(alert, link))

    async def _post(self, alert: Alert, mute_link: str | None) -> None:
        payload = {
            "chat_id": self._cfg.chat_id,
            "text": format_telegram(alert, self._links_for(alert.chain), tx_links=self._tx_links,
                                    mute_link=mute_link),
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        try:
            async with self._session.post(self._url, json=payload, timeout=self._timeout) as response:
                status = response.status
                data = await read_json(response)
        except aiohttp.ClientError as exc:
            raise SinkError(f"telegram: {type(exc).__name__}", permanent=False) from None
        except TimeoutError:
            raise SinkError("telegram: timeout", permanent=False) from None

        if status == 200 and data.get("ok"):
            return
        description = str(data.get("description", ""))[:200]
        if status == 429:
            retry_after = (data.get("parameters") or {}).get("retry_after", 5)
            raise SinkRateLimited(float(retry_after), f"telegram 429: {description}")
        raise SinkError(f"telegram HTTP {status}: {description}", permanent=400 <= status < 500, status=status)
