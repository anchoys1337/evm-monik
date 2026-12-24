"""Etherscan V2 API: один ключ на все сети (параметр chainid), очередь с лимитом RPS. Кэш — в contracts_meta."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from typing import Any, Awaitable, Callable

import aiohttp

from monitor.alerts.sinks.base import read_json

log = logging.getLogger("monitor.etherscan")

DEFAULT_BASE_URL = "https://api.etherscan.io/v2/api"


class EtherscanClient:
    def __init__(self, session: aiohttp.ClientSession, api_key: str, base_url: str = DEFAULT_BASE_URL, rps: float = 4,
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 timeout_sec: float = 20):
        self._session = session
        self._key = api_key
        self._base_url = base_url
        self._min_interval = 1.0 / rps
        self._clock = clock
        self._sleep = sleep
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self._lock = asyncio.Lock()
        self._last = -math.inf

    async def _get(self, chain_id: int, module: str, action: str, **params: str) -> Any | None:
        """result ответа; None — запрос не удался (не кэшировать). Пустой список — легитимное «ничего нет»."""
        async with self._lock:
            wait = self._min_interval - (self._clock() - self._last)
            if wait > 0:
                await self._sleep(wait)
            self._last = self._clock()
        query = {"chainid": str(chain_id), "module": module, "action": action, **params, "apikey": self._key}
        try:
            async with self._session.get(self._base_url, params=query, timeout=self._timeout) as response:
                status = response.status
                data = await read_json(response)
        except aiohttp.ClientError as exc:
            log.warning("etherscan %s/%s: %s", module, action, type(exc).__name__)
            return None
        except TimeoutError:
            log.warning("etherscan %s/%s: timeout", module, action)
            return None
        if status != 200:
            log.warning("etherscan %s/%s: HTTP %d", module, action, status)
            return None
        result = data.get("result")
        if str(data.get("status")) == "0":
            message = str(data.get("message", ""))
            if isinstance(result, list):
                return result  # «No transactions found» и подобное: пустой результат, не ошибка
            log.warning("etherscan %s/%s: %s: %s", module, action, message, str(result)[:120])
            return None
        return result

    async def is_verified(self, chain_id: int, address: str) -> bool | None:
        result = await self._get(chain_id, "contract", "getsourcecode", address=address)
        if not isinstance(result, list) or not result or not isinstance(result[0], dict):
            return None
        return bool(str(result[0].get("SourceCode") or "").strip())

    async def wallet_profile(self, chain_id: int, address: str, scan_txs: int = 20
                             ) -> tuple[int | None, str | None, int | None] | None:
        """S7: (время первой tx, кто прислал первые деньги, когда) — одним запросом txlist вместо двух."""
        result = await self._get(chain_id, "account", "txlist", address=address, startblock="0", endblock="99999999",
                                 page="1", offset=str(scan_txs), sort="asc")
        if not isinstance(result, list) or not result or not isinstance(result[0], dict):
            return None
        try:
            first_ts: int | None = int(result[0]["timeStamp"])
        except (KeyError, TypeError, ValueError):
            first_ts = None
        me = address.lower()
        for row in result:
            if not isinstance(row, dict):
                continue
            sender = str(row.get("from") or "").lower()
            try:
                value = int(row.get("value") or 0)
                ts = int(row["timeStamp"])
            except (KeyError, TypeError, ValueError):
                continue
            # Список содержит только транзакции этого адреса, поэтому «не он отправитель» = входящая.
            if sender and sender != me and value > 0:
                return first_ts, sender, ts
        return first_ts, None, None

    async def last_out_ts_before(self, chain_id: int, address: str, before_ts: int, scan_txs: int = 20
                                 ) -> int | None:
        """S8: когда кошелёк отправлял транзакцию в последний раз до before_ts. None — исходящих раньше не было."""
        result = await self._get(chain_id, "account", "txlist", address=address, startblock="0", endblock="99999999",
                                 page="1", offset=str(scan_txs), sort="desc")
        if not isinstance(result, list):
            return None
        me = address.lower()
        for row in result:
            if not isinstance(row, dict) or str(row.get("from") or "").lower() != me:
                continue
            try:
                ts = int(row["timeStamp"])
            except (KeyError, TypeError, ValueError):
                continue
            if ts < before_ts:
                return ts
        return None

    async def first_tx_ts(self, chain_id: int, address: str) -> int | None:
        result = await self._get(chain_id, "account", "txlist", address=address, startblock="0", endblock="99999999",
                                 page="1", offset="1", sort="asc")
        if not isinstance(result, list) or not result or not isinstance(result[0], dict):
            return None
        try:
            return int(result[0]["timeStamp"])
        except (KeyError, TypeError, ValueError):
            return None
