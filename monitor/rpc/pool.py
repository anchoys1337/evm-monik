"""Пул endpoint'ов одной сети.

- call(): endpoint'ы в порядке приоритета, каждый пробуется один раз за круг; RATE_LIMIT/TRANSIENT → следующий.
  Когда круг пройден, делается ещё retries кругов с паузой: транзиентный отказ у провайдера часто снимается
  повтором, а при единственном endpoint'е других вариантов и нет.
- N ошибок подряд → endpoint unhealthy на M минут; по истечении пробуем снова. Если здоровых не осталось,
  пробуем тот, чей unhealthy истекает раньше: при единственном endpoint'е иначе получился бы простой на M минут.
- get_logs(): диапазон режется по лимиту конкретного endpoint'а; RANGE_TOO_LARGE делит лимит пополам и запоминает,
  TOO_MANY_RESULTS делит пополам только в рамках этого вызова (зависит от плотности логов, не от endpoint'а).
  Таймаут/5xx на диапазоне шире одного блока — узел не успевает отдать столько логов: лимит тоже половинится и
  запоминается (но не ниже пола), а после GETLOGS_GROW_AFTER полных чанков подряд удваивается обратно.
  Если провайдер сам назвал допустимый диапазон («up to a 10 block range»), лимит ставится сразу по подсказке.
- getlogs_limit(): лимит endpoint'а, который ответит на следующий eth_getLogs, — по нему ingest режет пачки.
  FATAL на диапазоне шире одного блока трактуется так же: провайдеры описывают лимит getLogs своими словами и
  часто под кодом -32602, а наш фильтр валиден — если ошибка повторится на одном блоке, она действительно fatal.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Callable

from monitor.config_schema import RpcConfig
from monitor.rpc.endpoint import Endpoint, parse_range_hint
from monitor.rpc.errors import (
    RpcError,
    RpcErrorKind,
    RpcUnavailable,
    classify_exception,
    classify_rpc_error,
    describe_exception,
)
from monitor.rpc.stats import RpcStats

log = logging.getLogger("monitor.rpc")

_ENDPOINT_FAULTS = (RpcErrorKind.RATE_LIMIT, RpcErrorKind.TRANSIENT)


class RpcPool:
    def __init__(self, chain: str, endpoints: list[Endpoint], cfg: RpcConfig, stats: RpcStats,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], Awaitable[None]] = asyncio.sleep):
        if not endpoints:
            raise ValueError(f"[{chain}] пул RPC без endpoint'ов")
        self.chain = chain
        self.endpoints = list(endpoints)
        self._cfg = cfg
        self._stats = stats
        self._clock = clock
        self._sleep = sleep

    # --- публичный API -------------------------------------------------------------------------

    async def call(self, method: str, params: list[Any]) -> Any:
        last: RpcError | None = None
        for attempt in range(self._cfg.retries + 1):
            if attempt:
                await self._sleep(self._cfg.retry_backoff_sec * attempt)
            for endpoint in self._candidates(exclude=set()):
                try:
                    return await self._call_on(endpoint, method, params)
                except RpcError as err:
                    if err.kind not in _ENDPOINT_FAULTS:
                        raise
                    last = err
        raise self._unavailable(method, last)

    async def get_logs(self, from_block: int, to_block: int, topics: list[Any] | None = None,
                       address: list[str] | str | None = None) -> list[dict[str, Any]]:
        logs: list[dict[str, Any]] = []
        cur = from_block
        transient_limit: dict[Endpoint, int] = {}
        failed: set[Endpoint] = set()
        last: RpcError | None = None
        retries_left = self._cfg.retries
        while cur <= to_block:
            candidates = self._candidates(exclude=failed)
            if not candidates and retries_left:
                # Круг пройден, но отказ был транзиентным: ждём и пробуем те же endpoint'ы ещё раз.
                retries_left -= 1
                failed.clear()
                await self._sleep(self._cfg.retry_backoff_sec)
                candidates = self._candidates(exclude=failed)
            if not candidates:
                raise self._unavailable("eth_getLogs", last)
            endpoint = candidates[0]
            limit = min(endpoint.getlogs_max_blocks, transient_limit.get(endpoint, endpoint.getlogs_max_blocks))
            end = min(to_block, cur + limit - 1)
            try:
                chunk = await self._call_on(endpoint, "eth_getLogs", [self._filter(cur, end, topics, address)])
            except RpcError as err:
                if err.kind is RpcErrorKind.RANGE_TOO_LARGE:
                    hint = parse_range_hint(err.message)
                    if hint is not None and hint < end - cur + 1:
                        new_limit = endpoint.set_getlogs_range(hint)
                        log.warning("[%s] %s: провайдер разрешает eth_getLogs только на %d блоков (%s)",
                                    self.chain, endpoint.label, new_limit, err.message[:120])
                        continue
                    if end == cur:
                        log.error("[%s] %s отвергает eth_getLogs даже на одном блоке (%s): этот endpoint не подходит "
                                  "для logs path, замените RPC", self.chain, endpoint.label, err.message)
                        raise
                    new_limit = endpoint.shrink_getlogs_range()
                    log.info("[%s] %s: лимит диапазона eth_getLogs → %d блоков", self.chain, endpoint.label, new_limit)
                    continue
                if err.kind in (RpcErrorKind.TOO_MANY_RESULTS, RpcErrorKind.FATAL):
                    if end == cur:
                        raise
                    if err.kind is RpcErrorKind.FATAL:
                        log.info("[%s] %s: eth_getLogs на %d блоках отвергнут (%s), пробую вдвое меньший диапазон",
                                 self.chain, endpoint.label, end - cur + 1, err.message)
                    transient_limit[endpoint] = max(1, (end - cur + 1) // 2)
                    continue
                if err.kind is RpcErrorKind.TRANSIENT and end > cur and not retries_left:
                    # Сжимаем диапазон только когда повторы уже не помогли: разовый отказ провайдера — не повод
                    # решать, что запрос слишком широкий. Пол не даёт ужать его до одного блока.
                    new_limit = endpoint.shrink_getlogs_range(floor=endpoint.configured_getlogs_max_blocks // 20)
                    log.info("[%s] %s: eth_getLogs на %d блоках не ответил (%s), лимит диапазона → %d блоков",
                             self.chain, endpoint.label, end - cur + 1, err.message, new_limit)
                failed.add(endpoint)
                last = err
                continue
            grown = endpoint.note_getlogs_ok(end - cur + 1)
            if grown is not None:
                log.info("[%s] %s: лимит диапазона eth_getLogs восстановлен до %d блоков", self.chain, endpoint.label, grown)
            logs.extend(chunk or [])
            cur = end + 1
        return logs

    def getlogs_limit(self) -> int:
        """Лимит диапазона eth_getLogs у endpoint'а, который ответит на следующий запрос: первого здорового по
        приоритету (или того, чей unhealthy истекает раньше). Ingest режет по нему пачки: узкий запасной узел,
        пока до него не дошло, не должен множить запросы к основному."""
        return self._candidates(exclude=set())[0].getlogs_max_blocks

    async def close(self) -> None:
        for endpoint in self.endpoints:
            await endpoint.close()

    # --- внутреннее ----------------------------------------------------------------------------

    @staticmethod
    def _filter(from_block: int, to_block: int, topics: list[Any] | None, address: list[str] | str | None) -> dict:
        flt: dict[str, Any] = {"fromBlock": hex(from_block), "toBlock": hex(to_block)}
        if topics is not None:
            flt["topics"] = topics
        if address is not None:
            flt["address"] = address
        return flt

    def _candidates(self, exclude: set[Endpoint]) -> list[Endpoint]:
        now = self._clock()
        available = [ep for ep in self.endpoints if ep not in exclude]
        healthy = [ep for ep in available if ep.is_healthy(now)]
        if healthy or not available:
            return healthy
        # Все unhealthy — простаивать бессмысленно, пробуем тот, у кого таймаут истекает раньше.
        return [min(available, key=lambda ep: ep.unhealthy_until)]

    def _unavailable(self, method: str, last: RpcError | None) -> RpcUnavailable:
        reason = f"последняя ошибка: {last}" if last else "все endpoint'ы в unhealthy"
        return RpcUnavailable(f"[{self.chain}] {method}: нет доступных endpoint'ов ({reason})")

    async def _call_on(self, endpoint: Endpoint, method: str, params: list[Any]) -> Any:
        try:
            response = await endpoint.transport(method, params)
        except Exception as exc:  # noqa: BLE001 — транспорт может бросить что угодно, всё это ошибка endpoint'а
            kind = classify_exception(exc, method)
            self._stats.record(self.chain, endpoint.label, method, ok=False)
            if kind in _ENDPOINT_FAULTS:
                self._note_fault(endpoint, kind, method, describe_exception(exc))
            raise RpcError(kind, method, endpoint.label, describe_exception(exc)) from None

        error = response.get("error") if isinstance(response, dict) else None
        if error:
            if not isinstance(error, dict):
                # JSON-RPC требует объект, но шлюзы на лимитах отвечают и строкой: {"error": "Too many requests"}.
                error = {"message": str(error)}
            kind = classify_rpc_error(error)
            message = str(error.get("message", ""))[:200]
            self._stats.record(self.chain, endpoint.label, method, ok=False)
            if kind in _ENDPOINT_FAULTS:
                self._note_fault(endpoint, kind, method, message)
            raise RpcError(kind, method, endpoint.label, message, error.get("code"))

        endpoint.mark_ok()
        self._stats.record(self.chain, endpoint.label, method, ok=True)
        return response.get("result") if isinstance(response, dict) else None

    def _note_fault(self, endpoint: Endpoint, kind: RpcErrorKind, method: str, detail: str) -> None:
        became_unhealthy = endpoint.mark_error(
            self._clock(), self._cfg.unhealthy_after_errors, self._cfg.unhealthy_minutes * 60
        )
        if became_unhealthy:
            log.warning(
                "[%s] %s помечен unhealthy на %g мин после %d ошибок подряд (%s: %s %s)",
                self.chain, endpoint.label, self._cfg.unhealthy_minutes, self._cfg.unhealthy_after_errors,
                kind.value, method, detail,
            )
        else:
            log.debug("[%s] %s: %s %s (%s), переключаюсь на следующий endpoint", self.chain, endpoint.label,
                      method, detail, kind.value)
