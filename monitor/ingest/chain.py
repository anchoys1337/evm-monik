"""Ингестер одной сети.

Тик: голова → target = head - confirmations → диапазон [last+1, target] батчами → события → одна транзакция
с обновлением chain_state. Крах между вставкой и chain_state невозможен, поэтому блоки не теряются и не дублируются.

- logs path: один eth_getLogs на батч (OR-фильтр по topic0). Timestamp блоков интерполируется от головы; при догонке
  далеко от головы (>= ANCHOR_DISTANCE блоков) на батч запрашивается один заголовок-якорь, чтобы дрейф блок-тайма
  не размазывал события по соседним бакетам.
- block path: eth_getBlockByNumber('latest', full) даёт голову, ts, транзакции и parentHash одним запросом.
  Полные блоки буферизуются до подтверждения; блок берётся из буфера, только если цепочка хэшей от него до
  головы непрерывна. Несовпадение parentHash → реорг: откат на confirmations+1 блоков и переобработка.
- persist_state=False (backfill): события пишутся, chain_state не трогается.
- realtime_only: сессия начинается с текущей головы, а отставание сверх max_lag_blocks не догоняется, а
  пропускается. Режим для наблюдения за происходящим сейчас: пропуски видны в логе, история не восстанавливается.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Protocol

from monitor.ingest.normalize import log_to_event, to_int, tx_to_event
from monitor.models import Event
from monitor.rpc.errors import RpcError, RpcUnavailable
from monitor.settings import ChainRuntime
from monitor.store import Store

log = logging.getLogger("monitor.ingest")

OnEvents = Callable[[list[Event]], Awaitable[None]]
ANCHOR_DISTANCE = 50   # батч дальше этого от головы получает собственный заголовок-якорь для timestamp
STALLED_TICKS = 3      # столько тиков подряд без единого обработанного блока — уже не случайность
STALLED_REPEAT_SEC = 300
CHUNKS_PER_BATCH = 5   # сколько запросов getLogs допустимо держать в одной транзакции БД
_REWIND = object()


class RpcLike(Protocol):
    """Необязательный метод getlogs_limit() -> int — лимит eth_getLogs у endpoint'а, который ответит (RpcPool).
    Без него пачка равна catchup_chunk_blocks."""

    async def call(self, method: str, params: list[Any]) -> Any: ...

    async def get_logs(self, from_block: int, to_block: int, topics: list[Any] | None = None,
                       address: list[str] | str | None = None) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class Head:
    number: int
    ts: int


class _Metrics:
    """blocks/min, events/min, отставание — строка в лог раз в минуту с префиксом сети."""

    def __init__(self, slug: str, clock: Callable[[], float], interval_sec: float = 60.0):
        self._slug = slug
        self._clock = clock
        self._interval = interval_sec
        self._since = clock()
        self.blocks = 0
        self.events = 0

    def note(self, blocks: int, events: int, head: Head, last_processed: int) -> None:
        self.blocks += blocks
        self.events += events
        now = self._clock()
        elapsed = now - self._since
        if elapsed < self._interval:
            return
        per_min = 60.0 / elapsed
        log.info("[%s] blocks=%.0f/min events=%.0f/min lag=%d head=%d processed=%d", self._slug,
                 self.blocks * per_min, self.events * per_min, head.number - last_processed, head.number, last_processed)
        self._since = now
        self.blocks = 0
        self.events = 0


class ChainIngester:
    def __init__(self, chain: ChainRuntime, pool: RpcLike, store: Store, topics: list[str], *,
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
                 on_events: OnEvents | None = None, persist_state: bool = True):
        self.chain = chain
        self.slug = chain.slug
        self.cfg = chain.cfg
        self._pool = pool
        self._store = store
        self._topics = list(topics)
        self._block_path = "block" in chain.ingest
        self._logs_path = "logs" in chain.ingest
        self._clock = clock
        self._sleep = sleep
        self._on_events = on_events
        self._persist_state = persist_state
        self._stalled_ticks = 0
        self._stalled_reported_at = -STALLED_REPEAT_SEC
        self._buffer: dict[int, dict[str, Any]] = {}
        self._last_hash: str | None = None
        self._state_loaded = False
        self._rewind_to: int | None = None
        self._reorg_guard: int | None = None
        self._metrics = _Metrics(chain.slug, clock)
        if self._logs_path and not self._topics:
            log.warning("[%s] logs path включён, но ни один детектор не требует topic0: логи не запрашиваются", self.slug)

    async def run(self) -> None:
        log.info("[%s] ingest=%s poll=%gс confirmations=%d topics=%d", self.slug, "+".join(sorted(self.chain.ingest)),
                 self.cfg.poll_interval_sec, self.cfg.confirmations, len(self._topics))
        if self.chain.rpc_ws:
            log.warning("[%s] %s_RPC_WS задан, но websocket в этой версии не используется: работаю polling",
                        self.slug, self.slug.upper())
        while True:
            started = self._clock()
            try:
                await self.tick()
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 — цикл сети не должен умирать из-за одного тика
                log.exception("[%s] необработанная ошибка тика", self.slug)
            elapsed = self._clock() - started
            await self._sleep(max(0.0, self.cfg.poll_interval_sec - elapsed))

    async def tick(self) -> int:
        """Обрабатывает всё до head - confirmations. Возвращает число обработанных блоков."""
        try:
            head = await self._fetch_head()
        except (RpcUnavailable, RpcError) as exc:
            log.warning("[%s] голова недоступна: %s", self.slug, exc)
            return 0

        target = head.number - self.cfg.confirmations
        last = await self._last_processed(target, head)
        if target <= last:
            self._metrics.note(0, 0, head, last)
            return 0

        lag = target - last
        if lag > self.cfg.max_lag_blocks:
            log.warning("[%s] отставание %d блоков (max_lag_blocks=%d), догоняю батчами по %d", self.slug, lag,
                        self.cfg.max_lag_blocks, self.cfg.catchup_chunk_blocks)

        processed = 0
        events_total = 0
        cur = last + 1
        batch = self._batch_size()
        while cur <= target:
            end = min(target, cur + batch - 1)
            try:
                outcome = await self._process_range(cur, end, head)
            except (RpcUnavailable, RpcError) as exc:
                log.warning("[%s] блоки %d–%d не обработаны: %s; продолжу на следующем тике", self.slug, cur, end, exc)
                break
            if outcome is _REWIND:
                cur = self._rewind_to + 1
                continue
            processed += end - cur + 1
            events_total += outcome
            last = end
            cur = end + 1
        self._metrics.note(processed, events_total, head, last)
        self._note_progress(processed, target - last)
        return processed

    def _batch_size(self) -> int:
        """Батч не должен быть намного шире, чем endpoint отдаёт за один запрос.

        Батч пишется в БД одной транзакцией, поэтому отказ на любом из запросов теряет его целиком. При лимите в
        10 блоков и батче в 500 это 50 запросов подряд без единой ошибки — на практике недостижимо, и ingest
        стоит на месте, хотя большая часть данных уже получена.

        Лимит — у endpoint'а, который ответит сейчас, а не минимальный по пулу. Иначе запасной бесплатный Alchemy,
        однажды назвавший «10 блоков», при живом основном узле делил каждый 10-секундный тик robinhood (~90 блоков)
        на две пачки с заголовком-якорем: ~36k запросов в сутки вместо ~17k. На block path каждый блок пачки — свой
        eth_getBlockByNumber в той же транзакции, поэтому там пачка не шире catchup_chunk_blocks.
        """
        configured = self.cfg.catchup_chunk_blocks
        limit = self._getlogs_limit()
        if limit is None or "logs" not in self.chain.ingest:
            return configured
        batch = max(limit, min(configured, limit * CHUNKS_PER_BATCH))
        return min(batch, configured) if self._block_path else batch

    def _getlogs_limit(self) -> int | None:
        """Лимит eth_getLogs у endpoint'а, который ответит на следующий запрос; None — пул его не знает."""
        limit = getattr(self._pool, "getlogs_limit", None)
        return limit() if callable(limit) else None

    def _note_progress(self, processed: int, lag: int) -> None:
        """Несколько пустых тиков подряд при растущем отставании — это уже не помеха, а несовместимый endpoint."""
        if processed or lag <= 0:
            self._stalled_ticks = 0
            return
        self._stalled_ticks += 1
        now = self._clock()
        if self._stalled_ticks < STALLED_TICKS or now - self._stalled_reported_at < STALLED_REPEAT_SEC:
            return
        self._stalled_reported_at = now

        blocks_per_day = 86400 / self.cfg.block_time_sec
        limit = self._getlogs_limit()
        if limit:
            need = blocks_per_day / limit
            hint = (f"текущий лимит eth_getLogs = {limit} блоков, значит идти вровень стоит ~{need:,.0f} запросов "
                    f"в сутки".replace(",", " "))
        else:
            hint = "endpoint отвергает eth_getLogs"
        log.error("[%s] ingest не догоняет: %d тика подряд без обработанных блоков, отставание %d. %s. "
                  "Нужен RPC с бо́льшим диапазоном getLogs или второй endpoint в %s_RPC_HTTP",
                  self.slug, self._stalled_ticks, lag, hint, self.slug.upper())

    async def process_range(self, start: int, end: int, head_number: int, head_ts: int) -> int:
        """Обработка произвольного диапазона (backfill/replay). Возвращает число событий."""
        outcome = await self._process_range(start, end, Head(number=head_number, ts=head_ts))
        return 0 if outcome is _REWIND else int(outcome)

    # --- голова и состояние ---------------------------------------------------------------------

    async def _fetch_head(self) -> Head:
        block = await self._pool.call("eth_getBlockByNumber", ["latest", self._block_path])
        if not block:
            raise RpcUnavailable(f"[{self.slug}] пустой ответ на eth_getBlockByNumber(latest)")
        number = to_int(block["number"])
        ts = to_int(block["timestamp"])
        if self._block_path:
            self._buffer[number] = block
        await self._record_gas(number, ts, block.get("baseFeePerGas"))
        return Head(number=number, ts=ts)

    async def _record_gas(self, number: int, ts: int, base_fee: object) -> None:
        """baseFee головы для S11: заголовок уже прочитан, отдельного запроса сигнал не стоит."""
        if not self._persist_state or base_fee is None:
            return
        try:
            await self._store.block_gas.add(self.slug, block_number=number, block_ts=ts,
                                            base_fee_wei=to_int(base_fee))
        except Exception:  # noqa: BLE001 — история газа не должна ронять ingest
            log.debug("[%s] baseFee блока %d не записан", self.slug, number)

    async def _last_processed(self, target: int, head: Head) -> int:
        state = await self._store.chain_state.get(self.slug)
        if state is None:
            self._state_loaded = True
            self._last_hash = None
            return target - 1  # первый запуск: история не догоняется, начинаем с текущего подтверждённого блока
        first_load = not self._state_loaded
        if first_load:
            self._last_hash = state.last_block_hash
            self._state_loaded = True

        last = state.last_processed_block
        if not self.cfg.realtime_only:
            return last

        skipped = target - last
        if first_load and skipped > 0:
            log.info("[%s] realtime: пропускаю %d блоков, прошедших до запуска (последний обработанный %d)",
                     self.slug, skipped, last)
            self._last_hash = None
            return await self._jump_to(target, head)
        if skipped > self.cfg.max_lag_blocks:
            log.warning("[%s] realtime: пропущено %d блоков (отставание больше max_lag_blocks=%d), продолжаю "
                        "с головы", self.slug, skipped, self.cfg.max_lag_blocks)
            self._last_hash = None
            return await self._jump_to(target, head)
        return last

    async def _jump_to(self, target: int, head: Head) -> int:
        """Считать блоки до target пройденными: их содержимое в realtime-режиме уже не интересует."""
        if self._persist_state:
            buffered = self._buffer.get(target)
            # Время — самого target: по last_processed_ts S13 и S14 считают своё окно, и старое время сдвинуло бы
            # его в прошлое до следующего тика. На logs path буфера нет, время интерполируется от головы.
            ts = (to_int(buffered["timestamp"]) if buffered
                  else head.ts - round((head.number - target) * self.cfg.block_time_sec))
            await self._store.chain_state.set(self.slug, last_processed_block=target, last_processed_ts=ts,
                                              head_block=head.number, head_ts=head.ts, last_block_hash=None)
        return target

    # --- обработка диапазона --------------------------------------------------------------------

    async def _process_range(self, start: int, end: int, head: Head) -> int | object:
        blocks: dict[int, dict[str, Any]] = {}
        if self._block_path:
            for n in range(start, end + 1):
                block = self._take_buffered(n, head.number)
                if block is None:
                    block = await self._pool.call("eth_getBlockByNumber", [hex(n), True])
                    if not block:
                        raise RpcUnavailable(f"[{self.slug}] блок {n} не найден на endpoint'е")
                blocks[n] = block
            prev_hash = self._last_hash
            for n in range(start, end + 1):
                block = blocks[n]
                parent = str(block.get("parentHash", "")).lower()
                if prev_hash and parent != prev_hash and self._reorg_guard != n:
                    return await self._handle_reorg(n, head)
                prev_hash = str(block["hash"]).lower()

        anchor: tuple[int, int] | None = None
        if not blocks and head.number - end >= ANCHOR_DISTANCE:
            header = await self._pool.call("eth_getBlockByNumber", [hex(end), False])
            if header:
                anchor = (end, to_int(header["timestamp"]))

        def ts_of(n: int) -> int:
            if n in blocks:
                return to_int(blocks[n]["timestamp"])
            if anchor is not None:
                return anchor[1] - round((anchor[0] - n) * self.cfg.block_time_sec)
            return head.ts - round((head.number - n) * self.cfg.block_time_sec)

        events: list[Event] = []
        if self._logs_path and self._topics:
            raw_logs = await self._pool.get_logs(start, end, topics=[self._topics])
            for raw in raw_logs:
                event = log_to_event(self.slug, raw, ts_of(to_int(raw["blockNumber"])))
                if event is not None:
                    events.append(event)
        if self._block_path:
            for n, block in blocks.items():
                for raw_tx in block.get("transactions") or []:
                    if not isinstance(raw_tx, dict):
                        continue
                    event = tx_to_event(self.slug, raw_tx, ts_of(n))
                    if event is not None:
                        events.append(event)

        last_hash = str(blocks[end]["hash"]).lower() if blocks else None
        async with self._store.transaction():
            await self._store.events.insert(events)
            if self._persist_state:
                await self._store.chain_state.set(
                    self.slug, last_processed_block=end, last_processed_ts=ts_of(end), head_block=head.number,
                    head_ts=head.ts, last_block_hash=last_hash,
                )
        self._last_hash = last_hash
        self._prune_buffer(end)
        if self._on_events is not None and events:
            await self._on_events(events)
        log.debug("[%s] блоки %d–%d: %d событий", self.slug, start, end, len(events))
        return len(events)

    def _take_buffered(self, n: int, head_number: int) -> dict[str, Any] | None:
        """Блок из буфера годится, только если цепочка parentHash от него до головы непрерывна."""
        if n not in self._buffer:
            return None
        k = n
        while k < head_number:
            current, following = self._buffer.get(k), self._buffer.get(k + 1)
            if current is None or following is None:
                return None
            if str(following.get("parentHash", "")).lower() != str(current["hash"]).lower():
                return None
            k += 1
        return self._buffer[n]

    def _prune_buffer(self, processed_up_to: int) -> None:
        for n in [k for k in self._buffer if k <= processed_up_to]:
            del self._buffer[n]

    async def _handle_reorg(self, n: int, head: Head) -> object:
        rewind_to = max(0, n - 2 - self.cfg.confirmations)
        log.warning("[%s] reorg: parentHash блока %d не совпал с обработанным %d; перечитываю блоки с %d",
                    self.slug, n, n - 1, rewind_to + 1)
        async with self._store.transaction():
            removed = await self._store.events.delete_from_block(self.slug, rewind_to + 1)
            if self._persist_state:
                await self._store.chain_state.set(
                    self.slug, last_processed_block=rewind_to,
                    last_processed_ts=head.ts - round((head.number - rewind_to) * self.cfg.block_time_sec),
                    head_block=head.number, head_ts=head.ts, last_block_hash=None,
                )
        log.info("[%s] reorg: удалено %d событий блоков >= %d", self.slug, removed, rewind_to + 1)
        self._buffer = {head.number: self._buffer[head.number]} if head.number in self._buffer else {}
        self._last_hash = None
        self._rewind_to = rewind_to
        self._reorg_guard = n
        return _REWIND
