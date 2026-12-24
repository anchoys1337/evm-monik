"""Pipeline алертов.

submit(alert): dedup-ключ (chain, contract, signal) + cooldown считаются один раз, до fan-out. Прошедший алерт
обогащается (RPC/Etherscan — только здесь) и кладётся в очередь каждого активного канала. Каналы независимы:
у каждого свой worker с очередью, паузой между отправками, retry с backoff и ожиданием retry_after по 429.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass
from typing import Awaitable, Callable

from monitor.alerts.repeats import RepeatPolicy, span_text
from monitor.alerts.sinks.base import EDITED, Sink, SinkError, SinkRateLimited
from monitor.models import Alert

log = logging.getLogger("monitor.alerts")

Enricher = Callable[[Alert], Awaitable[None]]
SleepFn = Callable[[float], Awaitable[None]]


class SuppressAlert(Exception):
    """Обогащение решило, что алерт не нужен (например, цель — EOA).

    Cooldown отправки не тратится, но ключ уходит в карантин: обогащение стоит запросов (S7 — десятки на алерт),
    а бакет пересчитывается каждый тик, поэтому без карантина один и тот же отказ переспрашивался бы ежеминутно.
    """


@dataclass
class DeliveryResult:
    sink: str
    status: str            # sent | failed
    attempts: int
    error: str | None = None
    edited: bool = False   # новое сообщение не ушло: обновлена прежняя карточка (monitor/alerts/live.py)


@dataclass
class SinkStats:
    """Что канал рассказывает странице: счётчики с запуска и последний результат."""

    sent: int = 0
    failed: int = 0
    last_status: str | None = None
    last_at: float | None = None
    last_error: str | None = None


STOPPED_BEFORE_SEND = "монитор остановлен до отправки"


class SinkWorker:
    def __init__(self, sink: Sink, *, max_attempts: int = 5, min_interval_sec: float = 0.0,
                 clock: Callable[[], float] = time.monotonic, sleep: SleepFn = asyncio.sleep,
                 max_rate_limit_waits: int = 10, backoff_base_sec: float = 1.0, backoff_max_sec: float = 60.0,
                 redact: Callable[[str], str] | None = None, wall_clock: Callable[[], float] = time.time):
        self._sink = sink
        self._max_attempts = max(1, max_attempts)
        self._min_interval = max(0.0, min_interval_sec)
        self._clock = clock
        self._sleep = sleep
        self._max_rate_limit_waits = max_rate_limit_waits
        self._backoff_base = backoff_base_sec
        self._backoff_max = backoff_max_sec
        self._queue: asyncio.Queue[tuple[Alert, asyncio.Future[DeliveryResult]]] = asyncio.Queue()
        self._task: asyncio.Task | None = None
        self._last_sent = -math.inf
        # Ошибки доставки уходят в базу и на страницу: текст исключения aiohttp может нести URL вебхука.
        self._redact = redact or (lambda text: text)
        self._wall_clock = wall_clock
        self._current: tuple[Alert, asyncio.Future[DeliveryResult]] | None = None
        self.stats = SinkStats()

    @property
    def name(self) -> str:
        return self._sink.name

    @property
    def sink(self) -> Sink:
        return self._sink

    @property
    def queue_size(self) -> int:
        return self._queue.qsize() + (self._current is not None)

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name=f"sink-{self.name}")

    async def stop(self, drain_timeout_sec: float = 30.0) -> None:
        if self._task is None:
            return
        try:
            await asyncio.wait_for(self._queue.join(), timeout=drain_timeout_sec)
        except TimeoutError:
            log.warning("sink %s: очередь не опустела за %.0f с, недоставленные алерты потеряны", self.name,
                        drain_timeout_sec)
        self._task.cancel()
        await asyncio.gather(self._task, return_exceptions=True)
        self._task = None
        self._abandon_unsent()
        await self._sink.close()

    def _abandon_unsent(self) -> None:
        """Остановка раньше отправки: тем, кто ждёт статус (test-alert, запись доставки), — честный отказ, а не
        вечное ожидание."""
        unsent = [self._current] if self._current is not None else []
        self._current = None
        while not self._queue.empty():
            unsent.append(self._queue.get_nowait())
            self._queue.task_done()
        for _, future in unsent:
            if not future.done():
                result = DeliveryResult(self.name, "failed", 0, STOPPED_BEFORE_SEND)
                self._note(result)
                future.set_result(result)

    def _note(self, result: DeliveryResult) -> None:
        if result.status == "sent":
            self.stats.sent += 1
        else:
            self.stats.failed += 1
        self.stats.last_status = result.status
        self.stats.last_at = self._wall_clock()
        self.stats.last_error = result.error

    def enqueue(self, alert: Alert) -> asyncio.Future[DeliveryResult]:
        future: asyncio.Future[DeliveryResult] = asyncio.get_running_loop().create_future()
        self._queue.put_nowait((alert, future))
        return future

    async def _run(self) -> None:
        while True:
            alert, future = await self._queue.get()
            self._current = (alert, future)
            try:
                result = await self._deliver(alert)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 — worker не должен умирать из-за одного алерта
                log.exception("sink %s: неожиданная ошибка доставки", self.name)
                result = DeliveryResult(self.name, "failed", 0, f"{type(exc).__name__}: {exc}")
            finally:
                self._queue.task_done()
            self._current = None
            if result.error:
                result.error = self._redact(result.error)
            self._note(result)
            if not future.done():
                future.set_result(result)
            if result.status == "sent":
                log.info("sink %s: алерт %s %s (попыток: %d)", self.name, alert.id[:8],
                         "обновил карточку" if result.edited else "доставлен", result.attempts)
            else:
                log.error("sink %s: алерт %s НЕ доставлен после %d попыток: %s", self.name, alert.id[:8],
                          result.attempts, result.error)

    async def _respect_min_interval(self) -> None:
        wait = self._min_interval - (self._clock() - self._last_sent)
        if wait > 0:
            await self._sleep(wait)

    async def _deliver(self, alert: Alert) -> DeliveryResult:
        attempts = 0
        failures = 0
        rate_waits = 0
        last_error = "нет попыток"
        while True:
            await self._respect_min_interval()
            attempts += 1
            try:
                outcome = await self._sink.send(alert)
            except SinkRateLimited as exc:
                last_error = str(exc)
                rate_waits += 1
                if rate_waits > self._max_rate_limit_waits:
                    return DeliveryResult(self.name, "failed", attempts, f"слишком много 429: {last_error}")
                log.warning("sink %s: 429, жду %.1f с", self.name, exc.retry_after)
                self._last_sent = self._clock()
                await self._sleep(exc.retry_after)
                continue
            except SinkError as exc:
                last_error = str(exc)
                self._last_sent = self._clock()
                if exc.permanent:
                    return DeliveryResult(self.name, "failed", attempts, last_error)
                failures += 1
                if failures >= self._max_attempts:
                    return DeliveryResult(self.name, "failed", attempts, last_error)
                backoff = min(self._backoff_max, self._backoff_base * 2 ** (failures - 1))
                log.warning("sink %s: %s, повтор через %.0f с (попытка %d/%d)", self.name, last_error, backoff,
                            failures, self._max_attempts)
                await self._sleep(backoff)
                continue
            except Exception as exc:  # noqa: BLE001 — ошибка форматирования или баг: повтор не поможет
                log.exception("sink %s: ошибка при отправке", self.name)
                return DeliveryResult(self.name, "failed", attempts, f"{type(exc).__name__}: {exc}")
            self._last_sent = self._clock()
            return DeliveryResult(self.name, "sent", attempts, edited=outcome == EDITED)


class AlertPipeline:
    def __init__(self, workers: list[SinkWorker], cooldown_sec: int, clock: Callable[[], float] = time.time,
                 last_sent: dict[tuple[str, str, str], float] | None = None,
                 on_accepted: Callable[[Alert], Awaitable[None]] | None = None,
                 suppress_cooldown_sec: int | None = None, repeat_cooldown_sec: int | None = None,
                 repeat_count: Callable[[tuple[str, str, str], float], Awaitable[int]] | None = None,
                 repeat_window_sec: int = 86400, cooldown_overrides: dict[str, int] | None = None, *,
                 policy: RepeatPolicy | None = None,
                 on_dropped: Callable[[Alert, str, str], None] | None = None,
                 on_delivered: Callable[[str, dict], Awaitable[None]] | None = None,
                 delivery_wait_sec: float = 10.0):
        self._workers = list(workers)
        self._clock = clock
        self._last_sent: dict[tuple[str, str, str], float] = dict(last_sent or {})
        self._on_accepted = on_accepted
        self._suppress_cooldown = cooldown_sec if suppress_cooldown_sec is None else suppress_cooldown_sec
        self._suppressed: dict[tuple[str, str, str], float] = {}
        # Повтор пропускается раньше обычного cooldown: продолжение массовой активности важнее, чем одна точка
        # в полчаса. Следствие, принятое сознательно: один горячий контракт может дать до 12 сообщений в час.
        self._repeat_cooldown = cooldown_sec if repeat_cooldown_sec is None else repeat_cooldown_sec
        self._repeat_count = repeat_count
        self._repeat_window = repeat_window_sec
        # Сигналы со своим cooldown: у S14 повтор и есть смысл сообщения («уже 2 кошелька»), а от дублей его
        # защищает сам детектор — он молчит, пока число не выросло. Страница задаёт интервал поверх файла
        # (monitor/alerts/repeats.py).
        self._policy = policy or RepeatPolicy(cooldown_sec=cooldown_sec, repeat_cooldown_sec=self._repeat_cooldown,
                                              config_overrides=cooldown_overrides)
        self._on_dropped = on_dropped
        self._on_delivered = on_delivered
        self._delivery_wait = delivery_wait_sec
        self._delivery_tasks: set[asyncio.Task] = set()

    @property
    def sink_names(self) -> list[str]:
        return [w.name for w in self._workers]

    @property
    def workers(self) -> list[SinkWorker]:
        return list(self._workers)

    @property
    def policy(self) -> RepeatPolicy:
        return self._policy

    async def start(self) -> None:
        for worker in self._workers:
            await worker.start()

    async def stop(self) -> None:
        for worker in self._workers:
            await worker.stop()
        # Воркеры стоят, у каждого future есть результат: записи статусов доставки заканчиваются сразу.
        tasks = set(self._delivery_tasks)
        if not tasks:
            return
        _, pending = await asyncio.wait(tasks, timeout=self._delivery_wait)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
            log.warning("остановка: %d статусов доставки не записаны за %.0f с", len(pending), self._delivery_wait)

    async def submit(self, alert: Alert, enrich: Enricher | None = None) -> dict[str, asyncio.Future[DeliveryResult]] | None:
        """None — подавлен cooldown'ом. Иначе — future результата доставки на каждый канал."""
        now = self._clock()
        last = self._last_sent.get(alert.key)
        is_repeat = last is not None and now - last < self._repeat_window
        cooldown = self._policy.cooldown_for(alert.signal, is_repeat)
        if last is not None and now - last < cooldown:
            log.info("[%s] %s %s: подавлен cooldown (%.0f с из %d)", alert.chain, alert.signal, alert.contract,
                     now - last, cooldown)
            self._dropped(alert, "cooldown", f"прошлое {span_text(now - last)} назад, интервал {span_text(cooldown)}")
            return None
        suppressed_at = self._suppressed.get(alert.key)
        if suppressed_at is not None and now - suppressed_at < self._suppress_cooldown:
            log.debug("[%s] %s %s: в карантине после отказа обогащения (%.0f с из %d)", alert.chain, alert.signal,
                      alert.contract, now - suppressed_at, self._suppress_cooldown)
            self._dropped(alert, "quarantine", f"отказ обогащения {span_text(now - suppressed_at)} назад")
            return None
        self._last_sent[alert.key] = now
        if self._repeat_count is not None:
            try:
                alert.repeat = await self._repeat_count(alert.key, now - self._repeat_window) + 1
            except Exception as exc:  # noqa: BLE001 — номер повтора не стоит самого алерта
                log.warning("[%s] %s %s: счёт повторов не удался: %s: %s", alert.chain, alert.signal, alert.contract,
                            type(exc).__name__, exc)

        if enrich is not None:
            try:
                await enrich(alert)
            except SuppressAlert as exc:
                log.info("[%s] %s %s: подавлен при обогащении (%s)", alert.chain, alert.signal, alert.contract, exc)
                self._last_sent.pop(alert.key, None)
                self._suppressed[alert.key] = now
                self._dropped(alert, "suppressed", str(exc) or "обогащение отвергло алерт")
                return None
            except Exception as exc:  # noqa: BLE001 — алерт важнее деталей
                log.warning("[%s] обогащение алерта %s не удалось: %s: %s", alert.chain, alert.signal,
                            type(exc).__name__, exc)
        self._suppressed.pop(alert.key, None)
        if self._on_accepted is not None:
            try:
                await self._on_accepted(alert)
            except Exception:  # noqa: BLE001 — cooldown уже потрачен: без отправки алерт пропал бы совсем
                # Цена — возможный дубль после рестарта или от S14, который ищет прошлые алерты в базе. Дубль
                # лучше пропуска.
                log.exception("[%s] %s %s: алерт не записан в БД, отправляю без записи", alert.chain, alert.signal,
                              alert.contract)

        log.info("[%s] ALERT %s %s: %s=%g mean=%s std=%s z=%s", alert.chain, alert.signal, alert.contract,
                 alert.metric, alert.value, alert.mean, alert.std, alert.z)
        deliveries = {worker.name: worker.enqueue(alert) for worker in self._workers}
        if self._on_delivered is not None and deliveries:
            task = asyncio.create_task(self._record_delivery(alert, deliveries), name=f"delivery-{alert.id[:8]}")
            self._delivery_tasks.add(task)
            task.add_done_callback(self._delivery_tasks.discard)
        return deliveries

    def _dropped(self, alert: Alert, reason: str, detail: str) -> None:
        if self._on_dropped is None:
            return
        try:
            self._on_dropped(alert, reason, detail)
        except Exception:  # noqa: BLE001 — журнал страницы не стоит алерта
            log.exception("[%s] %s %s: журнал отброшенных не принял запись", alert.chain, alert.signal, alert.contract)

    async def _record_delivery(self, alert: Alert, deliveries: dict[str, asyncio.Future[DeliveryResult]]) -> None:
        """Статус по каналам одним UPDATE, когда ответили все: лента страницы показывает, дошёл ли алерт."""
        results = await asyncio.gather(*deliveries.values(), return_exceptions=True)
        at = int(self._clock())
        record: dict[str, dict] = {}
        for name, result in zip(deliveries, results):
            if isinstance(result, DeliveryResult):
                item: dict = {"status": result.status, "attempts": result.attempts, "at": at}
                if result.error:
                    item["error"] = result.error
                if result.edited:
                    item["edited"] = True
            else:
                item = {"status": "failed", "attempts": 0, "error": type(result).__name__, "at": at}
            record[name] = item
        try:
            await self._on_delivered(alert.id, record)
        except Exception as exc:  # noqa: BLE001 — сам алерт уже ушёл
            log.warning("[%s] %s %s: статус доставки не записан: %s: %s", alert.chain, alert.signal, alert.contract,
                        type(exc).__name__, exc)
