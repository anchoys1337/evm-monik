"""Pipeline: dedup + cooldown один раз до fan-out; каналы независимы; retry и retry_after в worker'е."""

from __future__ import annotations

import asyncio
import sqlite3

from monitor.alerts.pipeline import AlertPipeline, SinkWorker, SuppressAlert
from monitor.alerts.sinks.base import Sink, SinkError, SinkRateLimited
from monitor.models import Alert


class RecordingSink(Sink):
    def __init__(self, name: str, outcomes: list[BaseException | None] | None = None):
        self.name = name
        self.sent: list[Alert] = []
        self.outcomes = list(outcomes or [])

    async def send(self, alert: Alert) -> None:
        outcome = self.outcomes.pop(0) if self.outcomes else None
        if outcome is not None:
            raise outcome
        self.sent.append(alert)


class Clock:
    def __init__(self, now: float = 10_000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


class FakeSleep:
    def __init__(self, clock: Clock):
        self.calls: list[float] = []
        self.clock = clock

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)
        self.clock.now += seconds
        await asyncio.sleep(0)


def alert(contract: str = "0x" + "aa" * 20, signal: str = "contract_activity", chain: str = "eth") -> Alert:
    return Alert(chain=chain, signal=signal, contract=contract, bucket_start=0, metric="m", value=1)


async def run_pipeline(sinks: list[Sink], *, cooldown_sec: int = 1800, clock: Clock | None = None,
                       max_attempts: int = 3, min_interval_sec: float = 0.0,
                       suppress_cooldown_sec: int | None = None, repeat_cooldown_sec: int | None = None,
                       repeats: dict | None = None, repeat_window_sec: int = 86400,
                       cooldown_overrides: dict[str, int] | None = None):
    clock = clock or Clock()
    sleep = FakeSleep(clock)
    workers = [SinkWorker(s, max_attempts=max_attempts, min_interval_sec=min_interval_sec, clock=clock, sleep=sleep)
               for s in sinks]

    async def repeat_count(key, since):
        return (repeats or {}).get(key, 0)

    pipeline = AlertPipeline(workers, cooldown_sec=cooldown_sec, clock=clock,
                             suppress_cooldown_sec=suppress_cooldown_sec,
                             repeat_cooldown_sec=repeat_cooldown_sec,
                             repeat_count=repeat_count if repeats is not None else None,
                             repeat_window_sec=repeat_window_sec, cooldown_overrides=cooldown_overrides)
    await pipeline.start()
    return pipeline, sleep


async def test_alert_is_delivered_to_every_sink():
    a, b = RecordingSink("a"), RecordingSink("b")
    pipeline, _ = await run_pipeline([a, b])

    deliveries = await pipeline.submit(alert())
    results = {name: await fut for name, fut in deliveries.items()}
    await pipeline.stop()

    assert [x.status for x in results.values()] == ["sent", "sent"]
    assert len(a.sent) == 1 and len(b.sent) == 1


async def test_same_key_within_cooldown_is_suppressed_before_fanout():
    a = RecordingSink("a")
    pipeline, _ = await run_pipeline([a], cooldown_sec=1800)

    first = await pipeline.submit(alert())
    second = await pipeline.submit(alert())
    await pipeline.stop()

    assert first is not None
    assert second is None
    assert len(a.sent) == 1


async def test_same_key_after_cooldown_is_sent_again():
    clock = Clock()
    a = RecordingSink("a")
    pipeline, _ = await run_pipeline([a], cooldown_sec=1800, clock=clock)

    await pipeline.submit(alert())
    clock.now += 1801
    again = await pipeline.submit(alert())
    await pipeline.stop()

    assert again is not None
    assert len(a.sent) == 2


async def test_dedup_key_is_chain_contract_signal():
    a = RecordingSink("a")
    pipeline, _ = await run_pipeline([a])

    await pipeline.submit(alert(contract="0x" + "11" * 20))
    await pipeline.submit(alert(contract="0x" + "22" * 20))
    await pipeline.submit(alert(contract="0x" + "11" * 20, signal="mint_erc20"))
    await pipeline.submit(alert(contract="0x" + "11" * 20, chain="robinhood"))
    await pipeline.stop()

    assert len(a.sent) == 4


async def test_failing_sink_does_not_block_the_other():
    broken = RecordingSink("broken", outcomes=[SinkError("boom", permanent=True)])
    ok = RecordingSink("ok")
    pipeline, _ = await run_pipeline([broken, ok])

    deliveries = await pipeline.submit(alert())
    results = {name: await fut for name, fut in deliveries.items()}
    await pipeline.stop()

    assert results["broken"].status == "failed"
    assert results["broken"].attempts == 1
    assert "boom" in results["broken"].error
    assert results["ok"].status == "sent"


async def test_rate_limited_sink_waits_retry_after_then_retries():
    s = RecordingSink("tg", outcomes=[SinkRateLimited(retry_after=7.0), None])
    pipeline, sleep = await run_pipeline([s])

    deliveries = await pipeline.submit(alert())
    result = await deliveries["tg"]
    await pipeline.stop()

    assert result.status == "sent"
    assert result.attempts == 2
    assert 7.0 in sleep.calls


async def test_transient_error_retries_with_backoff_up_to_max_attempts():
    s = RecordingSink("d", outcomes=[SinkError("down", permanent=False)] * 5)
    pipeline, sleep = await run_pipeline([s], max_attempts=3)

    deliveries = await pipeline.submit(alert())
    result = await deliveries["d"]
    await pipeline.stop()

    assert result.status == "failed"
    assert result.attempts == 3
    assert len([c for c in sleep.calls if c > 0]) == 2  # пауза между попытками, не после последней
    assert sleep.calls[1] > sleep.calls[0]  # backoff растёт


async def test_permanent_error_is_not_retried():
    s = RecordingSink("d", outcomes=[SinkError("bad request", permanent=True), None])
    pipeline, _ = await run_pipeline([s], max_attempts=3)

    deliveries = await pipeline.submit(alert())
    result = await deliveries["d"]
    await pipeline.stop()

    assert result.status == "failed"
    assert result.attempts == 1
    assert s.sent == []


async def test_min_interval_between_sends_is_enforced_per_sink():
    clock = Clock()
    s = RecordingSink("tg")
    pipeline, sleep = await run_pipeline([s], min_interval_sec=1.0, clock=clock)

    d1 = await pipeline.submit(alert(contract="0x" + "11" * 20))
    d2 = await pipeline.submit(alert(contract="0x" + "22" * 20))
    await d1["tg"]
    await d2["tg"]
    await pipeline.stop()

    assert len(s.sent) == 2
    assert any(abs(c - 1.0) < 1e-6 for c in sleep.calls)


async def test_enrich_runs_once_for_accepted_alert_and_not_for_suppressed():
    calls: list[str] = []

    async def enrich(a: Alert) -> None:
        calls.append(a.id)
        a.flags["verified"] = "yes"

    s = RecordingSink("a")
    pipeline, _ = await run_pipeline([s])

    d = await pipeline.submit(alert(), enrich=enrich)
    await d["a"]
    await pipeline.submit(alert(), enrich=enrich)
    await pipeline.stop()

    assert len(calls) == 1
    assert s.sent[0].flags["verified"] == "yes"


async def test_enrich_failure_does_not_block_delivery():
    async def enrich(a: Alert) -> None:
        raise RuntimeError("etherscan down")

    s = RecordingSink("a")
    pipeline, _ = await run_pipeline([s])

    d = await pipeline.submit(alert(), enrich=enrich)
    result = await d["a"]
    await pipeline.stop()

    assert result.status == "sent"


async def test_stop_drains_queue_before_returning():
    s = RecordingSink("a")
    pipeline, _ = await run_pipeline([s])

    for i in range(5):
        await pipeline.submit(alert(contract=f"0x{i:040x}"))
    await pipeline.stop()

    assert len(s.sent) == 5


async def test_enrich_can_suppress_alert_and_does_not_burn_cooldown():
    from monitor.alerts.pipeline import SuppressAlert

    async def suppress(a: Alert) -> None:
        raise SuppressAlert("цель — EOA")

    async def keep(a: Alert) -> None:
        return None

    s = RecordingSink("a")
    clock = Clock()
    pipeline, _ = await run_pipeline([s], clock=clock, suppress_cooldown_sec=60)

    first = await pipeline.submit(alert(), enrich=suppress)
    clock.now += 61                       # карантин после отказа истёк, cooldown отправки (1800 с) — нет
    second = await pipeline.submit(alert(), enrich=keep)
    await second["a"]
    await pipeline.stop()

    assert first is None
    assert second is not None
    assert len(s.sent) == 1


# --- карантин подавленных ключей -------------------------------------------------------------------

async def test_suppressed_key_is_not_re_enriched_until_quarantine_expires():
    """Обогащение S7 стоит десятки RPC-запросов, поэтому подавленный ключ нельзя перепроверять каждый тик."""
    clock = Clock(1000.0)
    pipeline = AlertPipeline([], cooldown_sec=1800, clock=clock, suppress_cooldown_sec=600)
    calls = []

    async def enrich(alert):
        calls.append(alert.key)
        raise SuppressAlert("не подходит")

    assert await pipeline.submit(alert(), enrich=enrich) is None
    assert await pipeline.submit(alert(), enrich=enrich) is None
    assert len(calls) == 1

    clock.now += 601
    assert await pipeline.submit(alert(), enrich=enrich) is None
    assert len(calls) == 2


async def test_quarantine_is_per_key():
    clock = Clock(1000.0)
    pipeline = AlertPipeline([], cooldown_sec=1800, clock=clock, suppress_cooldown_sec=600)
    calls = []

    async def enrich(a):
        calls.append(a.contract)
        raise SuppressAlert("нет")

    await pipeline.submit(alert(contract="0x" + "11" * 20), enrich=enrich)
    await pipeline.submit(alert(contract="0x" + "22" * 20), enrich=enrich)

    assert len(calls) == 2


async def test_suppression_does_not_spend_send_cooldown():
    clock = Clock(1000.0)
    pipeline = AlertPipeline([], cooldown_sec=1800, clock=clock, suppress_cooldown_sec=60)
    suppress = True

    async def enrich(a):
        if suppress:
            raise SuppressAlert("нет")

    assert await pipeline.submit(alert(), enrich=enrich) is None
    clock.now += 61
    suppress = False

    # Карантин истёк, cooldown отправки не тратился подавленным алертом — алерт уходит.
    assert await pipeline.submit(alert(), enrich=enrich) is not None


# --- повторы -------------------------------------------------------------------------------------

async def test_first_alert_is_not_marked_as_repeat():
    sink = RecordingSink("a")
    pipeline, _ = await run_pipeline([sink], repeats={})

    await pipeline.submit(alert())
    await pipeline.stop()

    assert sink.sent[0].repeat == 1
    assert "повтор" not in sink.sent[0].title


async def test_repeat_is_counted_and_shown_in_title():
    """Повторная массовая активность по тому же контракту должна бросаться в глаза, а не прятаться в деталях."""
    sink = RecordingSink("a")
    key = ("eth", "0x" + "aa" * 20, "contract_activity")
    pipeline, _ = await run_pipeline([sink], repeats={key: 4})

    await pipeline.submit(alert())
    await pipeline.stop()

    assert sink.sent[0].repeat == 5
    assert "повтор ×5" in sink.sent[0].title


async def test_repeat_uses_the_short_cooldown():
    sink = RecordingSink("a")
    clock = Clock()
    pipeline, _ = await run_pipeline([sink], clock=clock, cooldown_sec=1800, repeat_cooldown_sec=300, repeats={})

    assert await pipeline.submit(alert()) is not None
    clock.now += 299
    assert await pipeline.submit(alert()) is None          # ещё рано даже для повтора
    clock.now += 2
    assert await pipeline.submit(alert()) is not None      # 301 с: повтор проходит, хотя обычный cooldown 1800
    await pipeline.stop()

    assert len(sink.sent) == 2


async def test_key_silent_longer_than_the_window_is_not_a_repeat():
    sink = RecordingSink("a")
    clock = Clock()
    pipeline, _ = await run_pipeline([sink], clock=clock, cooldown_sec=1800, repeat_cooldown_sec=300,
                                     repeats={}, repeat_window_sec=3600)

    assert await pipeline.submit(alert()) is not None
    clock.now += 3601                                      # окно повторов прошло
    assert await pipeline.submit(alert()) is not None
    await pipeline.stop()

    assert len(sink.sent) == 2


async def test_signal_with_zero_cooldown_override_is_never_suppressed():
    """S14 присылает «уже 2 кошелька», «уже 5»: смысл сообщения в повторе, дедуп делает сам детектор."""
    sink = RecordingSink("a")
    pipeline, _ = await run_pipeline([sink], cooldown_sec=1800, cooldown_overrides={"watchlist_cluster": 0})

    first = await pipeline.submit(alert(signal="watchlist_cluster"))
    second = await pipeline.submit(alert(signal="watchlist_cluster"))
    await pipeline.stop()

    assert first is not None and second is not None
    assert len(sink.sent) == 2


async def test_long_override_holds_repeats_too():
    """identical_deposits: cooldown равен часовому окну. Повтор ключа, срабатывавшего за сутки, обычно проходит
    через 5 минут — override должен держать и его, иначе одна волна депозитов приходила бы до 12 раз."""
    clock = Clock()
    sink = RecordingSink("a")
    pipeline, _ = await run_pipeline([sink], clock=clock, cooldown_sec=1800, repeat_cooldown_sec=300,
                                     cooldown_overrides={"identical_deposits": 3600})

    assert await pipeline.submit(alert(signal="identical_deposits")) is not None
    clock.now += 600                                    # повторный cooldown (5 минут) прошёл, окно (час) — нет
    assert await pipeline.submit(alert(signal="identical_deposits")) is None
    clock.now += 3000
    assert await pipeline.submit(alert(signal="identical_deposits")) is not None
    await pipeline.stop()


async def test_override_does_not_leak_to_other_signals():
    sink = RecordingSink("a")
    pipeline, _ = await run_pipeline([sink], cooldown_sec=1800, cooldown_overrides={"watchlist_cluster": 0})

    assert await pipeline.submit(alert(signal="contract_activity")) is not None
    assert await pipeline.submit(alert(signal="contract_activity")) is None
    await pipeline.stop()


# --- сбои базы не съедают алерт ------------------------------------------------------------------

async def test_alert_is_delivered_even_if_recording_it_fails():
    """Запись в историю идёт до отправки. Её сбой (занятая база, кончился диск) ронял submit: алерт не уходил ни в
    один канал, а cooldown был уже потрачен — ключ молчал следующие полчаса."""
    async def broken_record(a: Alert) -> None:
        raise sqlite3.OperationalError("database is locked")

    sink = RecordingSink("a")
    pipeline = AlertPipeline([SinkWorker(sink)], cooldown_sec=1800, on_accepted=broken_record)
    await pipeline.start()

    deliveries = await pipeline.submit(alert())
    result = await deliveries["a"]
    await pipeline.stop()

    assert result.status == "sent" and len(sink.sent) == 1


async def test_alert_is_delivered_even_if_counting_repeats_fails():
    async def broken_count(key, since):
        raise sqlite3.OperationalError("disk I/O error")

    sink = RecordingSink("a")
    pipeline = AlertPipeline([SinkWorker(sink)], cooldown_sec=1800, repeat_count=broken_count)
    await pipeline.start()

    deliveries = await pipeline.submit(alert())
    await deliveries["a"]
    await pipeline.stop()

    assert len(sink.sent) == 1 and sink.sent[0].repeat == 1
