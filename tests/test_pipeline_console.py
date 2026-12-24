"""Pipeline для страницы: причины отбрасывания, интервал со страницы, статус доставки, статистика и редакция ошибок."""

from __future__ import annotations

import asyncio
import logging

from monitor.alerts.pipeline import AlertPipeline, SinkWorker, SuppressAlert
from monitor.alerts.repeats import RepeatPolicy
from monitor.alerts.sinks.base import EDITED, Sink, SinkError
from monitor.logging_setup import redactor
from tests.test_alert_pipeline import Clock, FakeSleep, RecordingSink, alert
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига

SECRET = "https://discord.com/api/webhooks/1/SeCrEt"


class Journal:
    def __init__(self):
        self.items: list[tuple[str, str, str]] = []

    def __call__(self, dropped, reason, detail):
        self.items.append((dropped.signal, reason, detail))


class Delivered:
    def __init__(self, fail: bool = False):
        self.calls: list[tuple[str, dict]] = []
        self.fail = fail

    async def __call__(self, alert_id, record):
        if self.fail:
            raise RuntimeError("database is locked")
        self.calls.append((alert_id, record))


async def make(sinks: list[Sink], *, clock: Clock | None = None, journal=None, delivered=None, policy=None,
               cooldown_overrides=None, redact=None) -> AlertPipeline:
    clock = clock or Clock()
    workers = [SinkWorker(s, max_attempts=2, clock=clock, sleep=FakeSleep(clock), redact=redact, wall_clock=clock)
               for s in sinks]
    pipeline = AlertPipeline(workers, cooldown_sec=1800, clock=clock, repeat_cooldown_sec=300,
                             suppress_cooldown_sec=600, cooldown_overrides=cooldown_overrides, policy=policy,
                             on_dropped=journal, on_delivered=delivered)
    await pipeline.start()
    return pipeline


async def test_cooldown_drop_is_journaled_in_words():
    clock = Clock()
    journal = Journal()
    pipeline = await make([RecordingSink("a")], clock=clock, journal=journal)

    await pipeline.submit(alert())
    clock.now += 60
    assert await pipeline.submit(alert()) is None
    await pipeline.stop()

    assert journal.items == [("contract_activity", "cooldown", "прошлое 1 мин назад, интервал 5 мин")]


async def test_suppressed_then_quarantine_are_journaled():
    clock = Clock()
    journal = Journal()
    pipeline = await make([RecordingSink("a")], clock=clock, journal=journal)

    async def reject(a):
        raise SuppressAlert("97% бакета — рутина ERC-20")

    assert await pipeline.submit(alert(), enrich=reject) is None
    clock.now += 30
    assert await pipeline.submit(alert(), enrich=reject) is None
    await pipeline.stop()

    assert journal.items == [("contract_activity", "suppressed", "97% бакета — рутина ERC-20"),
                             ("contract_activity", "quarantine", "отказ обогащения 30 с назад")]


async def test_page_interval_beats_the_config_override():
    clock = Clock()
    journal = Journal()
    policy = RepeatPolicy(cooldown_sec=1800, repeat_cooldown_sec=300, config_overrides={"contract_activity": 3600},
                          page={"contract_activity": 0})
    sink = RecordingSink("a")
    pipeline = await make([sink], clock=clock, journal=journal, policy=policy)

    await pipeline.submit(alert())
    clock.now += 1
    assert await pipeline.submit(alert()) is not None
    policy.clear_page("contract_activity")
    clock.now += 1
    assert await pipeline.submit(alert()) is None
    await pipeline.stop()

    assert len(sink.sent) == 2
    assert journal.items == [("contract_activity", "cooldown", "прошлое 1 с назад, интервал 1 ч")]


async def test_without_policy_the_constructor_overrides_still_work():
    clock = Clock()
    pipeline = await make([RecordingSink("a")], clock=clock, cooldown_overrides={"contract_activity": 0})

    await pipeline.submit(alert())
    assert await pipeline.submit(alert()) is not None
    await pipeline.stop()
    assert pipeline.policy.interval_of("contract_activity") == (0, "config")


async def test_delivery_status_is_recorded_per_sink():
    clock = Clock()
    delivered = Delivered()
    ok = RecordingSink("discord")
    broken = RecordingSink("telegram", [SinkError("telegram HTTP 400: chat not found", permanent=True)])
    pipeline = await make([ok, broken], clock=clock, delivered=delivered)
    sent = alert()

    await pipeline.submit(sent)
    await pipeline.stop()

    assert delivered.calls == [(sent.id, {
        "discord": {"status": "sent", "attempts": 1, "at": int(clock.now)},
        "telegram": {"status": "failed", "attempts": 1, "error": "telegram HTTP 400: chat not found",
                     "at": int(clock.now)},
    })]


async def test_updated_card_is_marked_in_the_record_and_in_the_log(caplog):
    """Обновление карточки уведомления не присылает: лента и лог отличают его от нового сообщения."""
    class EditingSink(RecordingSink):
        async def send(self, sent):
            await super().send(sent)
            return EDITED

    clock = Clock()
    delivered = Delivered()
    pipeline = await make([EditingSink("discord")], clock=clock, delivered=delivered)

    with caplog.at_level(logging.INFO, logger="monitor.alerts"):
        await pipeline.submit(alert())
        await pipeline.stop()

    ((_, record),) = delivered.calls
    assert record == {"discord": {"status": "sent", "attempts": 1, "at": int(clock.now), "edited": True}}
    assert any("обновил карточку" in r.getMessage() for r in caplog.records)


async def test_failed_delivery_record_is_a_warning_not_a_crash(caplog):
    pipeline = await make([RecordingSink("a")], delivered=Delivered(fail=True))

    with caplog.at_level(logging.WARNING, logger="monitor.alerts"):
        assert await pipeline.submit(alert()) is not None
        await pipeline.stop()

    assert any("статус доставки не записан" in r.getMessage() for r in caplog.records)


async def test_no_sinks_no_delivery_record():
    delivered = Delivered()
    pipeline = await make([], delivered=delivered)

    assert await pipeline.submit(alert()) == {}
    await pipeline.stop()

    assert delivered.calls == []


async def test_broken_journal_does_not_break_submit():
    def broken(*args):
        raise RuntimeError("журнал сломан")

    clock = Clock()
    pipeline = await make([RecordingSink("a")], clock=clock, journal=broken)
    await pipeline.submit(alert())

    assert await pipeline.submit(alert()) is None
    await pipeline.stop()


class HangingSink(Sink):
    name = "hang"

    async def send(self, a):
        await asyncio.Event().wait()


async def test_stop_gives_unsent_alerts_an_honest_failure():
    clock = Clock()
    worker = SinkWorker(HangingSink(), clock=clock, sleep=FakeSleep(clock), wall_clock=clock)
    await worker.start()
    in_flight = worker.enqueue(alert())
    queued = worker.enqueue(alert(contract="0x" + "bb" * 20))
    await asyncio.sleep(0)

    await worker.stop(drain_timeout_sec=0.05)

    for future in (in_flight, queued):
        result = future.result()
        assert result.status == "failed" and result.error == "монитор остановлен до отправки"
    assert worker.stats.failed == 2 and worker.queue_size == 0


async def test_worker_stats_follow_results():
    clock = Clock()
    sink = RecordingSink("discord", [None, SinkError("discord HTTP 400: bad embed", permanent=True)])
    worker = SinkWorker(sink, clock=clock, sleep=FakeSleep(clock), wall_clock=clock)
    await worker.start()

    await worker.enqueue(alert())
    await worker.enqueue(alert())
    await worker.stop()

    stats = worker.stats
    assert (stats.sent, stats.failed, stats.last_status, stats.last_error) == (1, 1, "failed",
                                                                                "discord HTTP 400: bad embed")
    assert stats.last_at == clock.now


async def test_error_text_is_redacted_before_it_leaves_the_worker():
    clock = Clock()
    sink = RecordingSink("discord", [SinkError(f"cannot post to {SECRET}", permanent=True)])
    worker = SinkWorker(sink, clock=clock, sleep=FakeSleep(clock), redact=redactor([SECRET]), wall_clock=clock)
    await worker.start()

    result = await worker.enqueue(alert())
    await worker.stop()

    assert SECRET not in result.error and "***" in result.error
    assert SECRET not in worker.stats.last_error


def test_redactor_replaces_longest_secret_first_and_skips_empty():
    redact = redactor(["abc", "abcdef", "", None])

    assert redact("x abcdef y abc") == "x *** y ***"


async def test_build_pipeline_wires_policy_journal_delivery_and_redaction(cfg):
    import aiohttp

    from monitor.alerts.factory import build_pipeline

    policy = RepeatPolicy(cooldown_sec=1, repeat_cooldown_sec=1)
    journal, delivered = Journal(), Delivered()
    async with aiohttp.ClientSession() as session:
        pipeline = build_pipeline(cfg, session, policy=policy, on_dropped=journal, on_delivered=delivered)

    assert pipeline.policy is policy
    assert pipeline._on_dropped is journal and pipeline._on_delivered is delivered
    assert [w._redact("post https://d") for w in pipeline.workers] == ["post ***"]   # DISCORD_WEBHOOK_URL фикстуры
