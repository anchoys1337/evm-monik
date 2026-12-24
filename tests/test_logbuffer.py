"""Лог на странице: те же записи, что в консоли, с редакцией секретов в тексте и трейсбеке; номер для догрузки."""

from __future__ import annotations

import logging

from monitor.rpc.stats import RpcStats
from monitor.web.logbuffer import LogBuffer

TOKEN = "123456:ABC-def_ghi"
WEBHOOK = "https://discord.com/api/webhooks/9876/SeCrEt-token"


def emit(buffer: LogBuffer, msg: str, level: int = logging.INFO, name: str = "monitor.test", exc_info=None) -> None:
    buffer.handle(logging.LogRecord(name, level, __file__, 1, msg, (), exc_info))


def test_records_carry_seq_level_logger_and_redacted_text():
    buffer = LogBuffer(secrets=[TOKEN, WEBHOOK])

    emit(buffer, f"post to {WEBHOOK} with bot{TOKEN}", logging.WARNING, "monitor.alerts")

    (item,) = buffer.since()
    assert item["seq"] == 1 and item["level"] == "WARNING" and item["logger"] == "monitor.alerts"
    assert TOKEN not in item["text"] and WEBHOOK not in item["text"] and "***" in item["text"]
    assert isinstance(item["ts"], float)


def test_traceback_is_redacted_too():
    buffer = LogBuffer(secrets=[WEBHOOK])
    try:
        raise RuntimeError(f"cannot reach {WEBHOOK}")
    except RuntimeError as exc:
        emit(buffer, "sink упал", logging.ERROR, exc_info=(type(exc), exc, exc.__traceback__))

    (item,) = buffer.since()
    assert "RuntimeError" in item["text"] and WEBHOOK not in item["text"]


def test_capacity_keeps_the_newest_and_seq_keeps_counting():
    buffer = LogBuffer(capacity=3)

    for i in range(5):
        emit(buffer, f"line {i}")

    assert [(i["seq"], i["text"]) for i in buffer.since()] == [(3, "line 2"), (4, "line 3"), (5, "line 4")]
    assert buffer.last_seq == 5


def test_since_after_limit_and_level():
    buffer = LogBuffer()
    emit(buffer, "a", logging.INFO)
    emit(buffer, "b", logging.WARNING)
    emit(buffer, "c", logging.ERROR)
    emit(buffer, "d", logging.INFO)

    assert [i["text"] for i in buffer.since(after=2)] == ["c", "d"]
    assert [i["text"] for i in buffer.since(limit=2)] == ["c", "d"]
    assert [i["text"] for i in buffer.since(level="warning")] == ["b", "c"]
    assert [i["text"] for i in buffer.since(level="nonsense")] == ["a", "b", "c", "d"]


def test_buffer_works_as_a_root_handler():
    buffer = LogBuffer()
    root = logging.getLogger()
    root.addHandler(buffer)
    old_level = root.level
    root.setLevel(logging.INFO)
    try:
        logging.getLogger("monitor.runner").info("старт: сети=%s", "eth")
    finally:
        root.removeHandler(buffer)
        root.setLevel(old_level)

    assert [i["text"] for i in buffer.since()] == ["старт: сети=eth"]


def test_rpc_per_day_does_not_reset_the_window():
    now = [1000.0]
    stats = RpcStats(clock=lambda: now[0])
    for _ in range(10):
        stats.record("eth", "rpc.example", "eth_getLogs", ok=True)
    stats.record("eth", "rpc.example", "eth_getLogs", ok=False)
    stats.record("robinhood", "rh.example", "eth_blockNumber", ok=False)
    now[0] += 864                                     # сотая доля суток

    assert stats.per_day("eth") == 1100
    assert stats.per_day("eth") == 1100
    assert stats.window_errors("eth") == {"rpc.example": 1}
    assert stats.snapshot()[("eth", "rpc.example", "eth_getLogs")] == (10, 1)
    assert stats.per_day("bsc") == 0
