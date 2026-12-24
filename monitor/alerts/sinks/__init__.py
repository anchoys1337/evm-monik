"""Каналы доставки алертов. Общий интерфейс Sink.send(alert); каждый канал независим от остальных."""

from monitor.alerts.sinks.base import Sink, SinkError, SinkRateLimited

__all__ = ["Sink", "SinkError", "SinkRateLimited"]
