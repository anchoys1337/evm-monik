"""Счётчики запросов по (сеть, endpoint, метод): окно для лога раз в N минут и итог с момента старта."""

from __future__ import annotations

import time
from collections import defaultdict
from typing import Callable

StatsKey = tuple[str, str, str]  # (chain, endpoint label, method)


class RpcStats:
    def __init__(self, clock: Callable[[], float] = time.monotonic):
        self._clock = clock
        self._started = clock()
        self._window_started: dict[str, float] = {}
        self._window: dict[StatsKey, list[int]] = defaultdict(lambda: [0, 0])
        self._total: dict[str, int] = defaultdict(int)

    def record(self, chain: str, endpoint: str, method: str, ok: bool) -> None:
        counts = self._window[(chain, endpoint, method)]
        counts[0 if ok else 1] += 1
        self._total[chain] += 1
        self._window_started.setdefault(chain, self._clock())

    def snapshot(self) -> dict[StatsKey, tuple[int, int]]:
        """{(chain, endpoint, method): (ok, err)} за текущее окно."""
        return {key: (ok, err) for key, (ok, err) in self._window.items()}

    def total_since_start(self, chain: str) -> int:
        return self._total[chain]

    def per_day(self, chain: str) -> float:
        """Прогноз запросов на сутки по среднему с запуска. В отличие от report() окно не сбрасывает."""
        elapsed = self._clock() - self._started
        return self._total.get(chain, 0) / elapsed * 86400 if elapsed > 0 else 0.0

    def window_errors(self, chain: str) -> dict[str, int]:
        """Ошибки текущего окна по метке endpoint (только host: ключи провайдеров живут в пути URL)."""
        errors: dict[str, int] = {}
        for (c, endpoint, _method), (_ok, err) in list(self._window.items()):
            if c == chain:
                errors[endpoint] = errors.get(endpoint, 0) + err
        return errors

    def report(self, chain: str) -> str:
        """Строка для лога; окно этой сети сбрасывается."""
        now = self._clock()
        window_sec = now - self._window_started.get(chain, now)
        by_endpoint: dict[str, dict[str, tuple[int, int]]] = defaultdict(dict)
        for (c, endpoint, method), (ok, err) in list(self._window.items()):
            if c != chain:
                continue
            by_endpoint[endpoint][method] = (ok, err)
            del self._window[(c, endpoint, method)]
        self._window_started[chain] = now

        parts = []
        window_total = 0
        for endpoint, methods in by_endpoint.items():
            items = " ".join(f"{m}={ok + err}" for m, (ok, err) in sorted(methods.items()))
            errors = sum(err for _, err in methods.values())
            window_total += sum(ok + err for ok, err in methods.values())
            parts.append(f"{endpoint}: {items} err={errors}")

        total = self._total[chain]
        per_day = self.per_day(chain)
        body = " | ".join(parts) if parts else "нет запросов"
        return f"rpc за {window_sec:.0f}с: {body} | окно={window_total} всего={total} (~{per_day:.0f}/сутки)"
