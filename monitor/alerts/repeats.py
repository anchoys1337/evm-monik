"""Интервал повторов по сигналу.

Порядок: значение со страницы (таблица signal_settings) → alerts.cooldown_overrides из config.yaml → общие
repeat_cooldown_sec (повтор) и cooldown_sec (первое срабатывание), как было в AlertPipeline.

На практике из общих действует repeat_cooldown_sec: «не повтор» бывает, только когда ключ молчал дольше
repeat_window_sec (сутки), а это заведомо дольше cooldown_sec. Поэтому страница показывает его как интервал сигнала.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping

MAX_REPEAT_SEC = 604_800


def validate_interval(seconds: Any) -> int:
    if isinstance(seconds, bool) or not isinstance(seconds, int) or not 0 <= seconds <= MAX_REPEAT_SEC:
        raise ValueError(f"интервал: целое число секунд от 0 до {MAX_REPEAT_SEC}")
    return seconds


class RepeatPolicy:
    def __init__(self, *, cooldown_sec: int, repeat_cooldown_sec: int, config_overrides: Mapping[str, int] | None = None,
                 page: Mapping[str, int] | None = None):
        self._cooldown = int(cooldown_sec)
        self._repeat = int(repeat_cooldown_sec)
        self._config = {signal: int(value) for signal, value in (config_overrides or {}).items()}
        self._page = {signal: int(value) for signal, value in (page or {}).items()}

    def cooldown_for(self, signal: str, is_repeat: bool) -> int:
        if signal in self._page:
            return self._page[signal]
        if signal in self._config:
            return self._config[signal]
        return self._repeat if is_repeat else self._cooldown

    def interval_of(self, signal: str) -> tuple[int, str]:
        """Интервал, который действует на повтор, и откуда он: page | config | default."""
        if signal in self._page:
            return self._page[signal], "page"
        if signal in self._config:
            return self._config[signal], "config"
        return self._repeat, "default"

    def config_value(self, signal: str) -> int | None:
        return self._config.get(signal)

    @property
    def default_sec(self) -> int:
        return self._repeat

    @property
    def page(self) -> dict[str, int]:
        return dict(self._page)

    def set_page(self, signal: str, seconds: Any) -> None:
        self._page[signal] = validate_interval(seconds)

    def clear_page(self, signal: str) -> None:
        self._page.pop(signal, None)


def estimate_sends(timestamps: Iterable[float], interval: float) -> int:
    """Сколько отправок осталось бы с таким интервалом: жадный отбор — оставить, если с прошлой оставленной прошло
    не меньше интервала. Для интервала не меньше действующего это почти точное число: отбор идёт из того же потока."""
    kept = 0
    last: float | None = None
    for ts in sorted(timestamps):
        if last is None or ts - last >= interval:
            kept += 1
            last = ts
    return kept


def _trim(value: float) -> str:
    return f"{value:.1f}".rstrip("0").rstrip(".")


def span_text(seconds: float) -> str:
    s = max(0, int(round(seconds)))
    if s < 60:
        return f"{s} с"
    if s < 3600:
        return f"{round(s / 60)} мин"
    if s < 86400:
        return f"{_trim(s / 3600)} ч"
    return f"{_trim(s / 86400)} дн"
