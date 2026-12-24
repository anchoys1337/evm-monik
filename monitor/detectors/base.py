from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any

from monitor.baseline.service import BaselineService
from monitor.config_schema import DetectorConfig
from monitor.models import Alert, Baseline, Bucket, Event


class BucketDetector(ABC):
    """Детектор по бакетам. evaluate — чистая функция без сети; enrich — RPC/Etherscan, вызывается после cooldown."""

    name: str = ""
    signals: tuple[str, ...] = ()
    needs_baseline: bool = True    # False — порог абсолютный (S7): детектор работает и без истории бакетов
    # True — evaluate лишь дешёвый предфильтр, а сигнал подтверждает (или отвергает SuppressAlert) обогащение.
    # Такой алерт не склеивается с другими: его отказ унёс бы с собой подтверждённый сигнал того же контракта.
    confirmed_by_enrich: bool = False

    def __init__(self, cfg: DetectorConfig, baselines: BaselineService, bucket_seconds: int):
        self.cfg = cfg
        self.baselines = baselines
        self.bucket_seconds = bucket_seconds
        self._params: dict[str, Any] = dict(cfg.model_extra or {})

    def param(self, key: str, default: Any) -> Any:
        return self._params.get(key, default)

    def z_threshold(self, baseline: Baseline) -> float:
        noisy = self.baselines.is_noisy(baseline)
        return float(self.param("z_noisy", 5) if noisy else self.param("z", 3))

    def zscore_alert(self, bucket: Bucket, baseline: Baseline | None, min_unique: float, metric: str) -> Alert | None:
        """Общая логика S1/S2: молчать без baseline, при unique < минимума и при z ниже порога."""
        if baseline is None or bucket.signal not in self.signals:
            return None
        if bucket.value < min_unique:
            return None
        z = self.baselines.zscore(bucket.value, baseline)
        if z < self.z_threshold(baseline):
            return None
        return Alert(
            chain=bucket.chain, signal=bucket.signal, contract=bucket.contract, bucket_start=bucket.bucket_start,
            bucket_seconds=self.bucket_seconds, metric=metric, value=bucket.value, mean=baseline.mean,
            std=baseline.std, z=z,
        )

    @abstractmethod
    def evaluate(self, bucket: Bucket, baseline: Baseline | None) -> Alert | None: ...

    async def enrich(self, alert: Alert, ctx: Any) -> None:
        return None


class EventDetector(ABC):
    """Событийный детектор (S3): реагирует на батч событий сразу после его записи, без бакетов и baseline."""

    name: str = ""
    signals: tuple[str, ...] = ()
    active: bool = True

    def __init__(self, cfg: DetectorConfig):
        self.cfg = cfg
        self._params: dict[str, Any] = dict(cfg.model_extra or {})

    def param(self, key: str, default: Any) -> Any:
        return self._params.get(key, default)

    @abstractmethod
    async def on_events(self, events: list[Event]) -> list[Alert]: ...

    async def on_tick(self, head_block: int) -> list[Alert]:
        """Периодический тик: сигналы на заголовках блоков (S11) отдают алерты отсюда."""
        return []

    async def enrich(self, alert: Alert, ctx: Any) -> None:
        return None
