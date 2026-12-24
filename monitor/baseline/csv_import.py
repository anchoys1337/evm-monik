"""import-baseline: готовые бакеты из CSV (Dune-экспорт) → таблица buckets, closed=1, source=import.

Формат: bucket_start,contract,signal,value[,events_count]. bucket_start — unix-секунды или ISO-8601 (UTC, если без
зоны), кратно bucket_seconds. contract — EVM-адрес (регистр не важен). signal — один из известных сигналов.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from monitor.models import Bucket
from monitor.store import Store

_ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
REQUIRED = ("bucket_start", "contract", "signal", "value")
BATCH = 5000


class ImportError_(Exception):
    """Ошибка формата CSV: сообщение указывает строку и причину."""


@dataclass
class ImportReport:
    rows: int
    contracts: int
    first_ts: int | None
    last_ts: int | None


def parse_ts(raw: str) -> int:
    text = raw.strip()
    if re.fullmatch(r"\d+", text):
        return int(text)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp())


async def import_buckets(store: Store, chain: str, path: Path, bucket_seconds: int, signals: set[str]) -> ImportReport:
    # utf-8-sig: файл, пересохранённый в Excel, начинается с BOM, и первая колонка иначе не находится.
    with Path(path).open(encoding="utf-8-sig", newline="") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c in REQUIRED if c not in (reader.fieldnames or [])]
        if missing:
            raise ImportError_(f"{path}: нет колонок {missing}; ожидаются {', '.join(REQUIRED)}")

        buckets: list[Bucket] = []
        contracts: set[str] = set()
        first_ts: int | None = None
        last_ts: int | None = None
        for line_no, row in enumerate(reader, start=2):
            try:
                ts = parse_ts(row["bucket_start"])
            except (ValueError, TypeError) as exc:
                raise ImportError_(f"строка {line_no}: bucket_start {row['bucket_start']!r} не распознан: {exc}") from None
            if ts % bucket_seconds:
                raise ImportError_(f"строка {line_no}: bucket_start {ts} не кратен {bucket_seconds} с")
            contract = (row["contract"] or "").strip()
            if not _ADDRESS_RE.match(contract):
                raise ImportError_(f"строка {line_no}: неверный адрес {contract!r}")
            contract = contract.lower()
            signal = (row["signal"] or "").strip()
            if signal not in signals:
                raise ImportError_(f"строка {line_no}: неизвестный signal {signal!r}; допустимы {sorted(signals)}")
            try:
                value = float(row["value"])
            except (TypeError, ValueError):
                raise ImportError_(f"строка {line_no}: value {row['value']!r} не число") from None
            if value < 0:
                raise ImportError_(f"строка {line_no}: value {value} < 0")
            count_raw = (row.get("events_count") or "").strip()
            try:
                events_count = int(float(count_raw)) if count_raw else int(value)
            except (OverflowError, ValueError):
                raise ImportError_(f"строка {line_no}: events_count {count_raw!r} не число") from None

            buckets.append(Bucket(chain=chain, contract=contract, signal=signal, bucket_start=ts, value=value,
                                  events_count=events_count, closed=True, source="import"))
            contracts.add(contract)
            first_ts = ts if first_ts is None else min(first_ts, ts)
            last_ts = ts if last_ts is None else max(last_ts, ts)

    async with store.transaction():
        for i in range(0, len(buckets), BATCH):
            await store.buckets.upsert(buckets[i:i + BATCH])
    return ImportReport(rows=len(buckets), contracts=len(contracts), first_ts=first_ts, last_ts=last_ts)
