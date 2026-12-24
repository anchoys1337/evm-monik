"""Сырые JSON-RPC объекты → Event. Всё в lowercase, числа из hex."""

from __future__ import annotations

from typing import Any

from monitor.inscriptions import calldata_text
from monitor.models import Event


def to_int(value: Any) -> int:
    if isinstance(value, int):
        return value
    return int(value, 16)


def log_to_event(chain: str, raw: dict[str, Any], block_ts: int) -> Event | None:
    if raw.get("removed"):
        return None
    topics = [str(t).lower() for t in (raw.get("topics") or [])]
    padded = topics + [None] * (4 - len(topics))
    return Event(
        chain=chain,
        block_number=to_int(raw["blockNumber"]),
        block_ts=block_ts,
        tx_hash=str(raw["transactionHash"]).lower(),
        log_index=to_int(raw["logIndex"]),
        address=str(raw["address"]).lower(),
        topic0=padded[0],
        topic1=padded[1],
        topic2=padded[2],
        topic3=padded[3],
        data=str(raw.get("data") or "0x"),
        tx_from=None,
        kind=0,
    )


def tx_to_event(chain: str, raw: dict[str, Any], block_ts: int) -> Event | None:
    to = raw.get("to")
    if not to:
        return None  # деплой контракта: цели нет
    input_data = str(raw.get("input") or "0x")
    selector = input_data[:10].lower() if len(input_data) >= 10 else "0x"
    value = raw.get("value", "0x0")
    data = value if isinstance(value, str) else hex(int(value))
    return Event(
        chain=chain,
        block_number=to_int(raw["blockNumber"]),
        block_ts=block_ts,
        tx_hash=str(raw["hash"]).lower(),
        log_index=-1,
        address=str(to).lower(),
        topic0=selector,
        topic1=None,
        topic2=None,
        topic3=None,
        data=data,
        tx_from=str(raw["from"]).lower(),
        kind=1,
        inscription=calldata_text(input_data),
    )
