"""Выборки страницы: соединение только на чтение, ни движка, ни HTTP.

Запросы пользуются JSON1 и оконными функциями SQLite (3.50 в поставке Python) — это сторона чтения; схема таблиц
остаётся на общем диалекте.
"""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Iterator, Sequence

from monitor.store.db import Database

HOUR = 3600
DAY = 86400
# created_at ставится при обнаружении, а строка появляется после обогащения (до десятков секунд): строгий курсор
# «новее последнего показанного» терял бы такие алерты, поэтому since перекрывается, а страница дедупит по id.
SINCE_OVERLAP_SEC = 600
LABEL_LOOKBACK_SEC = 30 * DAY
TX_SHOWN = 10
CHUNK = 400

_TX_RE = re.compile(r"^0x[0-9a-fA-F]{64}$")
_CURSOR_RE = re.compile(r"^(\d{1,12}):([0-9a-f]{32})$")


def parse_cursor(text: str) -> tuple[int, str] | None:
    match = _CURSOR_RE.match(text or "")
    return (int(match.group(1)), match.group(2)) if match else None


def _json(text: Any) -> dict[str, Any]:
    if not isinstance(text, str) or not text:
        return {}
    try:
        value = json.loads(text)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def _dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _num(value: float) -> str:
    return f"{value:.2f}".rstrip("0").rstrip(".") or "0"


def _like(text: str) -> str:
    return "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"


def _chunks(items: Sequence[Any], size: int = CHUNK) -> Iterator[Sequence[Any]]:
    for start in range(0, len(items), size):
        yield items[start:start + size]


def alert_row(row) -> dict[str, Any]:
    payload = _json(row["payload"])
    title, label, metric = payload.get("title"), payload.get("contract_label"), payload.get("metric")
    value, repeat = row["value"], payload.get("repeat")
    tx = payload.get("tx_hashes") if isinstance(payload.get("tx_hashes"), list) else []
    return {
        "id": row["id"], "chain": row["chain"], "contract": row["contract"], "signal": row["signal"],
        "created_at": row["created_at"],
        # У строк до страницы заголовка в payload нет.
        "title": title if isinstance(title, str) and title else f"[{row['chain']}] {row['signal']}",
        "label": label if isinstance(label, str) and label else None,
        "metric": f"{metric} = {_num(value)}" if isinstance(metric, str) and metric and isinstance(value, (int, float))
        else None,
        "details": {str(k): str(v) for k, v in _dict(payload.get("details")).items()},
        "flags": {str(k): str(v) for k, v in _dict(payload.get("flags")).items()},
        # URL приходят из внешних API: на страницу — только http(s).
        "links": {str(k): v for k, v in _dict(payload.get("links")).items()
                  if isinstance(v, str) and v.startswith(("https://", "http://"))},
        "tx_hashes": [h for h in tx if isinstance(h, str) and _TX_RE.match(h)][:TX_SHOWN],
        "repeat": repeat if isinstance(repeat, int) and not isinstance(repeat, bool) else None,
        "delivery": {str(k): v for k, v in _json(row["delivery"]).items() if isinstance(v, dict)},
    }


async def feed(db: Database, *, chain: str | None = None, signal: str | None = None, contract: str | None = None,
               q: str | None = None, before: tuple[int, str] | None = None, since: int | None = None,
               limit: int = 100) -> dict[str, Any]:
    where: list[str] = []
    params: list[Any] = []
    for column, value in (("chain", chain), ("signal", signal), ("contract", contract)):
        if value:
            where.append(f"{column} = ?")
            params.append(value)
    if q:
        where.append("(contract LIKE ? ESCAPE '\\' OR signal LIKE ? ESCAPE '\\' "
                     "OR json_extract(payload, '$.title') LIKE ? ESCAPE '\\' "
                     "OR json_extract(payload, '$.contract_label') LIKE ? ESCAPE '\\')")
        params.extend([_like(q)] * 4)
    if before is not None:
        where.append("(created_at < ? OR (created_at = ? AND id < ?))")
        params.extend([before[0], before[0], before[1]])
    if since is not None:
        where.append("created_at >= ?")
        params.append(since - SINCE_OVERLAP_SEC)
    sql = "SELECT id, chain, contract, signal, value, payload, delivery, created_at FROM alerts"
    if where:
        sql += " WHERE " + " AND ".join(where)
    rows = await db.fetchall(sql + " ORDER BY created_at DESC, id DESC LIMIT ?", (*params, limit + 1))
    alerts = [alert_row(row) for row in rows[:limit]]
    cursor = f"{alerts[-1]['created_at']}:{alerts[-1]['id']}" if alerts else None
    return {"alerts": alerts, "more": len(rows) > limit, "cursor": cursor}


async def noisy(db: Database, *, now: float, hours: int, limit: int) -> list[dict[str, Any]]:
    rows = await db.fetchall(
        "SELECT chain, contract, signal, COUNT(*) AS n, MAX(created_at) AS last_at FROM alerts "
        "WHERE created_at >= ? GROUP BY chain, contract, signal", (int(now - hours * HOUR),))
    by_contract: dict[tuple[str, str], dict[str, Any]] = {}
    for row in rows:
        item = by_contract.setdefault((row["chain"], row["contract"]), {
            "chain": row["chain"], "contract": row["contract"], "messages": 0, "repeats": 0, "signals": {},
            "last_at": 0})
        item["messages"] += row["n"]
        item["repeats"] += row["n"] - 1        # повтор — сообщение того же (сеть, контракт, сигнал) за период
        item["signals"][row["signal"]] = row["n"]
        item["last_at"] = max(item["last_at"], row["last_at"])
    top = sorted(by_contract.values(), key=lambda i: (-i["messages"], -i["last_at"], i["contract"]))[:limit]
    for item in top:
        item["signals"] = dict(sorted(item["signals"].items(), key=lambda kv: (-kv[1], kv[0])))
    return top


async def latest_labels(db: Database, pairs: Iterable[tuple[str, str]], *, now: float) -> dict[tuple[str, str], str]:
    """Метка контракта: из последнего алерта за 30 дней, иначе name/symbol из contracts_meta."""
    wanted = set(pairs)
    labels: dict[tuple[str, str], str] = {}
    for chunk in _chunks(sorted({contract for _, contract in wanted})):
        marks = ",".join("?" * len(chunk))
        rows = await db.fetchall(
            f"SELECT chain, contract, json_extract(payload, '$.contract_label') AS label FROM alerts "
            f"WHERE created_at >= ? AND contract IN ({marks}) "
            f"AND json_extract(payload, '$.contract_label') IS NOT NULL ORDER BY created_at",
            (int(now - LABEL_LOOKBACK_SEC), *chunk))
        for row in rows:
            key = (row["chain"], row["contract"])
            if key in wanted and isinstance(row["label"], str) and row["label"]:
                labels[key] = row["label"]
    missing = sorted({contract for chain, contract in wanted if (chain, contract) not in labels})
    for chunk in _chunks(missing):
        marks = ",".join("?" * len(chunk))
        rows = await db.fetchall(f"SELECT chain, address, name, symbol FROM contracts_meta WHERE address IN ({marks})",
                                 tuple(chunk))
        for row in rows:
            key = (row["chain"], row["address"])
            name, symbol = row["name"] or "", row["symbol"] or ""
            text = f"{name} ({symbol})" if name and symbol and name != symbol else (name or symbol)
            if key in wanted and key not in labels and text:
                labels[key] = text
    return labels


async def ignore_drops_by_contract(db: Database, *, now: float) -> tuple[dict[tuple[str, str], int], bool]:
    """Сколько алертов за сутки заглушило каждое правило файла, и накопил ли журнал сутки вообще."""
    rows = await db.fetchall(
        "SELECT chain, contract, SUM(count) AS n FROM alert_drops WHERE reason = 'ignore' AND hour_start >= ? "
        "GROUP BY chain, contract", (int(now - DAY) // HOUR * HOUR,))
    first = await db.fetchone("SELECT MIN(first_at) AS t FROM alert_drops")
    complete = first is not None and first["t"] is not None and now - first["t"] >= DAY
    return {(row["chain"], row["contract"]): int(row["n"]) for row in rows}, complete


async def signal_counts(db: Database, *, now: float) -> dict[str, dict[str, int]]:
    rows = await db.fetchall(
        "SELECT signal, COUNT(*) AS n, COUNT(DISTINCT chain || '|' || contract) AS keys FROM alerts "
        "WHERE created_at >= ? GROUP BY signal", (int(now - DAY),))
    return {row["signal"]: {"messages": int(row["n"]), "repeats": int(row["n"]) - int(row["keys"])} for row in rows}


async def send_times(db: Database, signal: str, *, now: float) -> dict[tuple[str, str], list[int]]:
    rows = await db.fetchall("SELECT chain, contract, created_at FROM alerts WHERE signal = ? AND created_at >= ?",
                             (signal, int(now - DAY)))
    times: dict[tuple[str, str], list[int]] = {}
    for row in rows:
        times.setdefault((row["chain"], row["contract"]), []).append(int(row["created_at"]))
    return times


async def drops(db: Database, *, now: float, hours: int, chain: str | None = None, contract: str | None = None,
                signal: str | None = None, reason: str | None = None, limit: int = 100) -> dict[str, Any]:
    start = int(now - hours * HOUR) // HOUR * HOUR
    where, params = ["hour_start >= ?"], [start]
    for column, value in (("chain", chain), ("contract", contract), ("signal", signal), ("reason", reason)):
        if value:
            where.append(f"{column} = ?")
            params.append(value)
    condition = " AND ".join(where)
    rows = await db.fetchall(
        f"""
        WITH ranked AS (
          SELECT chain, contract, signal, reason, count, first_at, last_at, detail,
                 ROW_NUMBER() OVER (PARTITION BY chain, contract, signal, reason ORDER BY last_at DESC) AS rn
          FROM alert_drops WHERE {condition}
        )
        SELECT chain, contract, signal, reason, SUM(count) AS n, MIN(first_at) AS first_at, MAX(last_at) AS last_at,
               MAX(CASE WHEN rn = 1 THEN detail END) AS detail
        FROM ranked GROUP BY chain, contract, signal, reason
        ORDER BY n DESC, last_at DESC LIMIT ?
        """, (*params, limit))
    totals = await db.fetchall(f"SELECT reason, SUM(count) AS n FROM alert_drops WHERE {condition} GROUP BY reason",
                               tuple(params))
    return {
        "groups": [{"chain": r["chain"], "contract": r["contract"], "signal": r["signal"], "reason": r["reason"],
                    "count": int(r["n"]), "first_at": r["first_at"], "last_at": r["last_at"], "detail": r["detail"]}
                   for r in rows],
        "totals": {r["reason"]: int(r["n"]) for r in totals},
        "since": start,
    }


async def chain_states(db: Database) -> dict[str, dict[str, Any]]:
    rows = await db.fetchall("SELECT * FROM chain_state")
    return {row["chain"]: {key: row[key] for key in row.keys()} for row in rows}


async def count_alerts_since(db: Database, since: float) -> int:
    row = await db.fetchone("SELECT COUNT(*) AS n FROM alerts WHERE created_at >= ?", (int(since),))
    return int(row["n"]) if row is not None else 0
