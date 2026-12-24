from __future__ import annotations

import json

from monitor.models import Alert
from monitor.store.db import Database


class AlertsRepo:
    def __init__(self, db: Database):
        self._db = db

    async def record(self, alert: Alert) -> None:
        payload = json.dumps({
            "metric": alert.metric,
            "bucket_seconds": alert.bucket_seconds,
            "tx_hashes": alert.tx_hashes,
            "flags": alert.flags,
            "details": alert.details,
            "contract_label": alert.contract_label,
            "links": alert.links,
            "wallets": alert.wallets,
            # Заголовок ровно как ушёл в каналы: лента страницы показывает его, а не пересобирает по полям.
            "title": alert.title,
            "headline": alert.headline,
            "repeat": alert.repeat,
            # Карточка Discord потом правится на месте: что в ней стояло, остаётся только здесь.
            "card": alert.card.as_dict() if alert.card is not None else None,
        }, ensure_ascii=False)
        async with self._db.transaction():
            await self._db.execute(
                """
                INSERT INTO alerts (id, chain, contract, signal, bucket_start, value, mean, std, z, payload, delivery,
                                    created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
                ON CONFLICT (id) DO NOTHING
                """,
                (alert.id, alert.chain, alert.contract, alert.signal, alert.bucket_start, alert.value, alert.mean,
                 alert.std, alert.z, payload, alert.created_at),
            )

    async def set_delivery(self, alert_id: str, delivery: dict) -> None:
        async with self._db.transaction():
            await self._db.execute("UPDATE alerts SET delivery = ? WHERE id = ?",
                                   (json.dumps(delivery, ensure_ascii=False), alert_id))

    async def count_since(self, key: tuple[str, str, str], since: float) -> int:
        """Сколько раз этот dedup-ключ уже срабатывал начиная с since. Индекс ix_alerts_key_created покрывает."""
        chain, contract, signal = key
        row = await self._db.fetchone(
            "SELECT COUNT(*) AS n FROM alerts WHERE chain = ? AND contract = ? AND signal = ? AND created_at >= ?",
            (chain, contract, signal, int(since)),
        )
        return int(row["n"]) if row else 0

    async def max_value_in_window(self, key: tuple[str, str, str], since: int) -> float:
        """Наибольшее значение метрики, уже отправленное по этому ключу за окно. Нужно S14: алерт только на рост.

        Окно отсчитывается по bucket_start, то есть по времени блокчейна, а не по created_at: у детектора окно
        тоже в блокчейн-времени, и в replay эти часы расходятся на годы.
        """
        chain, contract, signal = key
        row = await self._db.fetchone(
            "SELECT MAX(value) AS v FROM alerts WHERE chain = ? AND contract = ? AND signal = ? AND bucket_start >= ?",
            (chain, contract, signal, int(since)),
        )
        return float(row["v"]) if row and row["v"] is not None else 0.0

    async def reported_wallets(self, key: tuple[str, str, str], since: int) -> set[str]:
        """Кошельки, уже названные в алертах по этому ключу с since (время блокчейна, как у max_value_in_window).

        У алертов, записанных до появления поля wallets, состава нет: для них считается, что никто не назван.
        """
        chain, contract, signal = key
        rows = await self._db.fetchall(
            "SELECT payload FROM alerts WHERE chain = ? AND contract = ? AND signal = ? AND bucket_start >= ?",
            (chain, contract, signal, int(since)),
        )
        wallets: set[str] = set()
        for row in rows:
            wallets.update(json.loads(row["payload"]).get("wallets") or [])
        return wallets

    async def last_sent(self) -> dict[tuple[str, str, str], float]:
        """Последний алерт по dedup-ключу: восстановление cooldown после рестарта."""
        rows = await self._db.fetchall(
            "SELECT chain, contract, signal, MAX(created_at) AS last FROM alerts GROUP BY chain, contract, signal"
        )
        return {(r["chain"], r["contract"], r["signal"]): float(r["last"]) for r in rows}
