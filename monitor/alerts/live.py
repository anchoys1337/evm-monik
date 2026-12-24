"""Живые карточки: одна на коллекцию, повтор обновляет числа в прежнем сообщении.

За 10 дней пришло 335 сообщений, и 286 из них были про 65 коллекций: Hood Pepe Army
прислала 15 за 53 минуты. Обновление уведомления не даёт, поэтому новость уходит новым сообщением:
- выросла веха карточки (`Card.stage`): минт почти разобрали, газ вырос в пять раз;
- предмет ожил: прошлый алерт о нём был раньше, чем `revive_after_sec` назад.

Состояние лежит в базе: после перезапуска правится то же сообщение. Сбой базы алерт не теряет — он уходит новым.
"""

from __future__ import annotations

import dataclasses
import logging

from monitor.models import Alert
from monitor.store.live_cards import CardKey, LiveCard, LiveCardsRepo

log = logging.getLogger("monitor.alerts")


class LiveCards:
    def __init__(self, repo: LiveCardsRepo, signals: frozenset[str], revive_after_sec: int):
        self._repo = repo
        self._signals = signals
        self._revive_after = revive_after_sec

    @staticmethod
    def _key(sink: str, alert: Alert) -> CardKey:
        subject = alert.card.subject if alert.card is not None else None
        return (sink, alert.chain, alert.signal, (subject or alert.contract).lower())

    @staticmethod
    def _stage(alert: Alert) -> int:
        return alert.card.stage if alert.card is not None else 0

    async def current(self, sink: str, alert: Alert) -> LiveCard | None:
        """Сообщение, которое этот алерт должен обновить. None — нужно новое. Алерт без карточки (обогащение упало)
        хорошую карточку сырыми полями не затирает — он тоже уходит новым."""
        if alert.signal not in self._signals or alert.card is None:
            return None
        try:
            card = await self._repo.get(self._key(sink, alert))
        except Exception as exc:  # noqa: BLE001 — лишнее сообщение лучше потерянного
            log.warning("sink %s: прежняя карточка не прочитана (%s: %s), отправляю новую", sink, type(exc).__name__, exc)
            return None
        if card is None or self._stage(alert) > card.stage or alert.created_at - card.seen_at > self._revive_after:
            return None
        return card

    async def posted(self, sink: str, alert: Alert, message_id: str) -> None:
        await self._save(sink, alert, LiveCard(message_id, self._stage(alert), alert.created_at, alert.created_at))

    async def seen(self, sink: str, alert: Alert, card: LiveCard) -> None:
        """Предмет активен. Веха не понижается: 91% → 89% → 91% — одна и та же новость."""
        await self._save(sink, alert, dataclasses.replace(card, seen_at=max(card.seen_at, alert.created_at)))

    async def _save(self, sink: str, alert: Alert, card: LiveCard) -> None:
        if alert.signal not in self._signals:
            return
        try:
            await self._repo.save(self._key(sink, alert), card)
        except Exception as exc:  # noqa: BLE001 — сообщение уже в канале, следующий алерт уйдёт новым
            log.warning("sink %s: карточка не записана (%s: %s), следующий алерт о ней уйдёт новым сообщением", sink,
                        type(exc).__name__, exc)
