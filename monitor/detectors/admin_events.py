"""S12 admin_events: смена имплементации прокси, смена владельца и пауза на контрактах из списка protocols.

Baseline не нужен: такие события у живого протокола происходят раз в месяцы, и каждое интересно само по себе.
Сигналов три (`admin_upgraded`, `admin_ownership`, `admin_paused`), потому что ключ дедупа — (сеть, контракт,
сигнал): будь сигнал один, апгрейд и пауза в одном инциденте схлопнулись бы в один алерт.
"""

from __future__ import annotations

import logging

from monitor.alerts.cards import admin_card
from monitor.alerts.format import short_hash
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.topics import topic0

log = logging.getLogger("monitor.detectors.admin_events")


def _address_of(topic: str | None) -> str | None:
    return "0x" + topic[-40:] if topic and len(topic) >= 42 else None


def _address_from_data(data: str, index: int = 0) -> str | None:
    body = data[2:] if data.startswith("0x") else data
    word = body[index * 64:(index + 1) * 64]
    return "0x" + word[-40:] if len(word) == 64 else None


class AdminEventsDetector(EventDetector):
    name = "admin_events"
    signals = ("admin_upgraded", "admin_ownership", "admin_paused")

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, bucket_seconds: int = 300):
        super().__init__(cfg)
        self.chain = chain
        self._bs = bucket_seconds
        self._protocols = {p.address: p.name for p in chain.cfg.protocols}
        self.active = bool(self._protocols)
        self._upgraded = topic0("Upgraded")
        self._ownership = topic0("OwnershipTransferred")
        self._paused = topic0("Paused")
        self._unpaused = topic0("Unpaused")

    def _describe(self, ev: Event) -> tuple[str, str, dict[str, str], str | None] | None:
        """(сигнал, событие, детали, суть для карточки) для админского лога; None — событие не наше."""
        if ev.topic0 == self._upgraded:
            impl = _address_of(ev.topic1) or _address_from_data(ev.data)
            return ("admin_upgraded", "Upgraded", {"Новая имплементация": impl or "не разобрана"},
                    short_hash(impl) if impl else None)
        if ev.topic0 == self._ownership:
            old = _address_of(ev.topic1) or _address_from_data(ev.data, 0)
            new = _address_of(ev.topic2) or _address_from_data(ev.data, 1)
            owners = f"{short_hash(old) if old else '?'} → {short_hash(new) if new else '?'}"
            return "admin_ownership", "OwnershipTransferred", {"Владелец": owners}, owners
        if ev.topic0 in (self._paused, self._unpaused):
            name = "Paused" if ev.topic0 == self._paused else "Unpaused"
            account = _address_of(ev.topic1) or _address_from_data(ev.data)
            details = {"Кто": short_hash(account)} if account else {}
            return "admin_paused", name, details, None
        return None

    async def on_events(self, events: list[Event]) -> list[Alert]:
        if not self.active:
            return []
        alerts: list[Alert] = []
        for ev in sorted(events, key=lambda e: (e.block_number, e.log_index)):
            protocol = self._protocols.get(ev.address)
            if protocol is None:
                continue
            described = self._describe(ev)
            if described is None:
                continue
            signal, event_name, details, gist = described
            details = {"Протокол": protocol, "Событие": event_name, "Блок": str(ev.block_number), **details}
            alerts.append(Alert(
                chain=self.chain.slug, signal=signal, contract=ev.address,
                bucket_start=ev.block_ts // self._bs * self._bs, bucket_seconds=self._bs,
                metric="admin_event", value=1, tx_hashes=[ev.tx_hash], details=details, contract_label=protocol,
                card=admin_card(protocol=protocol, event=event_name, detail=gist, tx=ev.tx_hash),
            ))
            log.info("[%s] admin_events: %s на %s (%s)", self.chain.slug, event_name, protocol, ev.address)
        return alerts

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        label = alert.contract_label
        await en.apply_contract_meta(alert)
        alert.contract_label = label or alert.contract_label   # имя из config.yaml точнее, чем name() у прокси
