"""Чёрный список контрактов.

У USDT, USDC и WETH поток такой, что «отклонение от нормы» для них — это шум замера, а не событие: их адрес
попадает почти в каждый блок, и любой всплеск объясняется рынком, а не тем, что кто-то что-то сделал с контрактом.
Поэтому фильтр адресный, а не пороговый.

Глушится не адрес, а пара (адрес, сигнал): у того же USDT остановка контракта или смена владельца — как раз то,
ради чего монитор и работает, и терять её из-за шума в contract_activity нельзя.
"""

from __future__ import annotations

from typing import Iterable

from monitor.config_schema import IgnoreRule


class IgnoreList:
    def __init__(self, rules: Iterable[IgnoreRule]):
        self._all: set[str] = set()
        self._by_contract: dict[str, set[str]] = {}
        self._labels: dict[str, str] = {}
        for rule in rules:
            address = rule.address.lower()
            if rule.label:
                self._labels[address] = rule.label
            if not rule.signals:
                self._all.add(address)
                continue
            self._by_contract.setdefault(address, set()).update(rule.signals)

    def __bool__(self) -> bool:
        return bool(self._all or self._by_contract)

    def blocks(self, contract: str, signal: str) -> bool:
        address = (contract or "").lower()
        return address in self._all or signal in self._by_contract.get(address, ())

    def label_of(self, contract: str) -> str | None:
        return self._labels.get((contract or "").lower())
