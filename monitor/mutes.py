"""Глушение со страницы и правила ignore из config.yaml — одна проверка для движка.

Blocklist.verdict(contract, signal) отвечает, почему алерт не должен уйти:
1. у адреса есть правило config.yaml на этот сигнал и оно не выключено со страницы — "ignore";
2. у адреса действующее глушение и сигнал в его списке — "mute";
3. иначе None.

Срок сверяется при каждой проверке: отдельного таймера нет, истёк — алерты пошли. Blocklist живёт в памяти, потому
что движок спрашивает его на каждый алерт; база читается при старте, а пишется при каждой правке со страницы —
сначала база, потом память: не записала база — память не трогается.
"""

from __future__ import annotations

import logging
import re
import time
import uuid
from dataclasses import dataclass, replace
from datetime import datetime
from typing import Any, Callable, Iterable, Mapping

from monitor.config_schema import SIGNALS, IgnoreRule
from monitor.detectors.ignore import IgnoreList
from monitor.store.mutes import IgnoreOverride, Mute, MutesRepo

log = logging.getLogger("monitor.mutes")

# Шумные сигналы — их глушат со страницы. S14 (watchlist_cluster) тоже можно, но в диалоге он не отмечен: смарт-мани
# в «шумном» контракте — как раз то, что стоит увидеть.
MUTABLE_SIGNALS: tuple[str, ...] = (
    "contract_activity", "mint_erc20", "mint_erc721", "approval_spike", "identical_deposits", "new_pool",
    "fresh_wallet_cluster", "watchlist_first_touch", "dormant_wallet", "watchlist_cluster",
)
DEFAULT_MUTE_SIGNALS: tuple[str, ...] = tuple(s for s in MUTABLE_SIGNALS if s != "watchlist_cluster")
# Админ-события, флеш-займы, ликвидации и снятие ликвидности — ради них монитор и работает. У gas_spike контракт —
# сеть целиком, у inscriptions — «протокол:тикер», а не адрес: глушить на странице нечего.
NEVER_MUTED: frozenset[str] = frozenset(SIGNALS) - frozenset(MUTABLE_SIGNALS)
DURATION_PRESETS: tuple[int | None, ...] = (3600, 86400, 604800, None)
MIN_DURATION_SEC = 60
MAX_DURATION_SEC = 31_536_000
NOTE_MAX = 200
HISTORY_SEC = 7 * 86400
KEEP: Any = object()          # «поле не менять» в MuteService.update: None там значит «навсегда» и «без заметки»

_ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
_ALERT_ID_RE = re.compile(r"^[0-9a-f]{32}$")


@dataclass(frozen=True)
class Verdict:
    reason: str      # ignore | mute
    detail: str


class MuteError(ValueError):
    """Неверный ввод со страницы; текст показывается человеку."""


class MuteNotFound(LookupError):
    pass


def term_text(until_ts: int | None) -> str:
    if until_ts is None:
        return "навсегда"
    return "до " + datetime.fromtimestamp(until_ts).strftime("%d.%m %H:%M")


def normalize_address(value: Any) -> str:
    if not isinstance(value, str) or not _ADDRESS_RE.match(value):
        raise MuteError("адрес контракта: нужен 0x и 40 hex-символов")
    return value.lower()


def normalize_signals(signals: Any) -> tuple[str, ...]:
    if signals is None:
        return DEFAULT_MUTE_SIGNALS
    if isinstance(signals, (str, bytes)) or not isinstance(signals, (list, tuple)):
        raise MuteError("сигналы: нужен список")
    if not all(isinstance(s, str) for s in signals):
        raise MuteError("сигналы: нужен список строк")
    chosen = set(signals)
    if not chosen:
        raise MuteError("выберите хотя бы один сигнал")
    never = sorted(s for s in chosen if s in NEVER_MUTED)
    if never:
        raise MuteError(f"не глушатся никогда: {', '.join(never)}")
    unknown = sorted(str(s) for s in chosen if s not in MUTABLE_SIGNALS)
    if unknown:
        raise MuteError(f"неизвестные сигналы: {', '.join(unknown)}")
    return tuple(s for s in MUTABLE_SIGNALS if s in chosen)


def until_from(duration_sec: Any, now: int) -> int | None:
    if duration_sec is None:
        return None
    if isinstance(duration_sec, bool) or not isinstance(duration_sec, int):
        raise MuteError("срок: целое число секунд или null (навсегда)")
    if not MIN_DURATION_SEC <= duration_sec <= MAX_DURATION_SEC:
        raise MuteError(f"срок: от {MIN_DURATION_SEC} до {MAX_DURATION_SEC} с или навсегда")
    return now + duration_sec


def normalize_note(note: Any) -> str | None:
    if note is None:
        return None
    if not isinstance(note, str):
        raise MuteError("заметка должна быть текстом")
    note = note.strip()
    if len(note) > NOTE_MAX:
        raise MuteError(f"заметка длиннее {NOTE_MAX} символов")
    return note or None


def normalize_alert_id(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str) or not _ALERT_ID_RE.match(value):
        raise MuteError("id алерта: 32 hex-символа")
    return value


class Blocklist:
    """Глушение одной сети: правила config.yaml, их выключения со страницы и действующие глушения."""

    def __init__(self, chain: str, rules: Iterable[IgnoreRule] = (), *, clock: Callable[[], float] = time.time):
        self.chain = chain
        self._clock = clock
        self._rules = list(rules)
        self._static = IgnoreList(self._rules)
        self._disabled: set[str] = set()
        self._mutes: dict[str, Mute] = {}

    # --- правила config.yaml ---------------------------------------------------------------------------------

    @property
    def rules(self) -> list[IgnoreRule]:
        return list(self._rules)

    def rule_for(self, contract: str) -> IgnoreRule | None:
        address = (contract or "").lower()
        return next((r for r in self._rules if r.address == address), None)

    def label_of(self, contract: str) -> str | None:
        return self._static.label_of(contract)

    def set_disabled(self, contracts: Iterable[str]) -> None:
        self._disabled = {c.lower() for c in contracts}

    def disable(self, contract: str) -> None:
        self._disabled.add(contract.lower())

    def enable(self, contract: str) -> None:
        self._disabled.discard(contract.lower())

    def is_disabled(self, contract: str) -> bool:
        return (contract or "").lower() in self._disabled

    def ignored_by_rule(self, contract: str, signal: str) -> bool:
        address = (contract or "").lower()
        return address not in self._disabled and self._static.blocks(address, signal)

    # --- глушения --------------------------------------------------------------------------------------------

    def put(self, mute: Mute) -> None:
        self._mutes[mute.contract] = mute

    def remove(self, contract: str, mute_id: str | None = None) -> None:
        address = (contract or "").lower()
        current = self._mutes.get(address)
        if current is not None and (mute_id is None or current.id == mute_id):
            del self._mutes[address]

    def mute_of(self, contract: str, now: float | None = None) -> Mute | None:
        mute = self._mutes.get((contract or "").lower())
        now = self._clock() if now is None else now
        return mute if mute is not None and mute.is_active(now) else None

    def active_mutes(self, now: float | None = None) -> list[Mute]:
        now = self._clock() if now is None else now
        return [m for m in self._mutes.values() if m.is_active(now)]

    # --- проверка --------------------------------------------------------------------------------------------

    def verdict(self, contract: str, signal: str, now: float | None = None) -> Verdict | None:
        if self.ignored_by_rule(contract, signal):
            found = self.rule_for(contract)
            detail = (found.label or found.note) if found is not None else ""
            return Verdict("ignore", detail or "правило config.yaml")
        if signal in NEVER_MUTED:
            # Страница такое не запишет, но база правится и руками: главное правило держится и здесь.
            return None
        mute = self.mute_of(contract, now)
        if mute is None or signal not in mute.signals:
            return None
        return Verdict("mute", term_text(mute.until_ts) + (f" · {mute.note}" if mute.note else ""))


class MuteService:
    """Правки со страницы: проверка ввода, запись в базу, затем память."""

    def __init__(self, repo: MutesRepo, blocklists: Mapping[str, Blocklist], *, clock: Callable[[], float] = time.time):
        self._repo = repo
        self._blocklists = dict(blocklists)
        self._clock = clock

    @property
    def chains(self) -> list[str]:
        return list(self._blocklists)

    def blocklist(self, chain: Any) -> Blocklist:
        blocklist = self._blocklists.get(chain) if isinstance(chain, str) else None
        if blocklist is None:
            raise MuteError(f"сеть {chain!r} не включена: {', '.join(self._blocklists)}")
        return blocklist

    async def load(self) -> None:
        """Старт: действующие глушения и выключенные правила — в память, выключения — в лог."""
        now = self._clock()
        for mute in await self._repo.active(now):
            if mute.chain in self._blocklists:
                self._blocklists[mute.chain].put(mute)
        overrides = await self._repo.overrides()
        for chain, blocklist in self._blocklists.items():
            mine = [o for o in overrides if o.chain == chain]
            blocklist.set_disabled(o.contract for o in mine)
            for override in mine:
                found = blocklist.rule_for(override.contract)
                if found is None:
                    log.info("[%s] выключение правила ignore для %s устарело: в config.yaml его больше нет",
                             chain, override.contract)
                else:
                    log.warning("[%s] правило ignore %s (%s) выключено со страницы: алерты по нему идут", chain,
                                override.contract, found.label or ", ".join(found.signals) or "все сигналы")
        active = sum(len(b.active_mutes(now)) for b in self._blocklists.values())
        if active:
            log.info("глушение со страницы: действует %d", active)

    async def mute(self, *, chain: Any, contract: Any, duration_sec: Any, signals: Any = None, note: Any = None,
                   alert_id: Any = None) -> Mute:
        blocklist = self.blocklist(chain)
        now = int(self._clock())
        mute = Mute(id=uuid.uuid4().hex, chain=blocklist.chain, contract=normalize_address(contract),
                    signals=normalize_signals(signals), until_ts=until_from(duration_sec, now),
                    note=normalize_note(note), alert_id=normalize_alert_id(alert_id), created_at=now, updated_at=now)
        await self._repo.replace(mute)
        blocklist.put(mute)
        log.info("[%s] %s заглушён %s: %s", mute.chain, mute.contract, term_text(mute.until_ts), ", ".join(mute.signals))
        return mute

    async def _active_by_id(self, mute_id: Any) -> Mute:
        current = await self._repo.get(mute_id) if isinstance(mute_id, str) else None
        if current is None or current.chain not in self._blocklists:
            raise MuteNotFound(f"глушения {mute_id!r} нет")
        if not current.is_active(self._clock()):
            raise MuteError("глушение уже не действует: заглушите заново")
        return current

    async def update(self, mute_id: Any, *, duration_sec: Any = KEEP, signals: Any = None, note: Any = KEEP) -> Mute:
        current = await self._active_by_id(mute_id)
        now = int(self._clock())
        changed = replace(current, updated_at=now)
        if duration_sec is not KEEP:
            changed = replace(changed, until_ts=until_from(duration_sec, now))
        if signals is not None:
            changed = replace(changed, signals=normalize_signals(signals))
        if note is not KEEP:
            changed = replace(changed, note=normalize_note(note))
        await self._repo.save(changed)
        self._blocklists[changed.chain].put(changed)
        log.info("[%s] %s: глушение изменено — %s: %s", changed.chain, changed.contract, term_text(changed.until_ts),
                 ", ".join(changed.signals))
        return changed

    async def unmute(self, mute_id: Any) -> Mute:
        current = await self._active_by_id(mute_id)
        now = int(self._clock())
        removed = replace(current, removed_at=now, updated_at=now)
        await self._repo.save(removed)
        self._blocklists[removed.chain].remove(removed.contract, removed.id)
        log.info("[%s] %s: глушение снято со страницы", removed.chain, removed.contract)
        return removed

    async def active(self) -> list[Mute]:
        return [m for m in await self._repo.active(self._clock()) if m.chain in self._blocklists]

    async def history(self) -> list[Mute]:
        now = self._clock()
        return [m for m in await self._repo.ended_since(now - HISTORY_SEC, now) if m.chain in self._blocklists]

    async def disable_rule(self, chain: Any, contract: Any, note: Any = None) -> None:
        blocklist = self.blocklist(chain)
        address = normalize_address(contract)
        if blocklist.rule_for(address) is None:
            raise MuteNotFound(f"в config.yaml нет правила ignore для {address} в сети {blocklist.chain}")
        await self._repo.disable_rule(blocklist.chain, address, normalize_note(note), self._clock())
        blocklist.disable(address)
        log.warning("[%s] правило ignore %s выключено со страницы", blocklist.chain, address)

    async def enable_rule(self, chain: Any, contract: Any) -> None:
        blocklist = self.blocklist(chain)
        address = normalize_address(contract)
        if not await self._repo.enable_rule(blocklist.chain, address):
            raise MuteNotFound(f"правило {address} в сети {blocklist.chain} не выключено")
        blocklist.enable(address)
        log.info("[%s] правило ignore %s снова действует", blocklist.chain, address)

    async def overrides(self) -> list[IgnoreOverride]:
        return [o for o in await self._repo.overrides() if o.chain in self._blocklists]

    async def cleanup(self) -> int:
        return await self._repo.delete_ended_before(self._clock() - HISTORY_SEC)
