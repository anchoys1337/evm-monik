"""Страница над монитором одним объектом.

Сервер (server.py) знает только Console, Console не знает об HTTP: методы принимают значения запроса как есть
(строки query, разобранное JSON-тело), проверяют их и отдают словари для JSON. Неверный ввод — ConsoleError с кодом
и текстом для человека. Чтения идут через соединение только на чтение, правки — через сервисы с записью в базу.
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any, Awaitable, Callable, Iterable, TypeVar

from monitor.alerts.repeats import MAX_REPEAT_SEC, RepeatPolicy, estimate_sends, validate_interval
from monitor.config_schema import SIGNALS, IgnoreRule
from monitor.drops import DROP_REASONS, DropLog
from monitor.mutes import (DEFAULT_MUTE_SIGNALS, DURATION_PRESETS, KEEP, MAX_DURATION_SEC, MIN_DURATION_SEC,
                           MUTABLE_SIGNALS, NEVER_MUTED, NOTE_MAX, Blocklist, MuteError, MuteNotFound, MuteService)
from monitor.rpc.stats import RpcStats
from monitor.settings import AppConfig
from monitor.store.db import Database
from monitor.store.mutes import Mute
from monitor.store.signal_settings import SignalSettingsRepo
from monitor.web import queries
from monitor.web.logbuffer import LEVELS, LogBuffer

log = logging.getLogger("monitor.web")

T = TypeVar("T")

HOUR = 3600
FEED_LIMIT = 100
NOISY_LIMIT = 50
MAX_LIMIT = 200
LOG_LIMIT = 500
MAX_LOG_LIMIT = 1000
CARD_ALERTS = 50
QUERY_MAX = 100
LAG_OK_SEC = 120          # зелёная точка сети
LAG_WARN_SEC = 600        # жёлтая; дальше — красная
_ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
_INT_RE = re.compile(r"^-?\d{1,15}$")


class ConsoleError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


def _int(value: Any, name: str, *, default: int | None, lo: int, hi: int) -> int:
    if value is None or value == "":
        if default is None:
            raise ConsoleError(400, f"{name}: обязательный параметр")
        return default
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ConsoleError(400, f"{name}: нужно целое число")
    if isinstance(value, str):
        if not _INT_RE.match(value.strip()):
            raise ConsoleError(400, f"{name}: нужно целое число")
        value = int(value.strip())
    if not lo <= value <= hi:
        raise ConsoleError(400, f"{name}: от {lo} до {hi}")
    return value


def _fields(body: Any, *, allowed: set[str], required: Iterable[str] = ()) -> dict[str, Any]:
    if not isinstance(body, dict):
        raise ConsoleError(400, "тело запроса — JSON-объект")
    extra = sorted(set(body) - allowed)
    if extra:
        raise ConsoleError(400, f"лишние поля: {', '.join(map(str, extra))}")
    missing = sorted(set(required) - set(body))
    if missing:
        raise ConsoleError(400, f"не хватает полей: {', '.join(missing)}")
    return body


class Console:
    def __init__(self, *, cfg: AppConfig, reader: Database, mutes: MuteService, policy: RepeatPolicy,
                 settings: SignalSettingsRepo, drops: DropLog | None = None, logs: LogBuffer | None = None,
                 pipeline: Any | None = None, stats: RpcStats | None = None, port: int = 8766,
                 clock: Callable[[], float] = time.time):
        self.cfg = cfg
        self.reader = reader
        self.mutes = mutes
        self.policy = policy
        self.settings = settings
        self.drops = drops
        self.logs = logs
        self.pipeline = pipeline       # присваивается после привязки порта: ссылкам «Заглушить» нужен порт
        self.stats = stats
        self.port = port
        self._clock = clock
        self._chains = {chain.slug: chain for chain in cfg.chains}
        self.started_at = clock()

    # --- проверка значений ----------------------------------------------------------------------------------

    def _chain(self, value: Any) -> str:
        if not isinstance(value, str) or value not in self._chains:
            raise ConsoleError(400, f"сеть {value!r} не включена")
        return value

    @staticmethod
    def _address(value: Any) -> str:
        if not isinstance(value, str) or not _ADDRESS_RE.match(value):
            raise ConsoleError(400, "адрес контракта: 0x и 40 hex-символов")
        return value.lower()

    @staticmethod
    def _signal(value: Any) -> str:
        if not isinstance(value, str) or value not in SIGNALS:
            raise ConsoleError(400, f"неизвестный сигнал {value!r}")
        return value

    def _blocklist(self, chain: str) -> Blocklist | None:
        return self.mutes.blocklist(chain) if chain in self.mutes.chains else None

    @staticmethod
    async def _call(action: Awaitable[T]) -> T:
        try:
            return await action
        except MuteNotFound as exc:
            raise ConsoleError(404, str(exc)) from None
        except MuteError as exc:
            raise ConsoleError(400, str(exc)) from None

    async def _labels(self, pairs: Iterable[tuple[str, str]], now: float) -> dict[tuple[str, str], str]:
        wanted = set(pairs)
        labels = await queries.latest_labels(self.reader, wanted, now=now) if wanted else {}
        for chain, contract in wanted:
            blocklist = self._blocklist(chain)
            rule_label = blocklist.label_of(contract) if blocklist is not None else None
            if rule_label:
                labels[(chain, contract)] = rule_label
        return labels

    @staticmethod
    def _mute_dict(mute: Mute, now: float, label: str | None) -> dict[str, Any]:
        return {"id": mute.id, "chain": mute.chain, "contract": mute.contract, "label": label,
                "signals": list(mute.signals), "until_ts": mute.until_ts, "note": mute.note, "alert_id": mute.alert_id,
                "created_at": mute.created_at, "updated_at": mute.updated_at, "removed_at": mute.removed_at,
                "ended_at": mute.ended_at(now)}

    @staticmethod
    def _rule_dict(chain: str, rule: IgnoreRule, blocklist: Blocklist, drops_24h: int | None) -> dict[str, Any]:
        return {"chain": chain, "contract": rule.address, "label": rule.label or None, "note": rule.note or None,
                "signals": list(rule.signals), "disabled": blocklist.is_disabled(rule.address),
                "drops_24h": drops_24h}

    async def _mute_view(self, mute: Mute) -> dict[str, Any]:
        now = self._clock()
        labels = await self._labels({(mute.chain, mute.contract)}, now)
        return self._mute_dict(mute, now, labels.get((mute.chain, mute.contract)))

    # --- чтения ---------------------------------------------------------------------------------------------

    def meta(self) -> dict[str, Any]:
        return {
            "port": self.port,
            "chains": [{"slug": slug, "name": chain.cfg.name,
                        "explorer": {"tx": chain.cfg.explorer.tx, "address": chain.cfg.explorer.address}}
                       for slug, chain in self._chains.items()],
            "signals": {"all": sorted(SIGNALS), "mutable": list(MUTABLE_SIGNALS),
                        "default": list(DEFAULT_MUTE_SIGNALS), "never": sorted(NEVER_MUTED)},
            "durations": list(DURATION_PRESETS),
            "limits": {"note": NOTE_MAX, "min_duration_sec": MIN_DURATION_SEC, "max_duration_sec": MAX_DURATION_SEC,
                       "max_repeat_sec": MAX_REPEAT_SEC},
            "reasons": list(DROP_REASONS),
            "log_levels": list(LEVELS),
        }

    async def alerts(self, *, chain: Any = None, signal: Any = None, contract: Any = None, q: Any = None,
                     before: Any = None, since: Any = None, limit: Any = None) -> dict[str, Any]:
        cursor = None
        if before:
            cursor = queries.parse_cursor(before) if isinstance(before, str) else None
            if cursor is None:
                raise ConsoleError(400, "before: курсор вида <время>:<id>")
        if q is not None and (not isinstance(q, str) or len(q) > QUERY_MAX):
            raise ConsoleError(400, f"поиск: строка до {QUERY_MAX} символов")
        return await queries.feed(
            self.reader,
            chain=self._chain(chain) if chain else None,
            signal=self._signal(signal) if signal else None,
            contract=self._address(contract) if contract else None,
            q=(q or "").strip() or None,
            before=cursor,
            since=_int(since, "since", default=0, lo=0, hi=10**11) if since not in (None, "") else None,
            limit=_int(limit, "limit", default=FEED_LIMIT, lo=1, hi=MAX_LIMIT),
        )

    async def noisy(self, *, hours: Any = None, limit: Any = None) -> dict[str, Any]:
        now = self._clock()
        hours = _int(hours, "hours", default=24, lo=1, hi=168)
        rows = await queries.noisy(self.reader, now=now, hours=hours,
                                   limit=_int(limit, "limit", default=NOISY_LIMIT, lo=1, hi=MAX_LIMIT))
        labels = await self._labels({(r["chain"], r["contract"]) for r in rows}, now)
        for row in rows:
            key = (row["chain"], row["contract"])
            blocklist = self._blocklist(row["chain"])
            mute = blocklist.mute_of(row["contract"], now) if blocklist is not None else None
            rule = blocklist.rule_for(row["contract"]) if blocklist is not None else None
            row["label"] = labels.get(key)
            row["mute"] = self._mute_dict(mute, now, row["label"]) if mute is not None else None
            row["rule"] = self._rule_dict(row["chain"], rule, blocklist, None) if rule is not None else None
        return {"hours": hours, "contracts": rows}

    async def mutes_view(self) -> dict[str, Any]:
        now = self._clock()
        active = await self.mutes.active()
        history = await self.mutes.history()
        counts, complete = await queries.ignore_drops_by_contract(self.reader, now=now)
        rules = [self._rule_dict(chain, rule, self.mutes.blocklist(chain), counts.get((chain, rule.address), 0))
                 for chain in self.mutes.chains for rule in self.mutes.blocklist(chain).rules]
        stale = [{"chain": o.chain, "contract": o.contract, "note": o.note, "disabled_at": o.disabled_at}
                 for o in await self.mutes.overrides() if self.mutes.blocklist(o.chain).rule_for(o.contract) is None]
        labels = await self._labels({(m.chain, m.contract) for m in [*active, *history]}, now)
        return {
            "active": [self._mute_dict(m, now, labels.get((m.chain, m.contract))) for m in active],
            "history": [self._mute_dict(m, now, labels.get((m.chain, m.contract))) for m in history],
            "rules": rules,
            "stale_overrides": stale,
            "drops_24h_complete": complete,
        }

    def _repeat_row(self, signal: str, counts: dict[str, dict[str, int]]) -> dict[str, Any]:
        interval, source = self.policy.interval_of(signal)
        seen = counts.get(signal, {"messages": 0, "repeats": 0})
        return {"signal": signal, "messages_24h": seen["messages"], "repeats_24h": seen["repeats"],
                "interval_sec": interval, "source": source, "config_sec": self.policy.config_value(signal),
                "default_sec": self.policy.default_sec}

    async def repeats(self) -> dict[str, Any]:
        counts = await queries.signal_counts(self.reader, now=self._clock())
        ordered = sorted(SIGNALS, key=lambda s: (-counts.get(s, {}).get("messages", 0), s))
        return {"signals": [self._repeat_row(s, counts) for s in ordered], "max_sec": MAX_REPEAT_SEC}

    async def estimate(self, signal: Any, interval_sec: Any) -> dict[str, Any]:
        signal = self._signal(signal)
        interval = _int(interval_sec, "interval_sec", default=None, lo=0, hi=MAX_REPEAT_SEC)
        times = await queries.send_times(self.reader, signal, now=self._clock())
        current, _ = self.policy.interval_of(signal)
        result = {"signal": signal, "interval_sec": interval, "current_sec": current,
                  "sent_24h": sum(len(t) for t in times.values())}
        if interval < current:
            return {**result, "estimate": None, "note": "сообщений станет больше, по истории не оценить"}
        return {**result, "estimate": sum(estimate_sends(t, interval) for t in times.values()), "note": None}

    async def drops_view(self, *, hours: Any = None, chain: Any = None, contract: Any = None, signal: Any = None,
                         reason: Any = None, limit: Any = None) -> dict[str, Any]:
        if reason and reason not in DROP_REASONS:
            raise ConsoleError(400, f"причина: {', '.join(DROP_REASONS)}")
        now = self._clock()
        hours = _int(hours, "hours", default=24, lo=1, hi=168)
        result = await queries.drops(
            self.reader, now=now, hours=hours, chain=self._chain(chain) if chain else None,
            contract=self._address(contract) if contract else None, signal=self._signal(signal) if signal else None,
            reason=reason or None, limit=_int(limit, "limit", default=100, lo=1, hi=MAX_LIMIT))
        labels = await self._labels({(g["chain"], g["contract"]) for g in result["groups"]}, now)
        for group in result["groups"]:
            group["label"] = labels.get((group["chain"], group["contract"]))
        return {**result, "hours": hours, "pending": self.drops.pending if self.drops else 0,
                "lost": self.drops.lost if self.drops else 0}

    async def contract(self, chain: Any, contract: Any) -> dict[str, Any]:
        slug = self._chain(chain)
        address = self._address(contract)
        now = self._clock()
        blocklist = self._blocklist(slug)
        alerts = (await queries.feed(self.reader, chain=slug, contract=address, limit=CARD_ALERTS))["alerts"]
        dropped = await queries.drops(self.reader, now=now, hours=168, chain=slug, contract=address, limit=MAX_LIMIT)
        label = (await self._labels({(slug, address)}, now)).get((slug, address))
        rule = blocklist.rule_for(address) if blocklist is not None else None
        mute = blocklist.mute_of(address, now) if blocklist is not None else None
        explorer = self._chains[slug].cfg.explorer.address.format(address)
        return {
            "chain": slug, "chain_name": self._chains[slug].cfg.name, "contract": address, "label": label,
            "explorer_url": explorer if explorer.startswith(("https://", "http://")) else None,
            "links": next((a["links"] for a in alerts if a["links"]), {}),
            "mute": self._mute_dict(mute, now, label) if mute is not None else None,
            "rule": self._rule_dict(slug, rule, blocklist, None) if rule is not None else None,
            "alerts": alerts,
            "drops": dropped["groups"],
        }

    def logs_view(self, *, after: Any = None, level: Any = None, limit: Any = None) -> dict[str, Any]:
        after = _int(after, "after", default=0, lo=0, hi=10**12)
        limit = _int(limit, "limit", default=LOG_LIMIT, lo=1, hi=MAX_LOG_LIMIT)
        if level and (not isinstance(level, str) or level.upper() not in LEVELS):
            raise ConsoleError(400, f"level: {', '.join(LEVELS)}")
        if self.logs is None:
            return {"lines": [], "last_seq": 0, "enabled": False}
        return {"lines": self.logs.since(after, limit=limit, level=level or None), "last_seq": self.logs.last_seq,
                "enabled": True}

    async def state(self) -> dict[str, Any]:
        now = self._clock()
        states = await queries.chain_states(self.reader)
        chains = []
        for slug, chain in self._chains.items():
            item: dict[str, Any] = {"slug": slug, "name": chain.cfg.name, "ingest": sorted(chain.ingest),
                                    "realtime_only": chain.cfg.realtime_only, "head_block": None, "last_block": None,
                                    "lag_blocks": None, "lag_sec": None, "updated_ago_sec": None, "status": "bad"}
            row = states.get(slug)
            if row is not None:
                head_block = row["head_block"] if row["head_block"] is not None else row["last_processed_block"]
                head_ts = row["head_ts"] if row["head_ts"] is not None else row["last_processed_ts"]
                lag_sec = max(0, head_ts - row["last_processed_ts"])
                updated_ago = max(0, int(now - row["updated_at"]))
                # Застывший ingest не двигает и голову: отставание по блокам нулевое, а данные старые.
                staleness = max(lag_sec, updated_ago)
                item.update(head_block=row["head_block"], last_block=row["last_processed_block"],
                            lag_blocks=max(0, head_block - row["last_processed_block"]), lag_sec=lag_sec,
                            updated_ago_sec=updated_ago,
                            status="ok" if staleness <= LAG_OK_SEC else "warn" if staleness <= LAG_WARN_SEC else "bad")
            if self.stats is not None:
                item["rpc"] = {"total": self.stats.total_since_start(slug), "per_day": round(self.stats.per_day(slug)),
                               "window_errors": self.stats.window_errors(slug)}
            chains.append(item)
        workers = self.pipeline.workers if self.pipeline is not None else []
        sinks = [{"name": w.name, "queue": w.queue_size, "sent": w.stats.sent, "failed": w.stats.failed,
                  "last_status": w.stats.last_status, "last_at": w.stats.last_at, "last_error": w.stats.last_error}
                 for w in workers]
        blocklists = [self.mutes.blocklist(chain) for chain in self.mutes.chains]
        return {
            "now": now, "started_at": self.started_at, "uptime_sec": int(now - self.started_at), "port": self.port,
            "chains": chains,
            "sinks": sinks,
            "mutes": {"active": sum(len(b.active_mutes(now)) for b in blocklists),
                      "disabled_rules": sum(1 for b in blocklists for r in b.rules if b.is_disabled(r.address))},
            "drops": {"last_hour": self.drops.recent(now) if self.drops else {},
                      "pending": self.drops.pending if self.drops else 0, "lost": self.drops.lost if self.drops else 0},
            "alerts_last_hour": await queries.count_alerts_since(self.reader, now - HOUR),
        }

    # --- правки ---------------------------------------------------------------------------------------------

    async def mute(self, body: Any) -> dict[str, Any]:
        data = _fields(body, allowed={"chain", "contract", "duration_sec", "signals", "note", "alert_id"},
                       required=("chain", "contract", "duration_sec"))
        mute = await self._call(self.mutes.mute(chain=data["chain"], contract=data["contract"],
                                                duration_sec=data["duration_sec"], signals=data.get("signals"),
                                                note=data.get("note"), alert_id=data.get("alert_id")))
        return {"mute": await self._mute_view(mute)}

    async def update_mute(self, mute_id: str, body: Any) -> dict[str, Any]:
        data = _fields(body, allowed={"duration_sec", "signals", "note"})
        if not data:
            raise ConsoleError(400, "нечего менять: нужен срок, сигналы или заметка")
        mute = await self._call(self.mutes.update(
            mute_id, duration_sec=data["duration_sec"] if "duration_sec" in data else KEEP,
            signals=data.get("signals"), note=data["note"] if "note" in data else KEEP))
        return {"mute": await self._mute_view(mute)}

    async def unmute(self, mute_id: str) -> dict[str, Any]:
        mute = await self._call(self.mutes.unmute(mute_id))
        return {"mute": await self._mute_view(mute)}

    async def disable_rule(self, chain: Any, contract: Any, body: Any) -> dict[str, Any]:
        data = _fields(body, allowed={"note"})
        await self._call(self.mutes.disable_rule(chain, contract, data.get("note")))
        return {"disabled": True}

    async def enable_rule(self, chain: Any, contract: Any) -> dict[str, Any]:
        await self._call(self.mutes.enable_rule(chain, contract))
        return {"disabled": False}

    async def set_repeat(self, signal: Any, body: Any) -> dict[str, Any]:
        signal = self._signal(signal)
        data = _fields(body, allowed={"interval_sec"}, required=("interval_sec",))
        try:
            seconds = validate_interval(data["interval_sec"])
        except ValueError as exc:
            raise ConsoleError(400, str(exc)) from None
        await self.settings.set(signal, seconds, self._clock())
        self.policy.set_page(signal, seconds)
        log.info("интервал повторов %s: %d с (со страницы)", signal, seconds)
        return self._repeat_row(signal, await queries.signal_counts(self.reader, now=self._clock()))

    async def clear_repeat(self, signal: Any) -> dict[str, Any]:
        signal = self._signal(signal)
        await self.settings.delete(signal)
        self.policy.clear_page(signal)
        log.info("интервал повторов %s: сброшен к config.yaml", signal)
        return self._repeat_row(signal, await queries.signal_counts(self.reader, now=self._clock()))
