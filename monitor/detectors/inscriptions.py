"""S15 inscriptions: майнинг инскрипций — много адресов за час минтят один тикер текстом «data:,{json}» в calldata.

Живой случай 2026-12-07: EQC-20 QNTM (21 млн, PoW в браузере, минт — транзакция самому себе) — 28 тыс. транзакций
с 12:16 до 16:02 UTC, 1 871 адрес в пиковый час. Монитор промолчал: все его сигналы считают по контракту (адрес вызова
или эмитент лога), а у инскрипции нет ни контракта, ни логов, и каждый майнер — свой «получатель». gas_spike в 14:18
и 14:41 сработал, но виновником назвал минт NFT: инскрипции по ~24 тыс. газа размазаны по тысячам адресов.

Счёт — в памяти, на батчах block path, без запросов к сети и к таблице событий: скользящее окно `window_sec` по паре
(протокол, тикер), разные отправители минтов — «майнеры». Порог `min_miners` —
50 за час. На волне QNTM он сработал бы в 12:48, за три часа до конца выпуска; вне волны таких адресов было не больше
двух в час. Дальше сообщение приходит, когда майнеров стало в `growth` раз больше, чем в прошлом (50 → 100 → 200 …).
Прошлый уровень после перезапуска берётся из таблицы alerts, поэтому та же волна заново не приходит; через
`renotify_after_sec` он забывается. Само окно после перезапуска пустое и набирается заново.

Сайта и X у инскрипции в сети нет, выпуск бывает только в деплое, а его может не быть вовсе (ink-20 INKS,
2026-12-23). Поэтому карточка говорит, сколько заминчено с первого увиденного минта, какая награда сейчас, и ведёт на
свежие посты в X (monitor/x_search.py).

Нужен ingest=block: calldata приходит с транзакциями блока, на logs-сетях её нет.
"""

from __future__ import annotations

import logging
from collections import Counter, deque
from dataclasses import dataclass, field
from decimal import Decimal
from itertools import islice
from typing import Iterable, NamedTuple, TypeVar

from monitor.alerts.cards import inscription_card
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.inscriptions import Inscription, parse_inscription, quantity
from monitor.market import coin
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.text import plural
from monitor.x_search import X_SEARCH, inscription_search

T = TypeVar("T")
log = logging.getLogger("monitor.detectors.inscriptions")

# Потолки памяти против мусора в чужом calldata. На QNTM в пиковый час было 20 тыс. минтов одного тикера.
MINTS_MAX = 100_000     # минтов одного тикера в окне: сверх — забываются самые старые
TICKS_MAX = 10_000      # тикеров в окне: новые сверх потолка не считаются, пока старые не выйдут из окна
TOKENS_MAX = 10_000     # тикеров, у которых помнятся деплой и сколько заминчено
AMOUNTS_MAX = 1_000     # разных размеров награды у одного тикера
RECENT_MINTS = 20       # по стольким последним минтам видно, какие награда и цена сейчас
RARE_SHARE = 0.01       # размер награды реже — мусор: индексер его не зачтёт, а «999999999999» затёр бы весь счёт


def _common(values: Iterable[T]) -> T | None:
    top = Counter(values).most_common(1)
    return top[0][0] if top else None


def _minutes(first_ts: int, last_ts: int) -> int:
    return max(1, round((last_ts - first_ts) / 60))


class _Mint(NamedTuple):
    ts: int
    miner: str
    tx: str
    amt: str | None
    wei: int


@dataclass
class _Wave:
    """Минты одного тикера за окно, по порядку, и счётчик майнеров, чтобы выход из окна был O(1)."""

    protocol: str
    tick: str
    mints: deque[_Mint] = field(default_factory=deque)
    miners: Counter[str] = field(default_factory=Counter)
    last: Inscription | None = None

    def add(self, mint: _Mint, ins: Inscription) -> None:
        self.mints.append(mint)
        self.miners[mint.miner] += 1
        self.last = ins
        if len(self.mints) > MINTS_MAX:
            self._drop_oldest()

    def expire(self, cutoff: int) -> None:
        while self.mints and self.mints[0].ts < cutoff:
            self._drop_oldest()

    def _drop_oldest(self) -> None:
        miner = self.mints.popleft().miner
        self.miners[miner] -= 1
        if not self.miners[miner]:
            del self.miners[miner]

    def rewards(self) -> tuple[str | None, str | None]:
        """(сколько дают за минт сейчас, сколько давали до этого). До этого — None, если награда не менялась."""
        amounts = [mint.amt for mint in self.mints if mint.amt]
        now = _common(amounts[-RECENT_MINTS:])
        # Назад такими же кусками: награда падает ступенями, и самая частая за час — не обязательно прошлая.
        for end in range(len(amounts) - RECENT_MINTS, RECENT_MINTS - 1, -RECENT_MINTS):
            before = _common(amounts[end - RECENT_MINTS:end])
            if before != now:
                return now, before
        return now, None

    def price(self) -> int:
        """Сколько wei отдают за минт сейчас; газ сюда не входит."""
        return _common(mint.wei for mint in islice(reversed(self.mints), RECENT_MINTS)) or 0


@dataclass
class _Token:
    """Тикер с тех пор, как монитор его увидел. Живёт дольше окна: выпуск идёт часами."""

    since: int | None = None                                # первый минт
    deploy: Inscription | None = None
    amounts: Counter[str] = field(default_factory=Counter)  # размер награды → сколько таких минтов

    def add(self, ts: int, amt: str | None) -> None:
        if self.since is None:
            self.since = ts
        if amt and (amt in self.amounts or len(self.amounts) < AMOUNTS_MAX):
            self.amounts[amt] += 1

    def minted(self) -> Decimal | None:
        """Сколько заявлено минтами. Зачёл ли их индексер, в сети не видно."""
        least = RARE_SHARE * self.amounts.total()
        sizes = [(quantity(amt), n) for amt, n in self.amounts.items() if n >= least]
        known = [size * n for size, n in sizes if size is not None]
        return sum(known, Decimal()) if known else None


class InscriptionsDetector(EventDetector):
    name = "inscriptions"
    signals = ("inscriptions",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, bucket_seconds: int = 300):
        super().__init__(cfg)
        self.chain = chain
        self._store = store
        self._bs = bucket_seconds
        self.window_sec = int(self.param("window_sec", 3600))
        self.min_miners = int(self.param("min_miners", 50))
        self.growth = float(self.param("growth", 2))
        self.renotify_after_sec = int(self.param("renotify_after_sec", 86400))
        self._waves: dict[str, _Wave] = {}
        self._levels: dict[str, tuple[int, int]] = {}      # ключ → (майнеров в прошлом сообщении, когда узнали)
        self._tokens: dict[str, _Token] = {}               # от давно не виденных к недавним
        self._warned_full = False

    @property
    def tracked(self) -> int:
        """Сколько тикеров сейчас в окне."""
        return len(self._waves)

    async def on_events(self, events: list[Event]) -> list[Alert]:
        if not events:
            return []
        touched: dict[str, None] = {}
        for ev in events:
            if ev.kind != 1 or not ev.inscription or not ev.tx_from:
                continue
            ins = parse_inscription(ev.inscription)
            if ins is None:
                continue
            if ins.op == "deploy":
                self._remember_deploy(ins)
            elif ins.op == "mint":
                wave = self._wave(ins)
                if wave is not None:
                    wave.add(_Mint(ev.block_ts, ev.tx_from, ev.tx_hash, ins.amt, int(ev.data or "0x0", 16)), ins)
                    self._token(ins.key).add(ev.block_ts, ins.amt)
                    touched[ins.key] = None
        # Время — блокчейна, по последнему событию батча: тогда replay считает то же, что live.
        now = max(ev.block_ts for ev in events)
        self._expire(now)
        alerts: list[Alert] = []
        for key in touched:
            wave = self._waves.get(key)
            if wave is None:
                continue
            alert = await self._alert_if_grown(key, wave, now)
            if alert is not None:
                alerts.append(alert)
        return alerts

    def _wave(self, ins: Inscription) -> _Wave | None:
        wave = self._waves.get(ins.key)
        if wave is not None:
            return wave
        if len(self._waves) >= TICKS_MAX:
            if not self._warned_full:
                log.warning("[%s] inscriptions: в окне уже %d тикеров, новые не считаются, пока старые не выйдут",
                            self.chain.slug, TICKS_MAX)
                self._warned_full = True
            return None
        self._warned_full = False
        wave = self._waves[ins.key] = _Wave(protocol=ins.protocol, tick=ins.tick)
        return wave

    def _token(self, key: str) -> _Token:
        token = self._tokens[key] = self._tokens.pop(key, None) or _Token()
        if len(self._tokens) > TOKENS_MAX:
            self._tokens.pop(next(iter(self._tokens)))
        return token

    def _remember_deploy(self, ins: Inscription) -> None:
        """Настоящий — первый: повторный деплой того же тикера индексеры не признают."""
        if not (ins.max or ins.lim):
            return
        token = self._token(ins.key)
        if token.deploy is None:
            token.deploy = ins

    def _expire(self, now: int) -> None:
        cutoff = now - self.window_sec
        for key in list(self._waves):
            wave = self._waves[key]
            wave.expire(cutoff)
            if not wave.mints:
                del self._waves[key]
        forgotten = now - self.renotify_after_sec
        for key in [k for k, (_, at) in self._levels.items() if at < forgotten]:
            del self._levels[key]

    async def _previous(self, key: str, now: int) -> int:
        """Сколько майнеров было в прошлом сообщении об этой волне за renotify_after_sec; 0 — сообщений не было."""
        known = self._levels.get(key)
        if known is not None:
            return known[0]
        # После перезапуска окно пустое, а сообщения о волне уже были: уровень — из таблицы alerts.
        try:
            stored = await self._store.alerts.max_value_in_window((self.chain.slug, key, self.signals[0]),
                                                                  since=now - self.renotify_after_sec)
        except Exception as exc:  # noqa: BLE001 — лучше повтор сообщения, чем пропущенная волна
            log.warning("[%s] inscriptions: прошлый уровень %s не прочитан: %s: %s", self.chain.slug, key,
                        type(exc).__name__, exc)
            return 0
        self._levels[key] = (int(stored), now)
        return int(stored)

    async def _alert_if_grown(self, key: str, wave: _Wave, now: int) -> Alert | None:
        miners = len(wave.miners)
        if miners < self.min_miners:
            return None
        previous = await self._previous(key, now)
        if previous and miners < previous * self.growth:
            return None
        self._levels[key] = (miners, now)
        return self._alert(key, wave, miners, previous, now)

    def _alert(self, key: str, wave: _Wave, miners: int, previous: int, now: int) -> Alert:
        first_ts, last_ts = wave.mints[0].ts, wave.mints[-1].ts
        minutes = _minutes(first_ts, last_ts)
        txs = len(wave.mints)
        token = self._token(key)
        reward, before = wave.rewards()
        wei = wave.price()
        price = f"{coin(wei / 10**18)} {self.chain.cfg.native_symbol}" if wei else "FREE"
        search = inscription_search(wave.protocol, wave.tick)
        examples = [mint.tx for mint in islice(reversed(wave.mints), 3)]
        card = inscription_card(protocol=wave.protocol, tick=wave.tick, miners=miners, txs=txs, minutes=minutes,
                                minted=token.minted(), minted_min=_minutes(token.since or first_ts, last_ts),
                                reward=reward, before=before, limit=token.deploy.max if token.deploy else None,
                                price=price, mined=wave.last is not None and wave.last.mined, search=search,
                                tx=examples[0])
        summary = f"{miners} {plural(miners, 'адрес', 'адреса', 'адресов')}, {txs} tx за {minutes} мин"
        if previous:
            summary += f" (было {previous}, вдвое больше)" if miners >= 2 * previous else f" (было {previous})"
        details = {"Майнеры": summary, "Выпуск": card.text()[1]}
        if reward is not None:
            details["За минт"] = f"{reward} {wave.tick}" + (f" (было {before})" if before else "")
        if token.deploy is not None:
            details["Деплой"] = " · ".join(f"{name} {value}" for name, value in (("max", token.deploy.max),
                                                                               ("lim", token.deploy.lim)) if value)
        if wave.last is not None and wave.last.fields:
            details["Поля calldata"] = ", ".join(wave.last.fields)
        log.info("[%s] inscriptions: %s — %d майнеров, %d tx за %d мин (в прошлом сообщении %d)", self.chain.slug,
                 key, miners, txs, minutes, previous)
        return Alert(
            chain=self.chain.slug, signal=self.signals[0], contract=key, bucket_start=now // self._bs * self._bs,
            bucket_seconds=self.window_sec, window_start=first_ts, metric="miners", value=float(miners),
            tx_hashes=examples, card=card, links={X_SEARCH: search},
            contract_label=f"{wave.protocol} · {wave.tick}",
            headline=f"{wave.protocol} {wave.tick} · {miners} {plural(miners, 'майнер', 'майнера', 'майнеров')} "
                     f"за {minutes} мин",
            details=details,
        )
