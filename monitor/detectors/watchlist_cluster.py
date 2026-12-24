"""S14 watchlist_cluster: сколько отслеживаемых кошельков зашло в один контракт за окно, и кто из них новый.

Порог — два кошелька (`min_wallets`): один зашедший — ещё не сигнал, а несколько
отслеживаемых адресов на одном контракте за час — уже согласованность. Дальше сообщение уходит на каждый новый
кошелёк: третий, пятый. Те же кошельки, продолжающие торговать контрактом, повторов не дают. Кого уже называли,
детектор берёт из таблицы alerts за `renotify_after_sec`, поэтому ни уход прошлого алерта из часового окна, ни
перезапуск монитора дубля не порождают. На боевых данных до этого правила 9 алертов из 31 были тем же составом
ровно через час.

Касания копятся в watchlist_touches на батчах событий, без запросов к сети: кошелёк виден как tx.from на block
path и как адрес в топиках лога на logs path. Два совпадения заходом не считаются:
- весь состав из одной транзакции — так выглядят перевод между нашими кошельками и раздача токена по адресам;
- вызов контракта, в той же транзакции которого двигался токен кошелька на другом контракте. Адрес вызова здесь —
  посредник (маркетплейс, SeaDrop, агрегатор), а проект — сам токен. Иначе двое наших, купивших разное через
  Seaport, «сошлись бы в Seaport». Посредники, которые сами эмитят Transfer (Blur Pool, NFT LP-позиций), так не
  отличить — они в ignore.

S6 watchlist_first_touch («этот кошелёк впервые здесь») в config.yaml выключен: каждое его сообщение повторял этот
сигнал.

`count_actions` — какие действия с
коллекцией засчитывают кошелёк: в боевом конфиге минт, покупка и продажа NFT. Кошелёк, который за окно только
торговал ERC-20, получил или отправил предмет без оплаты или просто вызвал контракт, в счёт и в сообщение не идёт.
Действия разбираются тем же wallet_actions, что пишет строки сообщения, поэтому счёт и текст не расходятся. Разбор
ходит в базу и на logs-сети в RPC (отправитель и value транзакции), поэтому он помнится, пока у кошельков кластера
не появилось новых касаний, а ответы RPC — для подсчёта и для сообщения разом.

Коллекция без вторички
глушится тем же фильтром, что минты, — monitor/nft_volume.py, строка watchlist_cluster
в nft_volume_filter.signals. За 07–11.12 из 26 сообщений прошли бы два: коллекция с объёмом 25.8 ETH и коллекция,
по которой OpenSea не дал объёма. У 21 объём был 0, почти все — минты на robinhood. С 2026-12-24 ждёт и коллекция, о
которой OpenSea ещё не знает: 21.12 так пришли три раздачи — кошелькам просто разослали свежие NFT.
"""

from __future__ import annotations

import logging
import time
from typing import Awaitable, Callable

from monitor.alerts.cards import WalletView, cluster_card, collection_name, real_name
from monitor.alerts.format import short_hash
from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.market import NFT_STANDARDS, Market, apply_market, market_of
from monitor.mint_link import MintLink, mint_link
from monitor.mint_progress import MintProgressView, apply_mint_progress
from monitor.models import Alert, Card, Event
from monitor.settings import ChainRuntime
from monitor.store import Store, WalletCluster, WatchlistEntry
from monitor.text import plural
from monitor.topics import topic0
from monitor.wallet_actions import ACTIONS, TxFacts, WalletActions, combined, wallet_actions

log = logging.getLogger("monitor.detectors.watchlist_cluster")


def _address_of(topic: str | None) -> str | None:
    return "0x" + topic[-40:] if topic else None


def _eth(wei: int) -> str:
    """wei в человеческий вид: 5000000000000000 → 0.005. Значащие нули справа не нужны."""
    from decimal import Decimal

    return format((Decimal(wei) / Decimal(10 ** 18)).normalize(), "f")


SHOWN_WALLETS = 10

# Сколько верить прочитанному watchlist: список заливает отдельный процесс (`import-watchlist`), и монитор
# должен увидеть добавленные кошельки без перезапуска. Цена — один короткий запрос к базе раз в минуту.
WATCHLIST_TTL_SEC = 60.0
TX_MEMO_SIZE = 2048     # ответов «отправитель и value» в памяти: факты транзакции не меняются, держать их дёшево


class WatchlistClusterDetector(EventDetector):
    name = "watchlist_cluster"
    signals = ("watchlist_cluster",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, bucket_seconds: int = 300,
                 clock: Callable[[], float] = time.time, tx_facts: Callable[[str], Awaitable[TxFacts]] | None = None,
                 recheck_sec: float = 900):
        super().__init__(cfg)
        self._clock = clock
        self.chain = chain
        self._store = store
        self._bs = bucket_seconds
        self.window_sec = int(self.param("window_sec", 3600))
        self.min_wallets = int(self.param("min_wallets", 2))
        self.renotify_after_sec = int(self.param("renotify_after_sec", 86400))  # сколько помнить названных
        self.max_alerts_per_tick = int(self.param("max_alerts_per_tick", 5))
        self.progress = bool(self.param("progress", True))      # прогресс минта, если контракт — NFT-коллекция
        self.count_actions = self._actions(self.param("count_actions", None))
        self._tx_facts = tx_facts
        self._counted_cache: dict[tuple, frozenset[str]] = {}
        self._tx_memo: dict[str, TxFacts] = {}
        self._watched: dict[str, WatchlistEntry] | None = None
        self._watched_at = 0.0
        self._warned_empty = False
        # Коллекция без вторички молчит, пока pipeline держит её ключ в карантине (alerts.suppress_cooldown_sec), а
        # потом объём проверяется снова: контракт → до какого времени (часы детектора) его не предлагать.
        self.recheck_sec = float(recheck_sec)
        self._held: dict[str, float] = {}

    @staticmethod
    def _actions(names: list[str] | None) -> frozenset[str] | None:
        """Какие действия с коллекцией засчитывают кошелёк в кластер. None — любое касание контракта, как раньше."""
        if names is None:
            return None
        unknown = sorted(set(names) - set(ACTIONS))
        if unknown:
            raise ValueError(f"watchlist_cluster.count_actions: неизвестные действия {unknown}, есть {list(ACTIONS)}")
        return frozenset(names)

    async def _watchlist(self) -> dict[str, WatchlistEntry]:
        """Список перечитывается раз в WATCHLIST_TTL_SEC: `import-watchlist` — отдельный процесс, и без этого
        залитые кошельки начинали работать только после перезапуска монитора."""
        now = self._clock()
        if self._watched is None or now - self._watched_at >= WATCHLIST_TTL_SEC:
            entries = await self._store.watchlist.list(self.chain.slug)
            self._watched = {e.address: e for e in entries}
            self._watched_at = now
        return self._watched

    async def is_active(self) -> bool:
        return bool(await self._watchlist())

    def _wallets_of(self, ev: Event, watched: dict[str, WatchlistEntry]) -> list[str]:
        if ev.kind == 1:
            return [ev.tx_from] if ev.tx_from in watched else []
        found: list[str] = []
        for topic in (ev.topic1, ev.topic2, ev.topic3):
            address = _address_of(topic)
            if address in watched and address not in found:
                found.append(address)
        return found

    async def on_events(self, events: list[Event]) -> list[Alert]:
        """Только запись касаний: считать кластер на батче нельзя, окно шире батча. Алерты уходят в on_tick."""
        watched = await self._watchlist()
        if not watched:
            if not self._warned_empty:
                log.info("[%s] watchlist пуст, %s молчит: заполните его через import-watchlist", self.chain.slug,
                         self.name)
                self._warned_empty = True
            return []
        moved = self._moved_tokens(events, watched)
        for ev in events:
            for wallet in self._wallets_of(ev, watched):
                if ev.address == wallet:
                    continue        # перевод на сам кошелёк — не заход в проект
                if ev.kind == 1 and (ev.tx_hash, wallet) in moved:
                    # Посредник сделки: проект — токен, который двигался в этой же транзакции. Если перевод был на
                    # самом вызванном контракте, касание всё равно запишет его лог.
                    continue
                await self._store.watchlist.touch(self.chain.slug, ev.address, wallet, ts=ev.block_ts,
                                                 tx_hash=ev.tx_hash)
        return []

    @staticmethod
    def _moved_tokens(events: list[Event], watched: dict[str, WatchlistEntry]) -> set[tuple[str, str]]:
        """Пары (транзакция, кошелёк), где токен кошелька ушёл или пришёл: кошелёк в from или to лога Transfer.

        Логи и транзакции одного диапазона блоков приходят одним батчем, поэтому вызов и перевод видны вместе.
        """
        transfer = topic0("Transfer")
        moved: set[tuple[str, str]] = set()
        for ev in events:
            if ev.kind != 0 or ev.topic0 != transfer:
                continue
            for topic in (ev.topic1, ev.topic2):
                address = _address_of(topic)
                if address in watched:
                    moved.add((ev.tx_hash, address))
        return moved

    def _label(self, wallet: str, watched: dict[str, WatchlistEntry]) -> str:
        entry = watched.get(wallet)
        return f"{entry.label} ({short_hash(wallet)})" if entry and entry.label else short_hash(wallet)

    async def on_tick(self, head_block: int) -> list[Alert]:
        watched = await self._watchlist()
        if not watched:
            return []
        state = await self._store.chain_state.get(self.chain.slug)
        if state is None:
            return []
        # Время берётся из последнего обработанного блока, а не с часов: тогда replay считает то же, что live.
        end = state.last_processed_ts + 1
        since = end - self.window_sec
        alerts: list[Alert] = []
        seen: set[tuple] = set()
        now = self._clock()
        self._held = {contract: until for contract, until in self._held.items() if until > now}
        for cluster in await self._store.watchlist.clusters(self.chain.slug, since=since):
            if len(cluster.wallets) < self.min_wallets:
                continue
            if cluster.contract in self._held:
                continue        # коллекция без вторички ждёт перепроверки (_drop_without_secondary)
            cluster = await self._counted(cluster, since=since, end=end, seen=seen)
            if len(cluster.wallets) < self.min_wallets:
                continue
            if self._transactions(cluster) < min(self.min_wallets, 2):
                continue        # весь состав из одной транзакции: перевод между нашими или раздача, а не заход
            alert = await self._alert_if_new(cluster, watched, end=end, since=since)
            if alert is None:
                continue
            alerts.append(alert)
            if len(alerts) >= self.max_alerts_per_tick:
                break
        await self._store.watchlist.prune_touches(before=end - 2 * self.window_sec)
        self._counted_cache = {key: keep for key, keep in self._counted_cache.items() if key in seen}
        return alerts

    async def _counted(self, cluster: WalletCluster, since: int, end: int, seen: set[tuple]) -> WalletCluster:
        """Кластер из кошельков, чьи действия с коллекцией за окно идут в счёт (count_actions)."""
        if self.count_actions is None:
            return cluster
        key = (cluster.contract, tuple(sorted((m.wallet, m.tx_hash or "", m.last_ts) for m in cluster.members)))
        seen.add(key)
        keep = self._counted_cache.get(key)
        if keep is None:
            try:
                actions = await wallet_actions(self._store, self.chain.slug, cluster.contract, cluster.wallets, since,
                                               end, self._wrappers(), self._memo(self._tx_facts))
            except Exception as exc:  # noqa: BLE001 — один контракт не должен останавливать остальные
                log.warning("[%s] watchlist_cluster: действия кошельков в %s не разобраны, кластер пропущен до "
                            "следующего тика: %s: %s", self.chain.slug, cluster.contract, type(exc).__name__, exc)
                return cluster.only(())
            keep = frozenset(wallet for wallet, acts in actions.items() if self._counts(acts))
            self._counted_cache[key] = keep
            log.debug("[%s] watchlist_cluster: %s — в счёт %d из %d кошельков", self.chain.slug, cluster.contract,
                      len(keep), len(cluster.wallets))
        return cluster.only(keep)

    def _counts(self, acts: WalletActions) -> bool:
        done = {"minted": acts.minted.count, "bought": acts.bought.count, "sold": acts.sold.count,
                "received": acts.received, "sent": acts.sent}
        return any(done[action] for action in self.count_actions or ())

    def _wrappers(self) -> frozenset[str]:
        cfg = self.chain.cfg
        return frozenset([*cfg.eth_wrappers, *([cfg.weth] if cfg.weth else [])])

    def _memo(self, source: Callable[[str], Awaitable[TxFacts]] | None) -> Callable[[str], Awaitable[TxFacts]]:
        """Отправитель и value транзакции не меняются: один запрос на хэш и для подсчёта, и для сообщения.
        Без источника (replay, тесты) факты не известны — минт виден и так, по логам."""
        async def facts(tx_hash: str) -> TxFacts:
            known = self._tx_memo.get(tx_hash)
            if known is not None:
                return known
            if source is None:
                return None, None
            got = await source(tx_hash)
            if got != (None, None):             # RPC не ответил — спросить снова в следующий раз
                self._tx_memo[tx_hash] = got
                if len(self._tx_memo) > TX_MEMO_SIZE:
                    self._tx_memo.pop(next(iter(self._tx_memo)))
            return got

        return facts

    @staticmethod
    def _transactions(cluster: WalletCluster) -> int:
        """Сколько разных транзакций за составом (по последнему касанию каждого). Касание без хэша — отдельная."""
        return len(set(cluster.tx_hashes)) + len(cluster.wallets) - len(cluster.tx_hashes)

    async def _alert_if_new(self, cluster: WalletCluster, watched: dict[str, WatchlistEntry], end: int,
                            since: int) -> Alert | None:
        """Алерт, если в составе есть кошелёк, которого ещё не называли по этому контракту за renotify_after_sec."""
        wallets = len(cluster.wallets)
        key = (self.chain.slug, cluster.contract, self.signals[0])
        remembered_since = end - self.renotify_after_sec
        reported = await self._store.alerts.reported_wallets(key, since=remembered_since)
        new = [w for w in cluster.wallets if w not in reported]
        if not new:
            return None
        previous = int(await self._store.alerts.max_value_in_window(key, since=remembered_since))
        minutes = max(1, round((cluster.last_ts - cluster.first_ts) / 60)) if wallets > 1 else \
            max(1, round((end - cluster.first_ts) / 60))
        summary = f"{wallets} {plural(wallets, 'кошелёк', 'кошелька', 'кошельков')} из watchlist за {minutes} мин"
        if previous and wallets > previous:
            summary += f" (было {previous}"
            summary += ", вдвое больше)" if wallets >= 2 * previous else ")"
        elif previous:
            # Число не выросло, а состав сменился: кто-то ушёл из окна, пришёл новый.
            summary += f" (новых: {len(new)})"
        log.info("[%s] watchlist_cluster: %s — %d кошельков за %d мин, новых %d (в прошлом алерте %d)",
                 self.chain.slug, cluster.contract, wallets, minutes, len(new), previous)
        return Alert(
            chain=self.chain.slug, signal=self.signals[0], contract=cluster.contract,
            bucket_start=end // self._bs * self._bs, bucket_seconds=self.window_sec, window_start=since,
            metric="watchlist_wallets", value=float(wallets), tx_hashes=cluster.tx_hashes[:3],
            details={
                "Кошельков": summary,
                "Кошельки": ", ".join(self._label(w, watched) for w in cluster.wallets[:SHOWN_WALLETS]),
            },
            wallets=list(cluster.wallets), facts={"new": frozenset(new)},
        )

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        """Во что зашли кошельки и что сделали: у коллекции — купили/продали почём, прогресс минта, floor, объём,
        картинка и OpenSea, у токена — DexScreener.

        Порядок важен: сначала OpenSea (одно имя коллекции лучше, чем name()/symbol() контракта), и только если
        её нет — обычная мета через RPC. Ни один отказ здесь не должен ронять алерт: сам факт «N кошельков зашли»
        ценнее любой из этих строк.
        """
        en = Enricher(ctx)
        start = alert.window_start if alert.window_start is not None else alert.bucket_start
        end = alert.bucket_start + self._bs

        market = await market_of(ctx, alert.contract)
        await self._drop_without_secondary(alert, ctx, market, start, end)
        info = market.collection
        minted, _ = await en.mint_stats(alert.contract, start, end)
        progress = price_text = own_name = None
        # Прогресс минта — только если за окно минт был. Иначе это сделка с давно заминченной коллекцией, и
        # «заминчено 21 931» читалось как действие кошелька (Lil Pudgys 2026-09-13: на деле продали в его бид).
        if self.progress and minted and await self._is_nft(alert.contract, market, start, end):
            progress = await apply_mint_progress(alert, ctx, first=False)
        actions = await self._apply_wallet_actions(alert, en, start, end)
        if minted:
            # Счёт контракта главнее total_supply из OpenSea (Hashcats: 7 959 на контракте, 5144 в OpenSea):
            # две разные цифры в одном сообщении только путают. OpenSea — запасной, если контракт счёт не отдаёт.
            on_chain = progress is not None and progress.supply is not None
            total = f" · всего {info.total_supply}" if info and info.total_supply and not on_chain else ""
            alert.details["Заминчено"] = f"{minted} шт за окно{total}"
            price = await en.mint_price_wei(alert.contract, start, end)
            if price is not None:
                native = self.chain.cfg.native_symbol
                alert.details["Цена минта"] = "бесплатно" if price == 0 else f"{_eth(price)} {native}"
                price_text = "FREE" if price == 0 else f"{_eth(price)} {native}"
        alert.contract_label = real_name(info) or alert.contract_label
        apply_market(alert, market)
        if alert.contract_label is None:
            own_name = await en.apply_contract_meta(alert)
        # Кошелёк купил на вторичке — ссылка на минт не про это сообщение.
        minting = any(done.minted.count for done in actions.values())
        mint = await mint_link(ctx.opensea, info, view=progress) if minting else None
        alert.card = await self._card(alert, market, actions, name=collection_name(info, own_name, alert.contract),
                                      price=price_text, view=progress, mint=mint)

    async def _card(self, alert: Alert, market: Market, actions: dict[str, WalletActions], *, name: str,
                    price: str | None, view: MintProgressView | None, mint: MintLink | None) -> Card:
        """Новые кошельки — первыми: ради них сообщение и пришло, а показываются только SHOWN_WALLETS."""
        watched = await self._watchlist()
        new = alert.facts.get("new", frozenset())
        wallets = []
        for wallet in sorted(alert.wallets, key=lambda w: w not in new)[:SHOWN_WALLETS]:
            entry = watched.get(wallet)
            wallets.append(WalletView(label=(entry.label if entry else None) or short_hash(wallet),
                                      url=self.chain.cfg.explorer.address.format(wallet), new=wallet in new,
                                      actions=actions.get(wallet)))
        card = cluster_card(name=name, address=alert.contract, wallets=wallets,
                            total=len(alert.wallets) or int(alert.value), native=self.chain.cfg.native_symbol,
                            price=price, info=market.collection, view=view, mint=mint)
        if market.token is not None:
            card.buttons.setdefault("DexScreener", market.token.url)
        return card

    async def _drop_without_secondary(self, alert: Alert, ctx: EnrichContext, market: Market, start: int,
                                      end: int) -> None:
        """Коллекция без вторички не нужна (monitor/nft_volume.py). Проверка — до счёта минтов, цены и действий
        кошельков: за алертом, который не уйдёт, RPC не тратится.

        Отказ не попадает в alerts, и без памяти детектор предлагал бы тот же кластер каждый тик: pipeline глушил бы
        его карантином, а место в max_alerts_per_tick доставалось бы ему, а не другим контрактам. Поэтому коллекция
        молчит recheck_sec, а потом объём проверяется снова: вторичка часто появляется, пока минт ещё идёт."""
        if ctx.nft_volume is None:
            return
        # Токена в OpenSea может не быть никогда, ждать стоит только коллекцию.
        unknown = market.unknown and await self._is_nft(alert.contract, market, start, end)
        reason = await ctx.nft_volume.reason(alert.signal, market.collection, unknown=unknown)
        if reason:
            self._held[alert.contract] = self._clock() + self.recheck_sec
            raise SuppressAlert(f"коллекция без вторички: {reason}")

    async def _apply_wallet_actions(self, alert: Alert, en: Enricher, start: int, end: int) -> dict[str, WalletActions]:
        """У каждого кошелька — что он сделал с коллекцией и почём. Если заголовок не занял прогресс минта, туда
        уходит сводка: «куплено 1 шт по 0.33 ETH, продали в бид». Возвращает действия по кошелькам."""
        if not alert.wallets:
            return {}
        cfg = self.chain.cfg
        try:
            actions = await wallet_actions(self._store, self.chain.slug, alert.contract, alert.wallets, start, end,
                                           self._wrappers(), self._memo(en.tx_sender_value))
        except Exception as exc:  # noqa: BLE001 — строка про сделку не стоит самого алерта
            log.warning("[%s] watchlist_cluster: действия кошельков в %s не разобраны: %s: %s", self.chain.slug,
                        alert.contract, type(exc).__name__, exc)
            return {}
        if not actions:
            return {}
        watched = await self._watchlist()
        native = cfg.native_symbol      # на Arc сделки оплачены USDC: «по 0.33 ETH» назвало бы чужую монету
        lines = []
        for wallet in alert.wallets[:SHOWN_WALLETS]:
            parts = actions[wallet].parts(native) if wallet in actions else []
            label = self._label(wallet, watched)
            lines.append(f"{label}: {'; '.join(parts)}" if parts else label)
        alert.details["Кошельки"] = "\n".join(lines)
        summary = combined(actions.values()).parts(native)
        if summary and not alert.headline:
            alert.headline = " · ".join(summary)
        return actions

    async def _is_nft(self, contract: str, market: Market, start: int, end: int) -> bool:
        """NFT-коллекция: так говорит OpenSea, или за окно у контракта был Transfer с tokenId в topic3.

        Одного присутствия в OpenSea мало — там есть и псевдоколлекции ERC-20 (WETH и USDT числятся как erc721),
        поэтому смотрится стандарт, уже сверенный market_of с decimals() контракта. ERC-1155 по нашим событиям не
        отличить: TransferSingle не в фильтре ingest.
        Окно в запросе ради индекса (chain, block_ts): без него это полный проход по событиям сети.
        """
        if market.standard is not None:
            return market.standard in NFT_STANDARDS
        row = await self._store.db.fetchone(
            "SELECT 1 FROM events WHERE chain = ? AND address = ? AND kind = 0 AND topic0 = ? AND topic3 IS NOT NULL "
            "AND block_ts >= ? AND block_ts < ? LIMIT 1",
            (self.chain.slug, contract, topic0("Transfer"), start, end),
        )
        return row is not None
