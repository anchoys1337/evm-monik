"""Текст разбора спайка газа: причина в заголовке, по каждому из топ-N контрактов — газ, что делает, минт, возраст.

Что попадает в сообщение и почему:
- доля газа, число транзакций и уникальных отправителей, виды активности и селектор выборочной транзакции;
- минт: какая коллекция, сколько штук и минтеров, цена за штуку, floor, объём за сутки и за всё время и ссылка
  из OpenSea;
- кошельки из watchlist среди отправителей и минтеров;
- токен среди виновников или заминченный токен — DexScreener: капитализация, объём за сутки и ссылка
;
- возраст контракта: «40 мин» говорит о свежем запуске, «старше 7 дн» — о рабочей инфраструктуре;
- на eth медианные чаевые (газовая война), на Robinhood их нет — строка появляется, только если кто-то платит.

Виновник спайка — контракт из топа с
долей газа от min_culprit_share, у которого главный вид активности из cause_kinds и разных отправителей от
min_cause_senders, или такая же волна деплоев. Без виновника спайк глушится (monitor/detectors/gas_spike.py).

Каждая строка добывается отдельно, и отказ любой из них не мешает остальным: сам факт «кто съел газ» ценнее
любой подробности.
"""

from __future__ import annotations

import logging
from decimal import Decimal
from typing import Any, Callable, NamedTuple

from monitor.alerts.cards import GasCulprit, real_name
from monitor.alerts.format import short_hash
from monitor.gas_causes import OLDER_THAN_HORIZON, CollectionMints, EntryGas, GasBreakdown, RequestBudget
from monitor.market import coin, market_text, volume_text
from monitor.mint_link import mint_link
from monitor.models import Alert
from monitor.opensea import CollectionInfo
from monitor.text import plural
from monitor.topics import topic0

log = logging.getLogger("monitor.gas_report")

ZERO_TOPIC = "0x" + "00" * 32
MINT_KINDS = ("минт NFT", "минт токена")
# От специфичного к общему. Переводы сопровождают почти любую транзакцию, «другое» — нераспознанные события:
# о контракте говорит самый специфичный вид, даже если он встречается реже (спайк x66: «другое ×38» у агрегатора
# свопов стояло в заголовке первым).
KIND_ORDER = ("минт NFT", "минт токена", "свопы", "wrap", "approve", "переводы", "без событий", "другое")


MASS_SHARE = 0.2      # вид считается описывающим контракт, если он есть хотя бы в каждой пятой транзакции

# Ключи gas_spike.cause_kinds в config.yaml → вид активности из разбора чеков. Волна деплоев — отдельно: у неё нет
# контракта, только число деплоев и деплоеров.
CAUSE_KINDS = {
    "mint_nft": "минт NFT",
    "mint_token": "минт токена",
    "swaps": "свопы",
    "wrap": "wrap",
    "approve": "approve",
    "transfers": "переводы",
    "no_events": "без событий",
    "other": "другое",
}
DEPLOYS = "deploys"
CAUSE_NAMES = (*CAUSE_KINDS, DEPLOYS)


def ranked_kinds(kinds, txs: int) -> list[tuple[str, int]]:
    """Виды активности: сначала массовые по специфичности, редкие — после, по частоте.

    «Другое» показывается, только если больше ничего нет. Редкий специфичный вид не перебивает массовый: у
    третьего контракта спайка x66 один своп из семи транзакций вышел бы вперёд «approve ×7».
    """
    order = {kind: i for i, kind in enumerate(KIND_ORDER)}

    def key(kv: tuple[str, int]) -> tuple[int, int, int]:
        mass = txs and kv[1] / txs >= MASS_SHARE
        return (0 if mass else 1, order.get(kv[0], len(order)) if mass else 0, -kv[1])

    ranked = sorted(kinds.items(), key=key)
    specific = [kv for kv in ranked if kv[0] != "другое"]
    return specific or ranked


def cause_rule(cause_kinds: frozenset[str] | None, min_senders: int, min_share: float) -> str:
    """Каким должен быть виновник — для причины в «Отброшенных»: «минт NFT или минт токена от 10 отправителей с 10%
    газа». None — любой вид, как до 2026-12-11."""
    if cause_kinds is None:
        what = "контракт или волна деплоев"
    else:
        labels = {**CAUSE_KINDS, DEPLOYS: "волна деплоев"}
        what = " или ".join(labels[name] for name in CAUSE_NAMES if name in cause_kinds)
    crowd = (f" от {min_senders} {plural(min_senders, 'отправителя', 'отправителей', 'отправителей')}"
             if min_senders > 1 else "")
    return f"{what}{crowd} с {round(100 * min_share)}% газа"


def eaten(name: str, share: int, *notes: str | None, verb: str = "съел") -> str:
    """«0x6505…40dc (свопы) съел 21% газа»: в скобках — заметки, какие есть. «Съел» — чтобы долю газа нельзя было
    прочесть как рост газа: «3% газа» в заголовке читается как спайк на 3%, хотя газ вырос в 2.48 раза."""
    inside = ", ".join(note for note in notes if note)
    return f"{name} ({inside}) {verb} {share}% газа" if inside else f"{name} {verb} {share}% газа"


def eth(wei: int) -> str:
    """wei → ETH без лишних нулей, не больше шести значащих знаков после запятой."""
    value = (Decimal(wei) / Decimal(10 ** 18)).quantize(Decimal("0.000001")) if wei >= 10 ** 12 \
        else Decimal(wei) / Decimal(10 ** 18)
    text = format(value.normalize(), "f")
    return text


def gas_amount(gas: int) -> str:
    return f"{gas / 1e6:.1f}M" if gas >= 1_000_000 else f"{gas / 1e3:.0f}K"


def age_text(created: tuple[int, int | None] | None, now: float, horizon_days: int) -> str | None:
    if created is None:
        return None
    block, ts = created
    if block == OLDER_THAN_HORIZON:
        return f"старше {horizon_days} дн"
    if ts is None:
        return None
    seconds = max(0, now - ts)
    if seconds < 3600:
        return f"{max(1, round(seconds / 60))} мин"
    if seconds < 86400:
        return f"{round(seconds / 3600)} ч"
    return f"{round(seconds / 86400)} дн"


class Verdict(NamedTuple):
    """Итог разбора. Заголовок собирает детектор: размер спайка — его, причина — отсюда."""

    cause: str | None      # «0x6505…40dc (свопы) съел 21% газа»; None — виновника нет
    # Крупнейший потребитель, даже если он не виновник, с видом и числом отправителей: для причины, по которой
    # спайк заглушен, — «0x690c…91cc (без событий, 8680 отпр.) съел 38% газа».
    largest: str
    culprit: GasCulprit | None = None      # виновник числами — для карточки


class Described(NamedTuple):
    """Контракт из топа: строка разбора и то, из чего собирается карточка, если он виновник."""

    label: str                             # «Tether USD (USDT)» — в подпись строки
    short: str                             # «USDT» — в заголовок
    hint: str | None                       # что делает: «свопы», у коллекции с именем — «минт Hashcats»
    text: str
    mint: CollectionMints | None = None
    mint_name: str | None = None
    price: str | None = None               # цена штуки: «0.0088 ETH», FREE
    info: CollectionInfo | None = None


class GasReport:
    def __init__(self, *, chain: str, store: Any, enricher: Any, pool: Any, budget: RequestBudget,
                 age_probe: Any, opensea: Any, address_url: Callable[[str], str], now: Callable[[], float],
                 top: int, lookback_sec: float, horizon_days: int,
                 is_ignored: Callable[[str], bool] = lambda address: False,
                 label_of: Callable[[str], str | None] = lambda address: None,
                 min_culprit_share: float = 0.10, dexscreener: Any = None, native_symbol: str = "ETH",
                 cause_kinds: frozenset[str] | None = None, min_cause_senders: int = 1):
        self.chain = chain
        self._native = native_symbol        # чем платят за минт в этой сети: на Arc — USDC
        self._dexscreener = dexscreener
        self._is_ignored = is_ignored
        self._label_of = label_of
        self._min_culprit = min_culprit_share
        # None — виновником может быть любой вид и волна деплоев, как до 2026-12-11.
        self._kinds = None if cause_kinds is None else frozenset(
            CAUSE_KINDS[name] for name in cause_kinds if name in CAUSE_KINDS)
        self._deploys = cause_kinds is None or DEPLOYS in cause_kinds
        self._min_senders = min_cause_senders
        self._store = store
        self._en = enricher
        self._pool = pool
        self._budget = budget
        self._age = age_probe
        self._opensea = opensea
        self._address_url = address_url
        self._now = now
        self._top = top
        self._lookback = lookback_sec
        self._horizon_days = horizon_days

    # --- добыча подробностей: каждая по отдельности и без исключений наружу ------------------------

    async def _name(self, address: str) -> tuple[str | None, str | None]:
        """(полное, короткое) имя: «Tether USD (USDT)» для строки контракта и «USDT» для заголовка."""
        meta = await self._store.contracts_meta.get(self.chain, address)
        cached = meta is not None and (meta.name is not None or meta.symbol is not None)
        if not cached and not self._budget.take(2):
            return None, None
        try:
            name, symbol = await self._en.token_meta(address)
        except Exception as exc:  # noqa: BLE001
            log.debug("[%s] имя %s: %s", self.chain, address, exc)
            return None, None
        full = f"{name} ({symbol})" if name and symbol else (name or symbol or None)
        return full, (symbol or name or None)

    async def _collection(self, address: str):
        if self._opensea is None:
            return None
        try:
            return await self._opensea.collection(self.chain, address)
        except Exception as exc:  # noqa: BLE001
            log.debug("[%s] opensea %s: %s", self.chain, address, exc)
            return None

    async def _token_line(self, address: str, label: str, alert: Alert) -> str | None:
        """Строка рынка токена и ссылка в сообщение. None — не токен со своей парой или DexScreener недоступен."""
        if self._dexscreener is None:
            return None
        try:
            token = await self._dexscreener.token(self.chain, address)
        except Exception as exc:  # noqa: BLE001
            log.debug("[%s] dexscreener %s: %s", self.chain, address, exc)
            return None
        if token is None:
            return None
        alert.links.setdefault(f"DexScreener {label}", token.url)
        text = market_text(token)
        return f"DexScreener: {text}" if text else None

    async def _tx(self, tx_hash: str) -> tuple[str | None, int | None]:
        """(селектор, value) транзакции: из своих событий block path, иначе один запрос к RPC."""
        row = await self._store.db.fetchone(
            "SELECT topic0, data FROM events WHERE chain = ? AND kind = 1 AND tx_hash = ? LIMIT 1",
            (self.chain, tx_hash),
        )
        if row is not None:
            selector = row["topic0"] if row["topic0"] and row["topic0"] != "0x" else None
            try:
                return selector, int(row["data"] or "0x0", 16)
            except ValueError:
                return selector, None
        if self._pool is None or not self._budget.take():
            return None, None
        try:
            tx = await self._pool.call("eth_getTransactionByHash", [tx_hash])
        except Exception as exc:  # noqa: BLE001
            log.debug("[%s] tx %s: %s", self.chain, tx_hash, exc)
            return None, None
        if not isinstance(tx, dict):
            return None, None
        data = str(tx.get("input") or "0x")
        selector = data[:10] if len(data) >= 10 else None
        value = tx.get("value")
        try:
            return selector, int(value, 16) if isinstance(value, str) else (int(value) if value is not None else None)
        except ValueError:
            return selector, None

    async def _age_of(self, address: str, head_block: int) -> str | None:
        if self._age is None:
            return None
        try:
            created = await self._age.created(address, head_block)
        except Exception as exc:  # noqa: BLE001
            log.debug("[%s] возраст %s: %s", self.chain, address, exc)
            return None
        return age_text(created, self._now(), self._horizon_days)

    async def _watchlist(self) -> dict[str, str]:
        entries = await self._store.watchlist.list(self.chain)
        return {e.address: (e.label or short_hash(e.address)) for e in entries}

    # --- сборка ------------------------------------------------------------------------------------

    def _is_culprit(self, entry: EntryGas, total: int) -> bool:
        """Доля газа, толпа и вид. Меньшая доля — это рынок, а не причина (на eth 60 из 62 спайков за 15 дней были
        такими, крупнейший брал 3–8% газа). Толпа и вид:
        за 07–11.12 из 53 спайков минтом толпы были 4, остальное — сбор ETH на один адрес (тысячи
        переводов без событий), волны деплоев одного адреса, минты от 1–4 адресов (раздачи NFT, обёртки), свопы и
        одиночные вызовы."""
        if entry.share(total) < self._min_culprit:
            return False
        if self._min_senders > 1 and len(entry.senders) < self._min_senders:
            return False
        if self._kinds is None:
            return True
        kinds = ranked_kinds(entry.kinds, entry.txs)
        return bool(kinds) and kinds[0][0] in self._kinds

    def _deploys_are_culprit(self, breakdown: GasBreakdown, total: int) -> bool:
        """Деплои с 5% газа — тот же размазанный рынок (боевой спайк eth 2026-09-18 17:02 пришёл с заголовком
        «деплои контрактов 5% газа»), а волна одного адреса — не запуск: на eth 12-09…12-11 это 0x4ce0…98be, который
        льёт данные в контракты по 24 КБ, 20–60 контрактов за пять минут."""
        if not self._deploys or breakdown.deploy_gas < self._min_culprit * total:
            return False
        return self._min_senders <= 1 or len(breakdown.deployers) >= self._min_senders

    async def fill(self, alert: Alert, breakdown: GasBreakdown) -> Verdict:
        """Разбор в details и виновник: первый подходящий контракт из топа или волна деплоев, если она подходит и
        съела больше. Шумный контракт сверху не прячет минт толпы под ним."""
        watch = await self._watchlist()
        total = breakdown.total_gas
        sample = (f"{breakdown.sampled} {plural(breakdown.sampled, 'блок', 'блока', 'блоков')} "
                  f"за {round(self._lookback / 60)} мин до спайка · газ {gas_amount(total)}")
        if not breakdown.complete:
            sample += " · выборка оборвалась (лимит RPC или суточный бюджет)"
        alert.details["Выборка"] = sample

        # Инфраструктура из ignore (USDT, USDC, WETH, роутеры) в топ не идёт: в config.yaml она названа шумом,
        # а в реальном спайке на eth она заняла первые два места. Её доля остаётся видна одной строкой.
        interesting = [e for e in breakdown.entries if not self._is_ignored(e.address)]
        ignored = [e for e in breakdown.entries if self._is_ignored(e.address)]

        cause: str | None = None
        culprit: EntryGas | None = None
        card: GasCulprit | None = None
        first: EntryGas | None = None
        largest = "в выборке только инфраструктура из ignore" if ignored else "в выборке нет контрактов"
        for rank, entry in enumerate(interesting[:self._top], 1):
            seen = await self._describe(entry, breakdown, alert, watch)
            share = round(100 * entry.share(total))
            alert.details[f"{rank}. {seen.label} — {share}% газа"] = seen.text
            if rank == 1:
                first = entry
                largest = eaten(seen.short, share, seen.hint, f"{len(entry.senders)} отпр.")
            if culprit is None and self._is_culprit(entry, total):
                culprit, cause = entry, eaten(seen.short, share, seen.hint)
                card = await self._culprit(entry, breakdown, seen, share)
                # Картинка — виновника: крупнее него в топе бывает чужая раздача.
                alert.image_url = seen.info.image_url if seen.info is not None else None
        # Транзакции — виновника, а без него крупнейшего: по ним и смотрят, что случилось.
        lead = culprit or first
        if lead is not None and not alert.tx_hashes:
            alert.tx_hashes = lead.tx_hashes[:3]
        top_gas = first.gas if first is not None else 0

        if ignored:
            names = []
            for entry in ignored[:4]:
                # Имя из конфига дешевле и точнее: у роутеров и кошельков бирж нет name()/symbol().
                label = self._label_of(entry.address)
                if label is None:
                    _, label = await self._name(entry.address)
                names.append(label or short_hash(entry.address))
            more = f" и ещё {len(ignored) - 4}" if len(ignored) > 4 else ""
            ignored_share = round(100 * sum(e.gas for e in ignored) / total) if total else 0
            alert.details["Инфраструктура из ignore"] = f"{', '.join(names)}{more} — {ignored_share}% газа"

        deploy_share = round(100 * breakdown.deploy_gas / total) if total else 0
        # Пара дешёвых деплоев — фон любой сети; волна деплоев или заметная доля газа — уже признак запуска.
        if breakdown.deploys >= 3 or (breakdown.deploys and deploy_share >= 5):
            count = f"{breakdown.deploys} {plural(breakdown.deploys, 'контракт', 'контракта', 'контрактов')}"
            senders = f"{len(breakdown.deployers)} отпр." if breakdown.deployers else None
            alert.details["Деплои"] = " · ".join(part for part in (count, senders, f"{deploy_share}% газа") if part)
            if breakdown.deploy_gas > top_gas:
                largest = eaten("деплои контрактов", deploy_share, senders, verb="съели")
            if self._deploys_are_culprit(breakdown, total) and \
                    breakdown.deploy_gas > (culprit.gas if culprit is not None else 0):
                cause = eaten("деплои контрактов", deploy_share, verb="съели")
                card = GasCulprit(address=None, name=None, kind="деплои контрактов", share=deploy_share,
                                  count=breakdown.deploys, wallets=len(breakdown.deployers),
                                  partial=not self._whole(breakdown))
                alert.image_url = None
        return Verdict(cause, largest, card)

    @staticmethod
    def _whole(breakdown: GasBreakdown) -> bool:
        """Прочитан каждый блок окна. На eth это не так: 15 блоков из 25."""
        return breakdown.complete and breakdown.sampled > breakdown.blocks[-1] - breakdown.blocks[0]

    async def _culprit(self, entry: EntryGas, breakdown: GasBreakdown, seen: Described, share: int) -> GasCulprit:
        """Виновник для карточки. У минта штуки и кошельки — за всё окно, по нашим событиям: по выборке чеков они
        занижены почти вдвое. Событий нет (ERC-1155 не в фильтре ingest) — остаются числа выборки с пометкой."""
        whole = self._whole(breakdown)
        kinds = ranked_kinds(entry.kinds, entry.txs)
        kind = kinds[0][0] if kinds else "другое"
        if kind not in MINT_KINDS or seen.mint is None:
            return GasCulprit(address=entry.address, name=seen.short, kind=kind, share=share, count=entry.txs,
                              wallets=len(entry.senders), partial=not whole)
        mint = seen.mint
        count, minters = await self._mints_in(mint.address, breakdown.blocks)
        link = await mint_link(self._opensea, seen.info) if mint.nft else None
        return GasCulprit(address=mint.address, name=seen.mint_name, kind="минт NFT" if mint.nft else "минт токена",
                          share=share, count=max(count, mint.count), wallets=max(minters, len(mint.minters)),
                          price=seen.price, info=seen.info, partial=not whole and count < mint.count, mint=link)

    async def _mints_in(self, collection: str, blocks: list[int]) -> tuple[int, int]:
        """(штук, минтеров) коллекции во всех блоках окна."""
        try:
            row = await self._store.db.fetchone(
                "SELECT COUNT(*) AS n, COUNT(DISTINCT topic2) AS minters FROM events WHERE chain = ? "
                "AND block_number >= ? AND block_number <= ? AND address = ? AND kind = 0 AND topic0 = ? AND topic1 = ?",
                (self.chain, blocks[0], blocks[-1], collection, topic0("Transfer"), ZERO_TOPIC),
            )
        except Exception as exc:  # noqa: BLE001 — точный счёт не стоит самого алерта
            log.debug("[%s] минты %s за окно: %s", self.chain, collection, exc)
            return 0, 0
        return (int(row["n"]), int(row["minters"])) if row is not None else (0, 0)

    async def _describe(self, entry: EntryGas, breakdown: GasBreakdown, alert: Alert,
                        watch: dict[str, str]) -> Described:
        full, short = await self._name(entry.address)
        label = full or short_hash(entry.address)
        short = short or short_hash(entry.address)

        mint_coll = None
        sample_tx = entry.tx_hashes[0] if entry.tx_hashes else None
        if entry.mints:
            coll_address, _ = entry.mints.most_common(1)[0]
            mint_coll = breakdown.collections.get(coll_address)
            if mint_coll is not None and mint_coll.per_tx:
                sample_tx = sorted(mint_coll.per_tx.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]
        selector, value = await self._tx(sample_tx) if sample_tx else (None, None)

        first = f"{entry.txs} tx · {len(entry.senders)} отпр."
        if entry.failed:
            first += f" · откатов {entry.failed}"
        age = await self._age_of(entry.address, alert.block or 0)
        if age:
            first += f" · возраст {age}"
        lines = [first]

        kinds = ranked_kinds(entry.kinds, entry.txs)
        doing = " · ".join(f"{kind} ×{n}" for kind, n in kinds[:3])
        if selector:
            doing = f"{doing} · селектор {selector}" if doing else f"селектор {selector}"
        if doing:
            lines.append(f"Что делает: {doing}")
        # Сама NFT-коллекция в DexScreener не ищется: пар у неё нет, запрос был бы пустым.
        if not (mint_coll is not None and mint_coll.nft and mint_coll.address == entry.address):
            token_line = await self._token_line(entry.address, short, alert)
            if token_line:
                lines.append(token_line)

        hint = kinds[0][0] if kinds else None
        info = coll_label = price = None
        if mint_coll is not None:
            info = await self._collection(mint_coll.address) if mint_coll.nft else None
            # Имя из OpenSea есть — name()/symbol() не спрашиваем: это два запроса из суточного бюджета.
            coll_full, coll_short = (None, None) if info and info.name else await self._name(mint_coll.address)
            coll_label = (info.name if info and info.name else None) or coll_full or short_hash(mint_coll.address)
            minters = len(mint_coll.minters)
            count = (f"{mint_coll.count} шт" if mint_coll.nft
                     else f"{mint_coll.count} {plural(mint_coll.count, 'минт', 'минта', 'минтов')}")
            parts = [count, f"{minters} {plural(minters, 'минтер', 'минтера', 'минтеров')}"]
            per_item = mint_coll.per_tx.get(sample_tx or "", 0)
            # Цена за штуку имеет смысл только у NFT: за ERC-20 обёртку платят токеном, и value = 0 не значит
            # «бесплатно» (реальный спайк на eth: fwUSDT).
            if mint_coll.nft and value is not None and per_item:
                price = "FREE" if value == 0 else f"{eth(value // per_item)} {self._native}"
                parts.append("бесплатно" if value == 0 else f"{price}/шт")
            if info and info.floor_price is not None:
                parts.append(f"floor {coin(info.floor_price)} {info.floor_symbol or 'ETH'}")
            volume = volume_text(info) if info else None
            if volume:
                parts.append(f"объём {volume}")
            lines.append(f"Минт: {coll_label} — {', '.join(parts)}")
            if info and info.opensea_url:
                # В общие ссылки, а не голым URL в тексте: Discord ломает такую ссылку на «_».
                alert.links.setdefault(f"OpenSea {info.name or coll_label}", info.opensea_url)
            if not mint_coll.nft and mint_coll.address != entry.address:
                token_line = await self._token_line(mint_coll.address, coll_short or short_hash(mint_coll.address),
                                                    alert)
                if token_line:
                    lines.append(token_line)
            if hint in MINT_KINDS and info and info.name:
                hint = f"минт {info.name}"

        tips = sorted(entry.tips_wei)
        if tips:
            mid = len(tips) // 2
            median = tips[mid] if len(tips) % 2 else (tips[mid - 1] + tips[mid]) / 2
            if median > 0:
                lines.append(f"Чаевые: медиана {median / 1e9:.3g} gwei")

        seen = set(entry.senders)
        if mint_coll is not None:
            seen |= mint_coll.minters
        hits = [watch[a] for a in sorted(seen) if a in watch]
        if hits:
            lines.append("Из watchlist: " + ", ".join(hits[:5]))

        lines.append(self._address_url(entry.address))
        return Described(label=label, short=short, hint=hint, text="\n".join(lines), mint=mint_coll,
                         mint_name=real_name(info) or coll_label, price=price, info=info)
