"""S13 identical_deposits: оплата по одной цене — много одинаковых депозитов на один адрес за короткое окно.

Одинаковая сумма — это признак согласованности: раздача, пресейл, фарм, накрутка активности. Отличается от
обычной нагрузки тем, что совпадает не порядок величины, а точное число: двадцать кошельков, приславших ровно
по 10.000000, договорились или выполняют один и тот же скрипт.

Цена за единицу. Сигнал ищет оплату по прайсу: минт, пресейл, взнос «1 USDC за
штуку», где одни берут одну штуку, другие пять и платят ровно цену, умноженную на количество. Поэтому группа — не
одна сумма, а цена и её кратные до `max_multiple`. Цена — одна из трёх самых частых сумм, общий делитель не
выдумывается: иначе 0.1, 0.25 и 0.5 ETH стали бы кратными «цены» 0.05, и любой поток круглых сумм выглядел бы
прайсом. Против шума три правила:
- депозит — транзакция с одним переводом на адрес. Транзакция, сводящая на адрес переводы с нескольких кошельков, —
  сборка одного владельца, а не толпа: 8 из 10 алертов за 07–11.12 дал 0x2441…1fc7, куда в каждой транзакции
  приходило ровно 100 переводов USDC с 50–86 адресов и 16–29 разными суммами;
- доля `min_share`: группа должна быть почти всем притоком этого токена на адрес. У 0x2441 самая частая сумма
  была 12–20% притока, у горячих кошельков — 1–3%: одинаковая сумма там — мода разнородного потока, а не цена;
- круглая цена `max_unit_digits`: цену назначают люди (1 USDC, 0.0007 ETH), а остаток после газа, который фермы
  пересылают со свежих кошельков на сборщик (0.00098769 ETH), круглым не бывает.
Оплату минта NFT (`skip_nft_mints`) ведёт mint_erc721 с фильтром объёма OpenSea; S13 повторил бы тот же минт, обойдя
фильтр. Минт ERC-20 за депозит остаётся здесь: его, кроме S13, никто не ловит.

Порог `min_amount_usd` отсекает пыль: сто двадцать переводов по одной миллионной доллара проходят любой
порог по количеству, но событием не являются. Цена берётся из `chains.<slug>.assets`; если токена там нет,
алерт всё равно уходит с пометкой «сумма не оценена» — молча терять событие в незнакомом токене нельзя, а на
новой сети в конфиге прописаны далеко не все токены. У нативной монеты адреса нет, поэтому ETH оценивается по WETH
сети (с 2026-12-07: до этого натив не оценивался, и до канала доходила пыль вроде 361 перевода по 0.000002 ETH);
другая нативная монета остаётся без оценки. Обёртка ETH без своего фида (WETH на Robinhood) с 2026-12-22 оценивается
по цене ETH из другой сети: 301 платёж по 0.000001 WETH сборщику комиссий OpenSea дошёл до канала как «не оценена».

Горячие кошельки бирж и сервисов отсеиваются при обогащении по nonce получателя (`max_recipient_nonce`).
Туда сметают депозитные адреса, и одинаковая сумма там — мода огромного разнородного
притока или возврат остатка после газа: за 14 дней такие получатели (nonce от 59 тыс. до 10.5 млн) дали 184 из
196 алертов eth, у остальных nonce был 18–2 719 или это были контракты.

Сигнал не тратит запросов на сами депозиты: и токенные, и нативные уже лежат в таблице событий. Токенный депозит —
это лог Transfer (получатель в topic2, сумма в data), нативный — сама транзакция block path (получатель в
address, сумма в data). Порогов два: сколько депозитов и сколько разных отправителей, иначе один бот,
повторяющий сам себя, выглядел бы как толпа.

Какие токены считаются, задаёт `tokens`. Класс токена
определяется адресом из конфига сети, а не символом: за неделю боевой базы пришли «ꓴS឴឴DT» и «U឵S឵DG» — подделки
под стейблы с одинаковыми суммами, ровно то, что фильтр по названию пропустил бы. Фильтр стоит в запросе к базе,
а не после него: иначе мемкоины занимали бы места среди получателей и вытесняли депозиты в стейбле.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Awaitable, Callable, Sequence

from monitor.alerts.cards import deposits_card
from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.market import Market, apply_market, token_market_of
from monitor.models import Alert, Event
from monitor.prices import PriceOracle
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.store.chain_state import ChainState
from monitor.store.events import DepositAmount, RecipientDeposits
from monitor.topics import topic0

log = logging.getLogger("monitor.detectors.identical_deposits")

NATIVE = "нативный"
NATIVE_DECIMALS = 18
TOKEN_CLASSES = ("eth", "stable")
UNIT_CANDIDATES = 3     # цена за единицу — одна из стольких самых частых сумм получателя
TOP_AMOUNTS = 20        # частых сумм на получателя: кратные до ×10 и запас на остальной приток


def _grouped(n: int) -> str:
    """430581 → «430 581»: так число читается в журнале и на странице отброшенных."""
    return f"{n:,}".replace(",", " ")


def format_amount(amount: int, decimals: int) -> str:
    """Целое из данных лога — в человеческий вид: 10000000 при шести знаках это 10."""
    if decimals <= 0:
        return str(amount)
    value = Decimal(amount) / (10 ** decimals)
    return format(value.normalize(), "f")


def significant_digits(amount: int) -> int:
    """Значащих цифр в сумме: 1 USDC (1000000) — одна, 0.00098769 ETH — пять. От decimals токена не зависит."""
    return len(str(amount).rstrip("0"))


@dataclass(frozen=True)
class Price:
    """Цена за единицу и её кратные среди частых сумм получателя."""
    unit: int
    multiples: tuple[tuple[int, int], ...]      # (во сколько раз больше цены, депозитов) по возрастанию кратности
    amounts: tuple[str, ...]                    # суммы группы как в базе: по ним группа добирается целиком

    @property
    def deposits(self) -> int:
        return sum(n for _, n in self.multiples)


def best_price(amounts: Sequence[DepositAmount], max_multiple: int) -> Price | None:
    """Цена, под которую подходит больше всего депозитов. Ценой пробуется каждая из самых частых сумм: чаще всего
    берут одну штуку, но не всегда — на SeaDrop 0.02 ETH платили 253 раза, 0.01 ETH — 81, и цена там 0.01."""
    values = [(int(a.amount_hex, 16), a) for a in amounts]
    best: Price | None = None
    for unit, _ in values[:UNIT_CANDIDATES]:
        if unit <= 0:
            continue
        members = sorted(((value // unit, a) for value, a in values
                          if value % unit == 0 and value // unit <= max_multiple), key=lambda m: m[0])
        price = Price(unit=unit, multiples=tuple((k, a.deposits) for k, a in members),
                      amounts=tuple(a.amount_hex for _, a in members))
        if best is None or price.deposits > best.deposits:
            best = price
    return best


def _with_amount(headline: str | None, amount: str) -> str:
    """Сумма вперёд заголовка: «×1–5 · 30 tx» → «1 USDC ×1–5 · 30 tx», «20 tx» → «10 USDC · 20 tx»."""
    if not headline:
        return amount
    return f"{amount} {headline}" if headline.startswith("×") else f"{amount} · {headline}"


class IdenticalDepositsDetector(EventDetector):
    name = "identical_deposits"
    signals = ("identical_deposits",)

    def __init__(self, cfg: DetectorConfig, chain: ChainRuntime, store: Store, bucket_seconds: int = 300,
                 prices: PriceOracle | None = None,
                 eth_usd: Callable[[], Awaitable[float | None]] | None = None):
        super().__init__(cfg)
        self.chain = chain
        self._store = store
        self._prices = prices
        self._eth_usd = eth_usd         # цена 1 ETH: на сети без фида WETH её даёт оракул другой сети
        self._eth_tokens = frozenset([*chain.cfg.eth_wrappers, *([chain.cfg.weth] if chain.cfg.weth else [])])
        self._bs = bucket_seconds
        self.min_amount_usd = float(self.param("min_amount_usd", 0.9))
        self.window_sec = int(self.param("window_sec", 900))
        self.min_deposits = int(self.param("min_deposits", 20))
        self.min_senders = int(self.param("min_senders", 10))
        self.max_groups = int(self.param("max_groups", 5))
        self.allowed_tokens, self.native_allowed = self._allowlist(self.param("tokens", None))
        limit = self.param("max_recipient_nonce", None)
        self.max_recipient_nonce = int(limit) if limit is not None else None
        # Без настроек цены — прежнее правило: только точно одинаковые суммы, без доли и круглости.
        self.max_multiple = int(self.param("max_multiple", 1))
        if self.max_multiple < 1:
            raise ValueError(f"identical_deposits.max_multiple: от 1 (1 — только одинаковые суммы), "
                             f"задано {self.max_multiple}")
        share = self.param("min_share", None)
        self.min_share = float(share) if share is not None else None
        if self.min_share is not None and not 0 < self.min_share <= 1:
            raise ValueError(f"identical_deposits.min_share: доля от 0 до 1 (0.8 — это 80%), задано {share}")
        digits = self.param("max_unit_digits", None)
        self.max_unit_digits = int(digits) if digits is not None else None
        if self.max_unit_digits is not None and self.max_unit_digits < 1:
            raise ValueError(f"identical_deposits.max_unit_digits: от 1, задано {digits}")
        self.skip_nft_mints = bool(self.param("skip_nft_mints", False))

    def _allowlist(self, classes: list[str] | None) -> tuple[frozenset[str] | None, bool]:
        """(адреса токенов, считаются ли нативные депозиты). None вместо адресов — фильтра нет, годится любой токен.

        eth — weth и eth_wrappers сети, нативная монета, если это ETH. stable — assets с stable: true, нативная
        монета, если она сама стейбл из assets (USDC на Arc).
        """
        if classes is None:
            return None, True
        unknown = sorted(set(classes) - set(TOKEN_CLASSES))
        if unknown:
            raise ValueError(f"identical_deposits.tokens: неизвестные классы {unknown}, есть {list(TOKEN_CLASSES)}")
        cfg = self.chain.cfg
        tokens: set[str] = set()
        native = False
        if "eth" in classes:
            tokens.update(cfg.eth_wrappers)
            if cfg.weth:
                tokens.add(cfg.weth)
            native = native or cfg.native_symbol == "ETH"
        if "stable" in classes:
            stables = [a for a in cfg.assets if a.stable]
            tokens.update(a.address for a in stables)
            native = native or any(a.symbol == cfg.native_symbol for a in stables)
        log.info("[%s] identical_deposits: только %s — %d адресов токенов%s", self.chain.slug, " и ".join(classes),
                 len(tokens), ", плюс нативная монета" if native else "")
        return frozenset(tokens), native

    async def on_events(self, events: list[Event]) -> list[Alert]:
        return []      # окно шире батча, поэтому считаем на тике

    async def on_tick(self, head_block: int) -> list[Alert]:
        state = await self._store.chain_state.get(self.chain.slug)
        if state is None:
            return []
        # Время берётся из последнего обработанного блока, а не с часов: тогда replay считает то же, что и live.
        end = state.last_processed_ts + 1
        start = end - self.window_sec
        recipients = await self._store.events.deposits_by_recipient(
            self.chain.slug, topic0("Transfer"), start=start, end=end,
            min_deposits=self.min_deposits, min_senders=self.min_senders, top_amounts=TOP_AMOUNTS,
            # Нативный депозит — транзакция block path; на logs-сети их нет.
            native="block" in self.chain.ingest and self.native_allowed, tokens=self.allowed_tokens,
        )
        found = [(r, price) for r in recipients if (price := self._price(r)) is not None]
        found.sort(key=lambda rp: rp[1].deposits, reverse=True)
        alerts: list[Alert] = []
        for recipient, price in found:
            if len(alerts) >= self.max_groups:
                break
            alert = await self._alert(state, start, end, recipient, price)
            if alert is not None:
                alerts.append(alert)
        return alerts

    def _price(self, r: RecipientDeposits) -> Price | None:
        """Цена, если приток на адрес — оплата по прайсу; None — нет (причина — в отладочном журнале)."""
        price = best_price(r.amounts, self.max_multiple)
        if price is None or price.deposits < self.min_deposits:
            return None
        share = price.deposits / r.deposits
        if self.min_share is not None and share < self.min_share:
            log.debug("[%s] identical_deposits: %s — цена %d набрала %d из %d депозитов (%.0f%%), это не прайс",
                      self.chain.slug, r.recipient, price.unit, price.deposits, r.deposits, share * 100)
            return None
        if self.max_unit_digits is not None and significant_digits(price.unit) > self.max_unit_digits:
            log.debug("[%s] identical_deposits: %s — сумма %d некруглая (%d значащих цифр), это не цена",
                      self.chain.slug, r.recipient, price.unit, significant_digits(price.unit))
            return None
        return price

    async def _alert(self, state: ChainState, start: int, end: int, r: RecipientDeposits,
                     price: Price) -> Alert | None:
        usd = await self._usd(r.token, price.unit)
        if usd is not None and usd < self.min_amount_usd:
            log.debug("[%s] identical_deposits: %d на %s — %.6f USD ниже порога %.2f", self.chain.slug,
                      price.unit, r.recipient, usd, self.min_amount_usd)
            return None
        group = await self._store.events.deposit_group(
            self.chain.slug, topic0("Transfer"), r, price.amounts, start=start, end=end,
            nft_mints=self.skip_nft_mints,
        )
        # Число депозитов группа уже прошла в _price; разных плательщиков на всю группу видно только здесь.
        if group.senders < self.min_senders:
            log.debug("[%s] identical_deposits: %s — %d депозитов от %d плательщиков, ниже порога", self.chain.slug,
                      r.recipient, group.deposits, group.senders)
            return None
        if self.skip_nft_mints and group.nft_mints * 2 > group.deposits:
            log.info("[%s] identical_deposits: %s — оплата минта NFT (%d из %d транзакций), это сигнал mint_erc721",
                     self.chain.slug, r.recipient, group.nft_mints, group.deposits)
            return None
        share = group.deposits / r.deposits
        details = {"Токен": r.token or NATIVE, "Сумма": str(price.unit)}
        headline = f"{group.deposits} tx · {share:.0%} притока"
        if len(price.multiples) > 1:
            details["Кратность"] = " · ".join(f"×{k} — {n}" for k, n in price.multiples)
            headline = f"×1–{price.multiples[-1][0]} · {headline}"
        details["Отправителей"] = str(group.senders)
        details["Доля притока"] = f"{share:.0%} ({group.deposits} из {r.deposits})"
        details["Сумма в USD"] = f"${usd:,.2f}" if usd is not None else "не оценена"
        log.info("[%s] identical_deposits: %d депозитов по цене %d (кратных %d) на %s от %d отправителей, %.0f%% "
                 "притока", self.chain.slug, group.deposits, price.unit, len(price.multiples), r.recipient,
                 group.senders, share * 100)
        return Alert(
            chain=self.chain.slug, signal="identical_deposits", contract=r.recipient,
            bucket_start=state.last_processed_ts // self._bs * self._bs, bucket_seconds=self.window_sec,
            metric="deposits", value=group.deposits, tx_hashes=group.tx_hashes, headline=headline, details=details,
            facts={"senders": group.senders, "share": share, "multiples": price.multiples},
        )

    async def _usd(self, token: str | None, amount: int) -> float | None:
        """Сумма депозита в долларах. None — оценить нечем: токена нет в assets или нативная монета не ETH."""
        cfg = self.chain.cfg
        is_eth = cfg.native_symbol == "ETH" if token is None else token in self._eth_tokens
        # Нативный ETH стоит ровно столько же, сколько WETH сети, и знаков у них одинаково — 18.
        asset = token if token is not None else (cfg.weth if is_eth else None)
        if self._prices is not None and asset is not None:
            usd = await self._prices.usd(asset, amount)
            if usd is not None:
                return usd
        if not is_eth or self._eth_usd is None:
            return None
        price = await self._eth_usd()
        return None if price is None else price * amount / 10 ** NATIVE_DECIMALS

    async def _reject_hot_wallet(self, recipient: str, en: Enricher, ctx: EnrichContext) -> None:
        """Отказ, если получатель сам отправил от max_recipient_nonce транзакций: это кошелёк биржи или сервиса."""
        if self.max_recipient_nonce is None:
            return
        nonce = await self._recipient_nonce(recipient, en, ctx)
        if nonce is not None and nonce >= self.max_recipient_nonce:
            raise SuppressAlert(f"горячий кошелёк сервиса: nonce {_grouped(nonce)}, "
                                f"порог {_grouped(self.max_recipient_nonce)}")

    async def _recipient_nonce(self, recipient: str, en: Enricher, ctx: EnrichContext) -> int | None:
        """Nonce только растёт: кэш от порога окончателен, меньшее значение спрашивается на каждом алерте заново.

        Горячие кошельки висят в окне сутками, и без кэша каждый выход из карантина обогащения стоил бы запроса.
        None — RPC недоступен: неизвестность не повод молчать, как и с has_code.
        """
        meta = await ctx.store.wallets_meta.get(ctx.chain.slug, recipient)
        if meta is not None and meta.nonce is not None and meta.nonce >= self.max_recipient_nonce:
            return meta.nonce
        nonce = await en.wallet_nonce(recipient)
        if nonce is not None:
            await ctx.store.wallets_meta.update(ctx.chain.slug, recipient, nonce=nonce, nonce_ts=int(ctx.now()))
        return nonce

    async def enrich(self, alert: Alert, ctx: EnrichContext) -> None:
        en = Enricher(ctx)
        # Первым делом: горячему кошельку не нужны ни метаданные, ни рынок — запросы на них были бы впустую.
        await self._reject_hot_wallet(alert.contract, en, ctx)
        token = alert.details.get("Токен", NATIVE)
        amount = int(alert.details.get("Сумма", "0"))
        if token == NATIVE:
            alert.details["Сумма"] = f"{format_amount(amount, NATIVE_DECIMALS)} {self.chain.cfg.native_symbol}"
        else:
            # Нативная монета сети может логировать переводы контрактом без метаданных: на Arc это `0xffff…fe`,
            # у него name()/symbol()/decimals() ревертят. Тогда подпись и знаки берутся из assets — там они уже
            # описаны, иначе сумма ушла бы сырым целым.
            asset = self._prices.asset(token) if self._prices is not None else None
            _, symbol = await en.token_meta(token)
            symbol = symbol or (asset.symbol if asset is not None else None)
            decimals = await en.token_decimals(token)
            if decimals is None and asset is not None:
                decimals = asset.decimals
            text = format_amount(amount, decimals if decimals is not None else 0)
            alert.details["Сумма"] = f"{text} {symbol}" if symbol else text
            if symbol:
                alert.details["Токен"] = f"{token} ({symbol})"
            # Рынок депонируемого токена, а не получателя: получатель — пресейл или мост, у него пар нет.
            apply_market(alert, Market(token=await token_market_of(ctx, token)), token_detail="Рынок токена")
        alert.headline = _with_amount(alert.headline, alert.details["Сумма"])
        await en.apply_contract_meta(alert)
        if alert.facts:
            alert.card = deposits_card(amount=alert.details["Сумма"], window_sec=alert.bucket_seconds,
                                       address=alert.contract, label=alert.contract_label, **alert.facts)
