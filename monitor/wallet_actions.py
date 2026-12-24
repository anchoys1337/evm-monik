"""Что отслеживаемый кошелёк сделал с NFT-коллекцией за окно: заминтил, купил, продал, получил или отправил — и почём.

Считается по нашим событиям. Покупка — предмет коллекции пришёл кошельку, а в той же транзакции от него ушла оплата:
нативная монета (если транзакцию отправил он) или обёртка ETH (`weth` и `chains.<slug>.eth_wrappers`: WETH, Blur
Pool). Если транзакцию отправил не кошелёк, а обёртка ушла от него, — продали в его ставку: так выглядит принятый бид
на Seaport и Blur. Боевой пример — Lil Pudgys 2026-09-13: продавец одной транзакцией слил шесть штук в чужие ставки,
наш кошелёк отдал за свою 0.33 WETH, а сообщение называло это «заминчено 21 931». Продажа — зеркально: за предмет
пришла обёртка или покупатель заплатил нативной монетой за листинг. Без оплаты — перевод.

Отправитель и value транзакции на block path лежат в событиях (kind=1). На logs-сети их там нет — тогда один
eth_getTransactionByHash на транзакцию, не больше MAX_RPC_TXS на алерт. Оплата другим токеном (USDC и т.п.) видна как
факт, но в ETH не пересчитывается.

Цена штуки — оплата транзакции, делённая на все предметы, которые кошелёк в ней получил (или отдал). Если предметов
больше одного, цена средняя и пишется с «~».
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Iterable

from monitor.market import coin
from monitor.topics import topic0

ZERO_TOPIC = "0x" + "00" * 32
MAX_TXS = 30        # транзакций на алерт: за час столько сделок у человека не бывает, а разбирать бота незачем
MAX_RPC_TXS = 5     # eth_getTransactionByHash на алерт на logs-сети

TxFacts = tuple[str | None, int | None]     # отправитель транзакции, value в wei; None — не известно
ACTIONS = ("minted", "bought", "sold", "received", "sent")      # поля WalletActions: что кошелёк сделал с коллекцией


def _topic(address: str) -> str:
    return "0x" + "0" * 24 + address[2:].lower()


def _amount(data: str | None) -> int:
    if not data or data == "0x":
        return 0
    try:
        return int(data, 16)
    except ValueError:
        return 0


@dataclass
class Deal:
    """Сделки одного вида у кошелька: сколько штук, у скольких видна цена в ETH и какая."""

    count: int = 0
    priced: int = 0
    wei: int = 0
    exact: bool = True                                   # цена каждой штуки точная, а не средняя по транзакции
    units: set[int] = field(default_factory=set)         # цены штуки по сделкам: разные — значит средняя
    via_bid: int = 0
    via_listing: int = 0
    other_currency: int = 0

    def add(self, n: int, unit_wei: int | None, exact: bool, *, via_bid: bool = False, via_listing: bool = False,
            other_currency: bool = False) -> None:
        self.count += n
        if unit_wei is not None:
            self.priced += n
            self.wei += unit_wei * n
            self.units.add(unit_wei)
            self.exact = self.exact and exact
        self.via_bid += n if via_bid else 0
        self.via_listing += n if via_listing else 0
        self.other_currency += n if other_currency else 0

    def merge(self, other: Deal) -> None:
        self.count += other.count
        self.priced += other.priced
        self.wei += other.wei
        self.units |= other.units
        self.exact = self.exact and other.exact
        self.via_bid += other.via_bid
        self.via_listing += other.via_listing
        self.other_currency += other.other_currency

    def price(self, symbol: str = "ETH") -> str:
        """symbol — нативная монета сети (`chains.<slug>.native_symbol`): на Arc это USDC, а не ETH."""
        if self.priced == self.count and self.priced and self.wei == 0:
            return " бесплатно"
        if self.priced:
            approx = "" if self.exact and len(self.units) == 1 and self.priced == self.count else "~"
            return f" по {approx}{coin(self.wei / self.priced / 10 ** 18)} {symbol}"
        if self.other_currency:
            return f", оплата не в {symbol}"
        return ""


@dataclass
class WalletActions:
    minted: Deal = field(default_factory=Deal)
    bought: Deal = field(default_factory=Deal)
    sold: Deal = field(default_factory=Deal)
    received: int = 0
    sent: int = 0

    def parts(self, symbol: str = "ETH") -> list[str]:
        parts: list[str] = []
        if self.minted.count:
            parts.append(f"заминчено {self.minted.count} шт{self.minted.price(symbol)}")
        if self.bought.count:
            text = f"куплено {self.bought.count} шт{self.bought.price(symbol)}"
            if self.bought.via_bid == self.bought.count:
                text += ", продали в бид"
            parts.append(text)
        if self.sold.count:
            text = f"продано {self.sold.count} шт{self.sold.price(symbol)}"
            if self.sold.via_bid == self.sold.count:
                text += " в бид"
            elif self.sold.via_listing == self.sold.count:
                text += " с листинга"
            parts.append(text)
        if self.received:
            parts.append(f"получено {self.received} шт")
        if self.sent:
            parts.append(f"отправлено {self.sent} шт")
        return parts


def combined(actions: Iterable[WalletActions]) -> WalletActions:
    """Сводка по всем кошелькам — для заголовка."""
    out = WalletActions()
    for acts in actions:
        out.minted.merge(acts.minted)
        out.bought.merge(acts.bought)
        out.sold.merge(acts.sold)
        out.received += acts.received
        out.sent += acts.sent
    return out


async def wallet_actions(store: Any, chain: str, contract: str, wallets: list[str], start: int, end: int,
                         wrappers: frozenset[str], tx_facts: Callable[[str], Awaitable[TxFacts]]
                         ) -> dict[str, WalletActions]:
    """Действия кошельков с коллекцией за [start, end). Кошелька нет в ответе — её предметов он не двигал."""
    if not wallets:
        return {}
    topics = {_topic(w): w.lower() for w in wallets}
    transfer = topic0("Transfer")
    marks = ",".join("?" * len(topics))
    rows = await store.db.fetchall(
        "SELECT tx_hash, MIN(block_number) AS block FROM events WHERE chain = ? AND block_ts >= ? AND block_ts < ? "
        f"AND address = ? AND kind = 0 AND topic0 = ? AND topic3 IS NOT NULL AND (topic1 IN ({marks}) OR topic2 IN "
        f"({marks})) GROUP BY tx_hash ORDER BY block LIMIT ?",
        (chain, start, end, contract, transfer, *topics, *topics, MAX_TXS),
    )
    result: dict[str, WalletActions] = {}
    rpc_left = MAX_RPC_TXS
    for row in rows:
        tx = row["tx_hash"]
        events = await store.db.fetchall(
            "SELECT kind, address, tx_from, topic0, topic1, topic2, topic3, data FROM events "
            "WHERE chain = ? AND tx_hash = ?", (chain, tx),
        )
        call = next((e for e in events if e["kind"] == 1), None)
        if call is not None:
            sender, value = call["tx_from"], _amount(call["data"])
        elif rpc_left > 0:
            rpc_left -= 1
            sender, value = await tx_facts(tx)
        else:
            sender, value = None, None
        logs = [e for e in events if e["kind"] == 0 and e["topic0"] == transfer]
        items = [e for e in logs if e["topic3"] is not None]
        tokens = [e for e in logs if e["topic3"] is None]
        for topic, wallet in topics.items():
            here = [e for e in items if e["address"] == contract]
            minted = sum(1 for e in here if e["topic1"] == ZERO_TOPIC and e["topic2"] == topic)
            got = sum(1 for e in here if e["topic1"] != ZERO_TOPIC and e["topic2"] == topic)
            gave = sum(1 for e in here if e["topic1"] == topic)
            if not (minted or got or gave):
                continue
            acts = result.setdefault(wallet, WalletActions())
            if minted or got:
                received_items = sum(1 for e in items if e["topic2"] == topic)
                native = value if sender == wallet and value else 0
                cost = sum(_amount(e["data"]) for e in tokens if e["address"] in wrappers and e["topic1"] == topic)
                cost += native
                other = any(e["address"] not in wrappers and e["topic1"] == topic for e in tokens)
                unit = cost // received_items if cost else None
                exact = received_items == 1
                bid = sender is not None and sender != wallet
                if minted:
                    if cost or other:
                        acts.minted.add(minted, unit, exact, other_currency=not cost)
                    elif sender == wallet and value == 0:
                        acts.minted.add(minted, 0, True)             # сам отправил и ничего не заплатил
                    else:
                        acts.minted.add(minted, None, exact)         # минтил не он или value не известен
                if got:
                    if cost or other:
                        acts.bought.add(got, unit, exact, via_bid=bid, other_currency=not cost)
                    else:
                        acts.received += got
            if gave:
                given_items = sum(1 for e in items if e["topic1"] == topic)
                income = sum(_amount(e["data"]) for e in tokens if e["address"] in wrappers and e["topic2"] == topic)
                other = any(e["address"] not in wrappers and e["topic2"] == topic for e in tokens)
                if income or other:
                    acts.sold.add(gave, income // given_items if income else None, given_items == 1,
                                  via_bid=sender == wallet, other_currency=not income)
                elif sender is not None and sender != wallet and value:
                    # Покупатель заплатил нативной монетой за листинг: делим на всё, что продано в транзакции.
                    sold = sum(1 for e in items if e["topic1"] != ZERO_TOPIC)
                    acts.sold.add(gave, value // sold, sold == 1, via_listing=True)
                else:
                    acts.sent += gave
    return result
