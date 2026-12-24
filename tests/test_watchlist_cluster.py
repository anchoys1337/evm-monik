"""S14 watchlist_cluster: сколько отслеживаемых кошельков зашло в один контракт за окно и рост этого числа."""

from __future__ import annotations

import pytest

from monitor.store import Store, WatchlistEntry

C1 = "0x" + "11" * 20
C2 = "0x" + "22" * 20
W1 = "0x" + "a1" * 20
W2 = "0x" + "a2" * 20
W3 = "0x" + "a3" * 20
T = 1_800_000_000


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def test_touch_keeps_first_and_last_time(store):
    """Первое касание фиксируется навсегда, последнее двигается: окно считается по последнему."""
    await store.watchlist.touch("eth", C1, W1, ts=T, tx_hash="0xaa")
    await store.watchlist.touch("eth", C1, W1, ts=T + 600, tx_hash="0xbb")

    (cluster,) = await store.watchlist.clusters("eth", since=T)

    assert cluster.contract == C1
    assert cluster.wallets == [W1]
    assert (cluster.first_ts, cluster.last_ts) == (T, T + 600)
    assert cluster.touches == 2
    assert cluster.tx_hashes == ["0xbb"]                  # ссылка на самое свежее касание


async def test_clusters_group_wallets_by_contract(store):
    await store.watchlist.touch("eth", C1, W1, ts=T, tx_hash="0xa1")
    await store.watchlist.touch("eth", C1, W2, ts=T + 60, tx_hash="0xa2")
    await store.watchlist.touch("eth", C2, W3, ts=T + 90, tx_hash="0xa3")

    by_contract = {c.contract: c for c in await store.watchlist.clusters("eth", since=T)}

    assert sorted(by_contract[C1].wallets) == sorted([W1, W2])
    assert by_contract[C2].wallets == [W3]
    assert by_contract[C1].tx_hashes == ["0xa2", "0xa1"]  # свежие первыми


async def test_clusters_drop_wallets_outside_the_window(store):
    """Кошелёк, заходивший вчера, в часовой кластер не входит: сигнал про то, что происходит сейчас."""
    await store.watchlist.touch("eth", C1, W1, ts=T - 7200, tx_hash="0xold")
    await store.watchlist.touch("eth", C1, W2, ts=T, tx_hash="0xnew")

    (cluster,) = await store.watchlist.clusters("eth", since=T - 3600)

    assert cluster.wallets == [W2]


async def test_clusters_are_per_chain(store):
    await store.watchlist.touch("eth", C1, W1, ts=T, tx_hash="0xa")
    await store.watchlist.touch("robinhood", C1, W2, ts=T, tx_hash="0xb")

    (cluster,) = await store.watchlist.clusters("robinhood", since=T)

    assert cluster.wallets == [W2]


async def test_old_touches_are_pruned(store):
    await store.watchlist.touch("eth", C1, W1, ts=T - 100_000, tx_hash="0xold")
    await store.watchlist.touch("eth", C1, W2, ts=T, tx_hash="0xnew")

    removed = await store.watchlist.prune_touches(before=T - 3600)

    assert removed == 1
    assert (await store.watchlist.clusters("eth", since=0))[0].wallets == [W2]


# --- детектор ------------------------------------------------------------------------------------

from monitor.config_schema import ChainConfig, DetectorConfig
from monitor.detectors.watchlist_cluster import WatchlistClusterDetector
from monitor.models import Alert, Event
from monitor.settings import ChainRuntime
from monitor.topics import topic0

BS = 300
TRANSFER = topic0("Transfer")
ZERO = "0x" + "00" * 32


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def chain_runtime(slug: str = "eth", native_symbol: str = "ETH") -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Eth", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"},
                      native_symbol=native_symbol)
    return ChainRuntime(slug=slug, cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


def detector(store: Store, chain: ChainRuntime | None = None, clock=None, **params) -> WatchlistClusterDetector:
    # Механика касаний, роста и обогащения проверяется на пороге в один кошелёк: так короче. Боевой порог — два,
    # он и всё, что появляется только с ним, проверяются отдельными тестами ниже.
    cfg = DetectorConfig.model_validate({"enabled": True, "min_wallets": 1, **params})
    extra = {"clock": clock} if clock is not None else {}
    return WatchlistClusterDetector(cfg, chain or chain_runtime(), store, bucket_seconds=BS, **extra)


def mint_log(ts: int, wallet: str, contract: str = C1, tx: str = "0xaa") -> Event:
    """Минт NFT: Transfer с from=0x0, получатель в topic2, tokenId в topic3."""
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=0, address=contract,
                 topic0=TRANSFER, topic1=ZERO, topic2=pad(wallet), topic3=pad("0x01"), data="0x", tx_from=None, kind=0)


async def watched(store: Store, *wallets: str) -> None:
    await store.watchlist.add([WatchlistEntry("eth", w, label=f"кит {i}") for i, w in enumerate(wallets, 1)])


async def set_state(store: Store, ts: int) -> None:
    await store.chain_state.set("eth", last_processed_block=ts // 12, last_processed_ts=ts, head_block=ts // 12,
                                head_ts=ts)


async def test_one_tracked_wallet_is_enough(store):
    """Порог — один кошелёк: первый же зашедший из watchlist это уже сигнал."""
    await watched(store, W1)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)

    (alert,) = await d.on_tick(head_block=1)

    assert alert.signal == "watchlist_cluster" and alert.contract == C1
    assert alert.value == 1
    assert "кит 1" in alert.details["Кошельки"]
    assert alert.tx_hashes == ["0xaa"]


async def test_second_wallet_sends_a_new_alert_with_growth(store):
    """Пришёл второй кошелёк — надо уведомить снова: «уже 2». Без роста повторов быть не должно."""
    await watched(store, W1, W2)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (first,) = await d.on_tick(head_block=1)
    await store.alerts.record(first)

    assert await d.on_tick(head_block=1) == []            # состав не изменился — молчим

    await d.on_events([mint_log(T + 60, W2, tx="0xbb")])
    (second,) = await d.on_tick(head_block=1)

    assert second.value == 2
    assert "было 1" in second.details["Кошельков"]


async def test_min_wallets_threshold_is_configurable(store):
    await watched(store, W1, W2, W3)
    d = detector(store, min_wallets=3)
    await d.on_events([mint_log(T, W1), mint_log(T + 1, W2, tx="0xbb")])
    await set_state(store, T + 10)

    assert await d.on_tick(head_block=1) == []

    await d.on_events([mint_log(T + 2, W3, tx="0xcc")])

    (alert,) = await d.on_tick(head_block=1)
    assert alert.value == 3


async def test_doubling_is_called_out(store):
    """«Уже вдвое больше, чем в прошлом алерте» — то, что нельзя пропустить."""
    await watched(store, W1, W2, W3)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (first,) = await d.on_tick(head_block=1)
    await store.alerts.record(first)
    await d.on_events([mint_log(T + 30, W2, tx="0xbb"), mint_log(T + 31, W3, tx="0xcc")])

    (second,) = await d.on_tick(head_block=1)

    assert second.value == 3
    assert "вдвое" in second.details["Кошельков"]


async def test_wallets_outside_the_window_do_not_count(store):
    await watched(store, W1, W2)
    d = detector(store, window_sec=3600)
    await d.on_events([mint_log(T - 7200, W1)])
    await d.on_events([mint_log(T, W2, tx="0xbb")])
    await set_state(store, T + 10)

    (alert,) = await d.on_tick(head_block=1)

    assert alert.value == 1 and "кит 2" in alert.details["Кошельки"]


async def test_untracked_wallets_are_ignored(store):
    await watched(store, W1)
    d = detector(store)

    await d.on_events([mint_log(T, W2)])
    await set_state(store, T + 10)

    assert await d.on_tick(head_block=1) == []


async def test_block_path_uses_tx_sender(store):
    await watched(store, W1)
    d = detector(store)
    tx = Event(chain="eth", block_number=1, block_ts=T, tx_hash="0xdd", log_index=-1, address=C1, topic0="0x1249c58b",
               topic1=None, topic2=None, topic3=None, data="0x0", tx_from=W1, kind=1)

    await d.on_events([tx])
    await set_state(store, T + 10)

    (alert,) = await d.on_tick(head_block=1)
    assert alert.value == 1


async def test_touch_on_own_address_is_not_activity(store):
    """Кошелёк из watchlist сам оказался «контрактом» события — это перевод ему, а не заход в проект."""
    await watched(store, W1)
    d = detector(store)

    await d.on_events([mint_log(T, W1, contract=W1)])
    await set_state(store, T + 10)

    assert await d.on_tick(head_block=1) == []


# --- порог в два кошелька ------------------------------------------

MARKET = "0x" + "5e" * 20
SELLER = "0x" + "99" * 20


def call(ts: int, wallet: str, contract: str, tx: str) -> Event:
    """Транзакция кошелька на контракт (block path): контракт виден как tx.to."""
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=-1, address=contract,
                 topic0="0x12345678", topic1=None, topic2=None, topic3=None, data="0x0", tx_from=wallet, kind=1)


def transfer_log(ts: int, sender: str, receiver: str, contract: str, tx: str, log_index: int = 0) -> Event:
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=log_index, address=contract,
                 topic0=TRANSFER, topic1=pad(sender), topic2=pad(receiver), topic3=pad("0x01"), data="0x", tx_from=None,
                 kind=0)


async def two_wallet_alert(store: Store, d: WatchlistClusterDetector) -> Alert:
    """W1 и W2 зашли в C1 разными транзакциями, алерт принят pipeline (записан в alerts)."""
    await d.on_events([mint_log(T, W1), mint_log(T + 60, W2, tx="0xbb")])
    await set_state(store, T + 70)
    (alert,) = await d.on_tick(head_block=1)
    await store.alerts.record(alert)
    return alert


async def test_default_threshold_is_two_wallets(store):
    """Один кошелёк — не сигнал: сообщение приходит, только когда в контракт зашли двое и больше."""
    await watched(store, W1, W2)
    d = WatchlistClusterDetector(DetectorConfig(enabled=True), chain_runtime(), store, bucket_seconds=BS)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)

    assert await d.on_tick(head_block=1) == []

    await d.on_events([mint_log(T + 60, W2, tx="0xbb")])
    await set_state(store, T + 70)

    (alert,) = await d.on_tick(head_block=1)
    assert alert.value == 2


async def test_same_wallets_do_not_repeat_when_the_window_moves_on(store):
    """Боевые данные 2026-09-13: 9 алертов из 31 — тот же кошелёк в том же контракте ровно через час. Прошлый алерт
    уходил из часового окна, и детектор забывал, что уже говорил об этом составе."""
    await watched(store, W1, W2)
    d = detector(store, min_wallets=2)
    await two_wallet_alert(store, d)

    later = T + 70 * 60                      # оба продолжают торговать контрактом, прошлый алерт — вне окна
    await d.on_events([mint_log(later, W1, tx="0xcc"), mint_log(later + 30, W2, tx="0xdd")])
    await set_state(store, later + 40)

    assert await d.on_tick(head_block=1) == []


async def test_restart_does_not_repeat_the_same_wallets(store):
    """Кого уже называли, помнит база, а не процесс: после перезапуска тот же состав не приходит заново."""
    await watched(store, W1, W2)
    await two_wallet_alert(store, detector(store, min_wallets=2))

    restarted = detector(store, min_wallets=2)
    later = T + 70 * 60
    await restarted.on_events([mint_log(later, W1, tx="0xcc"), mint_log(later + 30, W2, tx="0xdd")])
    await set_state(store, later + 40)

    assert await restarted.on_tick(head_block=1) == []


async def test_new_wallet_is_reported_even_if_the_count_did_not_grow(store):
    """«На каждый следующий кошелёк» — это новый адрес, а не рекорд числа: первый ушёл из окна, пришёл третий."""
    await watched(store, W1, W2, W3)
    d = detector(store, min_wallets=2)
    await two_wallet_alert(store, d)

    later = T + 90 * 60                      # W1 уже вне часового окна, W2 ещё торгует, заходит W3
    await d.on_events([mint_log(later, W2, tx="0xcc"), mint_log(later + 30, W3, tx="0xdd")])
    await set_state(store, later + 40)

    (alert,) = await d.on_tick(head_block=1)
    assert alert.value == 2
    assert "кит 3" in alert.details["Кошельки"]
    assert "новых: 1" in alert.details["Кошельков"]


async def test_same_wallets_are_reported_again_after_the_memory_expires(store):
    await watched(store, W1, W2)
    d = detector(store, min_wallets=2, renotify_after_sec=6 * 3600)
    await two_wallet_alert(store, d)

    later = T + 7 * 3600
    await d.on_events([mint_log(later, W1, tx="0xcc"), mint_log(later + 30, W2, tx="0xdd")])
    await set_state(store, later + 40)

    (again,) = await d.on_tick(head_block=1)
    assert again.value == 2


async def test_wallets_reported_on_another_contract_do_not_count(store):
    await watched(store, W1, W2)
    d = detector(store, min_wallets=2)
    await d.on_events([mint_log(T, W1, contract=C2), mint_log(T + 60, W2, contract=C2, tx="0xbb")])
    await set_state(store, T + 70)
    (first,) = await d.on_tick(head_block=1)
    await store.alerts.record(first)

    await d.on_events([mint_log(T + 100, W1, tx="0xcc"), mint_log(T + 110, W2, tx="0xdd")])
    await set_state(store, T + 120)

    (second,) = await d.on_tick(head_block=1)
    assert (first.contract, second.contract) == (C2, C1)


@pytest.mark.parametrize("events", [
    [transfer_log(T, W1, W2, C1, tx="0xaa")],                                          # перевод между нашими
    [transfer_log(T, SELLER, W1, C1, tx="0xaa"), transfer_log(T, SELLER, W2, C1, tx="0xaa", log_index=1)],  # раздача
], ids=["transfer-between-watched", "airdrop-to-both"])
async def test_wallets_of_one_transaction_are_not_a_cluster(store, events):
    """Одна транзакция на двоих — это не двое зашедших: так выглядит перевод между своими кошельками или раздача
    токена по известным адресам."""
    await watched(store, W1, W2)
    d = detector(store, min_wallets=2)

    await d.on_events(events)
    await set_state(store, T + 10)

    assert await d.on_tick(head_block=1) == []


@pytest.mark.parametrize("direction", ["bought", "sold"])
async def test_marketplace_of_a_trade_is_not_the_project(store, direction):
    """Сделка через маркетплейс или агрегатор: транзакция идёт на посредника, а токен кошелька двигается на другом
    контракте. Проект — этот токен. Иначе двое наших, купивших разное через Seaport, «сошлись в Seaport»."""
    await watched(store, W1, W2)
    d = detector(store, min_wallets=2)
    events = []
    for wallet, collection, tx in ((W1, C1, "0x01"), (W2, C2, "0x02")):
        sender, receiver = (SELLER, wallet) if direction == "bought" else (wallet, SELLER)
        events += [call(T, wallet, MARKET, tx), transfer_log(T, sender, receiver, collection, tx)]

    await d.on_events(events)
    await set_state(store, T + 10)

    assert await d.on_tick(head_block=1) == []


async def test_call_that_moves_no_token_of_the_wallet_still_counts(store):
    """Депозит ETH в пресейл или протокол: токен кошелька не двигался, значит адрес вызова и есть проект."""
    await watched(store, W1, W2)
    d = detector(store, min_wallets=2)

    await d.on_events([call(T, W1, C1, "0x01"), call(T + 5, W2, C1, "0x02")])
    await set_state(store, T + 10)

    (alert,) = await d.on_tick(head_block=1)
    assert alert.contract == C1 and alert.value == 2


# --- обогащение: floor, цена минта, картинка -----------------------------------------------------

from dataclasses import replace

from monitor.detectors.enrich import EnrichContext
from monitor.opensea import CollectionInfo, Drop
from monitor.x_search import collection_search


class FakeOpenSea:
    def __init__(self, info: CollectionInfo | None, drop: Drop | None = None):
        self.info = info
        self.asked: list[tuple[str, str]] = []
        self._drop = drop

    async def drop(self, slug: str) -> Drop | None:
        return self._drop

    async def collection(self, chain: str, address: str) -> CollectionInfo | None:
        self.asked.append((chain, address))
        return self.info

    def unknown(self, chain: str, address: str) -> bool:
        return False                                    # None в info — OpenSea не ответила


class FakePool:
    """Только то, что нужно обогащению S14: getCode, name/symbol и value транзакции минта."""

    def __init__(self, value_wei: int = 5 * 10 ** 15):
        self.value = value_wei
        self.calls: list[str] = []

    async def call(self, method, params):
        self.calls.append(method)
        if method == "eth_getCode":
            return "0x6001"
        if method == "eth_getTransactionByHash":
            return {"hash": params[0], "from": W1, "value": hex(self.value)}
        if method == "eth_call":
            return "0x"
        raise AssertionError(method)


HASHCATS = CollectionInfo(slug="hash-cats", name="Hashcats", image_url="https://img/hashcats.svg",
                          opensea_url="https://opensea.io/collection/hash-cats",
                          twitter_url="https://x.com/hashcats_rh", total_supply=3489,
                          floor_price=0.0809, floor_symbol="ETH")


def enrich_ctx(store: Store, pool: FakePool, opensea) -> EnrichContext:
    from tests.test_enrich import chain_runtime as enrich_chain
    return EnrichContext(chain=enrich_chain(etherscan_chain_id=None), store=store, pool=pool, etherscan=None,
                         tx_links=3, bucket_seconds=BS, now=lambda: T, opensea=opensea)


async def seed_mints(store: Store, count: int, ts: int = T, tx: str = "0xaa") -> None:
    """count минтов в одной транзакции: цена за штуку = value / count."""
    await store.events.insert([
        Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=i, address=C1, topic0=TRANSFER,
              topic1=ZERO, topic2=pad(W1), topic3=pad(hex(i)), data="0x", tx_from=None, kind=0)
        for i in range(count)
    ])


async def test_enrich_adds_floor_links_and_image(store):
    await watched(store, W1)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)
    os_client = FakeOpenSea(HASHCATS)

    await d.enrich(alert, enrich_ctx(store, FakePool(), os_client))

    assert alert.contract_label == "Hashcats"
    assert alert.details["Floor"] == "0.0809 ETH"
    assert alert.links == {"OpenSea": "https://opensea.io/collection/hash-cats", "X": "https://x.com/hashcats_rh"}
    assert "Ссылки" not in alert.details
    assert alert.image_url == "https://img/hashcats.svg"
    assert os_client.asked == [("eth", C1)]


async def test_enrich_adds_collection_volume_right_after_floor(store):
    await watched(store, W1)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)
    traded = replace(HASHCATS, volume_24h=0.2054, volume_total=14.075, volume_symbol="ETH")

    await d.enrich(alert, enrich_ctx(store, FakePool(), FakeOpenSea(traded)))

    keys = list(alert.details)
    assert keys[keys.index("Floor") + 1] == "Объём"
    assert alert.details["Объём"] == "24ч 0.205 ETH · всего 14.1 ETH"


async def test_enrich_counts_mints_and_price_per_item(store):
    """Цена минта = value транзакции, делённая на число заминченных в ней штук."""
    await watched(store, W1)
    d = detector(store)
    await seed_mints(store, count=5, tx="0xaa")
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)

    await d.enrich(alert, enrich_ctx(store, FakePool(value_wei=5 * 10 ** 15), FakeOpenSea(HASHCATS)))

    assert alert.details["Заминчено"].startswith("5")
    assert alert.details["Цена минта"] == "0.001 ETH"        # 0.005 ETH за 5 штук
    assert "3489" in alert.details["Заминчено"]              # всего в коллекции — из OpenSea


async def test_enrich_survives_without_opensea(store):
    """OpenSea выключен или не знает контракт: алерт уходит с name()/symbol(), без floor и картинки."""
    await watched(store, W1)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)

    await d.enrich(alert, enrich_ctx(store, FakePool(), FakeOpenSea(None)))

    assert "Floor" not in alert.details
    assert alert.image_url is None


async def test_enrich_marks_free_mint(store):
    await watched(store, W1)
    d = detector(store)
    await seed_mints(store, count=2, tx="0xaa")
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)

    await d.enrich(alert, enrich_ctx(store, FakePool(value_wei=0), FakeOpenSea(HASHCATS)))

    assert alert.details["Цена минта"] == "бесплатно"


# --- что кошелёк сделал с коллекцией: заминтил, купил, продал — и почём ------------------------------

WETH = "0x" + "c0" * 20
BLUR_POOL = "0x" + "b1" * 20
BIDDER = "0x" + "b2" * 20
FEE = "0x" + "fe" * 20
ZERO_ADDRESS = "0x" + "00" * 20
ETH = 10 ** 18


def wrapped_chain(native_symbol: str = "ETH") -> ChainRuntime:
    """Сеть с обёртками ETH: WETH — из поля weth, Blur Pool — из eth_wrappers."""
    cfg = ChainConfig(chain_id=1, name="Eth", block_time_sec=12, poll_interval_sec=12, default_ingest=["block", "logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"}, weth=WETH,
                      eth_wrappers=[BLUR_POOL], native_symbol=native_symbol)
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"block", "logs"}))


def paid(ts: int, sender: str, receiver: str, wei: int, tx: str, log_index: int, token: str = WETH) -> Event:
    """Перевод обёртки ETH (ERC-20: у Transfer нет topic3, сумма в data)."""
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=log_index, address=token,
                 topic0=TRANSFER, topic1=pad(sender), topic2=pad(receiver), topic3=None, data="0x" + f"{wei:064x}",
                 tx_from=None, kind=0)


def sent_tx(ts: int, sender: str, to: str, tx: str, value_wei: int = 0) -> Event:
    """Сама транзакция на block path: отправитель и value."""
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=-1, address=to,
                 topic0="0x87201b41", topic1=None, topic2=None, topic3=None, data=hex(value_wei), tx_from=sender,
                 kind=1)


async def enriched(store: Store, events: list[Event], pool: FakePool | None = None,
                   chain: ChainRuntime | None = None, drop: Drop | None = None,
                   info: CollectionInfo | None = None) -> Alert:
    """События прошли ingest (в базе и в детекторе), S14 по C1 собран и обогащён."""
    await watched(store, W1)
    d = WatchlistClusterDetector(DetectorConfig(enabled=True, min_wallets=1), chain or wrapped_chain(), store,
                                 bucket_seconds=BS)
    await store.events.insert(events)
    await d.on_events(events)
    await set_state(store, T + 10)
    (alert,) = [a for a in await d.on_tick(head_block=1) if a.contract == C1]
    await d.enrich(alert, enrich_ctx(store, pool or FakePool(), FakeOpenSea(info or HASHCATS, drop)))
    return alert


async def test_sold_into_the_wallets_bid_is_a_purchase_with_price(store):
    """Боевой Lil Pudgys 2026-09-13: продавец одной транзакцией через Seaport слил шесть штук в чужие ставки, наш
    кошелёк отдал за свою 0.33 WETH. В сообщении стояло «заминчено 21 931» — счёт коллекции, а не действие кошелька."""
    tx = "0xad5e"
    pool = FakePool()
    alert = await enriched(store, [
        sent_tx(T, SELLER, MARKET, tx),
        paid(T, BIDDER, SELLER, 333 * ETH // 1000, tx, 1),
        paid(T, W1, SELLER, 330 * ETH // 1000, tx, 2),
        paid(T, SELLER, FEE, 19 * ETH // 1000, tx, 3),
        transfer_log(T, SELLER, BIDDER, C1, tx, log_index=4),
        transfer_log(T, SELLER, W1, C1, tx, log_index=5),
    ], pool)

    assert alert.headline == "куплено 1 шт по 0.33 ETH, продали в бид"
    assert alert.details["Кошельки"] == "кит 1 (0xa1a1…a1a1): куплено 1 шт по 0.33 ETH, продали в бид"
    assert "Прогресс" not in alert.details and "Заминчено" not in alert.details
    assert "eth_getTransactionByHash" not in pool.calls       # отправитель и value — из событий block path


async def test_blur_pool_is_paid_like_eth(store):
    tx = "0xb1"
    alert = await enriched(store, [
        sent_tx(T, SELLER, MARKET, tx),
        paid(T, W1, SELLER, 2 * ETH // 10, tx, 1, token=BLUR_POOL),
        transfer_log(T, SELLER, W1, C1, tx, log_index=2),
    ])

    assert alert.details["Кошельки"].endswith("куплено 1 шт по 0.2 ETH, продали в бид")


async def test_direct_purchase_paid_in_eth_is_not_a_bid(store):
    tx = "0x02"
    alert = await enriched(store, [
        sent_tx(T, W1, MARKET, tx, value_wei=ETH // 2),
        transfer_log(T, SELLER, W1, C1, tx, log_index=0),
        transfer_log(T, SELLER, W1, C1, tx, log_index=1),
    ])

    assert alert.headline == "куплено 2 шт по ~0.25 ETH"       # две штуки одной оплатой: цена каждой — средняя


async def test_wallet_mint_is_called_a_mint_with_price_and_keeps_progress(store):
    tx = "0x03"
    alert = await enriched(store, [
        sent_tx(T, W1, C1, tx, value_wei=2 * ETH // 100),
        transfer_log(T, ZERO_ADDRESS, W1, C1, tx, log_index=0),
        transfer_log(T, ZERO_ADDRESS, W1, C1, tx, log_index=1),
    ])

    assert alert.details["Кошельки"].endswith("заминчено 2 шт по ~0.01 ETH")
    assert "Прогресс" in alert.details and alert.headline.startswith("первая засечка")


async def test_sale_into_someone_elses_bid(store):
    tx = "0x04"
    alert = await enriched(store, [
        sent_tx(T, W1, MARKET, tx),
        paid(T, BIDDER, W1, 31 * ETH // 100, tx, 1),
        paid(T, W1, FEE, 31 * ETH // 10_000, tx, 2),           # комиссия с продавца не меняет цену сделки
        transfer_log(T, W1, BIDDER, C1, tx, log_index=3),
    ])

    assert alert.headline == "продано 1 шт по 0.31 ETH в бид"


async def test_listing_bought_by_someone_else_is_a_sale(store):
    tx = "0x05"
    alert = await enriched(store, [
        sent_tx(T, BIDDER, MARKET, tx, value_wei=4 * ETH // 10),
        transfer_log(T, W1, BIDDER, C1, tx, log_index=0),
    ])

    assert alert.headline == "продано 1 шт по 0.4 ETH с листинга"


async def test_item_without_payment_is_received_not_bought(store):
    tx = "0x06"
    alert = await enriched(store, [
        sent_tx(T, SELLER, C1, tx),
        transfer_log(T, SELLER, W1, C1, tx, log_index=0),
    ])

    assert alert.headline == "получено 1 шт"


async def test_free_mint_by_the_wallet_itself(store):
    tx = "0x08"
    alert = await enriched(store, [sent_tx(T, W1, C1, tx), transfer_log(T, ZERO_ADDRESS, W1, C1, tx, log_index=0)])

    assert alert.details["Кошельки"].endswith("заминчено 1 шт бесплатно")


async def test_item_paid_by_someone_else_is_received_not_bought(store):
    """Чужая транзакция с value — это чужие деньги: кошелёк предмет получил, но не платил."""
    tx = "0x09"
    alert = await enriched(store, [
        sent_tx(T, BIDDER, MARKET, tx, value_wei=ETH // 2),
        transfer_log(T, SELLER, W1, C1, tx, log_index=0),
    ])

    assert alert.headline == "получено 1 шт"


async def test_logs_only_chain_asks_rpc_for_sender_and_value(store):
    """На logs-сети транзакции в событиях нет: отправитель и value — одним eth_getTransactionByHash."""
    pool = FakePool(value_wei=2 * ETH // 10)                  # FakePool отвечает from = W1
    alert = await enriched(store, [transfer_log(T, SELLER, W1, C1, "0x07", log_index=0)], pool)

    assert alert.headline == "куплено 1 шт по 0.2 ETH"
    assert pool.calls.count("eth_getTransactionByHash") == 1


async def test_prices_are_labelled_with_the_chain_native_coin(store):
    """На Arc нативная монета — USDC: и цена минта, и цена сделки кошелька должны называть её, а не ETH.

    Слаг сети оставлен eth, чтобы не пересеивать события: проверяется подпись монеты, а не маршрутизация.
    """
    await watched(store, W1)
    d = detector(store, chain=chain_runtime(native_symbol="USDC"))
    await seed_mints(store, count=5, tx="0xaa")
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)

    await d.enrich(alert, enrich_ctx(store, FakePool(value_wei=5 * 10 ** 15), FakeOpenSea(HASHCATS)))

    assert alert.details["Цена минта"] == "0.001 USDC"


async def test_wallet_deal_price_is_labelled_with_the_chain_native_coin(store):
    """Продажа в бид на Arc: «куплено 1 шт по 0.33 USDC» — монета сети, а не ETH."""
    tx = "0xad5e"
    alert = await enriched(store, [
        sent_tx(T, SELLER, MARKET, tx),
        paid(T, W1, SELLER, 330 * ETH // 1000, tx, 2),
        transfer_log(T, SELLER, W1, C1, tx, log_index=5),
    ], chain=wrapped_chain(native_symbol="USDC"))

    assert alert.headline == "куплено 1 шт по 0.33 USDC, продали в бид"
    assert alert.details["Кошельки"].endswith("куплено 1 шт по 0.33 USDC, продали в бид")


async def test_watchlist_imported_while_running_is_picked_up(store):
    """`import-watchlist` — отдельный процесс, поэтому список перечитывается по TTL. Без этого залитые кошельки
    начинали работать только после перезапуска монитора: на новой сети (arc) watchlist пуст в момент старта."""
    clock = [float(T)]
    d = detector(store, clock=lambda: clock[0])

    await d.on_events([mint_log(T, W1)])              # watchlist пуст: касаний нет
    await watched(store, W1)                          # залили список другим процессом
    await d.on_events([mint_log(T + 1, W1, tx="0xbb")])
    await set_state(store, T + 10)
    assert await d.on_tick(head_block=1) == []        # минуту список ещё кэширован: запрос не на каждый батч

    clock[0] += 61
    await d.on_events([mint_log(T + 2, W1, tx="0xcc")])
    (alert,) = await d.on_tick(head_block=1)

    assert alert.wallets == [W1]


# --- в счёт идут только минт, покупка и продажа NFT -------------------------
#
# «watchlist_cluster — убери транзакции о покупке, продаже токенов и переводы». По неделе боевой базы из 129
# сообщений 93 были про контракты, где кошельки не двигали ни одного NFT (мемкоины, стейблы, маркетплейсы), 12 —
# только про переводы NFT без оплаты. Кошелёк теперь засчитывается в кластер, только если за окно заминтил, купил
# или продал предмет коллекции; остальные касания в счёт и в сообщение не попадают.

from pathlib import Path

import yaml

from monitor.config_schema import RootConfig

W4 = "0x" + "a4" * 20
MEME = "0x" + "4d" * 20
POOL = "0x" + "9f" * 20
COUNTED = ["minted", "bought", "sold"]


def nft_only(store: Store, chain: ChainRuntime | None = None, tx_facts=None, **params) -> WatchlistClusterDetector:
    cfg = DetectorConfig.model_validate({"enabled": True, "min_wallets": 2, "count_actions": COUNTED, **params})
    return WatchlistClusterDetector(cfg, chain or wrapped_chain(), store, bucket_seconds=BS, tx_facts=tx_facts)


async def ingested(store: Store, d: WatchlistClusterDetector, events: list[Event], until: int = T + 70) -> None:
    """События прошли ingest: лежат в базе (по ним разбираются действия) и показаны детектору (касания)."""
    await store.events.insert(events)
    await d.on_events(events)
    await set_state(store, until)


def token_buy(ts: int, wallet: str, tx: str, token: str = MEME) -> list[Event]:
    """Покупка ERC-20 за WETH через пул: у Transfer токена нет topic3."""
    return [sent_tx(ts, wallet, POOL, tx), paid(ts, wallet, POOL, ETH // 10, tx, 0),
            paid(ts, POOL, wallet, 10 ** 21, tx, 1, token=token)]


def free_mint(ts: int, wallet: str, tx: str) -> list[Event]:
    return [sent_tx(ts, wallet, C1, tx), transfer_log(ts, ZERO_ADDRESS, wallet, C1, tx, log_index=0)]


def gift(ts: int, wallet: str, tx: str) -> list[Event]:
    """Предмет пришёл без оплаты: перевод, а не покупка."""
    return [sent_tx(ts, SELLER, C1, tx), transfer_log(ts, SELLER, wallet, C1, tx, log_index=0)]


def bought_for_weth(ts: int, wallet: str, tx: str) -> list[Event]:
    return [sent_tx(ts, wallet, MARKET, tx), paid(ts, wallet, SELLER, 3 * ETH // 10, tx, 0),
            transfer_log(ts, SELLER, wallet, C1, tx, log_index=1)]


def sold_for_weth(ts: int, wallet: str, tx: str) -> list[Event]:
    return [sent_tx(ts, BIDDER, MARKET, tx), paid(ts, BIDDER, wallet, 3 * ETH // 10, tx, 0),
            transfer_log(ts, wallet, BIDDER, C1, tx, log_index=1)]


async def test_token_trades_are_not_a_cluster(store):
    await watched(store, W1, W2)
    d = nft_only(store)
    await ingested(store, d, token_buy(T, W1, "0x01") + token_buy(T + 60, W2, "0x02"))

    assert await d.on_tick(head_block=1) == []
    # Без настройки это были бы кластеры двух кошельков на MEME и на WETH, которым платили: значит, отсёк именно
    # новый счёт.
    legacy = WatchlistClusterDetector(DetectorConfig(enabled=True, min_wallets=2), wrapped_chain(), store,
                                      bucket_seconds=BS)
    assert sorted(a.contract for a in await legacy.on_tick(head_block=1)) == sorted([MEME, WETH])


async def test_nft_transfers_without_payment_are_not_a_cluster(store):
    await watched(store, W1, W2)
    d = nft_only(store)
    await ingested(store, d, gift(T, W1, "0x01") + gift(T + 60, W2, "0x02"))

    assert await d.on_tick(head_block=1) == []


async def test_minters_make_a_cluster_and_the_rest_are_left_out(store):
    await watched(store, W1, W2, W3)
    d = nft_only(store)
    await ingested(store, d, free_mint(T, W1, "0x01") + free_mint(T + 30, W2, "0x02") + gift(T + 60, W3, "0x03"))

    (alert,) = await d.on_tick(head_block=1)

    assert sorted(alert.wallets) == sorted([W1, W2]) and alert.value == 2
    assert alert.details["Кошельков"].startswith("2 кошелька")
    assert "кит 3" not in alert.details["Кошельки"]


async def test_nft_purchase_and_sale_count(store):
    await watched(store, W1, W2)
    d = nft_only(store)
    await ingested(store, d, bought_for_weth(T, W1, "0x01") + sold_for_weth(T + 60, W2, "0x02"))

    (alert,) = await d.on_tick(head_block=1)

    assert sorted(alert.wallets) == sorted([W1, W2])


async def test_mint_only_when_configured(store):
    await watched(store, W1, W2)
    d = nft_only(store, count_actions=["minted"])
    await ingested(store, d, free_mint(T, W1, "0x01") + bought_for_weth(T + 60, W2, "0x02"))

    assert await d.on_tick(head_block=1) == []


async def test_wallet_that_only_received_is_reported_once_it_mints(store):
    """Кошелёк, получивший предмет в подарок, в счёт не идёт; заминтил позже в том же окне — сообщение о нём."""
    await watched(store, W1, W2, W3)
    d = nft_only(store)
    await ingested(store, d, free_mint(T, W1, "0x01") + free_mint(T + 30, W2, "0x02") + gift(T + 60, W3, "0x03"))
    (first,) = await d.on_tick(head_block=1)
    await store.alerts.record(first)

    assert await d.on_tick(head_block=1) == []       # подарок W3 — не повод для сообщения

    await ingested(store, d, free_mint(T + 600, W3, "0x04"), until=T + 610)
    (second,) = await d.on_tick(head_block=1)

    assert W3 in second.wallets and second.value == 3


async def test_classification_is_cached_until_the_cluster_changes(store):
    """На logs-сети покупка за нативную монету видна только из самой транзакции: это запрос к RPC. Его нельзя
    повторять каждый тик и ещё раз при обогащении."""
    asked: list[str] = []
    facts = {"0x01": (W1, ETH // 10), "0x02": (W2, ETH // 10)}

    async def tx_facts(tx: str):
        asked.append(tx)
        return facts[tx]

    await watched(store, W1, W2)
    d = nft_only(store, chain=chain_runtime(), tx_facts=tx_facts)
    await ingested(store, d, [transfer_log(T, SELLER, W1, C1, "0x01"), transfer_log(T + 60, SELLER, W2, C1, "0x02")])

    (alert,) = await d.on_tick(head_block=1)
    assert sorted(asked) == ["0x01", "0x02"]
    assert await d.on_tick(head_block=1) != []        # алерт не записан: состав тот же, разбор — из кэша
    assert sorted(asked) == ["0x01", "0x02"]

    pool = FakePool()
    await d.enrich(alert, enrich_ctx(store, pool, FakeOpenSea(HASHCATS)))
    assert "eth_getTransactionByHash" not in pool.calls
    assert alert.details["Кошельки"].count("куплено 1 шт по 0.1 ETH") == 2


async def test_without_rpc_mints_still_count_on_a_logs_chain(store):
    """Replay и тесты идут без RPC: минт виден по самим логам, без отправителя транзакции."""
    await watched(store, W1, W2)
    d = nft_only(store, chain=chain_runtime())
    await ingested(store, d, [mint_log(T, W1, tx="0x01"), mint_log(T + 60, W2, tx="0x02")])

    (alert,) = await d.on_tick(head_block=1)

    assert sorted(alert.wallets) == sorted([W1, W2])


async def test_unknown_action_fails_at_start(store):
    with pytest.raises(ValueError, match="swapped"):
        nft_only(store, count_actions=["minted", "swapped"])


# --- только коллекции со вторичным рынком ---------------------------------
#
# «Добавь параметр, чтобы алерт watchlist_cluster приходил, только если на вторичке, то есть OpenSea, volume > 0.1
# ETH». За 07–11.12 ушло 26 сообщений S14, у 24 объём OpenSea был меньше 0.1 ETH (у 21 — ноль, почти все — минты
# на robinhood). Фильтр тот же, что у минтов (monitor/nft_volume.py), и включается строкой watchlist_cluster в
# nft_volume_filter.signals.

import dataclasses

from monitor.alerts.pipeline import SuppressAlert
from monitor.nft_volume import NftVolumeFilter

NO_SALES = replace(HASHCATS, volume_24h=0.0, volume_total=5.78, volume_symbol="ETH")
TRADED = replace(HASHCATS, volume_24h=0.2, volume_total=25.8, volume_symbol="ETH")


def volume_ctx(store: Store, pool: FakePool, opensea, signals=("watchlist_cluster",)) -> EnrichContext:
    volume = NftVolumeFilter(min_eth=0.1, min_usd=200.0, signals=frozenset(signals), paid_mint_passes=False)
    return dataclasses.replace(enrich_ctx(store, pool, opensea), nft_volume=volume)


async def minted_cluster(store: Store, d: WatchlistClusterDetector) -> Alert:
    """W1 заминтил две штуки C1 одной транзакцией: без фильтра обогащение спросило бы её value для цены минта."""
    await watched(store, W1)
    await seed_mints(store, count=2, tx="0xaa")
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)
    return alert


async def test_cluster_on_collection_without_sales_is_dropped_before_the_mint_lookups(store):
    """Отказ — до счёта минтов, цены и действий кошельков: за алертом, который не уйдёт, RPC не тратится."""
    d = detector(store)
    alert = await minted_cluster(store, d)
    pool = FakePool()

    with pytest.raises(SuppressAlert) as info:
        await d.enrich(alert, volume_ctx(store, pool, FakeOpenSea(NO_SALES)))

    assert str(info.value) == "коллекция без вторички: объём OpenSea за сутки 0 ETH — меньше 0.1 ETH и $200"
    assert "eth_getTransactionByHash" not in pool.calls
    assert "Заминчено" not in alert.details


async def test_cluster_on_traded_collection_passes(store):
    d = detector(store)
    alert = await minted_cluster(store, d)

    await d.enrich(alert, volume_ctx(store, FakePool(), FakeOpenSea(TRADED)))

    assert alert.details["Объём"] == "24ч 0.2 ETH · всего 25.8 ETH"
    assert alert.details["Цена минта"] == "0.0025 ETH"


async def test_cluster_is_not_filtered_while_its_signal_is_off_in_the_filter(store):
    d = detector(store)
    alert = await minted_cluster(store, d)

    await d.enrich(alert, volume_ctx(store, FakePool(), FakeOpenSea(NO_SALES), signals=("mint_erc721",)))

    assert alert.details["Объём"] == "24ч 0 ETH · всего 5.78 ETH"


async def test_cluster_passes_when_opensea_is_silent(store):
    """OpenSea не ответила — как у минтов: алерт уходит. Иначе её сбой молча съел бы весь смарт-мани."""
    d = detector(store)
    alert = await minted_cluster(store, d)

    await d.enrich(alert, volume_ctx(store, FakePool(), FakeOpenSea(None)))

    assert "Объём" not in alert.details


class NotInOpenSea(FakeOpenSea):
    def __init__(self):
        super().__init__(None)

    def unknown(self, chain: str, address: str) -> bool:
        return True


async def test_cluster_on_collection_unknown_to_opensea_waits_for_the_recheck(store):
    """Motes Genesis, MemePit и Stray, 2026-12-21: кошелькам из watchlist разослали свежие NFT, о которых OpenSea ещё не
    знала, и все три пришли как смарт-мани."""
    d = detector(store)
    alert = await minted_cluster(store, d)

    with pytest.raises(SuppressAlert) as info:
        await d.enrich(alert, volume_ctx(store, FakePool(), NotInOpenSea()))

    assert str(info.value) == "коллекция без вторички: OpenSea ещё не знает эту коллекцию"
    assert await d.on_tick(head_block=1) == []


async def test_token_unknown_to_opensea_is_not_a_collection(store):
    """ERC-20 в OpenSea и не должно быть: ждать, пока она его узнает, незачем."""
    await watched(store, W1)
    d = detector(store)
    log = dataclasses.replace(mint_log(T, W1), topic3=None)
    await store.events.insert([log])
    await d.on_events([log])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)

    await d.enrich(alert, volume_ctx(store, FakePool(), NotInOpenSea()))

    assert alert.card is not None


async def test_dropped_collection_gives_its_tick_slot_to_others_until_the_recheck(store):
    """Отказ не попадает в alerts, и без памяти детектор присылал бы тот же кластер каждый тик: pipeline глушил бы его
    карантином, а место в max_alerts_per_tick доставалось бы ему, а не другим контрактам. Перепроверка — после
    карантина: объём мог появиться, пока минт идёт."""
    clock = [float(T)]
    await watched(store, W1, W2, W3)
    cfg = DetectorConfig.model_validate({"enabled": True, "min_wallets": 1, "max_alerts_per_tick": 1})
    d = WatchlistClusterDetector(cfg, chain_runtime(), store, bucket_seconds=BS, clock=lambda: clock[0],
                                 recheck_sec=900)
    await d.on_events([mint_log(T, W1), mint_log(T + 1, W2, tx="0xbb"), mint_log(T + 2, W3, contract=C2, tx="0xcc")])
    await set_state(store, T + 10)

    (first,) = await d.on_tick(head_block=1)               # в C1 двое: он первый в очереди
    assert first.contract == C1
    with pytest.raises(SuppressAlert):
        await d.enrich(first, volume_ctx(store, FakePool(), FakeOpenSea(NO_SALES)))

    (second,) = await d.on_tick(head_block=1)
    assert second.contract == C2

    clock[0] += 900
    (third,) = await d.on_tick(head_block=1)
    assert third.contract == C1


def test_real_config_counts_only_nft_mints_and_trades():
    root = RootConfig.model_validate(yaml.safe_load(
        (Path(__file__).resolve().parent.parent / "config.yaml").read_text(encoding="utf-8")))

    d = WatchlistClusterDetector(root.detectors["watchlist_cluster"], chain_runtime(), None)

    assert d.count_actions == frozenset(COUNTED)


# --- карточка Discord -------------------------------------------------------------

def own_mint(ts: int, wallet: str, tx: str, items: int = 1) -> list[Event]:
    """Кошелёк сам минтит items штук. Цену карточка берёт из value транзакции у FakePool."""
    return [sent_tx(ts, wallet, C1, tx, value_wei=items * ETH // 50),
            *[transfer_log(ts, ZERO_ADDRESS, wallet, C1, tx, log_index=i) for i in range(items)]]


async def test_card_puts_the_wallet_that_joined_first_and_links_wallets(store):
    await watched(store, W1, W2)
    d = WatchlistClusterDetector(DetectorConfig(enabled=True, min_wallets=1), wrapped_chain(), store, bucket_seconds=BS)
    cards = []
    for ts, events in ((T, own_mint(T, W1, "0x01")), (T + 60, own_mint(T + 60, W2, "0x02", items=2))):
        await store.events.insert(events)
        await d.on_events(events)
        await set_state(store, ts + 10)
        (alert,) = [a for a in await d.on_tick(head_block=1) if a.contract == C1]
        await d.enrich(alert, enrich_ctx(store, FakePool(value_wei=2 * ETH // 50), FakeOpenSea(HASHCATS)))
        await store.alerts.record(alert)
        cards.append(alert.card)

    first, second = cards
    assert (first.title, first.text()[0]) == ("Hashcats — 1 наш кошелёк", "Минтят: кит 1")
    assert (second.title, second.text()[0]) == ("Hashcats — 2 наших кошелька", "Минтят: кит 2 (новый) ×2, кит 1")
    assert [span.url for span in second.lines[0] if span.url] == [f"https://e/address/{w}" for w in (W2, W1)]
    assert second.numbers == {"Минт": "0.02 ETH", "Floor": "0.0809 ETH"}
    assert second.buttons == {"OpenSea": "https://opensea.io/collection/hash-cats", "X": "https://x.com/hashcats_rh"}


async def test_new_wallet_stays_first_even_when_an_old_one_mints_after_it(store):
    """В карточке десять кошельков: новый, ради которого пришло сообщение, не должен уйти в «и ещё N»."""
    await watched(store, W1, W2)
    d = WatchlistClusterDetector(DetectorConfig(enabled=True, min_wallets=1), wrapped_chain(), store, bucket_seconds=BS)
    for ts, events in ((T, own_mint(T, W1, "0x01")),
                       (T + 90, own_mint(T + 60, W2, "0x02") + own_mint(T + 90, W1, "0x03"))):
        await store.events.insert(events)
        await d.on_events(events)
        await set_state(store, ts + 10)
        (alert,) = [a for a in await d.on_tick(head_block=1) if a.contract == C1]
        await store.alerts.record(alert)
    assert alert.wallets == [W1, W2]

    await d.enrich(alert, enrich_ctx(store, FakePool(), FakeOpenSea(HASHCATS)))

    assert alert.card.text()[0] == "Минтят: кит 2 (новый), кит 1 ×2"


@pytest.mark.parametrize(("events", "labels"), [
    (own_mint(T, W1, "0x01"), ["Минт на OpenSea", "X"]),
    (bought_for_weth(T, W1, "0x01"), ["OpenSea", "X"]),            # купил на вторичке: ссылка на минт не про это
])
async def test_card_leads_to_the_mint_only_when_our_wallets_mint(store, events, labels):
    alert = await enriched(store, events, drop=Drop(minting=True, allowlist=False, upcoming=False, sold_out=False))

    assert list(alert.card.buttons) == labels


async def test_card_searches_x_when_the_account_is_unknown(store):
    alert = await enriched(store, own_mint(T, W1, "0x01"), info=replace(HASHCATS, twitter_url=None))

    assert alert.card.buttons["Искать в X"] == collection_search("Hashcats", C1)


async def test_card_calls_a_free_mint_free(store):
    alert = await enriched(store, own_mint(T, W1, "0x01"), pool=FakePool(value_wei=0))

    assert alert.card.numbers["Минт"] == "FREE"


async def test_card_shows_ten_wallets_and_counts_the_rest(store):
    wallets = ["0x" + f"{i:040x}" for i in range(1, 14)]
    await watched(store, *wallets)
    d = WatchlistClusterDetector(DetectorConfig(enabled=True), wrapped_chain(), store, bucket_seconds=BS)
    events = [e for i, w in enumerate(wallets) for e in own_mint(T + i, w, f"0x{i:02x}")]
    await store.events.insert(events)
    await d.on_events(events)
    await set_state(store, T + 60)
    (alert,) = await d.on_tick(head_block=1)

    await d.enrich(alert, enrich_ctx(store, FakePool(), FakeOpenSea(HASHCATS)))

    assert alert.card.title == "Hashcats — 13 наших кошельков"
    assert alert.card.text()[0].count("кит") == 10 and alert.card.text()[0].endswith(" и ещё 3")


async def test_card_names_wallets_even_when_their_actions_are_unknown(store, monkeypatch):
    async def broken(*args, **kwargs):
        raise RuntimeError("database is locked")

    await watched(store, W1)
    d = detector(store)
    await d.on_events([mint_log(T, W1)])
    await set_state(store, T + 10)
    (alert,) = await d.on_tick(head_block=1)
    monkeypatch.setattr("monitor.detectors.watchlist_cluster.wallet_actions", broken)

    await d.enrich(alert, enrich_ctx(store, FakePool(), FakeOpenSea(HASHCATS)))

    assert alert.card.text() == ["Кошельки: кит 1"]
