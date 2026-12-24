"""Прогресс минта: первая засечка или «уже было», сколько заминчено из скольких и прирост между засечками."""

from __future__ import annotations

import pytest

from eth_utils import keccak

from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, ChainConfig, DetectorConfig
from monitor.detectors.enrich import EnrichContext
from monitor.detectors.token_mint import TokenMintDetector
from monitor.detectors.watchlist_cluster import WatchlistClusterDetector
from monitor.mint_progress import (
    NO_MAX,
    NO_METHOD,
    MintProgressView,
    SupplyReader,
    format_progress,
    observe_mint,
)
from monitor.models import Alert, Event
from monitor.opensea import CollectionInfo
from monitor.rpc.errors import RpcError, RpcErrorKind
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import topic0

CHAIN = "robinhood"
ROWDIES = "0x3f498c6c8ffafffd037d05fef487a789a2498e94"
T = 1_800_000_000


def sel(signature: str) -> str:
    return "0x" + keccak(text=signature).hex()[:8]


def word(n: int) -> str:
    return "0x" + f"{n:064x}"


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


class FakePool:
    """eth_call по селекторам: значение, реверт (метода нет) или временный отказ."""

    def __init__(self, answers: dict[str, object]):
        self.answers = answers
        self.calls: list[str] = []

    async def call(self, method, params):
        if method != "eth_call":                 # поиск транзакции для цены минта и прочее — не про supply
            return self.answers.get(method)
        selector = params[0]["data"][:10]
        self.calls.append(selector)
        answer = self.answers.get(selector, "revert")
        if answer == "revert":
            raise RpcError(RpcErrorKind.FATAL, method, "fake", "execution reverted")
        if answer == "timeout":
            raise RpcError(RpcErrorKind.TRANSIENT, method, "fake", "timeout")
        return answer


# --- хранилище засечек -----------------------------------------------------------------------------

async def test_first_detection_has_no_previous(store):
    previous = await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()",
                                                max_supply=7500)

    row = await store.mint_progress.get(CHAIN, ROWDIES)
    assert previous is None
    assert (row.first_ts, row.first_supply, row.last_ts, row.last_supply) == (T, 170, T, 170)
    assert row.detections == 1 and row.supply_method == "totalSupply()" and row.max_supply == 7500


async def test_next_detection_keeps_the_first_and_returns_the_previous(store):
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()", max_supply=7500)

    previous = await store.mint_progress.record(CHAIN, ROWDIES, ts=T + 1200, supply=580,
                                                supply_method="totalSupply()", max_supply=7500)

    row = await store.mint_progress.get(CHAIN, ROWDIES)
    assert previous.last_supply == 170 and previous.detections == 1
    assert (row.first_ts, row.first_supply) == (T, 170)
    assert (row.last_ts, row.last_supply, row.detections) == (T + 1200, 580, 2)


async def test_unknown_supply_does_not_erase_the_last_known_one(store):
    """Временный отказ RPC на одной засечке не должен обнулять прирост на следующей."""
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()", max_supply=7500)
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T + 60, supply=None, supply_method=None, max_supply=None)

    row = await store.mint_progress.get(CHAIN, ROWDIES)
    assert row.last_supply == 170 and row.last_supply_ts == T
    assert row.last_ts == T + 60 and row.detections == 2
    assert row.supply_method == "totalSupply()" and row.max_supply == 7500


async def test_progress_is_per_chain(store):
    await store.mint_progress.record("eth", ROWDIES, ts=T, supply=1, supply_method="totalSupply()", max_supply=None)

    assert await store.mint_progress.get(CHAIN, ROWDIES) is None


# --- чтение supply с запасными методами ------------------------------------------------------------

async def test_total_supply_is_read_and_method_remembered():
    pool = FakePool({sel("totalSupply()"): word(170)})

    assert await SupplyReader(pool).supply(ROWDIES, cached_method=None) == (170, "totalSupply()")


async def test_total_minted_is_the_fallback():
    """Hashcats: totalSupply() ревертит, а totalMinted() отдаёт 7637 — проверено на сети."""
    pool = FakePool({sel("totalMinted()"): word(7637)})

    assert await SupplyReader(pool).supply(ROWDIES, cached_method=None) == (7637, "totalMinted()")


async def test_cached_method_costs_one_call():
    pool = FakePool({sel("totalMinted()"): word(10)})

    await SupplyReader(pool).supply(ROWDIES, cached_method="totalMinted()")

    assert pool.calls == [sel("totalMinted()")]


async def test_contract_without_supply_methods_is_remembered_as_such():
    pool = FakePool({})

    assert await SupplyReader(pool).supply(ROWDIES, cached_method=None) == (None, NO_METHOD)
    pool.calls.clear()
    assert await SupplyReader(pool).supply(ROWDIES, cached_method=NO_METHOD) == (None, NO_METHOD)
    assert pool.calls == []


async def test_transient_failure_is_not_taken_for_a_missing_method():
    """Таймаут — не «метода нет»: закэшировать его значило бы навсегда ослепнуть на этой коллекции."""
    pool = FakePool({sel("totalSupply()"): "timeout"})

    assert await SupplyReader(pool).supply(ROWDIES, cached_method=None) == (None, None)


async def test_absurd_supply_is_not_a_count():
    """Миллиард штук и больше — не NFT-коллекция: так отвечает ERC-20 или сломанный контракт. Пробуем дальше."""
    pool = FakePool({sel("totalSupply()"): word(10 ** 24), sel("totalMinted()"): word(300)})

    assert await SupplyReader(pool).supply(ROWDIES, cached_method=None) == (300, "totalMinted()")


async def test_observe_survives_absurd_supply(store):
    """10**24 не влезает в INTEGER SQLite: без проверки засечка падала бы, а прогресс молча пропадал."""
    pool = FakePool({sel("totalSupply()"): word(10 ** 24)})

    view = await observe_mint(store, pool, CHAIN, ROWDIES, now=T)

    assert view.supply is None
    assert (await store.mint_progress.get(CHAIN, ROWDIES)).supply_method == NO_METHOD


async def test_max_supply_tries_common_getters():
    pool = FakePool({sel("MAX_SUPPLY()"): word(5000)})

    assert await SupplyReader(pool).max_supply(ROWDIES, cached=None, supply=10) == 5000


async def test_absurd_max_supply_is_ignored():
    """Контракт без лимита часто отдаёт uint256.max — это не 115 квиндециллионов штук, а «лимита нет»."""
    pool = FakePool({sel("maxSupply()"): word(2 ** 256 - 1)})

    assert await SupplyReader(pool).max_supply(ROWDIES, cached=None, supply=10) == NO_MAX


async def test_max_below_current_supply_is_ignored():
    pool = FakePool({sel("maxSupply()"): word(100)})

    assert await SupplyReader(pool).max_supply(ROWDIES, cached=None, supply=170) == NO_MAX


@pytest.mark.parametrize(("supply", "limit"), [
    (2107, 2512),       # Vibe Coders: Genesis 2026-12-22: лимит подняли, в сообщении стояло 2107/1000 (211%)
    (1430, 1430),       # strays 2026-12-21: лимит урезали с 4444 — коллекцию разобрали, а не заминтили на треть
])
async def test_limit_is_read_every_time_because_owners_change_it(supply, limit):
    pool = FakePool({sel("maxSupply()"): word(limit)})

    assert await SupplyReader(pool).max_supply(ROWDIES, cached=4444 if limit == supply else 1000, supply=supply) == limit
    assert len(pool.calls) == 1


async def test_known_absence_of_a_limit_is_not_asked_again():
    pool = FakePool({sel("maxSupply()"): word(5000)})

    assert await SupplyReader(pool).max_supply(ROWDIES, cached=NO_MAX, supply=2107) == NO_MAX
    assert pool.calls == []


async def test_old_limit_stays_while_rpc_is_silent():
    pool = FakePool({sel("maxSupply()"): "timeout"})

    assert await SupplyReader(pool).max_supply(ROWDIES, cached=1000, supply=950) == 1000


# --- засечка целиком -------------------------------------------------------------------------------

@pytest.mark.parametrize(("answer", "remembered"), [(word(1000), NO_MAX), ("timeout", 1000)])
async def test_limit_below_the_minted_count_is_never_shown(store, answer, remembered):
    """Больше ста процентов не бывает: контракт отдаёт лимит фазы или RPC не ответил — тогда лимита просто нет."""
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=900, supply_method="totalSupply()", max_supply=1000)
    pool = FakePool({sel("totalSupply()"): word(2107), sel("maxSupply()"): answer})

    view = await observe_mint(store, pool, CHAIN, ROWDIES, now=T + 600)

    assert (view.supply, view.max_supply) == (2107, None)
    assert (await store.mint_progress.get(CHAIN, ROWDIES)).max_supply == remembered


async def test_observe_records_and_returns_previous(store):
    pool = FakePool({sel("totalSupply()"): word(170), sel("maxSupply()"): word(7500)})

    first = await observe_mint(store, pool, CHAIN, ROWDIES, now=T)
    pool.answers[sel("totalSupply()")] = word(580)
    second = await observe_mint(store, pool, CHAIN, ROWDIES, now=T + 1200)

    assert first.previous is None and first.supply == 170 and first.max_supply == 7500
    assert second.previous.last_supply == 170 and second.supply == 580
    assert pool.calls == [sel("totalSupply()"), sel("maxSupply()")] * 2      # два дешёвых запроса на засечку


# --- текст -----------------------------------------------------------------------------------------

def view(**kw) -> MintProgressView:
    base = dict(previous=None, now=T, supply=170, max_supply=7500)
    base.update(kw)
    return MintProgressView(**base)


def test_first_detection_says_so_with_supply_and_bar():
    headline, text = format_progress(view())

    assert headline == "первая засечка · 170/7500 (2%)"
    assert text == "первая засечка · заминчено 170 / 7 500 (2.3%)\n🟩⬜⬜⬜⬜⬜⬜⬜⬜⬜"


def test_bar_is_emoji_on_its_own_line_like_the_chosen_preview():
    """Живой алерт Antares: в Discord ▓ и ░ сливались в одну серую полосу. Поэтому 🟩⬜ отдельной строкой."""
    _, text = format_progress(view(supply=2699, max_supply=4500))

    assert text == "первая засечка · заминчено 2 699 / 4 500 (60%)\n🟩🟩🟩🟩🟩🟩⬜⬜⬜⬜"


def test_first_detection_without_max_supply():
    headline, text = format_progress(view(max_supply=None))

    assert headline == "первая засечка · заминчено 170"
    assert text == "первая засечка · заминчено 170, лимит контракт не отдаёт"


def test_first_detection_without_any_supply():
    headline, text = format_progress(view(supply=None, max_supply=None))

    assert headline == "первая засечка"
    assert text == "первая засечка · сколько заминчено, контракт не отдаёт"


async def test_repeat_detection_shows_growth_since_first_and_previous(store):
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()", max_supply=7500)
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T + 10_500, supply=3100, supply_method="totalSupply()",
                                     max_supply=7500)
    previous = await store.mint_progress.get(CHAIN, ROWDIES)

    headline, text = format_progress(view(previous=previous, now=T + 12_000, supply=3510))

    assert headline == "уже было · 3510/7500 (47%)"
    lines = text.splitlines()
    assert lines[0] == "уже было · засечка №3 · первая 3 ч 20 мин назад, прошлая 25 мин назад"
    assert lines[1] == "170 → 3 510 / 7 500 (46.8%)"
    assert lines[2] == "🟩🟩🟩🟩🟩⬜⬜⬜⬜⬜"
    assert lines[3] == "+3 340 с первой засечки за 3 ч 20 мин (~1 002/ч) · +410 с прошлой за 25 мин"


async def test_long_silence_is_visible(store):
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()", max_supply=7500)
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T + 3600, supply=190, supply_method="totalSupply()",
                                     max_supply=7500)
    previous = await store.mint_progress.get(CHAIN, ROWDIES)

    _, text = format_progress(view(previous=previous, now=T + 3600 + 7 * 86400 + 4 * 3600, supply=200))

    assert "прошлая 7 дн 4 ч назад" in text.splitlines()[0]


async def test_second_detection_names_only_the_first(store):
    """На второй засечке первая и прошлая — одна и та же: «первая 25 мин назад, прошлая 25 мин назад» — дубль."""
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()", max_supply=7500)
    previous = await store.mint_progress.get(CHAIN, ROWDIES)

    _, text = format_progress(view(previous=previous, now=T + 1500, supply=580))

    assert text.splitlines()[0] == "уже было · засечка №2 · первая 25 мин назад"


async def test_no_growth_reads_plainly(store):
    """Живой прогон Rowdies: «170 → 170» и «+0 … (~0/ч)» — шум. Минт стоит — так и видно: +0 за 25 мин."""
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=170, supply_method="totalSupply()", max_supply=7500)
    previous = await store.mint_progress.get(CHAIN, ROWDIES)

    _, text = format_progress(view(previous=previous, now=T + 1500, supply=170))

    lines = text.splitlines()
    assert lines[1] == "заминчено 170 / 7 500 (2.3%)"
    assert lines[2] == "🟩⬜⬜⬜⬜⬜⬜⬜⬜⬜"
    assert lines[3] == "+0 с первой засечки за 25 мин"


async def test_repeat_without_supply_still_says_it_was_seen(store):
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=None, supply_method=NO_METHOD, max_supply=NO_MAX)
    previous = await store.mint_progress.get(CHAIN, ROWDIES)

    headline, text = format_progress(view(previous=previous, now=T + 600, supply=None, max_supply=None))

    assert headline == "уже было"
    assert text == "уже было · засечка №2 · первая 10 мин назад"


async def test_sold_out_collection_has_a_full_bar(store):
    await store.mint_progress.record(CHAIN, ROWDIES, ts=T, supply=7000, supply_method="totalSupply()", max_supply=7500)
    previous = await store.mint_progress.get(CHAIN, ROWDIES)

    headline, text = format_progress(view(previous=previous, now=T + 300, supply=7500))

    assert headline == "уже было · 7500/7500 (100%)"
    assert "🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩" in text and "⬜" not in text


# --- в алертах: mint_erc721 и смарт-мани S14 по NFT ------------------------------------------------

def runtime() -> ChainRuntime:
    cfg = ChainConfig(chain_id=4663, name="Robinhood", block_time_sec=0.1, poll_interval_sec=10,
                      default_ingest=["logs"], explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"})
    return ChainRuntime(slug=CHAIN, cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


class FakeOpenSea:
    def __init__(self, info: CollectionInfo | None):
        self.info = info

    async def collection(self, chain, address):
        return self.info

    async def drop(self, slug):
        return None


def enrich_ctx(store: Store, pool: FakePool, now: int, opensea=None) -> EnrichContext:
    return EnrichContext(chain=runtime(), store=store, pool=pool, etherscan=None, tx_links=3, bucket_seconds=300,
                         now=lambda: now, opensea=opensea)


def mint_detector(store: Store, **params) -> TokenMintDetector:
    baselines = BaselineService(store, BaselineConfig(), 300, {CHAIN: ChainBaselineConfig()})
    return TokenMintDetector(DetectorConfig(**params), baselines, bucket_seconds=300)


def mint_alert(signal: str = "mint_erc721") -> Alert:
    return Alert(chain=CHAIN, signal=signal, contract=ROWDIES, bucket_start=T // 300 * 300, metric="unique_minters",
                 value=22, details={"Минт": "FREE"})


async def test_mint_alert_says_first_detection_then_shows_progress(store):
    pool = FakePool({sel("totalSupply()"): word(170), sel("maxSupply()"): word(7500)})
    det = mint_detector(store)

    first = mint_alert()
    await det.enrich(first, enrich_ctx(store, pool, now=T))
    pool.answers[sel("totalSupply()")] = word(580)
    second = mint_alert()
    await det.enrich(second, enrich_ctx(store, pool, now=T + 1200))

    assert list(first.details)[0] == "Прогресс"                  # первым полем: это главное в сообщении
    assert first.title == "[robinhood] mint_erc721 · первая засечка · 170/7500 (2%)"
    assert second.headline == "уже было · 580/7500 (8%)"
    assert "+410 с первой засечки за 20 мин" in second.details["Прогресс"]
    assert second.details["Минт"] == "FREE"                     # остальные поля на месте


async def test_sold_out_mint_has_no_mint_button(store):
    """Счёт контракта дошёл до лимита: минтить нечего, и ссылка на минт только путала бы."""
    info = CollectionInfo(slug="rowdies", name="Rowdies", opensea_url="https://opensea.io/collection/rowdies",
                          project_url="https://rowdies.xyz")
    pool = FakePool({sel("totalSupply()"): word(7499), sel("maxSupply()"): word(7500)})

    for supply, labels in ((7499, ["Минт: rowdies.xyz", "OpenSea", "Искать в X"]), (7500, ["OpenSea", "Искать в X"])):
        pool.answers[sel("totalSupply()")] = word(supply)
        alert = mint_alert()
        await mint_detector(store).enrich(alert, enrich_ctx(store, pool, now=T, opensea=FakeOpenSea(info)))
        assert list(alert.card.buttons) == labels


async def test_erc20_mint_has_no_progress(store):
    pool = FakePool({sel("totalSupply()"): word(5000)})
    alert = mint_alert("mint_erc20")

    await mint_detector(store).enrich(alert, enrich_ctx(store, pool, now=T))

    assert "Прогресс" not in alert.details and alert.headline is None
    assert await store.mint_progress.get(CHAIN, ROWDIES) is None


async def test_progress_can_be_switched_off(store):
    pool = FakePool({sel("totalSupply()"): word(170)})
    alert = mint_alert()

    await mint_detector(store, progress=False).enrich(alert, enrich_ctx(store, pool, now=T))

    assert "Прогресс" not in alert.details


async def test_progress_failure_does_not_break_the_alert(store):
    class BrokenStore:
        def __getattr__(self, name):
            return getattr(store, name)

        @property
        def mint_progress(self):
            raise RuntimeError("диск отвалился")

    alert = mint_alert()

    await mint_detector(store).enrich(alert, enrich_ctx(BrokenStore(), FakePool({}), now=T))

    assert "Прогресс" not in alert.details and alert.details["Минт"] == "FREE"


def cluster_detector(store: Store) -> WatchlistClusterDetector:
    return WatchlistClusterDetector(DetectorConfig(enabled=True), runtime(), store, bucket_seconds=300)


def cluster_alert() -> Alert:
    return Alert(chain=CHAIN, signal="watchlist_cluster", contract=ROWDIES, bucket_start=T // 300 * 300,
                 bucket_seconds=3600, window_start=T - 3600, metric="watchlist_wallets", value=2,
                 details={"Кошельков": "2 кошелька из watchlist за 12 мин (было 1)"})


async def test_smart_money_on_nft_collection_shares_progress_with_mint_alerts(store):
    """Засечки обоих сигналов идут в один счёт: коллекцию уже видели как минт, теперь в неё зашли кошельки."""
    pool = FakePool({sel("totalSupply()"): word(170), sel("maxSupply()"): word(7500)})
    nft = CollectionInfo(slug="rowdies-rh", name="Rowdies RH", standard="erc721", floor_price=0.2,
                         floor_symbol="ETH")
    await mint_detector(store).enrich(mint_alert(), enrich_ctx(store, pool, now=T))
    pool.answers[sel("totalSupply()")] = word(900)
    await store.events.insert([transfer(T - 60, token_id=7, sender=MINT_FROM)])     # минт идёт и в окне S14
    alert = cluster_alert()

    await cluster_detector(store).enrich(alert, enrich_ctx(store, pool, now=T + 600, opensea=FakeOpenSea(nft)))

    assert alert.headline == "уже было · 900/7500 (12%)"
    assert "засечка №2" in alert.details["Прогресс"]


async def test_smart_money_on_erc20_has_no_mint_progress(store):
    pool = FakePool({sel("totalSupply()"): word(5000)})
    token = CollectionInfo(slug="usdt-pseudo", name="Tether USD", standard="erc20")
    alert = cluster_alert()

    await cluster_detector(store).enrich(alert, enrich_ctx(store, pool, now=T, opensea=FakeOpenSea(token)))

    assert "Прогресс" not in alert.details
    assert await store.mint_progress.get(CHAIN, ROWDIES) is None


def transfer(ts: int, token_id: int | None, sender: str = "0x" + "0" * 24 + "11" * 20) -> Event:
    """Перевод (по умолчанию между кошельками, не минт). У ERC-721 tokenId в topic3, у ERC-20 topic3 нет."""
    return Event(chain=CHAIN, block_number=ts, block_ts=ts, tx_hash="0x" + "ab" * 32, log_index=0, address=ROWDIES,
                 topic0=topic0("Transfer"), topic1=sender, topic2="0x" + "0" * 24 + "22" * 20,
                 topic3=word(token_id) if token_id is not None else None,
                 data="0x" if token_id is not None else word(10 ** 18), tx_from=None, kind=0)


async def test_smart_money_without_opensea_recognises_nft_by_token_id(store):
    """OpenSea не знает коллекцию или ключа нет: NFT видно по своим событиям (здесь — по минту с tokenId)."""
    await store.events.insert([transfer(T - 60, token_id=7, sender=MINT_FROM)])
    pool = FakePool({sel("totalSupply()"): word(170), sel("maxSupply()"): word(7500)})
    alert = cluster_alert()

    await cluster_detector(store).enrich(alert, enrich_ctx(store, pool, now=T))

    assert alert.headline == "первая засечка · 170/7500 (2%)"


async def test_smart_money_without_opensea_does_not_count_erc20_as_collection(store):
    await store.events.insert([transfer(T - 60, token_id=None)])
    pool = FakePool({sel("totalSupply()"): word(5000)})
    alert = cluster_alert()

    await cluster_detector(store).enrich(alert, enrich_ctx(store, pool, now=T))

    assert "Прогресс" not in alert.details
    assert await store.mint_progress.get(CHAIN, ROWDIES) is None


MINT_FROM = "0x" + "0" * 64


async def test_smart_money_puts_progress_after_wallets_and_trusts_contract_count(store):
    """Живой прогон Hashcats: в одном сообщении «заминчено 7 959» с контракта и «всего 5144» из OpenSea.
    Счёт контракта главный, противоречащая цифра убирается. Прогресс в S14 — после кошельков: они суть сигнала."""
    await store.events.insert([transfer(T - 60, token_id=7, sender=MINT_FROM)])
    pool = FakePool({sel("totalMinted()"): word(7959)})
    info = CollectionInfo(slug="hash-cats", name="Hashcats", standard="erc721", total_supply=5144)
    alert = cluster_alert()

    await cluster_detector(store).enrich(alert, enrich_ctx(store, pool, now=T, opensea=FakeOpenSea(info)))

    assert list(alert.details)[:3] == ["Кошельков", "Прогресс", "Заминчено"]
    assert alert.details["Заминчено"] == "1 шт за окно"
    assert "7 959" in alert.details["Прогресс"]


async def test_smart_money_keeps_opensea_total_when_contract_has_no_count(store):
    await store.events.insert([transfer(T - 60, token_id=7, sender=MINT_FROM)])
    info = CollectionInfo(slug="hash-cats", name="Hashcats", standard="erc721", total_supply=5144)
    alert = cluster_alert()

    await cluster_detector(store).enrich(alert, enrich_ctx(store, FakePool({}), now=T, opensea=FakeOpenSea(info)))

    assert alert.details["Заминчено"] == "1 шт за окно · всего 5144"
