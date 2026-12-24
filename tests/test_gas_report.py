"""Сообщение о спайке газа: причина в заголовке, по каждому из топ-3 — газ, что делает, минт, возраст, watchlist."""

from __future__ import annotations

import pytest

from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import ChainConfig, DetectorConfig
from monitor.detectors.enrich import EnrichContext
from monitor.detectors.gas_spike import GasSpikeDetector
from monitor.dexscreener import TokenMarket
from monitor.gas_causes import OLDER_THAN_HORIZON, RequestBudget, analyze_receipts
from monitor.models import Alert, Event
from monitor.opensea import CollectionInfo, Drop
from monitor.settings import ChainRuntime
from monitor.store import Store, WatchlistEntry
from monitor.topics import topic0
from monitor.x_search import collection_search

GWEI = 10 ** 9
NOW = 1_800_000_000
TRANSFER = topic0("Transfer")
SWAP_V2 = topic0("Swap_v2")
ZERO = "0x" + "00" * 32
LAUNCHPAD = "0x" + "65" * 20
ROUTER = "0x" + "96" * 20
NFT = "0x" + "ca" * 20
WHALE = "0x" + "a1" * 20


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def addr(i: int) -> str:
    return "0x" + f"{i:040x}"


def receipt(tx: str, sender: str, to: str | None, gas: int, logs=None, price: int = 0, created=None) -> dict:
    return {"transactionHash": tx, "from": sender, "to": to, "gasUsed": hex(gas), "effectiveGasPrice": hex(price),
            "contractAddress": created, "status": "0x1", "logs": logs or []}


def nft_mint(to: str, token_id: int) -> dict:
    return {"address": NFT, "topics": [TRANSFER, ZERO, pad(to), "0x" + f"{token_id:064x}"], "data": "0x"}


def swap_log() -> dict:
    return {"address": "0x" + "77" * 20, "topics": [SWAP_V2], "data": "0x"}


def chain_runtime(slug: str = "robinhood", ignore: list[dict] | None = None,
                  native_symbol: str = "ETH") -> ChainRuntime:
    cfg = ChainConfig(chain_id=4663, name="Robinhood", block_time_sec=0.1, poll_interval_sec=10,
                      default_ingest=["logs"], explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"},
                      ignore=ignore or [], native_symbol=native_symbol)
    return ChainRuntime(slug=slug, cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


class FakeSampler:
    def __init__(self, breakdown):
        self.result = breakdown
        self.asked: list[int] = []

    async def breakdown(self, spike_block: int):
        self.asked.append(spike_block)
        return self.result


class FakeAge:
    def __init__(self, answers: dict[str, tuple[int, int | None] | None]):
        self.answers = answers

    async def created(self, address: str, head_block: int):
        return self.answers.get(address)


class FakeOpenSea:
    def __init__(self, infos: dict[str, CollectionInfo], drop: Drop | None = None):
        self.infos = infos
        self._drop = drop

    async def drop(self, slug: str):
        return self._drop

    async def collection(self, chain: str, address: str):
        return self.infos.get(address)


class FakeDex:
    def __init__(self, markets: dict[str, TokenMarket]):
        self.markets = markets
        self.asked: list[str] = []

    async def token(self, chain: str, address: str):
        self.asked.append(address)
        return self.markets.get(address)


class FakePool:
    """eth_getTransactionByHash (селектор и value выборочной транзакции) и пустые name()/symbol()."""

    def __init__(self, txs: dict[str, dict]):
        self.txs = txs
        self.calls: list[str] = []

    async def call(self, method, params):
        self.calls.append(method)
        if method == "eth_getTransactionByHash":
            return self.txs.get(params[0])
        if method == "eth_call":
            return "0x"                                   # name()/symbol() нет — контракт без метаданных
        raise AssertionError(method)


def spike_alert(block: int = 61_184_090) -> Alert:
    return Alert(chain="robinhood", signal="gas_spike", contract="network", bucket_start=NOW // 300 * 300,
                 metric="base_fee_gwei", value=6.32, mean=0.096, block=block,
                 details={"Отношение к медиане": "x66.15", "Окно": "60 мин, 253 блоков", "Блок": str(block)})


def ctx(store: Store, pool: FakePool, opensea=None, dexscreener=None) -> EnrichContext:
    return EnrichContext(chain=chain_runtime(), store=store, pool=pool, etherscan=None, tx_links=3,
                         bucket_seconds=300, now=lambda: NOW, opensea=opensea, dexscreener=dexscreener)


def detector(store: Store, breakdown, ages=None, ignore: list[dict] | None = None, native_symbol: str = "ETH",
             **params) -> GasSpikeDetector:
    cfg = DetectorConfig(enabled=True, **{"ratio": 2, "window_sec": 3600, "min_samples": 20, **params})
    return GasSpikeDetector(cfg, chain_runtime(ignore=ignore, native_symbol=native_symbol), store, clock=lambda: NOW,
                            sampler=FakeSampler(breakdown), age_probe=FakeAge(ages or {}))


def mint_heavy_breakdown():
    """Лаунчпад минтит коллекцию (две транзакции по 3 штуки), роутер гоняет свопы, один деплой."""
    return analyze_receipts({61_184_090: [
        receipt("0xm1", WHALE, LAUNCHPAD, 600_000, [nft_mint(WHALE, i) for i in range(3)]),
        receipt("0xm2", addr(2), LAUNCHPAD, 600_000, [nft_mint(addr(2), i) for i in range(3, 6)]),
        *[receipt(f"0xs{i}", addr(10 + i), ROUTER, 50_000, [swap_log()]) for i in range(4)],
        receipt("0xd", addr(99), None, 600_000, created=addr(1000)),     # итого 2M: 60% / 10% / 30%
    ]}, base_fees={}, is_wrapper=lambda a: False)


async def test_headline_names_the_top_gas_consumer_and_what_it_does(store):
    alert = spike_alert()
    d = detector(store, mint_heavy_breakdown())
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})

    await d.enrich(alert, ctx(store, pool))

    assert alert.headline == "0x6565…6565 (минт NFT) съел 60% газа"
    assert alert.title == "[robinhood] gas_spike · 0x6565…6565 (минт NFT) съел 60% газа"


async def test_spike_of_a_collection_already_reported_as_a_mint_is_silent(store):
    """С 12.12 из 12 предметов газовых сообщений 9 уже пришли минт-алертом: газ — та же новость второй раз."""
    d, pool = detector(store, mint_heavy_breakdown()), FakePool({})
    await store.alerts.record(Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=0))       # другая сеть
    await store.alerts.record(Alert(chain="robinhood", signal="watchlist_cluster", contract=NFT, bucket_start=0))
    fresh = spike_alert()
    await d.enrich(fresh, ctx(store, pool))
    assert "минт NFT" in fresh.headline

    await store.alerts.record(Alert(chain="robinhood", signal="mint_erc721", contract=NFT, bucket_start=0,
                                    created_at=NOW - 3 * 86400))
    with pytest.raises(SuppressAlert) as info:
        await d.enrich(spike_alert(), ctx(store, pool))

    assert str(info.value) == "о коллекции уже был минт-алерт: 0x6565…6565 (минт NFT) съел 60% газа"


async def test_each_top_contract_gets_gas_activity_and_links(store):
    alert = spike_alert()
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, pool))

    launchpad = alert.details["1. 0x6565…6565 — 60% газа"]
    assert "2 tx · 2 отпр." in launchpad
    assert "минт NFT ×2" in launchpad
    assert "селектор 0x1249c58b" in launchpad
    assert "https://e/address/" + LAUNCHPAD in launchpad
    router = alert.details["2. 0x9696…9696 — 10% газа"]
    assert "свопы ×4" in router and "4 отпр." in router
    assert alert.details["Деплои"] == "1 контракт · 1 отпр. · 30% газа"
    assert alert.details["Выборка"].startswith("1 блок за 5 мин до спайка")


async def test_mint_line_shows_collection_count_price_and_floor(store):
    alert = spike_alert()
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})     # 0.003 ETH за 3 штуки
    opensea = FakeOpenSea({NFT: CollectionInfo(slug="cats", name="Hashcats", image_url="https://img/cats.png",
                                               opensea_url="https://opensea.io/collection/cats", floor_price=0.08,
                                               floor_symbol="ETH")})

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, pool, opensea))

    launchpad = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "Минт: Hashcats — 6 шт, 2 минтера, 0.001 ETH/шт, floor 0.08 ETH" in launchpad
    # Ссылка — в общих ссылках сообщения: голый URL в тексте Discord ломал на «_».
    assert alert.links["OpenSea Hashcats"] == "https://opensea.io/collection/cats"
    assert "opensea.io" not in launchpad
    assert alert.image_url == "https://img/cats.png"
    assert alert.headline.startswith("0x6565…6565 (минт Hashcats)")


async def test_mint_line_shows_collection_volume_after_floor(store):
    alert = spike_alert()
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})
    opensea = FakeOpenSea({NFT: CollectionInfo(slug="cats", name="Hashcats", floor_price=0.08, floor_symbol="ETH",
                                               volume_24h=1.23456, volume_total=705.9, volume_symbol="ETH")})

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, pool, opensea))

    launchpad = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "floor 0.08 ETH, объём 24ч 1.23 ETH · всего 706 ETH" in launchpad


async def test_tiny_floor_in_mint_line_has_no_exponent(store):
    alert = spike_alert()
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})
    opensea = FakeOpenSea({NFT: CollectionInfo(slug="cats", name="Hashcats", floor_price=8e-05, floor_symbol="ETH")})

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, pool, opensea))

    launchpad = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "floor 0.00008 ETH" in launchpad and "e-05" not in launchpad


async def test_free_mint_is_called_free(store):
    alert = spike_alert()
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": "0x0"}})

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, pool))

    launchpad = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "бесплатно" in launchpad


async def test_watchlist_wallets_among_senders_are_named(store):
    await store.watchlist.add([WatchlistEntry("robinhood", WHALE, label="anna.eth")])
    alert = spike_alert()

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, FakePool({})))

    launchpad = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "Из watchlist: anna.eth" in launchpad


async def test_contract_age_is_shown_fresh_or_old(store):
    alert = spike_alert()
    ages = {LAUNCHPAD: (61_000_000, NOW - 40 * 60), ROUTER: (OLDER_THAN_HORIZON, None)}

    await detector(store, mint_heavy_breakdown(), ages=ages).enrich(alert, ctx(store, FakePool({})))

    first = next(v for k, v in alert.details.items() if k.startswith("1."))
    second = next(v for k, v in alert.details.items() if k.startswith("2."))
    assert "возраст 40 мин" in first
    assert "старше 7 дн" in second


async def test_known_contract_name_replaces_the_address(store):
    await store.contracts_meta.update("robinhood", ROUTER, name="Swapper", symbol="SWP")
    alert = spike_alert()

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, FakePool({})))

    assert any(k.startswith("2. Swapper") for k in alert.details)


async def test_tips_are_shown_only_when_someone_pays_them(store):
    """На Robinhood чаевые всегда 0 — строка «медиана 0 gwei» была бы шумом. На eth она показывает газовую войну."""
    paid = analyze_receipts({100: [receipt("0xa", addr(1), ROUTER, 10, price=15 * GWEI),
                                   receipt("0xb", addr(2), ROUTER, 10, price=13 * GWEI)]},
                            base_fees={100: 10 * GWEI}, is_wrapper=lambda a: False)
    free = analyze_receipts({100: [receipt("0xa", addr(1), ROUTER, 10, price=10 * GWEI)]},
                            base_fees={100: 10 * GWEI}, is_wrapper=lambda a: False)

    a1, a2 = spike_alert(100), spike_alert(100)
    await detector(store, paid).enrich(a1, ctx(store, FakePool({})))
    await detector(store, free).enrich(a2, ctx(store, FakePool({})))

    assert "Чаевые: медиана 4 gwei" in next(v for k, v in a1.details.items() if k.startswith("1."))
    assert "Чаевые" not in next(v for k, v in a2.details.items() if k.startswith("1."))


async def test_incomplete_sample_is_admitted(store):
    breakdown = mint_heavy_breakdown()
    breakdown.complete = False
    alert = spike_alert()

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({})))

    assert "оборвалась" in alert.details["Выборка"]


async def test_failed_analysis_keeps_the_alert_and_says_why(store):
    alert = spike_alert()

    await detector(store, None).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline is None
    assert "не удался" in alert.details["Причины"]


async def test_causes_can_be_switched_off(store):
    alert = spike_alert()
    d = detector(store, mint_heavy_breakdown(), causes=False)

    await d.enrich(alert, ctx(store, FakePool({})))

    assert d._sampler.asked == [] and alert.headline is None


async def test_detector_puts_the_spike_block_into_the_alert(store):
    for i, fee in enumerate([1.0] * 20 + [3.0]):
        await store.block_gas.add("robinhood", block_number=100 + i, block_ts=NOW - 3000 + i * 12,
                                  base_fee_wei=int(fee * GWEI))
    d = GasSpikeDetector(DetectorConfig(enabled=True, ratio=2, window_sec=3600, min_samples=20), chain_runtime(),
                         store, clock=lambda: NOW)

    (alert,) = await d.on_tick(head_block=120)

    assert alert.block == 120


def test_title_keeps_repeat_marker_after_headline():
    a = Alert(chain="eth", signal="gas_spike", contract="network", bucket_start=0, headline="Hashcats 44% газа")
    a.repeat = 4

    assert a.title == "[eth] gas_spike · Hashcats 44% газа · повтор ×4"


def test_budget_is_shared_between_sampler_and_probe_in_production(store):
    d = GasSpikeDetector(DetectorConfig(enabled=True, max_requests_per_day=123), chain_runtime(), store)

    assert isinstance(d.budget, RequestBudget) and d.budget.max_per_day == 123


async def test_top_contract_sample_transactions_become_tx_links(store):
    """Клик по транзакции главного виновника — самый быстрый способ понять, что он делает."""
    alert = spike_alert()

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, FakePool({})))

    assert alert.tx_hashes == ["0xm1", "0xm2"]


async def test_specific_activity_wins_over_generic_in_headline_and_list(store):
    """Реальный спайк x66: у агрегатора «другое ×38 · переводы ×38 · свопы ×30» — в заголовке было «(другое)».

    Переводы сопровождают почти любую транзакцию, а «другое» — это просто нераспознанные события; говорит о
    контракте самый специфичный вид, даже если он встречается реже.
    """
    unknown = {"address": "0x" + "55" * 20, "topics": ["0x" + "ab" * 32], "data": "0x"}
    transfer = {"address": "0x" + "77" * 20, "topics": [TRANSFER, pad(addr(1)), pad(addr(2))], "data": "0x01"}
    breakdown = analyze_receipts({1: [
        *[receipt(f"0xa{i}", addr(i), ROUTER, 100, [unknown, transfer]) for i in range(5)],
        *[receipt(f"0xb{i}", addr(50 + i), ROUTER, 100, [unknown, transfer, swap_log()]) for i in range(3)],
    ]}, base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline == "0x9696…9696 (свопы) съел 100% газа"
    doing = next(v for k, v in alert.details.items() if k.startswith("1.")).splitlines()[1]
    assert doing.startswith("Что делает: свопы ×3 · переводы ×8")
    assert "другое" not in doing


async def test_rare_specific_activity_does_not_outrank_the_mass_one(store):
    """Реальный третий контракт спайка: «свопы ×1 · approve ×7» — один своп из семи не описывает контракт."""
    approve = {"address": "0x" + "77" * 20, "topics": [topic0("Approval"), pad(addr(1)), pad(addr(2))], "data": "0x01"}
    breakdown = analyze_receipts({1: [
        *[receipt(f"0xa{i}", addr(i), ROUTER, 100, [approve]) for i in range(6)],
        receipt("0xb", addr(9), ROUTER, 100, [approve, swap_log()]),
    ]}, base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({})))

    doing = next(v for k, v in alert.details.items() if k.startswith("1.")).splitlines()[1]
    assert doing.startswith("Что делает: approve ×7 · свопы ×1")
    assert alert.headline == "0x9696…9696 (approve) съел 100% газа"


async def test_ignored_infrastructure_is_folded_into_one_line(store):
    """Реальный спайк на eth: в топе стояли USDT и USDC, обычный поток, а не причина."""
    usdt = "0x" + "d1" * 20
    await store.contracts_meta.update("robinhood", usdt, name="Tether USD", symbol="USDT")
    breakdown = analyze_receipts({1: [
        *[receipt(f"0xu{i}", addr(i), usdt, 100_000, [swap_log()]) for i in range(7)],
        receipt("0xm1", WHALE, LAUNCHPAD, 300_000, [nft_mint(WHALE, 1)]),
    ]}, base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)
    ignore = [{"address": usdt, "signals": ["contract_activity"]}]

    await detector(store, breakdown, ignore=ignore).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline.startswith("0x6565…6565 (минт NFT) съел 30% газа")
    assert not any(k.startswith("2.") for k in alert.details)
    assert alert.details["Инфраструктура из ignore"] == "USDT — 70% газа"


async def test_few_cheap_deploys_are_not_worth_a_line(store):
    breakdown = analyze_receipts({1: [
        receipt("0xa", addr(1), ROUTER, 1_000_000, [swap_log()]),
        receipt("0xd1", addr(2), None, 1_000, created=addr(1001)),
        receipt("0xd2", addr(3), None, 1_000, created=addr(1002)),
    ]}, base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({})))

    assert "Деплои" not in alert.details


async def test_headline_uses_compact_name_without_double_brackets(store):
    await store.contracts_meta.update("robinhood", ROUTER, name="Swapper", symbol="SWP")
    breakdown = analyze_receipts({1: [receipt("0xa", addr(1), ROUTER, 10, [swap_log()])]},
                                 base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline == "SWP (свопы) съел 100% газа"
    assert any(k.startswith("1. Swapper (SWP) — 100% газа") for k in alert.details)


async def test_spike_without_culprit_is_suppressed(store):
    """На eth 60 из 62 спайков за 15 дней шли «без явного виновника» — газ рос по
    всей сети, крупнейший контракт брал 3–8%. Такой спайк глушится при обогащении и виден в «Отброшенных»."""
    breakdown = analyze_receipts({1: [
        receipt("0xa", addr(1), ROUTER, 40, [swap_log()]),
        *[receipt(f"0xb{i}", addr(10 + i), addr(500 + i), 30) for i in range(32)],
    ]}, base_fees={}, is_wrapper=lambda a: False)

    with pytest.raises(SuppressAlert, match="без виновника") as info:
        await detector(store, breakdown).enrich(spike_alert(1), ctx(store, FakePool({})))

    assert "0x9696…9696 (свопы, 1 отпр.) съел 4% газа" in str(info.value)


async def test_small_deploy_wave_is_not_a_culprit(store):
    """Боевой спайк eth 2026-09-18 17:02 пришёл с заголовком «деплои контрактов 5% газа»: деплои обогнали крупнейший
    контракт, но 5% газа — тот же размазанный рынок, а не причина."""
    breakdown = analyze_receipts({1: [
        receipt("0xa", addr(1), ROUTER, 40, [swap_log()]),
        *[receipt(f"0xb{i}", addr(10 + i), addr(500 + i), 30) for i in range(30)],
        *[receipt(f"0xd{i}", addr(90 + i), None, 20, created=addr(2000 + i)) for i in range(3)],
    ]}, base_fees={}, is_wrapper=lambda a: False)                       # 1000 газа: роутер 4%, деплои 6%

    with pytest.raises(SuppressAlert, match="без виновника"):
        await detector(store, breakdown).enrich(spike_alert(1), ctx(store, FakePool({})))


async def test_deploy_wave_with_a_real_share_is_the_culprit(store):
    breakdown = analyze_receipts({1: [
        receipt("0xa", addr(1), ROUTER, 50, [swap_log()]),
        *[receipt(f"0xb{i}", addr(10 + i), addr(500 + i), 30) for i in range(25)],
        *[receipt(f"0xd{i}", addr(90 + i), None, 100, created=addr(2000 + i)) for i in range(2)],
    ]}, base_fees={}, is_wrapper=lambda a: False)                       # 1000 газа: роутер 5%, деплои 20%
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline == "деплои контрактов съели 20% газа"


async def test_spike_of_infrastructure_only_is_suppressed(store):
    """Газ съели USDT и прочие из ignore — виновником они быть не могут."""
    usdt = "0x" + "d1" * 20
    breakdown = analyze_receipts({1: [
        *[receipt(f"0xu{i}", addr(i), usdt, 100_000, [swap_log()]) for i in range(7)],
    ]}, base_fees={}, is_wrapper=lambda a: False)
    ignore = [{"address": usdt, "signals": ["contract_activity"]}]

    with pytest.raises(SuppressAlert, match="без виновника"):
        await detector(store, breakdown, ignore=ignore).enrich(spike_alert(1), ctx(store, FakePool({})))


async def test_headline_keeps_the_spike_size_first(store):
    """«3% газа» в заголовке читается как рост газа на 3%. Размер спайка ставит детектор, причина идёт
    следом и не затирает его."""
    alert = spike_alert()
    alert.headline = "газ x66.15"
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, pool))

    assert alert.headline == "газ x66.15 · 0x6565…6565 (минт NFT) съел 60% газа"


async def test_ignore_label_names_infrastructure_without_name_method(store):
    router = "0x" + "66" * 20
    breakdown = analyze_receipts({1: [
        receipt("0xr", addr(1), router, 900, [swap_log()]),
        receipt("0xm", WHALE, LAUNCHPAD, 100, [nft_mint(WHALE, 1)]),
    ]}, base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)
    ignore = [{"address": router, "signals": ["contract_activity"], "label": "Universal Router"}]

    await detector(store, breakdown, ignore=ignore).enrich(alert, ctx(store, FakePool({})))

    assert alert.details["Инфраструктура из ignore"] == "Universal Router — 90% газа"


async def test_erc20_mint_has_no_eth_price(store):
    """За ERC-20 обёртку платят токеном, а не ETH: «бесплатно» по value транзакции было бы враньём."""
    token = "0x" + "93" * 20
    wrap_mint = {"address": token, "topics": [TRANSFER, ZERO, pad(WHALE)], "data": "0x05"}
    breakdown = analyze_receipts({1: [receipt("0xw", WHALE, ROUTER, 100, [wrap_mint])]},
                                 base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({"0xw": {"input": "0x1681b90b", "value": "0x0"}})))

    text = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "Минт: 0x9393…9393 — 1 минт, 1 минтер" in text
    assert "бесплатно" not in text and "ETH/шт" not in text


# --- токены среди виновников: DexScreener ------------------------------------------------------------

SWP = TokenMarket(url="https://dexscreener.com/robinhood/0xpair", symbol="SWP", market_cap=1_300_000.0, fdv=None,
                  volume_24h=663_331.35)


async def test_token_culprit_gets_dexscreener_market_and_link(store):
    """Если в активности участвует токен — ссылка на DexScreener, капитализация и объём."""
    alert = spike_alert()

    await detector(store, mint_heavy_breakdown()).enrich(alert, ctx(store, FakePool({}),
                                                                    dexscreener=FakeDex({ROUTER: SWP})))

    router = alert.details["2. 0x9696…9696 — 10% газа"]
    assert "DexScreener: капитализация $1.3M · объём 24ч $663K" in router
    assert alert.links["DexScreener 0x9696…9696"] == "https://dexscreener.com/robinhood/0xpair"


async def test_minted_token_gets_dexscreener_link(store):
    token = "0x" + "93" * 20
    wrap_mint = {"address": token, "topics": [TRANSFER, ZERO, pad(WHALE)], "data": "0x05"}
    breakdown = analyze_receipts({1: [receipt("0xw", WHALE, ROUTER, 100, [wrap_mint])]},
                                 base_fees={}, is_wrapper=lambda a: False)
    alert = spike_alert(1)

    await detector(store, breakdown).enrich(alert, ctx(store, FakePool({}), dexscreener=FakeDex({token: SWP})))

    text = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "DexScreener: капитализация $1.3M · объём 24ч $663K" in text
    assert alert.links["DexScreener 0x9393…9393"] == "https://dexscreener.com/robinhood/0xpair"


async def test_nft_collection_is_not_looked_up_on_dexscreener(store):
    dex = FakeDex({})

    await detector(store, mint_heavy_breakdown()).enrich(spike_alert(), ctx(store, FakePool({}), dexscreener=dex))

    assert NFT not in dex.asked
    assert LAUNCHPAD in dex.asked and ROUTER in dex.asked


async def test_collection_named_by_opensea_costs_no_name_requests(store):
    """name()/symbol() коллекции — два запроса из суточного бюджета разбора: при имени из OpenSea они лишние."""
    opensea = FakeOpenSea({NFT: CollectionInfo(slug="cats", name="Hashcats", floor_price=0.08, floor_symbol="ETH")})

    await detector(store, mint_heavy_breakdown()).enrich(spike_alert(), ctx(store, FakePool({}), opensea))

    assert await store.contracts_meta.get("robinhood", NFT) is None


async def test_mint_price_in_causes_uses_the_chain_native_coin(store):
    """Разбор газа на Arc: минт оплачен нативным USDC, «0.001 ETH/шт» было бы ложью о монете."""
    alert = spike_alert()
    pool = FakePool({"0xm1": {"input": "0x1249c58b", "value": hex(3 * 10 ** 15)}})

    await detector(store, mint_heavy_breakdown(), native_symbol="USDC").enrich(alert, ctx(store, pool))

    launchpad = next(v for k, v in alert.details.items() if k.startswith("1."))
    assert "0.001 USDC/шт" in launchpad and "ETH" not in launchpad


# --- виновник — минт толпы ---------------------------------------------------
#
# Спайк приходит, только когда его причина — минт толпы. За
# 07–11.12 ушло 53 спайка, минт толпой был в 4: Quantum Dogs (165 отправителей) и TIDE (125). Остальное — сбор ETH
# на один адрес (0x690c…91cc: 7–9 тыс. простых переводов дважды в день), волны деплоев одного адреса (0x4ce0…98be
# льёт данные в контракты по 24 КБ), минты от 1–4 адресов (раздачи NFT, обёртки fwUSDT), свопы и прочее. Виновник
# теперь — контракт из топа с долей от min_culprit_share, у которого главный вид активности из cause_kinds и разных
# отправителей от min_cause_senders (у волны деплоев — деплоеров).

CROWD = {"cause_kinds": ["mint_nft", "mint_token"], "min_cause_senders": 10}
SWEEP = "0x" + "69" * 20


def no_wrappers(address: str) -> bool:
    return False


def sweep(n: int, gas: int) -> list[dict]:
    """Сбор ETH на один адрес: n разных отправителей, простые переводы без событий."""
    return [receipt(f"0xs{i}", addr(100 + i), SWEEP, gas) for i in range(n)]


def crowd_mint(n: int, gas: int) -> list[dict]:
    """Публичный минт: n разных минтеров, каждый минтит себе одну штуку."""
    return [receipt(f"0xm{i}", addr(500 + i), LAUNCHPAD, gas, [nft_mint(addr(500 + i), i)]) for i in range(n)]


async def test_crowd_mint_is_the_cause(store):
    breakdown = analyze_receipts({1: crowd_mint(10, gas=100)}, base_fees={}, is_wrapper=no_wrappers)
    alert = spike_alert(1)

    await detector(store, breakdown, **CROWD).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline == "0x6565…6565 (минт NFT) съел 100% газа"


async def test_crowd_token_mint_is_the_cause(store):
    """Fair launch токена (TIDE 2026-12-08: 125 отправителей, 187 минтов) — такая же причина, как минт NFT."""
    token = "0x" + "7e" * 20
    breakdown = analyze_receipts({1: [
        receipt(f"0xt{i}", addr(300 + i), token, 100, [{"address": token, "topics": [TRANSFER, ZERO, pad(addr(300 + i))],
                                                         "data": "0x05"}])
        for i in range(10)
    ]}, base_fees={}, is_wrapper=no_wrappers)
    alert = spike_alert(1)

    await detector(store, breakdown, **CROWD).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline == "0x7e7e…7e7e (минт токена) съел 100% газа"


async def test_sweep_of_plain_transfers_is_not_a_cause(store):
    """0x690c…91cc на eth: 21 спайк из 53 за четыре дня, тысячи простых переводов ETH на один адрес."""
    breakdown = analyze_receipts({1: [*sweep(20, gas=40), *crowd_mint(4, gas=50)]},
                                 base_fees={}, is_wrapper=no_wrappers)          # 1000 газа: сбор 80%, минт 20%

    with pytest.raises(SuppressAlert) as info:
        await detector(store, breakdown, **CROWD).enrich(spike_alert(1), ctx(store, FakePool({})))

    assert str(info.value) == ("спайк без виновника: 0x6969…6969 (без событий, 20 отпр.) съел 80% газа; виновник — "
                               "минт NFT или минт токена от 10 отправителей с 10% газа")


async def test_crowd_mint_under_a_bigger_sweep_is_the_cause(store):
    """Шумный контракт сверху не прячет минт толпы под ним: причиной становится первый подходящий из топа."""
    breakdown = analyze_receipts({1: [*sweep(30, gas=20), *crowd_mint(12, gas=25)]},
                                 base_fees={}, is_wrapper=no_wrappers)          # 900 газа: сбор 67%, минт 33%
    alert = spike_alert(1)

    await detector(store, breakdown, **CROWD).enrich(alert, ctx(store, FakePool({})))

    assert alert.headline == "0x6565…6565 (минт NFT) съел 33% газа"
    assert alert.tx_hashes == ["0xm0", "0xm1", "0xm2"]


async def test_airdrop_by_one_address_is_not_a_cause(store):
    """SOMO Allocation и ADGMCFI (eth, 2026-12-08 и 12-11): 1 отправитель раздал по 1080–1100 NFT — это не минт."""
    breakdown = analyze_receipts({1: [
        receipt(f"0xa{i}", WHALE, LAUNCHPAD, 100, [nft_mint(addr(700 + j), j) for j in range(10 * i, 10 * i + 10)])
        for i in range(5)
    ]}, base_fees={}, is_wrapper=no_wrappers)

    with pytest.raises(SuppressAlert, match=r"\(минт NFT, 1 отпр\.\) съел 100% газа"):
        await detector(store, breakdown, **CROWD).enrich(spike_alert(1), ctx(store, FakePool({})))


async def test_rare_mint_among_swaps_is_not_the_main_kind(store):
    """Роутер, через который изредка минтят LP-позицию Uniswap V3 (спайк QDOG 2026-12-07: 3 минта из 46 tx), — это
    свопы: виновник судится по главному виду, а не по любому из встреченных."""
    breakdown = analyze_receipts({1: [
        *[receipt(f"0xs{i}", addr(100 + i), ROUTER, 100, [swap_log()]) for i in range(18)],
        *[receipt(f"0xp{i}", addr(200 + i), ROUTER, 100, [swap_log(), nft_mint(addr(200 + i), i)]) for i in range(2)],
    ]}, base_fees={}, is_wrapper=no_wrappers)

    with pytest.raises(SuppressAlert, match=r"\(свопы, 20 отпр\.\) съел 100% газа"):
        await detector(store, breakdown, **CROWD).enrich(spike_alert(1), ctx(store, FakePool({})))


def deploy_wave(deployers: int, contracts: int = 12) -> list[dict]:
    """contracts деплоев по 100 газа от deployers разных адресов и один своп на 100: деплои — 92% газа."""
    return [receipt("0xa", addr(1), ROUTER, 100, [swap_log()]),
            *[receipt(f"0xd{i}", addr(900 + i % deployers), None, 100, created=addr(2000 + i))
              for i in range(contracts)]]


async def test_deploy_wave_of_one_address_is_not_a_cause_even_when_listed(store):
    """Волны деплоев на eth 12-09…12-11 — один адрес 0x4ce0…98be (nonce 15–16 тыс.), 20–60 контрактов за 5 минут."""
    alert = spike_alert(1)
    breakdown = analyze_receipts({1: deploy_wave(deployers=1)}, base_fees={}, is_wrapper=no_wrappers)

    with pytest.raises(SuppressAlert) as info:
        await detector(store, breakdown, cause_kinds=["mint_nft", "deploys"], min_cause_senders=10).enrich(
            alert, ctx(store, FakePool({})))

    assert str(info.value) == ("спайк без виновника: деплои контрактов (1 отпр.) съели 92% газа; виновник — "
                               "минт NFT или волна деплоев от 10 отправителей с 10% газа")
    assert alert.details["Деплои"] == "12 контрактов · 1 отпр. · 92% газа"


async def test_deploy_wave_of_many_addresses_is_a_cause_when_listed(store):
    alert = spike_alert(1)
    breakdown = analyze_receipts({1: deploy_wave(deployers=12)}, base_fees={}, is_wrapper=no_wrappers)

    await detector(store, breakdown, cause_kinds=["deploys"], min_cause_senders=10).enrich(alert,
                                                                                            ctx(store, FakePool({})))

    assert alert.headline == "деплои контрактов съели 92% газа"


async def test_deploy_wave_is_not_a_cause_unless_listed(store):
    breakdown = analyze_receipts({1: deploy_wave(deployers=12)}, base_fees={}, is_wrapper=no_wrappers)

    with pytest.raises(SuppressAlert, match="деплои контрактов"):
        await detector(store, breakdown, **CROWD).enrich(spike_alert(1), ctx(store, FakePool({})))


async def test_unknown_cause_kind_fails_at_start(store):
    with pytest.raises(ValueError, match="liquidations"):
        detector(store, None, cause_kinds=["mint_nft", "liquidations"])


async def test_empty_cause_kinds_fails_at_start(store):
    """Пустой список заглушил бы каждый разобранный спайк: выключать сигнал — enabled: false."""
    with pytest.raises(ValueError, match="enabled: false"):
        detector(store, None, cause_kinds=[])


# --- карточка Discord ------------------------------------------------------

def mint_event(block: int, minter: int, token_id: int) -> Event:
    """Минт из нашей базы: в ней все блоки окна, а не только попавшие в выборку чеков."""
    return Event("robinhood", block, NOW, f"0x{block:032x}{token_id:032x}", 0, NFT, TRANSFER, ZERO, pad(addr(minter)),
                 "0x" + f"{token_id:064x}", "0x", None, 0)


HASHCATS = CollectionInfo(slug="hash-cats", name="Hashcats", image_url="https://img/hashcats.png",
                          opensea_url="https://opensea.io/collection/hash-cats", floor_price=0.0035, floor_symbol="ETH")
FREE_MINT = {"0xm0": {"input": "0x1249c58b", "value": "0x0"}}


async def crowd_card(store, blocks: dict[int, list[dict]], txs: dict | None = None, drop: Drop | None = None):
    alert = spike_alert(max(blocks))
    breakdown = analyze_receipts(blocks, base_fees={}, is_wrapper=no_wrappers)
    await detector(store, breakdown, **CROWD).enrich(
        alert, ctx(store, FakePool(FREE_MINT if txs is None else txs), opensea=FakeOpenSea({NFT: HASHCATS}, drop)))
    return alert


async def test_card_counts_the_mint_in_every_block_of_the_window(store):
    """Чеки читаются через блок (на eth 15 из 25): «36 шт за 5 мин» по выборке занизило бы минт почти вдвое."""
    await store.events.insert([mint_event(block, 500 + i, i) for i, block in enumerate([1] * 10 + [2] * 5 + [3] * 2)]
                              + [mint_event(9, 900, 900), mint_event(2, 500, 901)])        # блок 9 — уже не окно

    alert = await crowd_card(store, {1: crowd_mint(10, gas=100), 3: []})

    assert alert.card.title == "Газ ×65.8 — минт Hashcats"
    assert alert.card.text() == ["6.3 gwei вместо обычных 0.096", "Минт занял 100% газа: 18 шт, 17 кошельков за 5 мин"]
    assert alert.card.numbers == {"Минт": "FREE", "Floor": "0.0035 ETH"}
    assert alert.card.buttons == {"OpenSea": "https://opensea.io/collection/hash-cats",
                                  "Искать в X": collection_search("Hashcats", NFT)}
    assert (alert.card.address, alert.card.subject, alert.image_url) == (NFT, NFT, "https://img/hashcats.png")


async def test_card_leads_to_the_mint_that_ate_the_gas(store):
    live = Drop(minting=True, allowlist=False, upcoming=False, sold_out=False)

    alert = await crowd_card(store, {1: crowd_mint(10, gas=100)}, drop=live)

    assert list(alert.card.buttons) == ["Минт на OpenSea", "Искать в X"]
    assert alert.card.buttons["Минт на OpenSea"] == "https://opensea.io/collection/hash-cats/overview"


async def test_card_admits_the_sample_when_events_are_missing(store):
    """ERC-1155 в нашей базе нет: числа выборки — это «не меньше»."""
    alert = await crowd_card(store, {1: crowd_mint(10, gas=100), 3: []})

    assert alert.card.text()[1] == "Минт занял 100% газа: от 10 шт, от 10 кошельков за 5 мин"


async def test_card_is_about_the_mint_and_not_about_the_bigger_sweep(store):
    alert = await crowd_card(store, {1: [*sweep(20, gas=100), *crowd_mint(10, gas=100)]})

    assert alert.card.title.endswith("— минт Hashcats")
    assert alert.card.text()[1] == "Минт занял 33% газа: 10 шт, 10 кошельков за 5 мин"


async def test_paid_mint_price_is_per_item(store):
    alert = await crowd_card(store, {1: crowd_mint(10, gas=100)},
                             txs={"0xm0": {"input": "0x1249c58b", "value": hex(8_800_000_000_000_000)}})

    assert alert.card.numbers["Минт"] == "0.0088 ETH"


async def test_deploy_wave_card_has_no_contract(store):
    alert = spike_alert(1)
    breakdown = analyze_receipts({1: deploy_wave(deployers=12)}, base_fees={}, is_wrapper=no_wrappers)

    await detector(store, breakdown, cause_kinds=["deploys"], min_cause_senders=10).enrich(alert, ctx(store, FakePool({})))

    assert alert.card.title == "Газ ×65.8 — деплои контрактов"
    assert (alert.card.address, alert.card.subject) == (None, "network")


async def test_spike_without_analysis_still_has_a_card(store):
    for i in range(31):
        await store.block_gas.add("robinhood", block_number=100 + i, block_ts=NOW - 3000 + i * 12,
                                  base_fee_wei=int((25 if i == 30 else 10) * GWEI))
    det = detector(store, None)
    (alert,) = await det.on_tick(head_block=130)

    await det.enrich(alert, ctx(store, FakePool({})))

    assert (alert.card.title, alert.card.text()) == ("Газ ×2.5", ["25 gwei вместо обычных 10", "Причину узнать не удалось"])


async def test_crowd_opening_lp_positions_is_not_a_mint(store):
    """Позиция Uniswap — тоже NFT: толпа, добавляющая ликвидность через роутер, не «минт Uniswap V3 Positions»."""
    rule = {"address": NFT, "signals": ["contract_activity", "mint_erc721"], "label": "LP"}
    det = detector(store, None, ignore=[rule], **CROWD)
    det._sampler = FakeSampler(analyze_receipts({1: crowd_mint(10, gas=100)}, base_fees={}, is_wrapper=det._is_wrapper))

    with pytest.raises(SuppressAlert):
        await det.enrich(spike_alert(1), ctx(store, FakePool({})))
