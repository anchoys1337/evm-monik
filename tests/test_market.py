"""Рынок в алертах: NFT-коллекция — OpenSea (ссылка, X, floor, картинка), токен — DexScreener (ссылка, капитализация,
объём за сутки). OpenSea во всех алертах по NFT, DexScreener везде, где контракт — токен
со своей парой."""

from __future__ import annotations

from dataclasses import replace

import pytest

from monitor.alerts.pipeline import SuppressAlert
from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, DetectorConfig
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.enrich import DECIMALS_SELECTOR, EnrichContext
from monitor.detectors.identical_deposits import IdenticalDepositsDetector
from monitor.detectors.token_mint import TokenMintDetector
from monitor.detectors.watchlist_cluster import WatchlistClusterDetector
from monitor.detectors.watchlist_first_touch import WatchlistFirstTouchDetector
from monitor.dexscreener import TokenMarket
from monitor.market import Market, apply_market, coin, compact, market_of, usd
from monitor.models import Alert, Event
from monitor.opensea import CollectionInfo, Drop
from monitor.rpc.errors import RpcError, RpcErrorKind, RpcUnavailable
from monitor.store import Store, WatchlistEntry
from monitor.topics import topic0
from monitor.x_search import collection_search
from tests.test_enrich import FakePool, chain_runtime

NOW = 1_800_000_000
NFT = "0x3fb255b6868d5d11a012560f533b131bbc5fe6f3"        # Antares на Robinhood (живой алерт mint_erc721)
TOKEN = "0x038f31900fcde52884456a47bbd2bb308bda8064"      # EMBERCAT (живой алерт S14)
WHALE = "0x" + "a1" * 20
TRANSFER = topic0("Transfer")

ANTARES = CollectionInfo(slug="antares-334080609", name="Antares", image_url="https://i.seadn.io/antares.png",
                         opensea_url="https://opensea.io/collection/antares-334080609",
                         twitter_url="https://x.com/antares_rh", floor_price=0.09, floor_symbol="ETH",
                         standard="erc721")
EMBERCAT = TokenMarket(url="https://dexscreener.com/robinhood/0xe6cd51014ea26350dddface746afdd830a614346",
                       symbol="EMBERCAT", market_cap=472181.0, fdv=472181.0, volume_24h=23313.12)


class FakeOpenSea:
    def __init__(self, infos: dict[str, CollectionInfo] | None = None, error: Exception | None = None,
                 drop: Drop | None = None):
        self.infos = infos or {}
        self.error = error
        self.asked: list[str] = []
        self._drop = drop

    async def drop(self, slug: str):
        return self._drop

    async def collection(self, chain: str, address: str):
        self.asked.append(address)
        if self.error:
            raise self.error
        return self.infos.get(address)

    def unknown(self, chain: str, address: str) -> bool:
        return self.error is None and address in self.asked and address not in self.infos


class FakeDex:
    def __init__(self, markets: dict[str, TokenMarket] | None = None, error: Exception | None = None):
        self.markets = markets or {}
        self.error = error
        self.asked: list[str] = []

    async def token(self, chain: str, address: str):
        self.asked.append(address)
        if self.error:
            raise self.error
        return self.markets.get(address)


class ContractsPool(FakePool):
    """decimals() отвечает только у токенов. У NFT-коллекции метода нет, вызов ревертит — так на сети у Antares,
    SMOLCAT Machines и ещё 13 коллекций из алертов (проверено 2026-09-13), а у EMBERCAT decimals = 8."""

    def __init__(self, nft=(NFT,), rpc_down: bool = False):
        super().__init__(decimals=8)
        self.nft = set(nft)
        self.rpc_down = rpc_down

    async def call(self, method, params):
        if method == "eth_call" and params[0]["data"][:10] == DECIMALS_SELECTOR:
            if self.rpc_down:
                self.calls.append((method, params))
                raise RpcUnavailable("[eth] eth_call: нет доступных endpoint'ов")
            if params[0]["to"] in self.nft:
                self.calls.append((method, params))
                raise RpcError(RpcErrorKind.FATAL, method, "fake", "execution reverted")
        return await super().call(method, params)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def market_ctx(store: Store, pool=None, opensea=None, dex=None) -> EnrichContext:
    return EnrichContext(chain=chain_runtime(etherscan_chain_id=None), store=store, pool=pool or ContractsPool(),
                         etherscan=None, tx_links=3, bucket_seconds=300, now=lambda: NOW, opensea=opensea,
                         dexscreener=dex)


def baselines(store: Store) -> BaselineService:
    return BaselineService(store, BaselineConfig(), bucket_seconds=300, chain_modes={"eth": ChainBaselineConfig()})


# --- суммы и выбор источника -------------------------------------------------------------------------

@pytest.mark.parametrize("value, text", [
    (472181, "$472K"), (23313.12, "$23.3K"), (1_296_286, "$1.3M"), (5_130_727_428, "$5.13B"), (950, "$950"),
    (999_600, "$1M"), (999.7, "$1K"), (0.4721, "$0.472"), (0.004, "<$0.01"), (0, "$0"),
])
def test_usd_is_short_and_readable(value, text):
    assert usd(value) == text


async def test_nft_collection_is_not_looked_up_on_dexscreener(store):
    dex = FakeDex({NFT: EMBERCAT})

    market = await market_of(market_ctx(store, opensea=FakeOpenSea({NFT: ANTARES}), dex=dex), NFT)

    assert market.collection == ANTARES and market.token is None
    assert dex.asked == []


async def test_erc20_pseudo_collection_in_opensea_is_a_token(store):
    """У OpenSea есть «коллекции» для ERC-20 (у USDT был slug): ссылка на OpenSea там ни о чём, нужен DexScreener."""
    pseudo = CollectionInfo(slug="embercat", name="EMBERCAT", opensea_url="https://opensea.io/collection/embercat",
                            standard="erc20")

    market = await market_of(market_ctx(store, opensea=FakeOpenSea({TOKEN: pseudo}), dex=FakeDex({TOKEN: EMBERCAT})),
                             TOKEN)

    assert market.collection is None and market.token == EMBERCAT and market.standard == "erc20"


# Живой ответ OpenSea 2026-09-13: /chain/ethereum/contract/<WETH> и <USDT> → "contract_standard": "erc721". Это
# спам-листинги токенов, а не коллекции: у WETH decimals() = 18.
LISTED_TOKEN = CollectionInfo(slug="wrapped-ether-338855878", name="Wrapped Ether",
                              opensea_url="https://opensea.io/collection/wrapped-ether-338855878", standard="erc721")


async def test_token_that_opensea_calls_erc721_is_still_a_token(store):
    """OpenSea записывает крупные ERC-20 в «коллекции» со стандартом erc721 (WETH, USDT). Алерт по ним получал
    ссылку на OpenSea вместо капитализации и объёма, а S14 искал у WETH прогресс минта."""
    market = await market_of(market_ctx(store, opensea=FakeOpenSea({TOKEN: LISTED_TOKEN}),
                                        dex=FakeDex({TOKEN: EMBERCAT})), TOKEN)

    assert market.collection is None and market.token == EMBERCAT and market.standard == "erc20"


async def test_nft_with_zero_decimals_stays_a_collection(store):
    """У CryptoPunks decimals() отвечает 0 (проверено на сети 2026-09-13): «метод есть» ещё не значит «токен»."""
    class ZeroDecimalsPool(ContractsPool):
        async def call(self, method, params):
            if method == "eth_call" and params[0]["data"][:10] == DECIMALS_SELECTOR:
                return "0x" + "00" * 32
            return await super().call(method, params)

    ctx = market_ctx(store, pool=ZeroDecimalsPool(), opensea=FakeOpenSea({NFT: ANTARES}), dex=FakeDex())

    assert (await market_of(ctx, NFT)).collection == ANTARES


async def test_collection_check_trusts_opensea_while_rpc_is_down(store):
    """decimals() не спросить — остаётся слово OpenSea. Коллекции из алертов в подавляющем большинстве настоящие."""
    ctx = market_ctx(store, pool=ContractsPool(rpc_down=True), opensea=FakeOpenSea({NFT: ANTARES}), dex=FakeDex())

    assert (await market_of(ctx, NFT)).collection == ANTARES


async def test_smart_money_on_a_listed_token_shows_market_not_mint_progress(store):
    det = WatchlistClusterDetector(DetectorConfig(enabled=True), chain_runtime(), store, bucket_seconds=300)
    alert = Alert(chain="eth", signal="watchlist_cluster", contract=TOKEN, bucket_start=NOW // 300 * 300,
                  bucket_seconds=3600, window_start=NOW - 3600, metric="watchlist_wallets", value=1,
                  details={"Кошельков": "1 кошелёк из watchlist за 5 мин"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({TOKEN: LISTED_TOKEN}),
                                       dex=FakeDex({TOKEN: EMBERCAT})))

    assert alert.links == {"DexScreener": EMBERCAT.url}
    assert "Прогресс" not in alert.details and "Floor" not in alert.details


async def test_contract_unknown_to_opensea_is_looked_up_on_dexscreener(store):
    market = await market_of(market_ctx(store, opensea=FakeOpenSea(), dex=FakeDex({TOKEN: EMBERCAT})), TOKEN)

    assert market == Market(token=EMBERCAT, unknown=True)


async def test_network_signal_has_no_market(store):
    opensea, dex = FakeOpenSea(), FakeDex()

    assert await market_of(market_ctx(store, opensea=opensea, dex=dex), "network") == Market()
    assert opensea.asked == [] and dex.asked == []


async def test_market_lookup_failures_do_not_break_the_alert(store):
    ctx = market_ctx(store, opensea=FakeOpenSea(error=RuntimeError("opensea down")),
                     dex=FakeDex(error=TimeoutError()))

    assert await market_of(ctx, TOKEN) == Market()


@pytest.mark.parametrize("value, text", [
    (8e-05, "0.00008"), (0.09, "0.09"), (1.5, "1.5"), (12.0, "12"), (0.000001234, "0.000001234"), (0.123456789, "0.123457"),
])
def test_coin_amount_is_written_without_exponent(value, text):
    """Floor Spiderlings пришёл как «8e-05 ETH»: так цену никто не пишет."""
    assert coin(value) == text


def test_tiny_floor_is_readable():
    alert = Alert(chain="robinhood", signal="mint_erc721", contract=NFT, bucket_start=0)
    tiny = CollectionInfo(slug="spiderlings", name="Spiderlings Genesis", floor_price=8e-05, floor_symbol="ETH")

    apply_market(alert, Market(collection=tiny))

    assert alert.details["Floor"] == "0.00008 ETH"


@pytest.mark.parametrize("value, text", [
    (143188.24436715292, "143K"), (14166.416, "14.2K"), (1_234_567.0, "1.23M"), (999.7, "1K"), (705.9, "706"),
    (10.1932519, "10.2"), (0.0192, "0.0192"), (0.0008504447587198863, "0.00085"), (3.6e-05, "0.000036"), (0.0, "0"),
])
def test_compact_amount_is_short_and_has_no_exponent(value, text):
    """Объём — порядок величины, а не цена: трёх значащих цифр хватает, экспоненты быть не должно."""
    assert compact(value) == text


# Живой ответ OpenSea /collections/lilpudgys/stats 2026-09-13: 24ч 10.1932519 ETH (30 продаж), всего 143188.24 ETH.
PUDGYS = CollectionInfo(slug="lilpudgys", name="Lil Pudgys", floor_price=0.324399, floor_symbol="ETH",
                        volume_24h=10.1932519, volume_total=143188.24436715292, volume_symbol="ETH",
                        standard="erc721")


def test_nft_collection_shows_24h_and_total_volume_right_under_floor():
    alert = Alert(chain="eth", signal="watchlist_cluster", contract=NFT, bucket_start=0, details={"Кошельков": "2"})

    apply_market(alert, Market(collection=PUDGYS))

    assert alert.details == {"Кошельков": "2", "Floor": "0.324399 ETH", "Объём": "24ч 10.2 ETH · всего 143K ETH"}
    assert list(alert.details) == ["Кошельков", "Floor", "Объём"]


def test_volume_currency_is_not_taken_from_floor():
    """Живой OnchainTCG (robinhood, 2026-09-13): floor в USDG, а объём OpenSea считает в ETH, пересчитывая сделки
    в USDG (143 продажи на 770.5 USDG, ни одной в ETH — объём 0.351 ETH)."""
    onchaintcg = CollectionInfo(slug="onchaintcg-rwa", name="OnchainTCG", floor_price=0.5, floor_symbol="USDG",
                                volume_24h=0.0, volume_total=0.3509946055664521, volume_symbol="ETH")
    alert = Alert(chain="robinhood", signal="contract_activity", contract=NFT, bucket_start=0)

    apply_market(alert, Market(collection=onchaintcg))

    assert alert.details == {"Floor": "0.5 USDG", "Объём": "24ч 0 ETH · всего 0.351 ETH"}


def test_collection_without_volume_has_no_volume_line():
    alert = Alert(chain="robinhood", signal="mint_erc721", contract=NFT, bucket_start=0)

    apply_market(alert, Market(collection=ANTARES))

    assert "Объём" not in alert.details


def test_volume_without_24h_interval_shows_total_only():
    only_total = CollectionInfo(slug="cats", name="Hashcats", volume_total=705.9, volume_symbol="ETH")
    alert = Alert(chain="robinhood", signal="mint_erc721", contract=NFT, bucket_start=0)

    apply_market(alert, Market(collection=only_total))

    assert alert.details == {"Объём": "всего 706 ETH"}


def test_token_market_has_no_collection_volume_line():
    alert = Alert(chain="robinhood", signal="contract_activity", contract=TOKEN, bucket_start=0)

    apply_market(alert, Market(token=EMBERCAT))

    assert "Объём" not in alert.details


def test_token_without_market_cap_shows_fdv():
    alert = Alert(chain="robinhood", signal="contract_activity", contract=TOKEN, bucket_start=0)
    token = TokenMarket(url="https://dexscreener.com/robinhood/0x1", symbol="X", market_cap=None, fdv=1500.0,
                        volume_24h=None)

    apply_market(alert, Market(token=token))

    assert alert.details == {"Рынок": "FDV $1.5K"}
    assert alert.links == {"DexScreener": "https://dexscreener.com/robinhood/0x1"}


# --- в алертах ---------------------------------------------------------------------------------------

async def test_mint_alert_links_opensea_and_shows_floor_right_after_progress(store):
    dex = FakeDex()
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters",
                  value=38, details={"Также": "contract_activity: unique_tx 38"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: ANTARES}), dex=dex))

    assert alert.links == {"OpenSea": "https://opensea.io/collection/antares-334080609",
                           "X": "https://x.com/antares_rh"}
    assert list(alert.details)[:3] == ["Прогресс", "Floor", "Также"]
    assert alert.details["Floor"] == "0.09 ETH"
    assert alert.image_url == "https://i.seadn.io/antares.png"
    assert dex.asked == []


def mints(count: int = 3) -> list[Event]:
    return [Event("eth", 1, 1000, f"0x{i:064x}", 0, NFT, TRANSFER, "0x" + "00" * 32, "0x" + f"{i + 1:064x}",
                  "0x" + f"{i + 1:064x}", "0x", None, 0) for i in range(count)]


class CrowdPool(ContractsPool):
    """Каждый минтит сам: у каждой транзакции свой отправитель. У ContractsPool отправитель один — это рассылка."""

    async def call(self, method, params):
        result = await super().call(method, params)
        if method == "eth_getTransactionByHash":
            result = {**result, "from": "0x" + params[0][-40:]}
        return result


@pytest.mark.parametrize(("drop", "pool", "first"), [
    (Drop(minting=True, allowlist=True, upcoming=False, sold_out=False), CrowdPool, "Минт на OpenSea (вайтлист)"),
    (None, CrowdPool, "Минт: antares.xyz"),
    (None, ContractsPool, "Сайт: antares.xyz"),
])
async def test_mint_card_leads_to_the_mint(store, drop, pool, first):
    await store.events.insert(mints())
    info = replace(ANTARES, project_url="https://antares.xyz/")
    # Без счёта: ContractsPool отвечает одним числом и на totalSupply(), и на maxSupply() — «всё разобрали».
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters", value=38)

    await det.enrich(alert, market_ctx(store, pool=pool(), opensea=FakeOpenSea({NFT: info}, drop=drop), dex=FakeDex()))

    assert list(alert.card.buttons)[0] == first
    assert "Минт" not in " ".join(alert.links)                  # Telegram и страница — как были


async def test_mint_line_stands_right_under_floor(store):
    """Цену минта сравнивают с floor первым делом, поэтому «Минт» — сразу под ним, выше «Также»."""
    await store.events.insert([
        Event("eth", 1, 1000, f"0x{i:064x}", 0, NFT, TRANSFER, "0x" + "00" * 32, "0x" + f"{i + 1:064x}",
              "0x" + f"{i + 1:064x}", "0x", None, 0)
        for i in range(3)
    ])
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters",
                  value=38, details={"Также": "contract_activity: unique_tx 38"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: ANTARES}), dex=FakeDex()))

    assert list(alert.details) == ["Floor", "Минт", "Также"]


async def test_mint_line_keeps_its_place_under_floor_and_volume_follows_it(store):
    """Floor → Минт → Объём: цена против стоимости минта, затем есть ли кому продать."""
    await store.events.insert([
        Event("eth", 1, 1000, f"0x{i:064x}", 0, NFT, TRANSFER, "0x" + "00" * 32, "0x" + f"{i + 1:064x}",
              "0x" + f"{i + 1:064x}", "0x", None, 0)
        for i in range(3)
    ])
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters",
                  value=38, details={"Также": "contract_activity: unique_tx 38"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: PUDGYS}), dex=FakeDex()))

    assert list(alert.details) == ["Floor", "Минт", "Объём", "Также"]
    assert alert.details["Объём"] == "24ч 10.2 ETH · всего 143K ETH"


async def test_mint_line_leads_when_opensea_does_not_know_the_collection(store):
    await store.events.insert([
        Event("eth", 1, 1000, f"0x{i:064x}", 0, NFT, TRANSFER, "0x" + "00" * 32, "0x" + f"{i + 1:064x}",
              "0x" + f"{i + 1:064x}", "0x", None, 0)
        for i in range(3)
    ])
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters",
                  value=38, details={"Также": "contract_activity: unique_tx 38"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea(), dex=FakeDex()))

    assert list(alert.details) == ["Минт", "Также"]


async def test_mint_without_payment_check_shows_volume_under_floor(store):
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, progress=False), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters",
                  value=38, details={"Также": "contract_activity: unique_tx 38"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: PUDGYS}), dex=FakeDex()))

    assert list(alert.details) == ["Floor", "Объём", "Также"]


async def seed_activity(store: Store, contract: str) -> None:
    """Смешанный бакет (переводы и события ликвидности), чтобы обогащение не подавило его как рутину ERC-20."""
    topics = [TRANSFER, TRANSFER, topic0("Mint_v2"), topic0("Mint_v2"), topic0("Burn_v2")]
    await store.events.insert([Event("eth", 1, 1000, f"0x{i:064x}", 0, contract, t, None, None, None, "0x", None, 0)
                               for i, t in enumerate(topics)])


def activity_detector(store: Store) -> ContractActivityDetector:
    return ContractActivityDetector(DetectorConfig(), baselines(store), activity_mode="logs", bucket_seconds=300)


async def test_activity_on_nft_collection_links_opensea(store):
    """Живой алерт SMOLCAT Machines: коллекция есть в OpenSea (floor 0.67), а в сообщении не было ни ссылки, ни floor."""
    await seed_activity(store, NFT)
    alert = Alert(chain="eth", signal="contract_activity", contract=NFT, bucket_start=900, metric="unique_tx", value=43)

    await activity_detector(store).enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: ANTARES}), dex=FakeDex()))

    assert alert.links["OpenSea"] == "https://opensea.io/collection/antares-334080609"
    assert list(alert.details)[0] == "Floor"


async def test_activity_on_nft_collection_shows_volume_right_after_floor(store):
    await seed_activity(store, NFT)
    alert = Alert(chain="eth", signal="contract_activity", contract=NFT, bucket_start=900, metric="unique_tx", value=43)

    await activity_detector(store).enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: PUDGYS}), dex=FakeDex()))

    assert list(alert.details)[:2] == ["Floor", "Объём"]


async def test_activity_on_token_links_dexscreener_with_market_cap_and_volume(store):
    await seed_activity(store, TOKEN)
    alert = Alert(chain="eth", signal="contract_activity", contract=TOKEN, bucket_start=900, metric="unique_tx",
                  value=43)

    await activity_detector(store).enrich(alert, market_ctx(store, opensea=FakeOpenSea(),
                                                            dex=FakeDex({TOKEN: EMBERCAT})))

    assert alert.links == {"DexScreener": EMBERCAT.url}
    assert list(alert.details)[0] == "Рынок"
    assert alert.details["Рынок"] == "капитализация $472K · объём 24ч $23.3K"


async def test_suppressed_activity_costs_no_market_requests(store):
    """Бакет из одной рутины ERC-20 подавляется — и на внешние API за ним ходить незачем."""
    await store.events.insert([Event("eth", 1, 1000, f"0x{i:064x}", 0, TOKEN, TRANSFER, None, None, None, "0x", None, 0)
                               for i in range(5)])
    opensea, dex = FakeOpenSea(), FakeDex({TOKEN: EMBERCAT})
    alert = Alert(chain="eth", signal="contract_activity", contract=TOKEN, bucket_start=900, metric="unique_tx",
                  value=43)

    with pytest.raises(SuppressAlert):
        await activity_detector(store).enrich(alert, market_ctx(store, opensea=opensea, dex=dex))

    assert opensea.asked == [] and dex.asked == []


async def test_first_touch_of_a_token_links_dexscreener_after_the_wallet(store):
    await store.watchlist.add([WatchlistEntry(chain="eth", address=WHALE, label="кит 1")])
    det = WatchlistFirstTouchDetector(DetectorConfig(enabled=True), chain_runtime(), store)
    (alert,) = await det.on_events([Event("eth", 100, 1200, "0x" + "01" * 32, -1, TOKEN, "0xa9059cbb", None, None,
                                          None, "0x0", WHALE, 1)])

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea(), dex=FakeDex({TOKEN: EMBERCAT})))

    assert alert.links == {"DexScreener": EMBERCAT.url}
    assert list(alert.details)[0] == "Кошелёк" and "Рынок" in alert.details


async def test_smart_money_on_a_token_links_dexscreener(store):
    """Живой алерт S14 по EMBERCAT: токен с парой на DexScreener пришёл без единой ссылки."""
    det = WatchlistClusterDetector(DetectorConfig(enabled=True), chain_runtime(), store, bucket_seconds=300)
    alert = Alert(chain="eth", signal="watchlist_cluster", contract=TOKEN, bucket_start=NOW // 300 * 300,
                  bucket_seconds=3600, window_start=NOW - 3600, metric="watchlist_wallets", value=1,
                  details={"Кошельков": "1 кошелёк из watchlist за 5 мин", "Кошельки": "кит 1"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea(), dex=FakeDex({TOKEN: EMBERCAT})))

    assert alert.links == {"DexScreener": EMBERCAT.url}
    assert list(alert.details) == ["Кошельков", "Кошельки", "Рынок"]
    assert "Прогресс" not in alert.details


async def test_smart_money_on_nft_puts_opensea_and_x_into_links(store):
    det = WatchlistClusterDetector(DetectorConfig(enabled=True, progress=False), chain_runtime(), store,
                                   bucket_seconds=300)
    alert = Alert(chain="eth", signal="watchlist_cluster", contract=NFT, bucket_start=NOW // 300 * 300,
                  bucket_seconds=3600, window_start=NOW - 3600, metric="watchlist_wallets", value=2,
                  details={"Кошельков": "2 кошелька из watchlist за 12 мин (было 1)"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: ANTARES}), dex=FakeDex()))

    assert alert.links == {"OpenSea": "https://opensea.io/collection/antares-334080609",
                           "X": "https://x.com/antares_rh"}
    assert "Ссылки" not in alert.details
    assert alert.contract_label == "Antares" and alert.details["Floor"] == "0.09 ETH"


async def test_smart_money_on_nft_shows_collection_volume_after_floor(store):
    det = WatchlistClusterDetector(DetectorConfig(enabled=True, progress=False), chain_runtime(), store,
                                   bucket_seconds=300)
    alert = Alert(chain="eth", signal="watchlist_cluster", contract=NFT, bucket_start=NOW // 300 * 300,
                  bucket_seconds=3600, window_start=NOW - 3600, metric="watchlist_wallets", value=2,
                  details={"Кошельков": "2 кошелька из watchlist за 12 мин (было 1)"})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: PUDGYS}), dex=FakeDex()))

    assert list(alert.details)[-2:] == ["Floor", "Объём"]
    assert alert.details["Объём"] == "24ч 10.2 ETH · всего 143K ETH"


async def test_first_touch_of_nft_shows_collection_volume(store):
    await store.watchlist.add([WatchlistEntry(chain="eth", address=WHALE, label="кит 1")])
    det = WatchlistFirstTouchDetector(DetectorConfig(enabled=True), chain_runtime(), store)
    (alert,) = await det.on_events([Event("eth", 100, 1200, "0x" + "01" * 32, -1, NFT, "0xa9059cbb", None, None,
                                          None, "0x0", WHALE, 1)])

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea({NFT: PUDGYS}), dex=FakeDex()))

    assert alert.details["Объём"] == "24ч 10.2 ETH · всего 143K ETH"


async def test_identical_deposits_link_the_deposited_token(store):
    await store.events.insert([
        Event("eth", 100, NOW - 60, f"0x{i:064x}", 0, TOKEN, TRANSFER, "0x" + f"{i:064x}", "0x" + "81" * 32, None,
              "0x" + f"{10**18:064x}", None, 0)
        for i in range(40)
    ])
    await store.chain_state.set("eth", last_processed_block=100, last_processed_ts=NOW, head_block=100, head_ts=NOW)
    det = IdenticalDepositsDetector(DetectorConfig(enabled=True, min_deposits=20, min_senders=10), chain_runtime(),
                                    store)
    (alert,) = await det.on_tick(head_block=100)
    dex = FakeDex({TOKEN: EMBERCAT})

    await det.enrich(alert, market_ctx(store, opensea=FakeOpenSea(), dex=dex))

    assert alert.links == {"DexScreener": EMBERCAT.url}
    assert alert.details["Рынок токена"] == "капитализация $472K · объём 24ч $23.3K"
    assert TOKEN in dex.asked


# --- карточка Discord ------------------------------------------------

class MintingPool(ContractsPool):
    """Контракт коллекции с именем и счётом: заминчено 828 из 1000."""

    def __init__(self, name: str = "Own Name", symbol: str = "OWN"):
        super().__init__()
        self.name, self.symbol = name, symbol

    async def call(self, method, params):
        if method == "eth_call":
            answer = {"0x18160ddd": 828, "0xd5abeb01": 1000}.get(params[0]["data"][:10])
            if answer is not None:
                return "0x" + f"{answer:064x}"
        return await super().call(method, params)


async def mint_card_of(store, opensea: CollectionInfo | None, **params):
    det = TokenMintDetector(DetectorConfig(erc721_sample_txs=10, **params), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc721", contract=NFT, bucket_start=900, metric="unique_minters", value=50)
    await det.enrich(alert, market_ctx(store, pool=MintingPool(), opensea=FakeOpenSea({NFT: opensea} if opensea else {})))
    return alert


async def test_mint_alert_carries_a_short_card(store):
    alert = await mint_card_of(store, ANTARES)

    assert alert.card.title == "Antares — 828 из 1\u00a0000"
    assert alert.card.text()[-1] == "50 кошельков за 5 мин"
    assert alert.card.numbers == {"Floor": "0.09 ETH"}
    assert alert.card.buttons == alert.links
    assert (alert.card.kind, alert.card.stage) == ("новый минт NFT", 0)


@pytest.mark.parametrize(("info", "name"), [
    (replace(ANTARES, twitter_url=None), "Antares"),
    (None, "Own Name"),                                         # OpenSea не знает — имя говорит сам контракт
])
async def test_mint_card_searches_x_when_the_account_is_unknown(store, info, name):
    alert = await mint_card_of(store, info)

    assert alert.card.buttons["Искать в X"] == collection_search(name, NFT)


async def test_almost_minted_out_threshold_comes_from_config(store):
    assert (await mint_card_of(store, ANTARES, almost_out_pct=80)).card.stage == 1


@pytest.mark.parametrize("opensea", [None, CollectionInfo(slug="u", name="Unidentified contract - 7f3a", standard="erc721")])
async def test_card_takes_the_contract_name_when_opensea_has_no_real_one(store, opensea):
    alert = await mint_card_of(store, opensea)

    assert alert.card.title.startswith("Own Name — 828")         # без символа в скобках: он в карточке лишний


async def test_token_mint_has_no_card_of_its_own(store):
    """mint_erc20 выключен в config.yaml; включённый уходит общей карточкой."""
    det = TokenMintDetector(DetectorConfig(), baselines(store), bucket_seconds=300)
    alert = Alert(chain="eth", signal="mint_erc20", contract=TOKEN, bucket_start=900, metric="unique_minters", value=50)

    await det.enrich(alert, market_ctx(store, dex=FakeDex()))

    assert alert.card is None
