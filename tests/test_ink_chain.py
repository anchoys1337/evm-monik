"""Сеть Ink (Kraken, OP Stack): те же правила, что на eth.

Набор правил поэтому сравнивается с eth, а не перечисляется: новое правило, включённое на eth, обязано работать и здесь.

Факты проверены 2026-12-23 запросами к публичным узлам сети (rpc-gel, rpc-qnd, rpc-ten, ink.drpc.org):
- chain_id 57073 на всех четырёх, блок ровно 1 с на 100 000 блоков, ~45 транзакций и ~13 логов Transfer на блок;
- WETH, USDT0, USDC, USDG, USDe и USDC.e отвечают своими symbol() и decimals();
- пул Tydro называет себя «Aave V3 Ink Whitelabel Market», его провайдер адресов указывает на него же;
- фиды ETH/USD и BTC/USD — те, по которым считает оракул Tydro, latestRoundData() отвечает;
- OpenSea и DexScreener знают сеть под идентификатором `ink`, в списке сетей Etherscan V2 её нет.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from monitor.config_schema import RootConfig
from monitor.detectors.ignore import IgnoreList
from monitor.detectors.identical_deposits import NATIVE_DECIMALS
from monitor.prices import DECIMALS, LATEST_ROUND_DATA, PriceOracle
from monitor.rpc.stats import RpcStats
from monitor.runner import Runner
from monitor.settings import AppConfig, ChainRuntime, ChannelsConfig, DiscordConfig
from monitor.topics import ingest_topics
from tests.test_ingest import FakeChain

ROOT = Path(__file__).resolve().parent.parent
WETH = "0x4200000000000000000000000000000000000006"
KBTC = "0x73e0c0d45e048d25fc26fa3159b0aa04bfa4db98"
ETH_USD = "0xcc2cbec935a472b01c9d791c22056c2d6e7e86ef"
TYDRO = "0x2816cf15f6d2a220e789aa011d5ee4eb6c47feba"
STABLES = {                                                     # адрес → знаков
    "0x0200c29006150606b650577bbe7b6248f58470c1": 6,            # USDT0
    "0x2d270e6886d130d724215a266106e6832161eaed": 6,            # USDC
    "0xe343167631d89b6ffc58b88d6b7fb0228795491d": 6,            # USDG
    "0x5d3a1ff2b6bab83b63cd9ad0787074081a52ef34": 18,           # USDe
    "0xf1815bd50389c46847f0bda824ec8da914045d14": 6,            # USDC.e
}
LP_POSITIONS = (
    "0x1b35d13a2e2528f192637f14b05f0dc0e7deb566",               # Uniswap v4
    "0xc0836e5b058bbe22ae2266e1ac488a1a0fd8dce8",               # Uniswap V3
    "0x2fb62913fe4ee086e8f21949c5deeb088752dc78",               # Calamari, форк v4
    "0x4857db576ee0e45f10525ec59527bfd10beec60b",               # Slipstream
)
NOISE_SIGNALS = ("contract_activity", "mint_erc20", "mint_erc721", "approval_spike", "fresh_wallet_cluster",
                 "watchlist_cluster")


@pytest.fixture
def root() -> RootConfig:
    return RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))


def runtime(root: RootConfig, slug: str) -> ChainRuntime:
    return ChainRuntime(slug=slug, cfg=root.chains[slug], rpc_http=["https://rpc"], rpc_ws=[],
                        ingest=frozenset(root.chains[slug].default_ingest))


def engine_of(root: RootConfig, slug: str):
    cfg = AppConfig(root=root, chains=[runtime(root, slug)],
                    channels=ChannelsConfig(telegram=None, discord=DiscordConfig("https://d")), etherscan_api_key=None,
                    opensea_api_key=None, log_level="INFO", db_url="sqlite:///:memory:", warnings=[])
    return Runner(cfg, store=None, pools={slug: FakeChain(head=1, head_ts=1)}, pipeline=None,
                  stats=RpcStats()).build_engines(session=None)[0]


def rules(engine) -> list[tuple[str, tuple[str, ...]]]:
    return sorted((d.name, tuple(d.signals)) for d in [*engine._detectors, *engine._event_detectors])


def test_ink_facts_match_the_chain(root):
    ink = root.chains["ink"]

    assert ink.chain_id == 57073                     # сверяется с eth_chainId на старте
    assert ink.name == "Ink" and ink.native_symbol == "ETH"
    assert ink.block_time_sec == 1
    assert ink.weth == WETH                          # предустановленный контракт OP Stack
    assert ink.opensea_chain == "ink" and ink.dexscreener_chain == "ink" and ink.etherscan_chain_id is None
    assert ink.explorer.tx == "https://explorer.inkonchain.com/tx/{}"
    assert ink.explorer.address == "https://explorer.inkonchain.com/address/{}"


def test_ink_runs_every_rule_that_runs_on_ethereum(root):
    ink, eth = rules(engine_of(root, "ink")), rules(engine_of(root, "eth"))

    assert ink == eth
    assert {"token_mint", "identical_deposits", "watchlist_cluster", "gas_spike", "inscriptions",
            "liquidations"} <= {name for name, _ in ink}
    assert sorted(ingest_topics(root, root.chains["ink"])) == sorted(ingest_topics(root, root.chains["eth"]))


def test_transactions_are_read_with_the_blocks(root):
    """Инскрипции лежат в calldata, а платежи в нативном ETH — в самих транзакциях: по одним логам их не видно."""
    assert set(root.chains["ink"].default_ingest) == {"block", "logs"}


def test_one_failed_block_does_not_cost_minutes_of_history(root):
    """Блок здесь — отдельный запрос, а пачка пишется целиком или никак: при сбое она перечитывается с начала."""
    ink = root.chains["ink"]

    assert ink.poll_interval_sec <= ink.catchup_chunk_blocks * ink.block_time_sec <= 60
    # Меньше пятиминутного бакета простоя — догоняем, а не прыгаем к голове: иначе пропал бы целый бакет минта.
    assert ink.max_lag_blocks * ink.block_time_sec >= root.storage.bucket_seconds
    assert ink.getlogs_max_blocks <= 1000            # rpc-gel: «block range greater than 1000 max»


def test_deposits_count_ether_and_the_stables_of_the_chain(root):
    deposits = next(d for d in engine_of(root, "ink")._event_detectors if d.name == "identical_deposits")

    assert deposits.allowed_tokens == {WETH, *STABLES}
    assert deposits.native_allowed


async def test_amounts_are_priced_by_the_chain_itself(root):
    class Feeds:
        async def call(self, method, params):
            assert method == "eth_call" and params[0]["to"] == ETH_USD
            if params[0]["data"] == DECIMALS:
                return "0x" + f"{8:064x}"
            assert params[0]["data"] == LATEST_ROUND_DATA
            return "0x" + "".join(f"{word:064x}" for word in (1, 1519_27494843, 0, 1797995955, 1))

    prices = PriceOracle(root.chains["ink"].assets, pool=Feeds())

    for address, decimals in STABLES.items():
        assert await prices.usd(address, 5 * 10 ** decimals) == 5.0, address
    assert await prices.usd(WETH, 10 ** NATIVE_DECIMALS) == pytest.approx(1519.27494843)
    assert prices.asset(KBTC).decimals == 8 and prices.asset(KBTC).feed is not None


def test_network_infrastructure_is_ignored_like_on_other_chains(root):
    ignore = IgnoreList(root.chains["ink"].ignore)

    for address in (WETH, KBTC, *STABLES):
        assert all(ignore.blocks(address, signal) for signal in NOISE_SIGNALS), address
        assert not ignore.blocks(address, "identical_deposits"), address     # оплата в них — смысл S13
    for manager in LP_POSITIONS:                     # каждая LP-позиция — NFT: их минт это заливка ликвидности
        assert ignore.blocks(manager, "mint_erc721") and ignore.blocks(manager, "watchlist_cluster"), manager


def test_the_lending_pool_is_watched_like_aave_on_ethereum(root):
    ink = root.chains["ink"]

    assert ink.aave_pools == [TYDRO]
    assert [p.address for p in ink.protocols] == [TYDRO]


def test_ink_keeps_raw_events_shorter_than_the_default(root):
    """~58 событий в секунду — 5 млн строк в сутки. Окна сигналов — час, четырёх часов хватает с запасом."""
    ink = root.chains["ink"]

    assert ink.events_ttl_hours is not None and 4 <= ink.events_ttl_hours < root.storage.events_ttl_hours
    assert ink.baseline.mode == "rolling"
