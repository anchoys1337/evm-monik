"""Сеть arc (Circle Arc, публичный mainnet с 16.09.2026): те же четыре сигнала, что на robinhood.

Факты проверены 2026-09-18 — документация Circle (docs.arc.io/arc/references/connect-to-arc и contract-addresses)
и живые запросы к rpc.mainnet.arc.io:
- chain_id 5042 (eth_chainId вернул 0x13b2), блок 0.507 с по 2000 блокам, baseFeePerGas в заголовке есть;
- газ-токен — USDC: нативная монета с 18 знаками, ERC-20 интерфейс `0x3600…0000` (name/symbol «USDC», decimals 6);
- нативные переводы логируются как Transfer контрактом `0xffff…fe` (у четырёх проверенных логов сумма совпала с
  tx.value), при этом name/symbol/decimals у него ревертят — отсюда запасной вариант из assets;
- OpenSea знает сеть под идентификатором `arc` (GET /chains: «Arc Chain»), DexScreener — под `arc`,
  Etherscan V2 — chainid 5042;
- логов ~50 на блок (5054 за 100 блоков), endpoint Circle отдал 400 блоков и отказал на 500.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from monitor.config_schema import RootConfig
from monitor.detectors.ignore import IgnoreList
from monitor.prices import PriceOracle
from monitor.rpc.stats import RpcStats
from monitor.runner import Runner
from monitor.settings import AppConfig, ChainRuntime, ChannelsConfig, DiscordConfig
from monitor.topics import ingest_topics, topic0
from tests.test_ingest import FakeChain

ROOT = Path(__file__).resolve().parent.parent
NATIVE_USDC = "0x" + "ff" * 19 + "fe"
USDC = "0x3600000000000000000000000000000000000000"
EURC = "0xbef5f6d51cb62b58e6a8f77868681825c6fe21c1"
V4_POSITIONS = "0x6049c9a0e26405c0985f9e3685c87d0ae917f82b"
V3_POSITIONS = "0x39654a85a4c05127f5fd6ed22caec077a0fb1377"
NOISE_SIGNALS = ("contract_activity", "mint_erc20", "mint_erc721", "approval_spike", "fresh_wallet_cluster",
                 "watchlist_cluster")


@pytest.fixture
def root() -> RootConfig:
    return RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))


def app_config(root: RootConfig, slug: str = "arc") -> AppConfig:
    chain = ChainRuntime(slug=slug, cfg=root.chains[slug], rpc_http=["https://rpc"], rpc_ws=[],
                         ingest=frozenset(root.chains[slug].default_ingest))
    return AppConfig(root=root, chains=[chain], channels=ChannelsConfig(telegram=None, discord=DiscordConfig("https://d")),
                     etherscan_api_key=None, opensea_api_key=None, log_level="INFO", db_url="sqlite:///:memory:",
                     warnings=[])


def test_arc_facts_match_circle_docs_and_the_chain(root):
    arc = root.chains["arc"]

    assert arc.chain_id == 5042                      # проверяется eth_chainId на старте
    assert arc.native_symbol == "USDC"               # газ-токен сети: цены в сообщениях — не в ETH
    assert arc.block_time_sec == 0.5
    assert arc.default_ingest == ["logs"]
    assert arc.opensea_chain == "arc" and arc.dexscreener_chain == "arc" and arc.etherscan_chain_id == 5042
    assert arc.explorer.tx == "https://explorer.arc.io/tx/{}"
    assert arc.explorer.address == "https://explorer.arc.io/address/{}"
    # Обёртки нативной монеты на Arc нет (Circle: «There is no wrapped USDC address on Arc»), фабрик v2/v3 не знаем.
    assert arc.weth is None and arc.eth_wrappers == [] and arc.factories == []
    assert arc.baseline.mode == "rolling"            # сеть новая: hour_of_week означал бы три недели слепоты


def test_other_chains_keep_eth_as_the_native_coin(root):
    assert root.chains["eth"].native_symbol == "ETH" and root.chains["robinhood"].native_symbol == "ETH"


def test_arc_runs_the_four_signals_the_user_asked_for(root):
    """gas_spike, identical_deposits, mint_erc721 и watchlist_cluster — и ничего лишнего: у сети нет пулов Aave,
    заполненных protocols и фабрик, поэтому ликвидации, флеш-займы и админские события не подключаются."""
    engine = Runner(app_config(root), store=None, pools={"arc": FakeChain(head=1, head_ts=1)}, pipeline=None,
                    stats=RpcStats()).build_engines(session=None)[0]

    assert [d.name for d in engine._detectors] == ["token_mint"]
    assert sorted(d.name for d in engine._event_detectors) == ["gas_spike", "identical_deposits", "watchlist_cluster"]
    assert next(d for d in engine._detectors if d.name == "token_mint").signals == ("mint_erc721",)


def test_arc_getlogs_filter_is_transfer_only(root):
    """Включённым на сети сигналам хватает Transfer: минты, депозиты и заходы кошельков — всё в нём."""
    assert ingest_topics(root, root.chains["arc"]) == [topic0("Transfer")]


async def test_both_forms_of_usdc_are_priced_one_to_one(root):
    """S13 считает сумму депозита в долларах: у нативного USDC 18 знаков, у ERC-20 интерфейса — 6."""
    prices = PriceOracle(root.chains["arc"].assets, pool=None)

    assert await prices.usd(NATIVE_USDC, 2 * 10 ** 18) == 2.0
    assert await prices.usd(USDC, 2_000_000) == 2.0


def test_network_infrastructure_is_ignored_like_on_robinhood(root):
    """Нативный USDC, его ERC-20 интерфейс и EURC — расчётные монеты сети: их оборот не событие. Менеджеры
    LP-позиций Uniswap v4/v3 проверены рецептом из robinhood: poolManager() и factory() отвечают."""
    ignore = IgnoreList(root.chains["arc"].ignore)

    for address in (NATIVE_USDC, USDC, EURC):
        assert all(ignore.blocks(address, signal) for signal in NOISE_SIGNALS), address
        # Депозиты в стейбле — главный смысл S13 на такой сети (на robinhood 60 из 173 алертов были по USDG).
        assert not ignore.blocks(address, "identical_deposits"), address
    for manager in (V4_POSITIONS, V3_POSITIONS):
        assert ignore.blocks(manager, "mint_erc721") and ignore.blocks(manager, "watchlist_cluster"), manager


def test_arc_keeps_raw_logs_shorter_than_the_default(root):
    """~50 логов на блок при блоке 0.5 с — это ~8.6M строк в сутки: 48 ч событий сеть не переживёт."""
    arc = root.chains["arc"]

    assert arc.events_ttl_hours is not None and arc.events_ttl_hours < root.storage.events_ttl_hours
    # Окна сигналов — час (S13, S14, gas_spike), поэтому запас должен быть кратно больше окна.
    assert arc.events_ttl_hours >= 4
