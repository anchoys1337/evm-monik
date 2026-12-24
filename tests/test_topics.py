"""topic0 считаются keccak'ом от сигнатур; фильтр ingest собирается из включённых детекторов per-chain."""

from __future__ import annotations

from pathlib import Path

import pytest

from monitor.config_schema import RootConfig
from monitor.topics import SIGNATURES, ingest_topics, topic0
import yaml

ROOT = Path(__file__).resolve().parent.parent
TRANSFER = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def test_transfer_topic0_matches_known_hash():
    assert topic0("Transfer") == TRANSFER


def test_all_signatures_hash_to_32_bytes_lowercase():
    for name in SIGNATURES:
        value = topic0(name)
        assert value.startswith("0x") and len(value) == 66 and value == value.lower()


def test_unknown_signature_name_fails():
    with pytest.raises(KeyError):
        topic0("NoSuchEvent")


@pytest.fixture
def root() -> RootConfig:
    return RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))


def test_eth_ingest_topics_include_activity_mint_and_pool_events(root):
    root.detectors["new_pool"].enabled = True      # в config.yaml выключен; здесь проверяется вклад включённого
    root.detectors["contract_activity"].enabled = True     # тоже выключен (решение 2026-09-15)
    topics = ingest_topics(root, root.chains["eth"])

    assert TRANSFER in topics
    assert topic0("Approval") in topics
    assert topic0("PairCreated") in topics and topic0("PoolCreated") in topics
    assert topic0("Mint_v2") in topics and topic0("Mint_v3") in topics
    assert len(topics) == len(set(topics))


def test_identical_deposits_keeps_transfer_in_the_filter(root):
    """S13 живёт на логах Transfer: без них он молча ничего не найдёт, даже если включён."""
    for name, cfg in root.detectors.items():
        cfg.enabled = name == "identical_deposits"

    assert TRANSFER in ingest_topics(root, root.chains["eth"])


def test_watchlist_cluster_keeps_transfer_in_the_filter(root):
    """S14 на logs-сети видит заход кошелька как Transfer: без него сигнал ослеп бы, оставшись включённым."""
    for name, cfg in root.detectors.items():
        cfg.enabled = name == "watchlist_cluster"

    assert TRANSFER in ingest_topics(root, root.chains["robinhood"])


def test_disabled_new_pool_narrows_the_getlogs_filter(root):
    """Выключенный детектор не должен стоить запросов: его топики уходят из фильтра eth_getLogs."""
    root.detectors["new_pool"].enabled = False

    topics = ingest_topics(root, root.chains["eth"])

    assert topic0("PairCreated") not in topics and topic0("PoolCreated") not in topics
    assert TRANSFER in topics


def test_robinhood_without_factories_skips_pool_topics(root):
    # Оба в config.yaml выключены: без new_pool проверка «нет фабрик — нет тем пулов» прошла бы впустую.
    root.detectors["new_pool"].enabled = True
    root.detectors["contract_activity"].enabled = True
    topics = ingest_topics(root, root.chains["robinhood"])

    assert TRANSFER in topics
    assert topic0("PairCreated") not in topics and topic0("PoolCreated") not in topics
    assert topic0("Mint_v3") not in topics
    assert topic0("Mint_v2") in topics  # остаётся: входит в activity_topics


def test_disabled_detectors_drop_their_topics(root):
    for detector in root.detectors.values():
        detector.enabled = False

    assert ingest_topics(root, root.chains["eth"]) == []


def test_liquidity_removal_adds_burn_sync_and_transfer(root):
    for name, detector in root.detectors.items():
        detector.enabled = name == "liquidity_removal"

    topics = ingest_topics(root, root.chains["eth"])

    assert set(topics) == {topic0("Burn_v2"), topic0("Sync"), topic0("Transfer")}


def test_liquidity_removal_needs_weth_to_add_topics(root):
    for name, detector in root.detectors.items():
        detector.enabled = name == "liquidity_removal"
    chain = root.chains["robinhood"]

    assert chain.weth is None and ingest_topics(root, chain) == []


def test_approval_spike_adds_approval_topic(root):
    for name, detector in root.detectors.items():
        detector.enabled = name == "approval_spike"

    assert ingest_topics(root, root.chains["eth"]) == [topic0("Approval")]
