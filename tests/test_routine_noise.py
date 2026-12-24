"""Рутина ERC-20 — не активность контракта: бакет из одних transfer/approve алерта не даёт.

Это действия держателей токена (перевести, разрешить списание), а не работа с логикой самого контракта.
Отклонение от нормы здесь — рыночный объём: кто-то продаёт, кто-то заводит токен на биржу.
"""

from __future__ import annotations

import pytest

from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import DetectorConfig
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.models import Alert, Event
from monitor.store import Store
from monitor.topics import selector, topic0

from tests.test_enrich import C1, FakePool, baselines, ctx

TRANSFER_SEL = selector("transfer")
TRANSFER_FROM_SEL = selector("transferFrom")
APPROVE_SEL = selector("approve")
SWAP_SEL = "0x3593564c"          # произвольный «не рутина»: важна только его непринадлежность к рутине
TRANSFER_TOPIC = topic0("Transfer")
APPROVAL_TOPIC = topic0("Approval")
SWAP_TOPIC = topic0("Swap_v3")
SWAP_V2_TOPIC = topic0("Swap_v2")
SYNC_TOPIC = topic0("Sync")


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def seed(store: Store, topics: list[str], kind: int = 1, topic3: str | None = None) -> None:
    await store.events.insert([
        Event("eth", 1, 1000, f"0x{i:064x}", 0, C1, t, None, None, topic3, "0x", f"0x{i:040x}", kind)
        for i, t in enumerate(topics)
    ])


async def seed_mixed(store: Store, erc20: int, erc721: int) -> None:
    """ERC-20 Transfer — три топика, ERC-721 — четыре: tokenId лежит в topic3."""
    rows = [Event("eth", 1, 1000, f"0x{i:064x}", 0, C1, TRANSFER_TOPIC, None, None, None, "0x1", None, 0)
            for i in range(erc20)]
    rows += [Event("eth", 1, 1000, f"0x{100 + i:064x}", 0, C1, TRANSFER_TOPIC, None, None, f"0x{i:064x}", "0x", None, 0)
             for i in range(erc721)]
    await store.events.insert(rows)


def detector(store: Store, mode: str = "block", **params) -> ContractActivityDetector:
    return ContractActivityDetector(DetectorConfig(**params), baselines(store), activity_mode=mode, bucket_seconds=300)


def alert(metric: str = "unique_senders") -> Alert:
    return Alert(chain="eth", signal="contract_activity", contract=C1, bucket_start=900, metric=metric, value=30)


def test_selectors_are_computed_from_signatures():
    """Подписи, а не запомненные константы: опечатка в сигнатуре сразу видна."""
    assert TRANSFER_SEL == "0xa9059cbb"
    assert TRANSFER_FROM_SEL == "0x23b872dd"
    assert APPROVE_SEL == "0x095ea7b3"
    assert selector("setApprovalForAll") == "0xa22cb465"


async def test_pure_transfers_are_suppressed(store):
    await seed(store, [TRANSFER_SEL] * 30)

    with pytest.raises(SuppressAlert):
        await detector(store).enrich(alert(), ctx(store, FakePool()))


async def test_transfer_and_transfer_from_shares_are_summed(store):
    """Случай ANKR: 98% transfer и 2% transferFrom — вместе это те же сто процентов перекладывания."""
    await seed(store, [TRANSFER_SEL] * 49 + [TRANSFER_FROM_SEL])

    with pytest.raises(SuppressAlert):
        await detector(store).enrich(alert(), ctx(store, FakePool()))


async def test_pure_approvals_are_suppressed(store):
    """Случай Klik: 42 держателя выдали разрешение роутеру — это первая половина свапа, а не событие."""
    await seed(store, [APPROVE_SEL] * 42)

    with pytest.raises(SuppressAlert):
        await detector(store).enrich(alert(), ctx(store, FakePool()))


async def test_approvals_and_transfers_are_summed(store):
    """Разрешить и перевести — две половины одного и того же: считаются вместе."""
    await seed(store, [APPROVE_SEL] * 15 + [TRANSFER_SEL] * 15)

    with pytest.raises(SuppressAlert):
        await detector(store).enrich(alert(), ctx(store, FakePool()))


async def test_protocol_calls_are_not_suppressed(store):
    await seed(store, [SWAP_SEL] * 30)
    a = alert()

    await detector(store).enrich(a, ctx(store, FakePool()))

    assert a.details["Топ селекторов"].startswith(SWAP_SEL)


async def test_mixed_traffic_below_threshold_passes(store):
    """Токен, вокруг которого что-то происходит помимо рутины, остаётся интересным."""
    await seed(store, [TRANSFER_SEL] * 18 + [SWAP_SEL] * 12)

    await detector(store).enrich(alert(), ctx(store, FakePool()))


async def test_threshold_is_configurable(store):
    await seed(store, [TRANSFER_SEL] * 18 + [SWAP_SEL] * 12)

    with pytest.raises(SuppressAlert):
        await detector(store, max_routine_share=0.5).enrich(alert(), ctx(store, FakePool()))


async def test_share_above_one_means_the_rule_is_off(store):
    await seed(store, [TRANSFER_SEL] * 30)

    await detector(store, max_routine_share=1.01).enrich(alert(), ctx(store, FakePool()))


async def test_token_events_are_suppressed_on_logs_path(store):
    """Тот же мусор с другой стороны: контракт, чьи события — одни Transfer, это тоже просто движение токена."""
    await seed(store, [TRANSFER_TOPIC] * 30, kind=0)

    with pytest.raises(SuppressAlert):
        await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_approval_events_are_suppressed_on_logs_path(store):
    await seed(store, [APPROVAL_TOPIC] * 30, kind=0)

    with pytest.raises(SuppressAlert):
        await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_erc721_transfers_are_not_routine(store):
    """У NFT-коллекции переводы — это и есть активность: там торгуют, а не гоняют рыночный объём."""
    await seed(store, [TRANSFER_TOPIC] * 30, kind=0, topic3="0x" + "07" * 32)

    await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_erc721_approvals_are_not_routine_either(store):
    """У ERC-721 Approval тоже есть topic3 (tokenId): массовый листинг коллекции — это событие, а не оборот."""
    await seed(store, [APPROVAL_TOPIC] * 30, kind=0, topic3="0x" + "07" * 32)

    await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_erc20_approvals_stay_routine(store):
    await seed(store, [APPROVAL_TOPIC] * 30, kind=0)

    with pytest.raises(SuppressAlert):
        await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_erc20_transfers_stay_routine_when_erc721_are_mixed_in(store):
    await seed_mixed(store, erc20=29, erc721=1)

    with pytest.raises(SuppressAlert):
        await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_half_erc721_is_below_the_threshold(store):
    await seed_mixed(store, erc20=15, erc721=15)

    await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_erc721_only_selectors_are_not_routine_on_block_path(store):
    """safeTransferFrom и setApprovalForAll бывают только у NFT: по селектору это уже не оборот ERC-20."""
    await seed(store, [selector("safeTransferFrom")] * 15 + [selector("setApprovalForAll")] * 15)

    await detector(store).enrich(alert(), ctx(store, FakePool()))


async def test_pure_swaps_are_routine(store):
    """Пул, у которого весь бакет — свопы, делает ровно то, для чего создан: это оборот, а не событие."""
    await seed(store, [SWAP_TOPIC] * 30, kind=0)

    with pytest.raises(SuppressAlert):
        await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_univ2_pool_shape_is_routine(store):
    """У пула V2 каждый своп эмитит и Swap, и Sync: без Sync в рутине доля упиралась бы в 50%."""
    await seed(store, [SWAP_V2_TOPIC] * 15 + [SYNC_TOPIC] * 15, kind=0)

    with pytest.raises(SuppressAlert):
        await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))


async def test_liquidity_events_are_not_routine(store):
    """Добавление ликвидности — событие, а не оборот: такой бакет должен доходить."""
    await seed(store, [SWAP_TOPIC] * 15 + [topic0("Mint_v2")] * 15, kind=0)

    await detector(store, mode="logs").enrich(alert("unique_tx"), ctx(store, FakePool()))
