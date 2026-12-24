"""S12 admin_events: апгрейд прокси, смена владельца, пауза на контрактах из списка protocols. Без baseline."""

from __future__ import annotations

import pytest

from monitor.config_schema import ChainConfig, DetectorConfig, ProtocolConfig
from monitor.detectors.admin_events import AdminEventsDetector
from monitor.detectors.enrich import EnrichContext
from monitor.models import Event
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import topic0
from tests.test_enrich import FakePool

POOL = "0x" + "aa" * 20
OTHER = "0x" + "bb" * 20
OWNER_OLD = "0x" + "11" * 20
OWNER_NEW = "0x" + "22" * 20
IMPL = "0x" + "33" * 20


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def chain_runtime(protocols: list[ProtocolConfig] | None = None) -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Ethereum", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"},
                      protocols=protocols if protocols is not None else [ProtocolConfig(name="Aave v3 Pool", address=POOL)])
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


def detector(protocols: list[ProtocolConfig] | None = None, **cfg) -> AdminEventsDetector:
    return AdminEventsDetector(DetectorConfig(enabled=True, **cfg), chain_runtime(protocols))


def event(address: str, name: str, t1: str | None = None, t2: str | None = None, data: str = "0x",
          block: int = 100, tx: str = "0x" + "01" * 32, idx: int = 0) -> Event:
    return Event("eth", block, block * 12, tx, idx, address, topic0(name), t1, t2, None, data, None, 0)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def test_upgrade_of_watched_protocol_alerts():
    alerts = await detector().on_events([event(POOL, "Upgraded", t1=pad(IMPL))])

    assert len(alerts) == 1
    assert alerts[0].signal == "admin_upgraded" and alerts[0].contract == POOL
    assert alerts[0].details["Протокол"] == "Aave v3 Pool"
    assert IMPL[:10] in alerts[0].details["Новая имплементация"]
    assert alerts[0].tx_hashes == ["0x" + "01" * 32]


async def test_ownership_transfer_alerts_with_both_owners():
    alerts = await detector().on_events([event(POOL, "OwnershipTransferred", t1=pad(OWNER_OLD), t2=pad(OWNER_NEW))])

    assert alerts[0].signal == "admin_ownership"
    owners = alerts[0].details["Владелец"]
    assert owners.startswith(OWNER_OLD[:6]) and OWNER_NEW[:6] in owners and "→" in owners


async def test_pause_and_unpause_alert():
    paused = await detector().on_events([event(POOL, "Paused", data="0x" + pad(OWNER_OLD)[2:])])
    unpaused = await detector().on_events([event(POOL, "Unpaused", data="0x" + pad(OWNER_OLD)[2:], idx=1)])

    assert paused[0].signal == "admin_paused" and "Paused" in paused[0].details["Событие"]
    assert unpaused[0].signal == "admin_paused" and "Unpaused" in unpaused[0].details["Событие"]


async def test_signals_differ_so_two_events_do_not_shadow_each_other():
    alerts = await detector().on_events([
        event(POOL, "Upgraded", t1=pad(IMPL)),
        event(POOL, "Paused", data="0x" + pad(OWNER_OLD)[2:], idx=1),
    ])

    # Ключ дедупа — (сеть, контракт, сигнал): у апгрейда и паузы он разный, иначе второй бы пропал в cooldown.
    assert {a.key for a in alerts} == {("eth", POOL, "admin_upgraded"), ("eth", POOL, "admin_paused")}


async def test_same_event_on_unwatched_contract_is_ignored():
    assert await detector().on_events([event(OTHER, "Upgraded", t1=pad(IMPL))]) == []


async def test_non_admin_events_are_ignored():
    assert await detector().on_events([event(POOL, "Transfer", t1=pad(OWNER_OLD), t2=pad(OWNER_NEW))]) == []


async def test_detector_without_protocols_is_inactive():
    det = detector(protocols=[])

    assert det.active is False
    assert await det.on_events([event(POOL, "Upgraded", t1=pad(IMPL))]) == []


async def test_alert_fires_without_baseline_every_time():
    det = detector()

    first = await det.on_events([event(POOL, "Upgraded", t1=pad(IMPL))])
    second = await det.on_events([event(POOL, "Upgraded", t1=pad(IMPL), block=200, tx="0x" + "02" * 32)])

    # Дедупом занимается pipeline; детектор сообщает о каждом админском событии.
    assert len(first) == 1 and len(second) == 1


async def test_enrich_adds_contract_meta(store):
    det = detector()
    alert = (await det.on_events([event(POOL, "Upgraded", t1=pad(IMPL))]))[0]
    ctx = EnrichContext(chain=chain_runtime(), store=store, pool=FakePool(), etherscan=None, tx_links=3,
                        bucket_seconds=300, now=lambda: 1_800_000_000)

    await det.enrich(alert, ctx)

    assert "verified" not in alert.flags


async def test_card_says_what_happened_in_words():
    upgraded, moved, paused = await detector().on_events([
        event(POOL, "Upgraded", t1=pad(IMPL), idx=0),
        event(POOL, "OwnershipTransferred", t1=pad(OWNER_OLD), t2=pad(OWNER_NEW), idx=1),
        event(POOL, "Paused", data="0x" + pad(OWNER_OLD)[2:], idx=2),
    ])

    assert (upgraded.card.title, upgraded.card.text()) == ("Aave v3 Pool — обновлён код контракта",
                                                           ["Новая имплементация 0x3333…3333"])
    assert (moved.card.title, moved.card.text()) == ("Aave v3 Pool — сменился владелец", ["0x1111…1111 → 0x2222…2222"])
    assert (paused.card.title, paused.card.text()) == ("Aave v3 Pool — поставлен на паузу", [])
    assert upgraded.card.tx == "0x" + "01" * 32
