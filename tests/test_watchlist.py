"""S6 watchlist_first_touch: первое касание отслеживаемого кошелька с новым контрактом + импорт watchlist из CSV."""

from __future__ import annotations

import pytest

from monitor.config_schema import DetectorConfig
from monitor.detectors.enrich import EnrichContext
from monitor.detectors.watchlist_first_touch import WatchlistFirstTouchDetector
from monitor.models import Event
from monitor.store import Store, WatchlistEntry
from monitor.topics import topic0
from monitor.watchlist_import import ImportError_, import_watchlist
from tests.test_enrich import FakePool, chain_runtime

WHALE = "0x" + "a1" * 20
STRANGER = "0x" + "b2" * 20
C1 = "0x" + "c1" * 20
C2 = "0x" + "c2" * 20
TRANSFER = topic0("Transfer")


def pad(address: str) -> str:
    return "0x" + address[2:].rjust(64, "0")


def tx_event(sender: str, to: str, block: int = 100, tx: str = "0x" + "01" * 32) -> Event:
    return Event("eth", block, block * 12, tx, -1, to, "0xa9059cbb", None, None, None, "0x0", sender, 1)


def log_event(token: str, sender: str, to: str, block: int = 100, tx: str = "0x" + "02" * 32, idx: int = 0) -> Event:
    return Event("eth", block, block * 12, tx, idx, token, TRANSFER, pad(sender), pad(to), None, "0x", None, 0)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


@pytest.fixture
async def watched(store) -> Store:
    await store.watchlist.add([WatchlistEntry(chain="eth", address=WHALE, label="кит 1", source="dune")])
    return store


def detector(store: Store, **cfg) -> WatchlistFirstTouchDetector:
    return WatchlistFirstTouchDetector(DetectorConfig(enabled=True, **cfg), chain_runtime(), store)


async def test_first_touch_of_new_contract_alerts(watched):
    det = detector(watched)

    alerts = await det.on_events([tx_event(WHALE, C1)])

    assert len(alerts) == 1
    assert alerts[0].signal == "watchlist_first_touch" and alerts[0].contract == C1
    assert "кит 1" in alerts[0].details["Кошелёк"]
    assert alerts[0].tx_hashes == ["0x" + "01" * 32]


async def test_second_touch_of_same_contract_is_silent(watched):
    det = detector(watched)

    assert len(await det.on_events([tx_event(WHALE, C1)])) == 1
    assert await det.on_events([tx_event(WHALE, C1, block=101, tx="0x" + "03" * 32)]) == []


async def test_first_touch_is_remembered_across_restart(watched):
    assert len(await detector(watched).on_events([tx_event(WHALE, C1)])) == 1

    assert await detector(watched).on_events([tx_event(WHALE, C1, block=101, tx="0x" + "03" * 32)]) == []


async def test_another_contract_is_a_new_first_touch(watched):
    det = detector(watched)
    await det.on_events([tx_event(WHALE, C1)])

    alerts = await det.on_events([tx_event(WHALE, C2, block=101, tx="0x" + "03" * 32)])

    assert [a.contract for a in alerts] == [C2]


async def test_wallet_outside_watchlist_is_ignored(watched):
    assert await detector(watched).on_events([tx_event(STRANGER, C1)]) == []


async def test_logs_path_detects_wallet_in_topics(watched):
    # На logs path tx.from неизвестен, но кошелёк виден как отправитель/получатель в топиках лога.
    alerts = await detector(watched).on_events([log_event(C1, WHALE, STRANGER)])

    assert [a.contract for a in alerts] == [C1]


async def test_logs_path_detects_wallet_as_recipient(watched):
    alerts = await detector(watched).on_events([log_event(C1, STRANGER, WHALE)])

    assert [a.contract for a in alerts] == [C1]


async def test_contract_equal_to_wallet_is_not_a_touch(watched):
    assert await detector(watched).on_events([tx_event(WHALE, WHALE)]) == []


async def test_empty_watchlist_means_detector_is_silent(store):
    det = detector(store)

    assert await det.on_events([tx_event(WHALE, C1)]) == []
    assert await det.is_active() is False


async def test_enrich_adds_contract_meta(watched):
    det = detector(watched)
    alert = (await det.on_events([tx_event(WHALE, C1)]))[0]
    ctx = EnrichContext(chain=chain_runtime(etherscan_chain_id=None), store=watched, pool=FakePool(), etherscan=None,
                        tx_links=3, bucket_seconds=300, now=lambda: 1_800_000_000)

    await det.enrich(alert, ctx)

    assert alert.contract_label == "Pepe (PEPE)"


# --- импорт CSV ------------------------------------------------------------------------------------

async def test_import_watchlist_from_csv(store, tmp_path):
    path = tmp_path / "watchlist.csv"
    path.write_text(f"address,label,source\n{WHALE.upper()},кит 1,dune\n{STRANGER},,\n", encoding="utf-8")

    report = await import_watchlist(store, "eth", path)

    assert report.rows == 2
    entries = {e.address: e for e in await store.watchlist.list("eth")}
    assert set(entries) == {WHALE, STRANGER}          # адреса приводятся к нижнему регистру
    assert entries[WHALE].label == "кит 1"
    assert entries[STRANGER].label is None


async def test_import_watchlist_accepts_excel_csv_with_bom(store, tmp_path):
    """Excel на Windows сохраняет «CSV UTF-8» с BOM. Первая колонка тогда читалась как «\\ufeffaddress», и импорт
    отвечал «нет колонки address», хотя она на месте."""
    path = tmp_path / "watchlist.csv"
    path.write_text(f"address,label\n{WHALE},кит 1\n", encoding="utf-8-sig")

    report = await import_watchlist(store, "eth", path)

    assert report.rows == 1
    assert [e.address for e in await store.watchlist.list("eth")] == [WHALE]


async def test_import_watchlist_rejects_missing_address_column(store, tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("wallet,label\n0x1,x\n", encoding="utf-8")

    with pytest.raises(ImportError_, match="address"):
        await import_watchlist(store, "eth", path)


async def test_import_watchlist_rejects_bad_address(store, tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("address,label\n0xdeadbeef,x\n", encoding="utf-8")

    with pytest.raises(ImportError_, match="строка 2"):
        await import_watchlist(store, "eth", path)


async def test_alerts_per_wallet_are_capped_per_batch(watched):
    det = detector(watched, max_alerts_per_batch=3)
    events = [tx_event(WHALE, "0x" + f"{i:02x}" * 20, block=100 + i, tx=f"0x{i:064x}") for i in range(10)]

    alerts = await det.on_events(events)

    assert len(alerts) == 3


async def test_capped_touches_are_still_remembered(watched):
    det = detector(watched, max_alerts_per_batch=2)
    contracts = ["0x" + f"{i:02x}" * 20 for i in range(5)]
    events = [tx_event(WHALE, c, block=100 + i, tx=f"0x{i:064x}") for i, c in enumerate(contracts)]

    await det.on_events(events)
    repeat = await det.on_events([tx_event(WHALE, c, block=200 + i, tx=f"0x{i + 50:064x}")
                                 for i, c in enumerate(contracts)])

    # Все касания записаны в историю, поэтому повтор не даёт ни одного «первого» алерта.
    assert repeat == []
    assert await watched.watchlist.seen_contracts("eth", WHALE) == set(contracts)
