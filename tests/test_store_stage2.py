"""Хранилище этапа 2: watchlist (S6), история касаний watchlist_seen (S6), кэш кошельков wallets_meta (S7/S8)."""

from __future__ import annotations

import pytest

from monitor.store import Store
from monitor.store.watchlist import WatchlistEntry

W1 = "0x" + "a1" * 20
W2 = "0x" + "a2" * 20
C1 = "0x" + "c1" * 20
C2 = "0x" + "c2" * 20


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def test_stage2_tables_exist(store):
    tables = {r["name"] for r in await store.db.fetchall("SELECT name FROM sqlite_master WHERE type='table'")}

    assert {"watchlist", "watchlist_seen", "wallets_meta"} <= tables


async def test_watchlist_add_and_list(store):
    await store.watchlist.add([
        WatchlistEntry(chain="eth", address=W1, label="кит 1", source="dune"),
        WatchlistEntry(chain="eth", address=W2, label=None, source=None),
        WatchlistEntry(chain="robinhood", address=W1, label="другая сеть", source=None),
    ], now=100)

    entries = await store.watchlist.list("eth")
    assert [e.address for e in entries] == [W1, W2]
    assert entries[0].label == "кит 1" and entries[0].source == "dune"
    assert [e.address for e in await store.watchlist.list("robinhood")] == [W1]


async def test_watchlist_add_updates_existing_label(store):
    await store.watchlist.add([WatchlistEntry(chain="eth", address=W1, label="старая", source="a")], now=100)
    await store.watchlist.add([WatchlistEntry(chain="eth", address=W1, label="новая", source="b")], now=200)

    entries = await store.watchlist.list("eth")
    assert len(entries) == 1
    assert (entries[0].label, entries[0].source) == ("новая", "b")


async def test_watchlist_seen_is_per_wallet_and_contract(store):
    assert await store.watchlist.seen_contracts("eth", W1) == set()

    await store.watchlist.mark_seen("eth", W1, C1, block=100, ts=1000)

    assert await store.watchlist.seen_contracts("eth", W1) == {C1}
    assert await store.watchlist.seen_contracts("eth", W2) == set()
    assert await store.watchlist.seen_contracts("robinhood", W1) == set()


async def test_watchlist_mark_seen_keeps_first_touch(store):
    await store.watchlist.mark_seen("eth", W1, C1, block=100, ts=1000)
    await store.watchlist.mark_seen("eth", W1, C1, block=200, ts=2000)

    row = await store.db.fetchone("SELECT first_block, first_ts FROM watchlist_seen WHERE chain = ? AND address = ?",
                                  ("eth", W1))
    assert (row["first_block"], row["first_ts"]) == (100, 1000)


async def test_wallets_meta_partial_update(store):
    assert await store.wallets_meta.get("eth", W1) is None

    await store.wallets_meta.update("eth", W1, first_tx_ts=1000, now=10)
    await store.wallets_meta.update("eth", W1, funder=W2, funded_ts=900, now=20)

    meta = await store.wallets_meta.get("eth", W1)
    assert (meta.first_tx_ts, meta.funder, meta.funded_ts) == (1000, W2, 900)
    assert meta.last_out_ts is None and meta.updated_at == 20


async def test_wallets_meta_rejects_unknown_field(store):
    with pytest.raises(ValueError, match="balance"):
        await store.wallets_meta.update("eth", W1, balance=1)
