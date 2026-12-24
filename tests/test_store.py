"""Store: схема в общем диалекте, chain_state, events (PK-дедуп, TTL, откат по реоргу), alerts (cooldown после рестарта)."""

from __future__ import annotations

import pytest

from monitor.models import Alert, Event
from monitor.store import Store


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def event(block: int, tx: str, log_index: int = 0, ts: int = 1000, chain: str = "eth", address: str = "0x" + "aa" * 20) -> Event:
    return Event(chain=chain, block_number=block, block_ts=ts, tx_hash=tx, log_index=log_index, address=address,
                 topic0="0x" + "11" * 32, topic1=None, topic2=None, topic3=None, data="0x", tx_from=None, kind=0)


async def test_migrate_is_idempotent(store):
    await store.db.migrate()
    await store.db.migrate()

    tables = {r["name"] for r in await store.db.fetchall("SELECT name FROM sqlite_master WHERE type='table'")}
    assert {"chain_state", "events", "buckets", "baselines", "alerts", "contracts_meta", "pending_pools", "watchlist"} <= tables


async def test_chain_state_roundtrip(store):
    assert await store.chain_state.get("eth") is None

    await store.chain_state.set("eth", last_processed_block=100, last_processed_ts=5000, head_block=102, head_ts=5024,
                                last_block_hash="0xabc")
    await store.chain_state.set("eth", last_processed_block=101, last_processed_ts=5012, head_block=103, head_ts=5036,
                                last_block_hash="0xdef")

    state = await store.chain_state.get("eth")
    assert state.last_processed_block == 101
    assert state.last_processed_ts == 5012
    assert state.head_block == 103
    assert state.last_block_hash == "0xdef"
    assert state.ingest_started_ts > 0
    assert await store.chain_state.get("robinhood") is None


async def test_events_insert_dedups_by_primary_key(store):
    await store.events.insert([event(1, "0x01"), event(1, "0x01"), event(1, "0x01", log_index=1)])

    assert await store.events.count("eth") == 2


async def test_events_reinsert_updates_block_after_reorg(store):
    await store.events.insert([event(10, "0x01", ts=100)])
    await store.events.insert([event(11, "0x01", ts=112)])

    rows = await store.db.fetchall("SELECT block_number, block_ts FROM events")
    assert [(r["block_number"], r["block_ts"]) for r in rows] == [(11, 112)]


async def test_events_delete_from_block_removes_only_that_chain(store):
    await store.events.insert([event(10, "0x01"), event(11, "0x02"), event(12, "0x03"), event(12, "0x04", chain="robinhood")])

    removed = await store.events.delete_from_block("eth", 11)

    assert removed == 2
    assert await store.events.count("eth") == 1
    assert await store.events.count("robinhood") == 1


async def test_events_ttl_delete_removes_old_rows(store):
    await store.events.insert([event(1, "0x01", ts=100), event(2, "0x02", ts=200), event(3, "0x03", ts=300)])

    removed = await store.events.delete_older_than("eth", ts=200)

    assert removed == 1
    assert await store.events.count("eth") == 2


async def test_events_block_numbers_helper(store):
    await store.events.insert([event(5, "0x01"), event(7, "0x02"), event(7, "0x03", log_index=1)])

    assert await store.events.block_numbers("eth") == [5, 7]


async def test_transaction_rolls_back_on_error(store):
    with pytest.raises(RuntimeError):
        async with store.transaction():
            await store.events.insert([event(1, "0x01")])
            raise RuntimeError("boom")

    assert await store.events.count("eth") == 0


async def test_nested_transaction_commits_once(store):
    async with store.transaction():
        await store.events.insert([event(1, "0x01")])
        async with store.transaction():
            await store.chain_state.set("eth", last_processed_block=1, last_processed_ts=1, head_block=1, head_ts=1)

    assert await store.events.count("eth") == 1
    assert (await store.chain_state.get("eth")).last_processed_block == 1


async def test_alerts_record_and_last_sent_map(store):
    a = Alert(chain="eth", signal="contract_activity", contract="0x" + "aa" * 20, bucket_start=300, metric="m", value=5,
              mean=1, std=1, z=4, tx_hashes=["0x01"], flags={"verified": "yes"}, created_at=777)
    await store.alerts.record(a)
    await store.alerts.record(Alert(chain="eth", signal="mint_erc20", contract="0x" + "bb" * 20, bucket_start=600,
                                    metric="m", value=1, created_at=900))

    last_sent = await store.alerts.last_sent()

    assert last_sent[("eth", "0x" + "aa" * 20, "contract_activity")] == 777
    assert last_sent[("eth", "0x" + "bb" * 20, "mint_erc20")] == 900
    row = await store.db.fetchone("SELECT payload, z FROM alerts WHERE id = ?", (a.id,))
    assert row["z"] == 4
    assert "verified" in row["payload"]


async def test_alert_links_are_stored_with_the_alert(store):
    a = Alert(chain="robinhood", signal="mint_erc721", contract="0x" + "aa" * 20, bucket_start=0, metric="m", value=1,
              links={"OpenSea": "https://opensea.io/collection/antares-334080609"})
    await store.alerts.record(a)

    row = await store.db.fetchone("SELECT payload FROM alerts WHERE id = ?", (a.id,))

    assert "https://opensea.io/collection/antares-334080609" in row["payload"]


async def test_alerts_count_since_respects_the_window_and_the_key(store):
    """Счётчик повторов считает только этот ключ и только внутри окна: иначе пометка «повтор ×N» соврёт."""
    key = ("eth", "0x" + "aa" * 20, "contract_activity")
    for ts in (100, 500, 900):
        await store.alerts.record(Alert(chain=key[0], signal=key[2], contract=key[1], bucket_start=ts, metric="m",
                                        value=1, created_at=ts))
    await store.alerts.record(Alert(chain="eth", signal="mint_erc721", contract=key[1], bucket_start=900, metric="m",
                                    value=1, created_at=900))

    assert await store.alerts.count_since(key, 0) == 3
    assert await store.alerts.count_since(key, 500) == 2
    assert await store.alerts.count_since(key, 1000) == 0
    assert await store.alerts.count_since(("eth", key[1], "mint_erc721"), 0) == 1


async def test_alerts_delivery_status_is_stored(store):
    a = Alert(chain="eth", signal="s", contract="0x" + "aa" * 20, bucket_start=0, metric="m", value=1)
    await store.alerts.record(a)

    await store.alerts.set_delivery(a.id, {"telegram": {"status": "sent", "attempts": 1}})

    row = await store.db.fetchone("SELECT delivery FROM alerts WHERE id = ?", (a.id,))
    assert '"telegram"' in row["delivery"]


async def test_open_rejects_non_sqlite_url_for_now():
    with pytest.raises(ValueError, match="sqlite"):
        await Store.open("postgresql://user@host/db")


async def test_open_file_database_creates_file(tmp_path):
    path = tmp_path / "m.db"
    s = await Store.open(f"sqlite:///{path.as_posix()}")
    try:
        await s.chain_state.set("eth", last_processed_block=1, last_processed_ts=1, head_block=1, head_ts=1)
    finally:
        await s.close()

    assert path.exists()
