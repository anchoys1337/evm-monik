"""Таблицы страницы: глушения, выключенные правила файла, интервалы повторов, журнал отброшенных."""

from __future__ import annotations

import json
from dataclasses import replace

import pytest

from monitor.models import Alert
from monitor.store import Store
from monitor.store.db import Database
from monitor.store.drops import DropRow
from monitor.store.mutes import Mute

C1 = "0x" + "11" * 20
C2 = "0x" + "22" * 20
NOW = 1_800_000_000
DAY = 86400


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def mute(mute_id: str = "m1", *, contract: str = C1, until: int | None = NOW + 3600, created: int = NOW,
         signals: tuple[str, ...] = ("contract_activity",), removed: int | None = None) -> Mute:
    return Mute(id=mute_id, chain="eth", contract=contract, signals=signals, until_ts=until, note="шум",
                alert_id=None, created_at=created, updated_at=created, removed_at=removed)


async def test_new_mute_replaces_the_active_one_on_the_same_contract(store):
    await store.mutes.replace(mute("m1"))

    replaced = await store.mutes.replace(mute("m2", created=NOW + 10))

    assert replaced == ["m1"]
    assert [m.id for m in await store.mutes.active(NOW + 20)] == ["m2"]
    assert (await store.mutes.get("m1")).removed_at == NOW + 10


async def test_mute_on_another_contract_is_not_replaced(store):
    await store.mutes.replace(mute("m1"))

    assert await store.mutes.replace(mute("m2", contract=C2)) == []
    assert {m.id for m in await store.mutes.active(NOW + 1)} == {"m1", "m2"}


async def test_expired_mute_is_inactive_and_goes_to_history(store):
    await store.mutes.replace(mute("m1", until=NOW + 60))

    assert await store.mutes.active(NOW + 60) == []
    assert [m.id for m in await store.mutes.ended_since(NOW, NOW + 61)] == ["m1"]
    assert (await store.mutes.get("m1")).ended_at(NOW + 61) == NOW + 60


async def test_forever_mute_stays_active(store):
    await store.mutes.replace(mute("m1", until=None))

    assert [m.id for m in await store.mutes.active(NOW + 10**8)] == ["m1"]
    assert (await store.mutes.get("m1")).ended_at(NOW + 10**8) is None


async def test_signals_keep_their_order(store):
    await store.mutes.replace(mute("m1", signals=("mint_erc721", "contract_activity")))

    assert (await store.mutes.get("m1")).signals == ("mint_erc721", "contract_activity")


async def test_save_changes_term_note_and_removal(store):
    await store.mutes.replace(mute("m1"))
    current = await store.mutes.get("m1")

    await store.mutes.save(replace(current, until_ts=None, note="навсегда", updated_at=NOW + 5))
    assert (await store.mutes.get("m1")).until_ts is None
    assert (await store.mutes.get("m1")).note == "навсегда"

    await store.mutes.save(replace(await store.mutes.get("m1"), removed_at=NOW + 9, updated_at=NOW + 9))
    assert await store.mutes.active(NOW + 10) == []
    assert [m.id for m in await store.mutes.ended_since(NOW, NOW + 10)] == ["m1"]


async def test_history_is_newest_first_and_bounded_by_since(store):
    await store.mutes.replace(mute("old", contract=C1, until=NOW - 8 * DAY, created=NOW - 9 * DAY))
    await store.mutes.replace(mute("recent", contract=C2, until=NOW - DAY, created=NOW - 2 * DAY))

    assert [m.id for m in await store.mutes.ended_since(NOW - 7 * DAY, NOW)] == ["recent"]


async def test_ended_mutes_older_than_cutoff_are_deleted_active_kept(store):
    await store.mutes.replace(mute("old", contract=C1, until=NOW - 8 * DAY, created=NOW - 9 * DAY))
    await store.mutes.replace(mute("live", contract=C2, until=None))

    assert await store.mutes.delete_ended_before(NOW - 7 * DAY) == 1
    assert await store.mutes.get("old") is None
    assert await store.mutes.get("live") is not None


async def test_rule_override_can_be_disabled_and_enabled(store):
    await store.mutes.disable_rule("eth", C1, "проверить", NOW)

    assert [(o.chain, o.contract, o.note, o.disabled_at) for o in await store.mutes.overrides()] == [
        ("eth", C1, "проверить", NOW)]
    assert await store.mutes.enable_rule("eth", C1) is True
    assert await store.mutes.overrides() == []
    assert await store.mutes.enable_rule("eth", C1) is False


async def test_signal_settings_set_overwrite_delete(store):
    await store.signal_settings.set("mint_erc721", 3600, NOW)
    await store.signal_settings.set("mint_erc721", 7200, NOW + 1)
    await store.signal_settings.set("contract_activity", 0, NOW)

    assert await store.signal_settings.all() == {"mint_erc721": 7200, "contract_activity": 0}
    assert await store.signal_settings.delete("mint_erc721") is True
    assert await store.signal_settings.delete("mint_erc721") is False
    assert await store.signal_settings.all() == {"contract_activity": 0}


async def test_drops_upsert_sums_counts_and_keeps_the_latest_detail(store):
    row = DropRow("eth", C1, "contract_activity", "cooldown", NOW // 3600 * 3600, 3, NOW, NOW + 100, "первая")
    await store.drops.upsert([row])

    await store.drops.upsert([replace(row, count=2, first_at=NOW + 200, last_at=NOW + 300, detail="вторая")])
    await store.drops.upsert([replace(row, count=1, first_at=NOW - 50, last_at=NOW + 150, detail="запоздалая")])

    got = await store.db.fetchone("SELECT count, first_at, last_at, detail FROM alert_drops")
    assert (got["count"], got["first_at"], got["last_at"], got["detail"]) == (6, NOW - 50, NOW + 300, "вторая")


async def test_drops_of_other_reason_or_hour_are_separate_rows(store):
    hour = NOW // 3600 * 3600
    row = DropRow("eth", C1, "contract_activity", "cooldown", hour, 1, NOW, NOW, None)

    await store.drops.upsert([row, replace(row, reason="mute"), replace(row, hour_start=hour + 3600)])

    assert (await store.db.fetchone("SELECT COUNT(*) AS n FROM alert_drops"))["n"] == 3


async def test_old_drops_are_deleted(store):
    hour = NOW // 3600 * 3600
    row = DropRow("eth", C1, "contract_activity", "cooldown", hour, 1, NOW, NOW, None)
    await store.drops.upsert([row, replace(row, hour_start=hour - 8 * DAY)])

    assert await store.drops.delete_older_than(NOW - 7 * DAY) == 1
    assert (await store.db.fetchone("SELECT hour_start FROM alert_drops"))["hour_start"] == hour


async def test_alert_payload_keeps_title_headline_and_repeat(store):
    alert = Alert(chain="eth", signal="mint_erc721", contract=C1, bucket_start=0, metric="m", value=1,
                  headline="платный минт", repeat=3)

    await store.alerts.record(alert)

    payload = json.loads((await store.db.fetchone("SELECT payload FROM alerts"))["payload"])
    assert payload["title"] == "[eth] mint_erc721 · платный минт · повтор ×3"
    assert payload["headline"] == "платный минт"
    assert payload["repeat"] == 3


async def test_feed_index_on_created_at_exists(store):
    row = await store.db.fetchone("SELECT sql FROM sqlite_master WHERE type = 'index' AND name = 'ix_alerts_created'")

    assert row is not None and "created_at" in row["sql"]


async def test_readonly_connection_sees_writes_and_refuses_to_write(tmp_path):
    url = f"sqlite:///{(tmp_path / 'monitor db.db').as_posix()}"
    store = await Store.open(url)
    reader = await Database.open_readonly(url)
    try:
        await store.alerts.record(Alert(chain="eth", signal="mint_erc721", contract=C1, bucket_start=0))

        assert (await reader.fetchone("SELECT COUNT(*) AS n FROM alerts"))["n"] == 1
        with pytest.raises(Exception, match="readonly"):
            await reader.execute("DELETE FROM alerts")
    finally:
        await reader.close()
        await store.close()


async def test_readonly_open_refuses_memory_database():
    with pytest.raises(ValueError):
        await Database.open_readonly("sqlite:///:memory:")


async def test_schema_migration_is_idempotent(tmp_path):
    url = f"sqlite:///{(tmp_path / 'm.db').as_posix()}"
    for attempt, contract in enumerate((C1, C2)):
        store = await Store.open(url)
        await store.mutes.replace(mute(f"m{attempt}", contract=contract))
        await store.close()

    store = await Store.open(url)
    try:
        assert len(await store.mutes.active(NOW + 1)) == 2
    finally:
        await store.close()
