"""Отброшенные алерты: свёртка по часу в памяти, сброс со сложением, отказ сброса не теряет накопленное."""

from __future__ import annotations

import sqlite3

import pytest

from monitor.drops import DROP_REASONS, DropLog
from monitor.models import Alert
from monitor.store import Store

C1 = "0x" + "11" * 20
C2 = "0x" + "22" * 20
HOUR = 1_800_000_000 // 3600 * 3600


class Clock:
    def __init__(self, now: float = HOUR + 100):
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def rows(store: Store) -> list[tuple]:
    return [tuple(r) for r in await store.db.fetchall(
        "SELECT contract, signal, reason, hour_start, count, first_at, last_at, detail FROM alert_drops "
        "ORDER BY hour_start, contract, reason")]


def test_reasons_are_the_five_from_the_spec():
    assert DROP_REASONS == ("ignore", "mute", "cooldown", "quarantine", "suppressed")


async def test_same_key_in_one_hour_folds_into_one_row_with_latest_detail(store):
    clock = Clock()
    log = DropLog(store.drops, clock=clock)

    log.add("eth", C1, "contract_activity", "cooldown", "прошлое 1 мин назад")
    clock.now += 60
    log.add("eth", C1, "contract_activity", "cooldown", "прошлое 2 мин назад")
    assert log.pending == 1

    assert await log.flush() == 1
    assert await rows(store) == [(C1, "contract_activity", "cooldown", HOUR, 2, HOUR + 100, HOUR + 160,
                                  "прошлое 2 мин назад")]
    assert log.pending == 0


async def test_next_hour_and_other_reason_are_separate_keys(store):
    clock = Clock()
    log = DropLog(store.drops, clock=clock)

    log.add("eth", C1, "contract_activity", "cooldown")
    log.add("eth", C1, "contract_activity", "mute", "навсегда")
    clock.now = HOUR + 3600 + 5
    log.add("eth", C1, "contract_activity", "cooldown")
    await log.flush()

    assert [(r[2], r[3], r[4]) for r in await rows(store)] == [
        ("cooldown", HOUR, 1), ("mute", HOUR, 1), ("cooldown", HOUR + 3600, 1)]


async def test_repeated_flushes_add_up_in_the_database(store):
    log = DropLog(store.drops, clock=Clock())

    log.add("eth", C1, "mint_erc721", "ignore", "WETH")
    await log.flush()
    log.add("eth", C1, "mint_erc721", "ignore", "WETH")
    log.add("eth", C1, "mint_erc721", "ignore", "WETH")
    await log.flush()

    assert (await rows(store))[0][4] == 3


async def test_failed_flush_keeps_the_batch_and_merges_new_drops(store):
    class BrokenOnce(type(store.drops)):
        calls = 0

        async def upsert(self, batch):
            BrokenOnce.calls += 1
            if BrokenOnce.calls == 1:
                raise sqlite3.OperationalError("database is locked")
            await super().upsert(batch)

    clock = Clock()
    log = DropLog(BrokenOnce(store.db), clock=clock)
    log.add("eth", C1, "contract_activity", "cooldown", "старое")

    with pytest.raises(sqlite3.OperationalError):
        await log.flush()
    assert log.pending == 1

    clock.now += 30
    log.add("eth", C1, "contract_activity", "cooldown", "новое")
    await log.flush()

    assert await rows(store) == [(C1, "contract_activity", "cooldown", HOUR, 2, HOUR + 100, HOUR + 130, "новое")]


async def test_memory_cap_counts_lost_drops_instead_of_growing(store):
    log = DropLog(store.drops, clock=Clock(), max_keys=2)

    log.add("eth", C1, "contract_activity", "cooldown")
    log.add("eth", C2, "contract_activity", "cooldown")
    log.add("eth", "0x" + "33" * 20, "contract_activity", "cooldown")
    log.add("eth", C1, "contract_activity", "cooldown")          # существующий ключ — не потеря

    assert log.pending == 2 and log.lost == 1
    await log.flush()
    log.add("eth", "0x" + "33" * 20, "contract_activity", "cooldown")
    assert log.pending == 1 and log.lost == 1


def test_recent_counts_the_last_hour_by_reason():
    clock = Clock(HOUR + 7200)
    log = DropLog(None, clock=clock)

    log.add("eth", C1, "contract_activity", "cooldown", now=HOUR + 7200 - 3700)   # старше часа
    log.add("eth", C1, "contract_activity", "cooldown", now=HOUR + 7200 - 1800)
    log.add("eth", C1, "contract_activity", "mute", now=HOUR + 7200 - 10)
    log.add("eth", C2, "contract_activity", "mute", now=HOUR + 7200)

    assert log.recent() == {"cooldown": 1, "mute": 2}


async def test_flush_without_repository_is_a_no_op():
    log = DropLog(None, clock=Clock())
    log.add("eth", C1, "contract_activity", "cooldown")

    assert await log.flush() == 0


async def test_add_alert_takes_the_key_from_the_alert(store):
    log = DropLog(store.drops, clock=Clock())

    log.add_alert(Alert(chain="robinhood", signal="mint_erc721", contract=C2, bucket_start=0), "suppressed",
                  "97% бакета — рутина")
    await log.flush()

    row = await store.db.fetchone("SELECT chain, contract, signal, reason, detail FROM alert_drops")
    assert tuple(row) == ("robinhood", C2, "mint_erc721", "suppressed", "97% бакета — рутина")


def test_long_detail_is_clipped():
    log = DropLog(None, clock=Clock())

    log.add("eth", C1, "contract_activity", "suppressed", "x" * 1000)

    assert len(next(iter(log._pending.values())).detail) == 300
