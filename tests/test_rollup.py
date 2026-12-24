"""Rollup: раз в минуту events → 5-мин бакеты по (chain, contract, signal); метрики по unique; закрытие бакетов."""

from __future__ import annotations

import pytest

from monitor.aggregate.rollup import Rollup
from monitor.models import Event
from monitor.store import Store
from monitor.topics import topic0

BS = 300
TRANSFER = topic0("Transfer")
APPROVAL = topic0("Approval")
ZERO = "0x" + "00" * 32
C1 = "0x" + "11" * 20
C2 = "0x" + "22" * 20


def pad(addr_tail: str) -> str:
    return "0x" + addr_tail.rjust(64, "0")


def log(ts: int, tx: str, address: str = C1, t0: str = APPROVAL, t1: str | None = pad("a"), t2: str | None = pad("b"),
        t3: str | None = None, idx: int = 0) -> Event:
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=idx, address=address, topic0=t0,
                 topic1=t1, topic2=t2, topic3=t3, data="0x", tx_from=None, kind=0)


def tx(ts: int, h: str, sender: str, to: str = C1, sel: str = "0xa9059cbb") -> Event:
    """Транзакция block path: в topic0 лежит селектор, "0x" значит перевод монеты без calldata."""
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=h, log_index=-1, address=to, topic0=sel,
                 topic1=None, topic2=None, topic3=None, data="0x0", tx_from=sender, kind=1)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def set_state(store: Store, last_ts: int, block: int = 100) -> None:
    await store.chain_state.set("eth", last_processed_block=block, last_processed_ts=last_ts, head_block=block, head_ts=last_ts)


def rollup(store: Store, *, activity: str | None = "logs", mint: bool = True, approval: bool = False,
           mint_signals: tuple[str, ...] = ("mint_erc20", "mint_erc721")) -> Rollup:
    return Rollup(store, chain="eth", bucket_seconds=BS, activity_mode=activity, mint=mint, transfer_topic0=TRANSFER,
                  mint_signals=mint_signals,
                  approval=approval, approval_topic0=APPROVAL)


async def test_no_chain_state_means_nothing_to_roll(store):
    assert (await rollup(store).tick()).updated == []


async def test_activity_logs_counts_unique_tx_per_contract(store):
    await store.events.insert([
        log(300, "0x01"), log(301, "0x01", idx=1), log(302, "0x02"),          # C1: 3 лога, 2 tx
        log(303, "0x03", address=C2), log(304, "0x03", address=C2, idx=1),  # C2: 2 лога, 1 tx
    ])
    await set_state(store, last_ts=320)

    result = await rollup(store, mint=False).tick()

    by_contract = {b.contract: b for b in result.updated}
    assert by_contract[C1].value == 2 and by_contract[C1].events_count == 3
    assert by_contract[C2].value == 1
    assert all(b.signal == "contract_activity" and b.bucket_start == 300 and b.closed is False for b in result.updated)


async def test_activity_block_mode_counts_unique_senders_to_contract(store):
    await store.events.insert([
        tx(300, "0x01", "0x" + "aa" * 20), tx(301, "0x02", "0x" + "aa" * 20), tx(302, "0x03", "0x" + "bb" * 20),
        log(303, "0x04"),  # лог не участвует в block-метрике
    ])
    await set_state(store, last_ts=320)

    result = await rollup(store, activity="block", mint=False).tick()

    (b,) = result.updated
    assert b.contract == C1 and b.value == 2 and b.events_count == 3


async def test_activity_block_mode_skips_transactions_without_calldata(store):
    """Перевод монеты без calldata не вызывает у контракта ничего — это не работа с ним, а пополнение счёта.

    Реальный случай: депозитный контракт Coinbase, 247 транзакций за бакет, из них 203 — просто присланный ETH.
    Так выглядит любой кошелёк биржи, и считать это активностью контракта нельзя ни в алерте, ни в его норме.
    """
    await store.events.insert([
        tx(300, "0x01", "0x" + "aa" * 20, sel="0x"),
        tx(301, "0x02", "0x" + "bb" * 20, sel="0x"),
        tx(302, "0x03", "0x" + "cc" * 20),                      # единственный настоящий вызов
    ])
    await set_state(store, last_ts=320)

    result = await rollup(store, activity="block", mint=False).tick()

    (b,) = result.updated
    assert b.value == 1 and b.events_count == 1


async def test_mint_signals_split_erc20_and_erc721_by_topic_count(store):
    await store.events.insert([
        log(300, "0x01", t0=TRANSFER, t1=ZERO, t2=pad("1")),                       # mint erc20 → получатель 1
        log(301, "0x02", t0=TRANSFER, t1=ZERO, t2=pad("1")),                       # тот же получатель
        log(302, "0x03", t0=TRANSFER, t1=ZERO, t2=pad("2")),                       # получатель 2
        log(303, "0x04", t0=TRANSFER, t1=pad("9"), t2=pad("3")),                   # обычный transfer — не mint
        log(304, "0x05", address=C2, t0=TRANSFER, t1=ZERO, t2=pad("7"), t3=pad("1")),  # erc721 mint
        log(305, "0x06", address=C2, t0=TRANSFER, t1=ZERO, t2=pad("8"), t3=pad("2")),
    ])
    await set_state(store, last_ts=320)

    result = await rollup(store, activity=None).tick()

    by_key = {(b.contract, b.signal): b for b in result.updated}
    assert by_key[(C1, "mint_erc20")].value == 2 and by_key[(C1, "mint_erc20")].events_count == 3
    assert by_key[(C2, "mint_erc721")].value == 2
    assert (C1, "mint_erc721") not in by_key and (C2, "mint_erc20") not in by_key


async def test_narrowed_mint_signals_write_no_extra_buckets(store):
    """Выключенный вид минтов не должен стоить ни строк в базе, ни baseline-рядов."""
    await store.events.insert([
        log(300, "0x01", t0=TRANSFER, t1=ZERO, t2=pad("1")),
        log(301, "0x02", address=C2, t0=TRANSFER, t1=ZERO, t2=pad("7"), t3=pad("1")),
    ])
    await set_state(store, last_ts=320)

    result = await rollup(store, activity=None, mint_signals=("mint_erc721",)).tick()

    assert {b.signal for b in result.updated} == {"mint_erc721"}


async def test_open_bucket_grows_between_ticks_then_closes(store):
    r = rollup(store, mint=False)
    await store.events.insert([log(300, "0x01")])
    await set_state(store, last_ts=310)
    first = (await r.tick()).updated[0]

    await store.events.insert([log(400, "0x02")])
    await set_state(store, last_ts=410)
    second = (await r.tick()).updated[0]

    await store.events.insert([log(600, "0x03")])
    await set_state(store, last_ts=600)
    third = await r.tick()

    assert (first.value, first.closed) == (1, False)
    assert (second.value, second.closed) == (2, False)
    closed = {b.bucket_start: (b.value, b.closed) for b in third.updated}
    assert closed[300] == (2, True)
    assert closed[600] == (1, False)
    assert third.closed_starts == {300}
    assert (await store.buckets.get("eth", C1, "contract_activity", 300)).closed is True


async def test_catchup_over_several_buckets_closes_all_but_current(store):
    await store.events.insert([log(300, "0x01"), log(700, "0x02"), log(1300, "0x03"), log(1500, "0x04")])
    await set_state(store, last_ts=1510)

    result = await rollup(store, mint=False).tick()

    states = {b.bucket_start: b.closed for b in result.updated}
    assert states == {300: True, 600: True, 1200: True, 1500: False}
    assert result.closed_starts == {300, 600, 1200}


async def test_second_tick_recomputes_only_from_current_bucket(store):
    r = rollup(store, mint=False)
    await store.events.insert([log(300, "0x01"), log(600, "0x02")])
    await set_state(store, last_ts=610)
    await r.tick()

    await store.events.insert([log(620, "0x03")])
    await set_state(store, last_ts=630)
    result = await r.tick()

    assert [b.bucket_start for b in result.updated] == [600]
    assert result.updated[0].value == 2


async def test_source_is_live_and_events_count_preserved(store):
    await store.events.insert([log(300, "0x01")])
    await set_state(store, last_ts=310)

    (b,) = (await rollup(store, mint=False).tick()).updated

    assert b.source == "live"
    stored = await store.buckets.get("eth", C1, "contract_activity", 300)
    assert stored.events_count == 1 and stored.source == "live"


async def test_restart_resumes_from_earliest_open_bucket_without_touching_closed(store):
    first = rollup(store, mint=False)
    await store.events.insert([log(300, "0x01"), log(600, "0x02")])
    await set_state(store, last_ts=610)
    await first.tick()
    # Событие, которого «не было» при закрытии бакета 300: после рестарта закрытый бакет не пересчитывается.
    await store.events.insert([log(310, "0x09")])

    await store.events.insert([log(620, "0x03")])
    await set_state(store, last_ts=630)
    result = await rollup(store, mint=False).tick()

    assert [b.bucket_start for b in result.updated] == [600]
    assert (await store.buckets.get("eth", C1, "contract_activity", 300)).value == 1


# --- S5 approval_spike: бакеты по spender (topic2), метрика — уникальных owner (topic1) ---------------

SPENDER1 = "0x" + "51" * 20
SPENDER2 = "0x" + "52" * 20


def approval(ts: int, tx: str, owner: str, spender: str, token: str = C1, idx: int = 0) -> Event:
    return log(ts, tx, address=token, t0=APPROVAL, t1=pad(owner[2:]), t2=pad(spender[2:]), idx=idx)


async def test_approval_bucket_counts_unique_owners_per_spender(store):
    owners = ["0x" + f"{i:02x}" * 20 for i in range(1, 4)]
    events = [approval(1000, f"0x{i:064x}", owner, SPENDER1, idx=i) for i, owner in enumerate(owners)]
    events.append(approval(1000, f"0x{9:064x}", owners[0], SPENDER1, idx=9))       # тот же owner — не считается дважды
    events.append(approval(1000, f"0x{8:064x}", owners[0], SPENDER2, idx=8))       # другой spender — свой бакет
    events.append(approval(1000, f"0x{7:064x}", owners[0], SPENDER1, token=C2, idx=7))  # другой токен, тот же spender
    await store.events.insert(events)
    await set_state(store, last_ts=1500)

    buckets = {(b.contract, b.signal): b for b in (await rollup(store, approval=True).tick()).updated}

    # Группировка по spender, а не по токену: тот же owner из другого токена уникальность не увеличивает.
    assert buckets[(SPENDER1, "approval_spike")].value == 3
    assert buckets[(SPENDER1, "approval_spike")].events_count == 5
    assert buckets[(SPENDER2, "approval_spike")].value == 1


async def test_approval_buckets_are_off_when_detector_disabled(store):
    await store.events.insert([approval(1000, "0x" + "aa" * 32, "0x" + "01" * 20, SPENDER1)])
    await set_state(store, last_ts=1500)

    signals = {b.signal for b in (await rollup(store, approval=False).tick()).updated}

    assert "approval_spike" not in signals


async def test_approval_ignores_block_path_transactions(store):
    await store.events.insert([tx(1000, "0x" + "bb" * 32, sender="0x" + "01" * 20)])
    await set_state(store, last_ts=1500)

    buckets = (await rollup(store, activity="block", mint=False, approval=True).tick()).updated

    assert [b.signal for b in buckets] == ["contract_activity"]
