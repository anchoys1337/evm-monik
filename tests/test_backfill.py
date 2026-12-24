"""backfill-baseline через RPC: оценка стоимости в запросах, прогон диапазона в бакеты source=backfill."""

from __future__ import annotations

import pytest

from monitor.baseline.backfill import backfill, estimate_backfill
from monitor.store import Store
from tests.test_ingest import TRANSFER, FakeChain, make_chain

C1 = "0x" + "aa" * 20


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def test_estimate_logs_path_counts_getlogs_and_anchors():
    est = estimate_backfill(make_chain(ingest={"logs"}, chunk=200), from_block=1, to_block=10_000)

    assert est.blocks == 10_000
    assert est.chunks == 50
    assert est.getlogs_calls == 50
    assert est.getblock_calls == 50 + 1      # якорь на батч + заголовок конца диапазона
    assert est.total == 101


def test_estimate_block_path_adds_full_block_per_block():
    est = estimate_backfill(make_chain(ingest={"block", "logs"}, chunk=200), from_block=1, to_block=1_000)

    assert est.getblock_calls == 1_000 + 1
    assert est.getlogs_calls == 5
    assert est.total == 1_006


async def test_backfill_writes_closed_buckets_without_touching_chain_state(store):
    rpc = FakeChain(head=5000, head_ts=5000 * 12)
    for n in range(1000, 1060):                # 60 блоков × 12 с = 720 с → 2–3 бакета
        rpc.add_log(n, f"0x{n:064x}", address=C1)
    chain = make_chain(ingest={"logs"}, confirmations=0, chunk=25)

    report = await backfill(chain, rpc, store, topics=[TRANSFER], from_block=1000, to_block=1059, bucket_seconds=300,
                            activity_mode="logs", mint=True, transfer_topic0=TRANSFER)

    assert report.blocks == 60 and report.events == 60
    assert report.buckets >= 2
    buckets = await store.buckets.window("eth", "contract_activity", 0, 10**9)
    assert all(b.closed and b.source == "backfill" for b in buckets)
    assert sum(b.value for b in buckets) == 60
    assert await store.chain_state.get("eth") is None
    assert await store.buckets.first_start("eth", "contract_activity") is not None


async def test_backfill_reports_progress(store):
    rpc = FakeChain(head=5000, head_ts=60000)
    rpc.add_log(1000, "0x01")
    seen: list[tuple[int, int]] = []

    await backfill(make_chain(ingest={"logs"}, confirmations=0, chunk=10), rpc, store, topics=[TRANSFER], from_block=1000,
                   to_block=1029, bucket_seconds=300, activity_mode="logs", mint=False, transfer_topic0=TRANSFER,
                   on_progress=lambda done, total: seen.append((done, total)))

    assert seen[-1] == (30, 30) and len(seen) == 3
