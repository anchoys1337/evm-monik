"""Движок: rollup → baseline → детекторы → pipeline. Молчит без истории, пропускает устаревшие бакеты, материализует baseline."""

from __future__ import annotations

import asyncio

import pytest

from monitor.aggregate.rollup import Rollup
from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, DetectorConfig
from monitor.detectors.base import EventDetector
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.engine import DetectionEngine
from monitor.models import Alert, Bucket, Event
from monitor.store import Store
from monitor.topics import topic0

BS = 300
T = 288 * BS * 10  # «сейчас»: начало текущего бакета, далеко от нуля
C1 = "0x" + "11" * 20
# Топик должен быть вне рутины (см. topics.ROUTINE_TOPICS и test_routine_noise.py): бакет из одной рутины —
# переводов, разрешений, свопов, Sync — подавляется при обогащении. Mint_v2 это событие, а не оборот.
ACTIVITY = topic0("Mint_v2")


class FakePipeline:
    def __init__(self):
        self.submitted: list[Alert] = []
        self.enriched: list[str] = []

    async def submit(self, alert: Alert, enrich=None):
        if enrich is not None:
            await enrich(alert)
            self.enriched.append(alert.id)
        self.submitted.append(alert)
        return {}


class MarkingDetector(ContractActivityDetector):
    async def enrich(self, alert: Alert, ctx) -> None:
        alert.flags["enriched"] = "yes"


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def log(ts: int, tx: str) -> Event:
    return Event(chain="eth", block_number=ts // 12, block_ts=ts, tx_hash=tx, log_index=0, address=C1, topic0=ACTIVITY,
                 topic1=None, topic2=None, topic3=None, data="0x", tx_from=None, kind=0)


async def seed_history(store: Store, value: float = 10, n: int = 288) -> None:
    await store.buckets.upsert([
        Bucket(chain="eth", contract=C1, signal="contract_activity", bucket_start=T - i * BS, value=value,
               events_count=int(value), closed=True, source="import")
        for i in range(1, n + 1)
    ])


def engine(store: Store, pipeline: FakePipeline, *, stale_after: int | None = None, clock=lambda: T + 60,
           detector_cls=ContractActivityDetector, ignore=None, blocklist=None, drops=None) -> DetectionEngine:
    from monitor.detectors.enrich import EnrichContext
    from tests.test_enrich import FakePool, chain_runtime

    baselines = BaselineService(store, BaselineConfig(), bucket_seconds=BS, chain_modes={"eth": ChainBaselineConfig()})
    detector = detector_cls(DetectorConfig(z=3, z_noisy=5, min_unique=30), baselines, activity_mode="logs", bucket_seconds=BS)
    rollup = Rollup(store, chain="eth", bucket_seconds=BS, activity_mode="logs", mint=False, transfer_topic0=topic0("Transfer"))
    ctx = EnrichContext(chain=chain_runtime(etherscan_chain_id=None), store=store, pool=FakePool(), etherscan=None,
                        tx_links=3, bucket_seconds=BS, now=clock)
    return DetectionEngine(chain="eth", store=store, rollup=rollup, baselines=baselines, detectors=[detector],
                           pipeline=pipeline, enrich_ctx=ctx, stale_after_sec=stale_after, clock=clock,
                           ignore=ignore, blocklist=blocklist, drops=drops)


async def spike(store: Store, ts: int = T + 10, n: int = 100) -> None:
    await store.events.insert([log(ts, f"0x{i:064x}") for i in range(n)])
    await store.chain_state.set("eth", last_processed_block=1, last_processed_ts=ts + 40, head_block=1, head_ts=ts + 40)


async def test_spike_against_history_produces_alert(store):
    await seed_history(store)
    await spike(store)
    pipeline = FakePipeline()

    alerts = await engine(store, pipeline).tick()

    assert len(alerts) == 1 and alerts[0] is pipeline.submitted[0]
    a = alerts[0]
    assert a.contract == C1 and a.signal == "contract_activity"
    assert a.value == 100 and a.mean == pytest.approx(10) and a.z == pytest.approx(90)
    assert a.bucket_start == T


async def test_no_history_means_silence(store):
    await spike(store)
    pipeline = FakePipeline()

    assert await engine(store, pipeline).tick() == []


async def test_history_below_min_buckets_means_silence(store):
    await seed_history(store, n=5)
    await spike(store)

    assert await engine(store, FakePipeline()).tick() == []


async def test_stale_bucket_is_skipped_in_live_mode(store):
    await seed_history(store)
    await spike(store)

    assert await engine(store, FakePipeline(), stale_after=3600, clock=lambda: T + 2 * 3600).tick() == []
    assert len(await engine(store, FakePipeline(), stale_after=None, clock=lambda: T + 2 * 3600).tick()) == 1


async def test_detector_enrich_is_passed_to_pipeline(store):
    await seed_history(store)
    await spike(store)
    pipeline = FakePipeline()

    alerts = await engine(store, pipeline, detector_cls=MarkingDetector).tick()

    assert alerts[0].flags == {"enriched": "yes"}
    assert pipeline.enriched == [alerts[0].id]


async def test_baseline_is_materialized_when_bucket_closes(store):
    await seed_history(store)
    await spike(store)
    e = engine(store, FakePipeline())
    await e.tick()
    assert await store.baselines.get("eth", C1, "contract_activity", -1) is None  # бакет ещё открыт

    await store.events.insert([log(T + BS + 5, "0x" + "ff" * 32)])
    await store.chain_state.set("eth", last_processed_block=2, last_processed_ts=T + BS + 5, head_block=2, head_ts=T + BS + 5)
    await e.tick()

    row = await store.baselines.get("eth", C1, "contract_activity", -1)
    assert row is not None and row.mean == pytest.approx(10)


async def test_same_bucket_evaluated_each_tick_leaves_dedup_to_pipeline(store):
    await seed_history(store)
    await spike(store)
    pipeline = FakePipeline()
    e = engine(store, pipeline)

    await e.tick()
    await store.chain_state.set("eth", last_processed_block=1, last_processed_ts=T + 100, head_block=1, head_ts=T + 100)
    await e.tick()

    assert len(pipeline.submitted) == 2


async def test_engine_routes_events_to_event_detectors(store):
    from monitor.detectors.new_pool import NewPoolDetector
    from tests.test_new_pool import ETH, PAIR, TOKEN, WETH, chain_runtime, mint_v2, pair_created

    pipeline = FakePipeline()
    e = engine(store, pipeline)
    e.add_event_detector(NewPoolDetector(DetectorConfig(min_liquidity_eth=5, mint_wait_blocks=50), chain_runtime(), store))

    alerts = await e.on_events([pair_created(TOKEN, WETH, PAIR), mint_v2(PAIR, 1, 10 * ETH)])

    assert len(alerts) == 1 and pipeline.submitted[0].signal == "new_pool"
    assert pipeline.enriched == [alerts[0].id]


# --- событийные алерты в live: ingest не ждёт обогащения ---------------------------------------------------

class FixedAlerts(EventDetector):
    """На каждый батч — по алерту на каждый контракт из списка."""

    name = "fixed"
    signals = ("fixed",)

    def __init__(self, *contracts: str):
        super().__init__(DetectorConfig())
        self.contracts = contracts

    async def on_events(self, events: list[Event]) -> list[Alert]:
        return [Alert(chain="eth", signal="fixed", contract=c, bucket_start=T, metric="m", value=1)
                for c in self.contracts]


class GatedPipeline(FakePipeline):
    """submit ждёт, пока тест не откроет ворота: так выглядит обогащение, повисшее на OpenSea или RPC."""

    def __init__(self, fail_first: bool = False):
        super().__init__()
        self.gate = asyncio.Event()
        self.fail_first = fail_first
        self.calls = 0

    async def submit(self, alert: Alert, enrich=None):
        self.calls += 1
        await self.gate.wait()
        if self.fail_first and self.calls == 1:
            raise RuntimeError("alerts.record упал")
        return await super().submit(alert, enrich)


async def test_queue_events_does_not_wait_for_enrichment(store):
    """Обогащение ходит в OpenSea (до 15 с), DexScreener (до 10 с) и RPC. Ingest ждал его внутри батча, а у
    Robinhood max_lag_blocks 600 — это минута: три медленных алерта подряд, и realtime прыгает через блоки."""
    pipeline = GatedPipeline()
    e = engine(store, pipeline)
    e.add_event_detector(FixedAlerts(C1))

    await asyncio.wait_for(e.queue_events([log(T, "0x01")]), timeout=1)

    assert pipeline.calls == 0 and e.pending_event_alerts == 1
    worker = asyncio.create_task(e.run_event_alerts())
    pipeline.gate.set()
    await asyncio.wait_for(e.drain_event_alerts(), timeout=1)
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)
    assert [a.contract for a in pipeline.submitted] == [C1]
    assert pipeline.enriched == [pipeline.submitted[0].id]      # обогащение никуда не делось, только переехало
    assert e.pending_event_alerts == 0


async def test_event_alerts_are_submitted_in_detection_order(store):
    pipeline = GatedPipeline()
    pipeline.gate.set()
    e = engine(store, pipeline)
    e.add_event_detector(FixedAlerts(C1, "0x" + "22" * 20))
    worker = asyncio.create_task(e.run_event_alerts())

    await e.queue_events([log(T, "0x01")])
    await e.queue_events([log(T, "0x02")])
    await asyncio.wait_for(e.drain_event_alerts(), timeout=1)
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)

    assert [a.contract for a in pipeline.submitted] == [C1, "0x" + "22" * 20, C1, "0x" + "22" * 20]


async def test_failed_submission_does_not_stop_event_alerts(store):
    """Раньше исключение из submit улетало в ingest: батч прерывался, и детекторы после упавшего его не видели."""
    pipeline = GatedPipeline(fail_first=True)
    pipeline.gate.set()
    e = engine(store, pipeline)
    e.add_event_detector(FixedAlerts(C1, "0x" + "22" * 20))
    worker = asyncio.create_task(e.run_event_alerts())

    await e.queue_events([log(T, "0x01")])
    await asyncio.wait_for(e.drain_event_alerts(), timeout=1)

    assert not worker.done()
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)
    assert [a.contract for a in pipeline.submitted] == ["0x" + "22" * 20]


async def test_ignored_contract_is_not_queued(store):
    from monitor.config_schema import IgnoreRule
    from monitor.detectors.ignore import IgnoreList

    e = engine(store, GatedPipeline(), ignore=IgnoreList([IgnoreRule.model_validate({"address": C1})]))
    e.add_event_detector(FixedAlerts(C1))

    await e.queue_events([log(T, "0x01")])

    assert e.pending_event_alerts == 0
