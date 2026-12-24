"""Глушение в движке: событийный путь, бакетный до склейки, повторная проверка в _submit, журнал отброшенных."""

from __future__ import annotations

import asyncio

import pytest

from monitor.config_schema import IgnoreRule
from monitor.detectors.gas_spike import GasSpikeDetector
from monitor.drops import DropLog
from monitor.mutes import Blocklist
from monitor.store import Store
from monitor.store.mutes import Mute
from tests.test_engine import C1, T, FakePipeline, FixedAlerts, GatedPipeline, engine, log
from tests.test_merge_alerts import build_engine, seed_minting_collection
from tests.test_runner import cfg  # noqa: F401 — фикстура конфига из config.yaml


class Clock:
    def __init__(self, now: float = T + 60):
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


def mute(signals=("fixed",), until: int | None = None, contract: str = C1) -> Mute:
    return Mute(id="a" * 32, chain="eth", contract=contract, signals=tuple(signals), until_ts=until, note="шум",
                alert_id=None, created_at=int(T), updated_at=int(T))


def with_blocklist(e, blocklist: Blocklist, drops: DropLog):
    e._blocklist = blocklist
    e._drops = drops
    return e


def drops_of(journal: DropLog) -> list[tuple[str, str, str, int, str | None]]:
    return sorted((key[2], key[3], key[1], p.count, p.detail) for key, p in journal._pending.items())


async def test_muted_event_alert_is_not_queued_and_is_journaled(store):
    clock = Clock()
    blocklist = Blocklist("eth", clock=clock)
    blocklist.put(mute())
    journal = DropLog(None, clock=clock)
    e = engine(store, GatedPipeline(), blocklist=blocklist, drops=journal)
    e.add_event_detector(FixedAlerts(C1))

    await e.queue_events([log(T, "0x01")])

    assert e.pending_event_alerts == 0
    assert drops_of(journal) == [("fixed", "mute", C1, 1, "навсегда · шум")]


async def test_mute_added_while_alert_waits_for_enrichment_still_works(store):
    clock = Clock()
    blocklist = Blocklist("eth", clock=clock)
    journal = DropLog(None, clock=clock)
    pipeline = GatedPipeline()
    pipeline.gate.set()
    e = engine(store, pipeline, blocklist=blocklist, drops=journal)
    e.add_event_detector(FixedAlerts(C1))
    await e.queue_events([log(T, "0x01")])
    assert e.pending_event_alerts == 1

    blocklist.put(mute())
    worker = asyncio.create_task(e.run_event_alerts())
    await asyncio.wait_for(e.drain_event_alerts(), timeout=1)
    worker.cancel()
    await asyncio.gather(worker, return_exceptions=True)

    assert pipeline.submitted == []
    assert [d[1] for d in drops_of(journal)] == ["mute"]


async def test_unmuted_contract_alerts_again_at_once(store):
    clock = Clock()
    blocklist = Blocklist("eth", clock=clock)
    blocklist.put(mute())
    pipeline = FakePipeline()
    e = engine(store, pipeline, blocklist=blocklist)
    e.add_event_detector(FixedAlerts(C1))

    assert await e.on_events([log(T, "0x01")]) == []
    blocklist.remove(C1)
    assert [a.contract for a in await e.on_events([log(T, "0x02")])] == [C1]


async def test_expired_mute_lets_the_alert_through(store):
    clock = Clock()
    blocklist = Blocklist("eth", clock=clock)
    blocklist.put(mute(until=int(T) + 120))
    e = engine(store, FakePipeline(), blocklist=blocklist)
    e.add_event_detector(FixedAlerts(C1))

    assert await e.on_events([log(T, "0x01")]) == []
    clock.now = T + 121
    assert len(await e.on_events([log(T, "0x02")])) == 1


async def test_muted_primary_bucket_signal_does_not_swallow_the_allowed_one(store):
    """Правило 2026-09-12 для ignore держится и для глушения: запрет проверяется до склейки."""
    await seed_minting_collection(store)
    blocklist = Blocklist("eth", clock=Clock())
    blocklist.put(mute(signals=("mint_erc721",)))
    journal = DropLog(None, clock=Clock())
    pipeline = FakePipeline()

    alerts = await with_blocklist(build_engine(store, pipeline), blocklist, journal).tick()

    assert [a.signal for a in alerts] == ["contract_activity"]
    assert "Также" not in alerts[0].details
    assert [(d[0], d[1]) for d in drops_of(journal)] == [("mint_erc721", "mute")]


async def test_config_rule_is_journaled_with_its_label(store):
    await seed_minting_collection(store)
    rules = [IgnoreRule.model_validate({"address": C1, "signals": ["contract_activity", "mint_erc721"],
                                        "label": "WETH"})]
    journal = DropLog(None, clock=Clock())

    alerts = await with_blocklist(build_engine(store, FakePipeline()), Blocklist("eth", rules), journal).tick()

    assert alerts == []
    assert [(d[0], d[1], d[4]) for d in drops_of(journal)] == [("contract_activity", "ignore", "WETH"),
                                                                ("mint_erc721", "ignore", "WETH")]


async def test_disabled_config_rule_lets_alerts_through(store):
    await seed_minting_collection(store)
    rules = [IgnoreRule.model_validate({"address": C1, "signals": ["contract_activity", "mint_erc721"]})]
    blocklist = Blocklist("eth", rules)
    blocklist.disable(C1)

    alerts = await with_blocklist(build_engine(store, FakePipeline()), blocklist, DropLog(None)).tick()

    assert [a.signal for a in alerts] == ["mint_erc721"]


def gas_detector(store: Store, blocklist: Blocklist | None) -> GasSpikeDetector:
    from monitor.config_schema import DetectorConfig
    from tests.test_gas_spike import chain_runtime

    chain = chain_runtime()
    rules = [IgnoreRule.model_validate({"address": C1, "signals": ["contract_activity", "mint_erc20"],
                                        "label": "Router"})]
    chain = type(chain)(slug=chain.slug, cfg=chain.cfg.model_copy(update={"ignore": rules}), rpc_http=chain.rpc_http,
                        rpc_ws=chain.rpc_ws, ingest=chain.ingest)
    return GasSpikeDetector(DetectorConfig(enabled=True), chain, store, blocklist=blocklist)


async def test_gas_spike_folds_only_rules_that_are_still_on(store):
    blocklist = Blocklist("eth", gas_detector(store, None).chain.cfg.ignore)
    detector = gas_detector(store, blocklist)
    assert detector._folded(C1) is True

    blocklist.disable(C1)

    assert detector._folded(C1) is False
    assert detector._is_wrapper(C1) is True        # оборачивание не превращается в «минт» от выключения правила


async def test_gas_spike_ignores_mutes_in_its_fold(store):
    blocklist = Blocklist("eth", clock=Clock())
    blocklist.put(mute(signals=("contract_activity",), contract="0x" + "33" * 20))

    assert gas_detector(store, blocklist)._folded("0x" + "33" * 20) is False


def test_runner_shares_one_blocklist_per_chain_between_engine_and_gas_spike(cfg):
    from monitor.rpc.stats import RpcStats
    from monitor.runner import Runner
    from tests.test_ingest import FakeChain

    blocklist = Blocklist("eth", cfg.chains[0].cfg.ignore)
    journal = DropLog(None)
    runner = Runner(cfg, None, {"eth": FakeChain(head=1, head_ts=1)}, pipeline=None, stats=RpcStats(),
                    blocklists={"eth": blocklist}, drop_log=journal)
    (built,) = runner.build_engines(session=None)

    assert built._blocklist is blocklist and built._drops is journal
    gas = [d for d in built._event_detectors if d.name == "gas_spike"]
    assert gas and gas[0]._blocklist is blocklist
