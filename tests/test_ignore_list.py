"""Чёрный список контрактов: шум вроде USDT глушится, но только по названным сигналам."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from monitor.config_schema import ChainConfig, IgnoreRule
from monitor.detectors.ignore import IgnoreList
from monitor.models import Alert

USDT = "0xdac17f958d2ee523a2206206994597c13d831ec7"
OTHER = "0x" + "11" * 20


def rules(*items) -> IgnoreList:
    return IgnoreList([IgnoreRule.model_validate(i) for i in items])


class PassiveDetector:
    name = "test"

    async def enrich(self, alert, ctx) -> None:
        return None


def test_listed_signal_is_blocked():
    ignore = rules({"address": USDT, "signals": ["contract_activity", "mint_erc20"]})

    assert ignore.blocks(USDT, "contract_activity")
    assert ignore.blocks(USDT, "mint_erc20")


def test_signal_outside_the_list_still_passes():
    """Заглушив USDT целиком, мы пропустили бы и его остановку — а это как раз то, ради чего монитор и стоит."""
    ignore = rules({"address": USDT, "signals": ["contract_activity"]})

    assert not ignore.blocks(USDT, "admin_paused")


def test_bare_address_blocks_every_signal():
    ignore = rules(USDT)

    assert ignore.blocks(USDT, "contract_activity")
    assert ignore.blocks(USDT, "admin_paused")


def test_other_contracts_are_untouched():
    ignore = rules(USDT)

    assert not ignore.blocks(OTHER, "contract_activity")


def test_address_case_does_not_matter():
    ignore = rules("0xdAC17F958D2ee523a2206206994597C13D831ec7")

    assert ignore.blocks("0xDAC17F958D2EE523A2206206994597C13D831EC7", "contract_activity")


def test_empty_list_blocks_nothing():
    assert not IgnoreList([]).blocks(USDT, "contract_activity")


def test_config_accepts_both_bare_addresses_and_rules():
    chain = ChainConfig.model_validate({
        "chain_id": 1, "name": "eth", "block_time_sec": 12, "poll_interval_sec": 12,
        "default_ingest": ["logs"], "explorer": {"tx": "https://x/tx/", "address": "https://x/address/"},
        "ignore": [USDT, {"address": OTHER, "signals": ["contract_activity"], "note": "инфраструктура"}],
    })

    assert chain.ignore[0].address == USDT and chain.ignore[0].signals == []
    assert chain.ignore[1].signals == ["contract_activity"] and chain.ignore[1].note == "инфраструктура"


def test_unknown_signal_in_ignore_is_rejected():
    """Опечатка в имени сигнала означала бы молча не работающий фильтр."""
    with pytest.raises(ValidationError):
        IgnoreRule.model_validate({"address": USDT, "signals": ["contract_activty"]})


async def test_engine_does_not_submit_alerts_for_ignored_contract():
    from tests.test_engine import FakePipeline, engine, seed_history, spike
    from monitor.store import Store

    store = await Store.open("sqlite:///:memory:")
    try:
        await seed_history(store)
        await spike(store)
        pipeline = FakePipeline()
        eng = engine(store, pipeline, ignore=rules({"address": OTHER, "signals": ["contract_activity"]}))

        assert await eng.tick() == []
        assert pipeline.submitted == []
    finally:
        await store.close()


async def test_engine_still_submits_ignored_contract_on_other_signals():
    from tests.test_engine import FakePipeline, engine
    from monitor.store import Store

    store = await Store.open("sqlite:///:memory:")
    try:
        pipeline = FakePipeline()
        eng = engine(store, pipeline, ignore=rules({"address": OTHER, "signals": ["contract_activity"]}))
        alert = Alert(chain="eth", contract=OTHER, signal="admin_paused", bucket_start=0, metric="events", value=1)

        assert await eng._submit(alert, PassiveDetector()) is True
        assert pipeline.submitted == [alert]
    finally:
        await store.close()
