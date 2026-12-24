"""S11 gas_spike: baseFee текущего блока против скользящей медианы за час. Данные пишет ingest, запросов не тратит."""

from __future__ import annotations

import pytest

from monitor.alerts.format import ExplorerLinks, format_discord, format_telegram
from monitor.config_schema import ChainConfig, DetectorConfig
from monitor.detectors.gas_spike import NETWORK, GasSpikeDetector
from monitor.settings import ChainRuntime
from monitor.store import Store

GWEI = 10**9
NOW = 1_800_000_000


def chain_runtime() -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Ethereum", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"})
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def detector(store: Store, **cfg) -> GasSpikeDetector:
    params = {"ratio": 2, "window_sec": 3600, "min_samples": 20, **cfg}
    return GasSpikeDetector(DetectorConfig(enabled=True, **params), chain_runtime(), store, clock=lambda: NOW)


async def fill(store: Store, fees_gwei: list[float], start_ts: int = NOW - 3000) -> None:
    for i, fee in enumerate(fees_gwei):
        await store.block_gas.add("eth", block_number=100 + i, block_ts=start_ts + i * 12,
                                  base_fee_wei=int(fee * GWEI))


async def test_spike_over_median_alerts(store):
    await fill(store, [10.0] * 30 + [25.0])

    alerts = await detector(store).on_tick(head_block=130)

    assert len(alerts) == 1
    assert alerts[0].signal == "gas_spike" and alerts[0].contract == NETWORK
    assert alerts[0].metric == "base_fee_gwei" and alerts[0].value == pytest.approx(25.0)
    assert alerts[0].mean == pytest.approx(10.0)
    assert "2.5" in alerts[0].details["Отношение к медиане"]


async def test_headline_carries_the_spike_size(store):
    """Размер спайка — первым в заголовке: без него доля газа виновника («3% газа») читалась как рост газа на 3%."""
    await fill(store, [10.0] * 30 + [24.8])

    (alert,) = await detector(store).on_tick(head_block=130)

    assert alert.headline == "газ x2.48"


async def test_normal_gas_is_silent(store):
    await fill(store, [10.0] * 30 + [15.0])

    assert await detector(store).on_tick(head_block=130) == []


async def test_short_history_is_silent(store):
    await fill(store, [10.0] * 5 + [100.0])

    assert await detector(store).on_tick(head_block=105) == []


async def test_empty_history_is_silent(store):
    assert await detector(store).on_tick(head_block=1) == []


async def test_only_the_window_counts(store):
    # Дешёвый газ был давно, за последний час медиана высокая — всплеска нет.
    await fill(store, [1.0] * 30, start_ts=NOW - 100_000)
    await fill(store, [50.0] * 30 + [60.0], start_ts=NOW - 3000)

    assert await detector(store).on_tick(head_block=200) == []


async def test_ratio_threshold_comes_from_config(store):
    await fill(store, [10.0] * 30 + [16.0])

    assert await detector(store, ratio=2).on_tick(head_block=130) == []
    assert len(await detector(store, ratio=1.5).on_tick(head_block=130)) == 1


async def test_alert_is_not_repeated_for_the_same_block(store):
    await fill(store, [10.0] * 30 + [25.0])
    det = detector(store)

    assert len(await det.on_tick(head_block=130)) == 1
    assert await det.on_tick(head_block=130) == []


# --- формат: у сигнала нет контракта ----------------------------------------------------------------

async def test_network_alert_is_rendered_without_a_broken_address_link(store):
    await fill(store, [10.0] * 30 + [25.0])
    alert = (await detector(store).on_tick(head_block=130))[0]
    links = ExplorerLinks(tx="https://e/tx/{}", address="https://e/address/{}")

    text = format_telegram(alert, links)
    message = format_discord(alert, links, color=0x7F8C8D)

    assert "https://e/address/" not in text
    assert "https://e/address/" not in str(message)
    assert "Сеть" in text
    assert message["embeds"][0]["title"] == "Газ ×2.5"
