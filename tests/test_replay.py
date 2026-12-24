"""replay: прогон диапазона блоков через те же ingest → rollup → детекторы; алерты печатаются, состояние — в отдельной БД."""

from __future__ import annotations

import pytest

from monitor.alerts.pipeline import AlertPipeline, SinkWorker
from monitor.config_schema import RootConfig
from monitor.replay import PrintSink, replay_range
from monitor.rpc.stats import RpcStats
from monitor.settings import AppConfig, ChannelsConfig, DiscordConfig
from monitor.store import Store
from tests.test_ingest import FakeChain
from tests.test_new_pool import ETH, FACTORY_V2, PAIR, TOKEN, WETH, chain_runtime, mint_v2, pair_created
import yaml
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BS = 300


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


def cfg_for(chain, enable: tuple[str, ...] = ()) -> AppConfig:
    """Прод-конфиг плюс явно включённые детекторы: тест не должен зависеть от того, что выключено."""
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))
    for name in enable:
        root.detectors[name].enabled = True
    return AppConfig(root=root, chains=[chain], channels=ChannelsConfig(telegram=None, discord=DiscordConfig("https://d")),
                     etherscan_api_key=None, opensea_api_key=None, log_level="INFO",
                     db_url="sqlite:///:memory:", warnings=[])


def raw_log(ev) -> dict:
    topics = [t for t in (ev.topic0, ev.topic1, ev.topic2, ev.topic3) if t]
    return {"address": ev.address, "topics": topics, "data": ev.data, "blockNumber": hex(ev.block_number),
            "transactionHash": ev.tx_hash, "logIndex": hex(ev.log_index), "removed": False}


async def print_pipeline() -> AlertPipeline:
    pipeline = AlertPipeline([SinkWorker(PrintSink())], cooldown_sec=1800)
    await pipeline.start()
    return pipeline


async def test_replay_fires_new_pool_without_baseline(store, capsys):
    chain = chain_runtime()
    chain = type(chain)(slug="eth", cfg=chain.cfg.model_copy(update={"catchup_chunk_blocks": 10}), rpc_http=["x"], rpc_ws=[],
                        ingest=frozenset({"logs"}))
    rpc = FakeChain(head=5000, head_ts=60000)
    rpc.logs[1005] = [raw_log(pair_created(TOKEN, WETH, PAIR, block=1005)), raw_log(mint_v2(PAIR, 1, 12 * ETH, block=1005))]
    pipeline = await print_pipeline()

    report = await replay_range(cfg_for(chain, enable=("new_pool",)), chain, rpc, store, pipeline, session=None,
                                from_block=1000, to_block=1029)
    await pipeline.stop()

    assert report.blocks == 30 and report.events == 2
    assert report.alerts == {"new_pool": 1}
    out = capsys.readouterr().out
    assert "[eth] new_pool" in out and TOKEN[:6] in out
    assert (await store.chain_state.get("eth")).last_processed_block == 1029


async def test_replay_activity_alert_needs_history_then_fires(store, capsys):
    from monitor.models import Bucket

    chain = chain_runtime()
    chain = type(chain)(slug="eth", cfg=chain.cfg.model_copy(update={"catchup_chunk_blocks": 50}), rpc_http=["x"], rpc_ws=[],
                        ingest=frozenset({"logs"}))
    rpc = FakeChain(head=5000, head_ts=5000 * 12)
    spike_block = 2000
    spike_ts = rpc.ts(spike_block)
    bucket_start = spike_ts // BS * BS
    # История: 288 бакетов по 5 unique tx до бакета всплеска.
    await store.buckets.upsert([
        Bucket("eth", TOKEN, "contract_activity", bucket_start - i * BS, 5, 5, closed=True, source="import")
        for i in range(1, 289)
    ])
    from monitor.topics import topic0
    for i in range(80):
        rpc.logs.setdefault(spike_block, []).append({
            "address": TOKEN, "topics": [topic0("Mint_v2")], "data": "0x", "blockNumber": hex(spike_block),
            "transactionHash": f"0x{i:064x}", "logIndex": hex(i), "removed": False,
        })
    pipeline = await print_pipeline()

    report = await replay_range(cfg_for(chain, enable=("contract_activity",)), chain, rpc, store, pipeline, session=None,
                                from_block=1990, to_block=2040)
    await pipeline.stop()

    assert report.alerts.get("contract_activity") == 1
    assert "[eth] contract_activity" in capsys.readouterr().out


async def test_replay_without_history_is_silent_for_bucket_detectors(store, capsys):
    chain = chain_runtime()
    rpc = FakeChain(head=5000, head_ts=60000)
    from monitor.topics import topic0
    rpc.logs[1000] = [{
        "address": TOKEN, "topics": [topic0("Mint_v2")], "data": "0x", "blockNumber": hex(1000),
        "transactionHash": f"0x{i:064x}", "logIndex": hex(i), "removed": False,
    } for i in range(80)]
    pipeline = await print_pipeline()

    # С выключенным S1 тишина была бы бесплатной: проверяется, что молчит именно включённый детектор без истории.
    report = await replay_range(cfg_for(chain, enable=("contract_activity",)), chain, rpc, store, pipeline, session=None,
                                from_block=1000, to_block=1010)
    await pipeline.stop()

    assert report.alerts == {}


async def test_print_sink_writes_telegram_style_text(capsys):
    from monitor.models import Alert

    sink = PrintSink()
    await sink.send(Alert(chain="eth", signal="new_pool", contract=TOKEN, bucket_start=0, metric="liquidity_eth", value=12,
                          tx_hashes=["0x" + "01" * 32]))

    out = capsys.readouterr().out
    assert "[eth] new_pool" in out and "liquidity_eth = 12" in out and "<a href" not in out
