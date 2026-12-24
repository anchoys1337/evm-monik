"""Runner: проверка chain_id на старте, запуск ингестеров по CHAINS, корректная остановка."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path

import pytest
import yaml

from monitor.config_schema import RootConfig, RpcConfig
from monitor.rpc.endpoint import Endpoint
from monitor.rpc.pool import RpcPool
from monitor.rpc.stats import RpcStats
from monitor.runner import Runner, verify_chain_ids
from monitor.settings import AppConfig, ChannelsConfig, DiscordConfig
from monitor.store import Store
from tests.test_ingest import TRANSFER, FakeChain, make_chain

ROOT = Path(__file__).resolve().parent.parent


class ChainIdTransport:
    def __init__(self, chain_id_hex: str):
        self.chain_id_hex = chain_id_hex
        self.calls = 0

    async def __call__(self, method: str, params: list) -> dict:
        self.calls += 1
        assert method == "eth_chainId"
        return {"jsonrpc": "2.0", "id": 1, "result": self.chain_id_hex}


def pool_with(*chain_ids: str) -> RpcPool:
    endpoints = [Endpoint(url=f"https://rpc-{i}.example", transport=ChainIdTransport(c), getlogs_max_blocks=10)
                 for i, c in enumerate(chain_ids)]
    return RpcPool("eth", endpoints, RpcConfig(), RpcStats())


async def test_verify_chain_ids_accepts_matching_endpoints():
    await verify_chain_ids([make_chain()], {"eth": pool_with("0x1", "0x1")})


async def test_verify_chain_ids_rejects_wrong_endpoint():
    with pytest.raises(Exception) as info:
        await verify_chain_ids([make_chain()], {"eth": pool_with("0x1", "0x2")})

    text = str(info.value)
    assert "rpc-1.example" in text and "eth" in text and "2" in text


async def test_verify_chain_ids_checks_every_endpoint_once():
    pool = pool_with("0x1", "0x1", "0x1")

    await verify_chain_ids([make_chain()], {"eth": pool})

    assert all(ep.transport.calls == 1 for ep in pool.endpoints)


@pytest.fixture
def cfg() -> AppConfig:
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))
    chain = make_chain()
    chain = type(chain)(slug="eth", cfg=chain.cfg.model_copy(update={"poll_interval_sec": 0.01}), rpc_http=["https://rpc"],
                        rpc_ws=[], ingest=frozenset({"logs"}))
    return AppConfig(root=root, chains=[chain], channels=ChannelsConfig(telegram=None, discord=DiscordConfig("https://d")),
                     etherscan_api_key=None, opensea_api_key=None, log_level="INFO",
                     db_url="sqlite:///:memory:", warnings=[])


async def test_runner_ingests_until_stopped(cfg):
    store = await Store.open("sqlite:///:memory:")
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(998, "0x01")
    runner = Runner(cfg, store, {"eth": rpc}, pipeline=None, stats=RpcStats())
    stop = asyncio.Event()

    task = asyncio.create_task(runner.run(stop))
    for _ in range(200):
        if await store.events.count("eth"):
            break
        await asyncio.sleep(0.01)
    stop.set()
    await asyncio.wait_for(task, timeout=5)
    await store.close()

    assert task.done() and task.exception() is None
    assert rpc.get_logs_calls[0] == (998, 998)


# --- событийные алерты: обогащение отдельно от ingest ------------------------------------------------------

class SlowPipeline:
    """submit с обогащением заданной длины; hang — обогащение, которое не заканчивается никогда."""

    def __init__(self, delay: float = 0.0, hang: bool = False):
        self.delay = delay
        self.hang = hang
        self.started = 0
        self.submitted = []

    async def submit(self, alert, enrich=None):
        self.started += 1
        if self.hang:
            await asyncio.Event().wait()
        await asyncio.sleep(self.delay)
        self.submitted.append(alert)
        return {}


def runner_alerting_on_every_batch(cfg, store, rpc, pipeline, **kwargs) -> Runner:
    from monitor.config_schema import DetectorConfig
    from monitor.detectors.base import EventDetector
    from monitor.models import Alert

    class EveryBatch(EventDetector):
        name = "every_batch"
        signals = ("every_batch",)

        async def on_events(self, events):
            ev = events[0]
            return [Alert(chain=ev.chain, signal="every_batch", contract=ev.address, bucket_start=0, metric="events",
                          value=len(events))]

    class _Runner(Runner):
        def build_engines(self, session, stale_after_sec=...):
            engines = super().build_engines(session, stale_after_sec)
            for engine in engines:
                engine.add_event_detector(EveryBatch(DetectorConfig()))
            return engines

    return _Runner(cfg, store, {"eth": rpc}, pipeline=pipeline, stats=RpcStats(), **kwargs)


@pytest.fixture
async def store():
    # Незакрытое соединение aiosqlite держит поток, и упавший тест вешал весь прогон на выходе.
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


async def wait_until(predicate, attempts: int = 300) -> None:
    for _ in range(attempts):
        if await predicate():
            return
        await asyncio.sleep(0.01)


async def test_ingest_keeps_going_while_event_alert_enrichment_hangs(cfg, store):
    """На Robinhood max_lag_blocks 600 — минута. Пока ingest ждал OpenSea/DexScreener/RPC внутри батча, отставание
    росло, и realtime перепрыгивал блоки: все алерты из них терялись молча."""
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(998, "0x01")
    pipeline = SlowPipeline(hang=True)
    runner = runner_alerting_on_every_batch(cfg, store, rpc, pipeline, event_alerts_drain_sec=0.1)
    stop = asyncio.Event()
    task = asyncio.create_task(runner.run(stop))

    async def enrichment_started():
        return pipeline.started == 1

    await wait_until(enrichment_started)
    rpc.head, rpc.head_ts = 1001, 5012
    rpc.add_log(999, "0x02")

    async def next_block_ingested():
        return await store.events.count("eth") == 2

    await wait_until(next_block_ingested)
    events = await store.events.count("eth")
    stop.set()
    await asyncio.wait_for(task, timeout=5)

    assert pipeline.started >= 1 and events == 2


async def test_detected_event_alerts_are_submitted_before_shutdown(cfg, store):
    """Перезапуск монитора не должен съедать алерты, которые уже найдены, но ещё обогащаются."""
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(998, "0x01")
    pipeline = SlowPipeline(delay=0.3)
    runner = runner_alerting_on_every_batch(cfg, store, rpc, pipeline)
    stop = asyncio.Event()
    task = asyncio.create_task(runner.run(stop))

    async def enrichment_started():
        return pipeline.started == 1

    await wait_until(enrichment_started)
    stop.set()
    await asyncio.wait_for(task, timeout=5)

    assert [a.contract for a in pipeline.submitted] == ["0x" + "aa" * 20]


async def test_hung_enrichment_does_not_block_shutdown(cfg, store):
    rpc = FakeChain(head=1000, head_ts=5000)
    rpc.add_log(998, "0x01")
    pipeline = SlowPipeline(hang=True)
    runner = runner_alerting_on_every_batch(cfg, store, rpc, pipeline, event_alerts_drain_sec=0.1)
    stop = asyncio.Event()
    task = asyncio.create_task(runner.run(stop))

    async def enrichment_started():
        return pipeline.started == 1

    await wait_until(enrichment_started)
    stop.set()
    await asyncio.wait_for(task, timeout=2)

    assert task.exception() is None and pipeline.submitted == []


async def test_runner_ttl_cleanup_removes_old_events(cfg):
    store = await Store.open("sqlite:///:memory:")
    from tests.test_store import event

    await store.events.insert([event(1, "0x01", ts=1), event(2, "0x02", ts=10**10)])
    runner = Runner(cfg, store, {"eth": FakeChain(head=1000, head_ts=5000)}, pipeline=None, stats=RpcStats())

    removed = await runner.cleanup_events(now=10**10)
    await store.close()

    assert removed == {"eth": 1}


async def test_runner_ttl_uses_per_chain_override(cfg):
    store = await Store.open("sqlite:///:memory:")
    from tests.test_store import event

    chain = cfg.chains[0]
    cfg.chains[0] = type(chain)(slug="eth", cfg=chain.cfg.model_copy(update={"events_ttl_hours": 1}),
                                rpc_http=chain.rpc_http, rpc_ws=[], ingest=chain.ingest)
    now = 10**10
    await store.events.insert([event(1, "0x01", ts=now - 2 * 3600), event(2, "0x02", ts=now - 1800)])
    runner = Runner(cfg, store, {"eth": FakeChain(head=1000, head_ts=5000)}, pipeline=None, stats=RpcStats())

    removed = await runner.cleanup_events(now=now)
    await store.close()

    assert removed == {"eth": 1}


def test_runner_builds_one_engine_per_chain_with_enabled_detectors(cfg):
    cfg.root.detectors["approval_spike"].enabled = True
    cfg.root.detectors["contract_activity"].enabled = True     # в config.yaml выключен (решение 2026-09-15), проверяется подключение
    runner = Runner(cfg, store=None, pools={"eth": FakeChain(head=1, head_ts=1)}, pipeline=None, stats=RpcStats())

    engines = runner.build_engines(session=None)

    assert [e.chain for e in engines] == ["eth"]
    names = sorted(d.name for d in engines[0]._detectors)
    assert names == ["approval_spike", "contract_activity", "token_mint"]
    activity = next(d for d in engines[0]._detectors if d.name == "contract_activity")
    assert activity.activity_mode == "logs"


def test_runner_block_ingest_switches_activity_mode(cfg):
    cfg.root.detectors["contract_activity"].enabled = True     # в config.yaml выключен (решение 2026-09-15)
    chain = cfg.chains[0]
    cfg.chains[0] = type(chain)(slug="eth", cfg=chain.cfg, rpc_http=chain.rpc_http, rpc_ws=[], ingest=frozenset({"block", "logs"}))
    runner = Runner(cfg, store=None, pools={"eth": FakeChain(head=1, head_ts=1)}, pipeline=None, stats=RpcStats())

    activity = next(d for d in runner.build_engines(session=None)[0]._detectors if d.name == "contract_activity")

    assert activity.activity_mode == "block"


async def test_runner_bucket_retention(cfg):
    store = await Store.open("sqlite:///:memory:")
    from monitor.models import Bucket

    now = 10**9
    await store.buckets.upsert([
        Bucket("eth", "0x" + "11" * 20, "contract_activity", now - 3 * 86400, 1, closed=True),
        Bucket("eth", "0x" + "11" * 20, "contract_activity", now - 3600, 1, closed=True),
    ])
    runner = Runner(cfg, store, {"eth": FakeChain(head=1, head_ts=1)}, pipeline=None, stats=RpcStats())

    removed = await runner.cleanup_buckets(now=now)
    await store.close()

    assert removed == {"eth": 1}


# --- сборка детекторов этапа 2 ---------------------------------------------------------------------

def event_detector_names(engine) -> list[str]:
    return sorted(d.name for d in engine._event_detectors)


def with_ingest(cfg, *modes: str):
    chain = cfg.chains[0]
    cfg.chains[0] = type(chain)(slug=chain.slug, cfg=chain.cfg, rpc_http=chain.rpc_http, rpc_ws=[],
                                ingest=frozenset(modes))
    return cfg


def build_one(cfg, session=None):
    runner = Runner(cfg, store=None, pools={"eth": FakeChain(head=1, head_ts=1)}, pipeline=None, stats=RpcStats())
    return runner.build_engines(session=session)[0]


def with_weth(cfg):
    from monitor.config_schema import FactoryConfig

    chain = cfg.chains[0]
    factory = FactoryConfig(name="uniswap_v2", kind="univ2", address="0x" + "5c" * 20)
    updated = chain.cfg.model_copy(update={"weth": "0x" + "c0" * 20, "factories": [factory]})
    cfg.chains[0] = type(chain)(slug=chain.slug, cfg=updated, rpc_http=chain.rpc_http, rpc_ws=[], ingest=chain.ingest)
    return cfg


def test_event_detectors_of_stage_two_are_wired(cfg):
    cfg.root.detectors["liquidity_removal"].enabled = True
    cfg.root.detectors["new_pool"].enabled = True
    cfg.root.detectors["watchlist_first_touch"].enabled = True     # в config.yaml выключен, проверяется подключение
    engine = build_one(with_weth(cfg))

    assert {"liquidity_removal", "new_pool", "watchlist_first_touch"} <= set(event_detector_names(engine))


def test_narrowed_mint_signals_reach_the_rollup(cfg):
    """Иначе rollup считал бы бакеты mint_erc20, которые никто не смотрит: строки в базе и baseline впустую."""
    cfg.root.detectors["token_mint"].signals = ["mint_erc721"]
    engine = build_one(cfg)

    (det,) = [d for d in engine._detectors if d.name == "token_mint"]
    assert det.signals == ("mint_erc721",)
    assert engine._rollup._mint_signals == ("mint_erc721",)


def test_both_mint_signals_reach_the_rollup_when_not_narrowed(cfg):
    cfg.root.detectors["token_mint"].signals = ["mint_erc20", "mint_erc721"]
    engine = build_one(cfg)

    assert engine._rollup._mint_signals == ("mint_erc20", "mint_erc721")


def test_pool_detectors_need_weth_in_config(cfg):
    # На сети без адреса WETH (Robinhood) S3/S4 не поднимаются: ликвидность считать нечем.
    names = set(event_detector_names(build_one(cfg)))

    assert "liquidity_removal" not in names and "new_pool" not in names
    assert "watchlist_cluster" in names


def test_watchlist_first_touch_is_off_by_default(cfg):
    # Выключен в config.yaml 2026-09-13: каждое его сообщение повторял watchlist_cluster (21 из 24 — в ту же минуту).
    assert "watchlist_first_touch" not in event_detector_names(build_one(cfg))


def test_watchlist_cluster_waits_for_two_wallets(cfg):
    (cluster,) = [d for d in build_one(cfg)._event_detectors if d.name == "watchlist_cluster"]

    assert cluster.min_wallets == 2


@pytest.mark.parametrize("chain, address", [
    ("eth", "0x0000000000A39bb272e79075ade125fd351887Ac"),         # Blur Pool
    ("eth", "0xC36442b4a4522E871399CD717aBDD847Ab11FE88"),         # Uniswap V3 Positions NFT-V1
    ("eth", "0xbD216513d74C8cf14cf4747E6AaA6420FF64ee9e"),         # Uniswap v4 Positions NFT
])
def test_wrappers_and_lp_positions_are_not_a_watchlist_cluster(chain, address):
    """Двое наших, положивших ETH в Blur Pool или открывших LP-позиции в разных пулах, не зашли в один проект.
    Такие контракты сами эмитят Transfer, поэтому правило посредника их не ловит — только ignore."""
    from monitor.detectors.ignore import IgnoreList

    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))

    assert IgnoreList(root.chains[chain].ignore).blocks(address.lower(), "watchlist_cluster")


LP_POSITION_SIGNALS = ("contract_activity", "mint_erc721", "watchlist_cluster")


@pytest.mark.parametrize("address", [
    "0xC36442b4a4522E871399CD717aBDD847Ab11FE88",   # Uniswap V3 Positions NFT-V1: 8 «минтов» за 18.12.2026
    "0xbD216513d74C8cf14cf4747E6AaA6420FF64ee9e",   # Uniswap v4 Positions NFT: ещё 5 за те же 12 дней
])
def test_lp_positions_on_eth_are_not_a_mint(address):
    """Минт позиции — это добавление ликвидности."""
    from monitor.detectors.ignore import IgnoreList

    ignore = IgnoreList(RootConfig.model_validate(
        yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8"))).chains["eth"].ignore)

    assert all(ignore.blocks(address.lower(), signal) for signal in LP_POSITION_SIGNALS)
    assert not ignore.blocks(address.lower(), "admin_paused")


@pytest.mark.parametrize("address", [
    "0x58daec3116aae6d93017baaea7749052e8a04fa7",   # Uniswap v4 Positions NFT
    "0x73991a25c818bf1f1128deaab1492d45638de0d3",   # Uniswap V3 Positions NFT-V1
    "0x07f44c47743a2f36414a82b9f558ecfcf0eedcef",   # up Position NFT
])
def test_robinhood_lp_position_managers_are_not_nft_activity(address):
    """Любая LP-позиция любого пула — NFT менеджера позиций: всплеск у него — не проект, минт позиции — не минт
    коллекции, двое наших с позициями в разных пулах не заходили в один проект. Живой алерт 2026-09-13: V3 Positions
    дал contract_activity на серии запусков «<Страна> GDP» лаунчпадом.
    Глушится пара (адрес, сигнал), как у v4 с 2026-09-12: остальные сигналы по этим адресам доходят."""
    from monitor.detectors.ignore import IgnoreList

    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))
    ignore = IgnoreList(root.chains["robinhood"].ignore)

    assert [s for s in LP_POSITION_SIGNALS if not ignore.blocks(address, s)] == []
    assert not ignore.blocks(address, "admin_upgraded")


def test_identical_deposits_need_300_same_amount_deposits_in_an_hour(cfg):
    """Порог — 300 депозитов одной суммы за 60 минут."""
    (det,) = [d for d in build_one(cfg)._event_detectors if d.name == "identical_deposits"]

    assert (det.min_deposits, det.window_sec) == (300, 3600)


def test_identical_deposits_report_one_window_once(cfg):
    """Окно скользит: одна волна депозитов держится выше порога, пока не выйдет из окна, и без своего cooldown
    приходила бы «повтором» каждые 5 минут (на боевой базе 47 интервалов из 100 — не длиннее 6 минут). Cooldown
    равен окну: повтор значит, что за новый час набралось ещё столько же."""
    (det,) = [d for d in build_one(cfg)._event_detectors if d.name == "identical_deposits"]

    assert cfg.root.alerts.cooldown_overrides["identical_deposits"] == det.window_sec


def test_inscriptions_need_the_block_path(cfg):
    """S15 читает calldata транзакций: на сети только с логами (robinhood, arc) ему нечего видеть."""
    assert "inscriptions" not in event_detector_names(build_one(with_ingest(cfg, "logs")))
    assert "inscriptions" in event_detector_names(build_one(with_ingest(cfg, "block", "logs")))


def test_inscriptions_alert_from_fifty_miners_and_again_on_doubling(cfg):
    """От 50 майнеров за час, повтор — когда майнеров стало вдвое больше. Cooldown
    снят: от дублей защищает сам детектор, как у S14."""
    (det,) = [d for d in build_one(with_ingest(cfg, "block", "logs"))._event_detectors if d.name == "inscriptions"]

    assert (det.min_miners, det.window_sec, det.growth) == (50, 3600, 2)
    assert cfg.root.alerts.cooldown_overrides["inscriptions"] == 0


def test_smart_money_rechecks_a_dropped_collection_after_the_quarantine(cfg):
    """Коллекцию без вторички S14 не предлагает снова, пока pipeline держит её ключ в карантине, а после него
    перепроверяет объём."""
    def recheck_sec() -> float:
        (det,) = [d for d in build_one(cfg)._event_detectors if d.name == "watchlist_cluster"]
        return det.recheck_sec

    assert recheck_sec() == cfg.root.alerts.suppress_cooldown_sec == 900
    cfg.root.alerts.suppress_cooldown_sec = 1200
    assert recheck_sec() == 1200
    cfg.root.alerts.suppress_cooldown_sec = None              # карантин pipeline тогда равен cooldown_sec
    assert recheck_sec() == cfg.root.alerts.cooldown_sec == 1800


def test_gas_spike_is_sent_only_for_a_crowd_mint(cfg):
    """Спайк газа приходит, когда виновник — минт NFT или токена от 10 разных
    отправителей. Сбор ETH на один адрес, волны деплоев одного адреса и раздачи одним адресом — не причина."""
    (det,) = [d for d in build_one(cfg)._event_detectors if d.name == "gas_spike"]

    assert det.cause_kinds == frozenset({"mint_nft", "mint_token"})
    assert det.min_cause_senders == 10


def test_eth_wrappers_are_known_for_both_chains():
    """По ним S14 видит оплату в ETH: «куплено 1 шт по 0.33 ETH». WETH на eth берётся из поля weth."""
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))

    assert "0x0000000000a39bb272e79075ade125fd351887ac" in root.chains["eth"].eth_wrappers            # Blur Pool
    assert "0x0bd7d308f8e1639fab988df18a8011f41eacad73" in root.chains["robinhood"].eth_wrappers      # WETH


def test_contract_activity_is_off_by_user_decision(cfg):
    """Уведомления contract_activity не нужны. Детектор выключен в config.yaml, а не
    удалён: ни бакетов, ни алертов, ни его тем в eth_getLogs; остальные сигналы на месте."""
    engine = build_one(with_ingest(cfg, "block", "logs"))

    assert "contract_activity" not in [d.name for d in engine._detectors]
    assert "token_mint" in [d.name for d in engine._detectors]
    assert engine._rollup._activity_mode is None


def test_fresh_wallet_cluster_is_off_by_default(cfg):
    # Выключен в config.yaml: расход nonce-запросов сопоставим с ingest'ом (см. комментарий в config.yaml).
    assert "fresh_wallet_cluster" not in [d.name for d in build_one(with_ingest(cfg, "block", "logs"))._detectors]


def test_fresh_wallet_cluster_only_on_block_ingest(cfg):
    cfg.root.detectors["fresh_wallet_cluster"].enabled = True
    cfg.root.detectors["contract_activity"].enabled = True     # S7 читает его бакеты; в config.yaml S1 выключен

    logs_only = build_one(cfg)
    assert "fresh_wallet_cluster" not in [d.name for d in logs_only._detectors]

    block = build_one(with_ingest(cfg, "block", "logs"))
    assert "fresh_wallet_cluster" in [d.name for d in block._detectors]


def test_fresh_wallet_cluster_names_disabled_contract_activity_as_the_reason(cfg, caplog):
    """Бакеты S7 считает Rollup только при включённом S1: на block-сети лог «нужен ingest=block» увёл бы не туда."""
    cfg.root.detectors["fresh_wallet_cluster"].enabled = True
    cfg.root.detectors["contract_activity"].enabled = False

    with caplog.at_level(logging.INFO, logger="monitor.runner"):
        engine = build_one(with_ingest(cfg, "block", "logs"))

    assert "fresh_wallet_cluster" not in [d.name for d in engine._detectors]
    reasons = [r.getMessage() for r in caplog.records if "fresh_wallet_cluster" in r.getMessage()]
    assert reasons and "contract_activity" in reasons[0] and "ingest=block" not in reasons[0]


def test_dormant_wallet_is_off_by_default(cfg):
    cfg = with_ingest(cfg, "block", "logs")

    assert "dormant_wallet" not in event_detector_names(build_one(cfg))


def test_dormant_wallet_needs_etherscan_key(cfg):
    cfg = with_ingest(cfg, "block", "logs")
    cfg.root.detectors["dormant_wallet"].enabled = True

    # Ключа нет: клиент Etherscan не создаётся, детектор не подключается.
    assert "dormant_wallet" not in event_detector_names(build_one(cfg))


def test_rollup_gets_approval_signal_when_detector_enabled(cfg):
    cfg.root.detectors["approval_spike"].enabled = True
    assert build_one(cfg)._rollup._approval is True

    cfg.root.detectors["approval_spike"].enabled = False
    assert build_one(cfg)._rollup._approval is False


# --- сборка детекторов этапа 3 -----------------------------------------------------------------------

def with_aave(cfg, pools=("0x" + "aa" * 20,)):
    from monitor.config_schema import AssetConfig, ProtocolConfig

    chain = cfg.chains[0]
    updated = chain.cfg.model_copy(update={
        "aave_pools": list(pools),
        "protocols": [ProtocolConfig(name="Aave v3 Pool", address=pools[0])] if pools else [],
        "assets": [AssetConfig(symbol="USDC", address="0x" + "11" * 20, decimals=6, stable=True)],
    })
    cfg.chains[0] = type(chain)(slug=chain.slug, cfg=updated, rpc_http=chain.rpc_http, rpc_ws=[], ingest=chain.ingest)
    return cfg


def test_stage3_event_detectors_are_wired(cfg):
    cfg.root.detectors["flash_loan"].enabled = True     # в config.yaml выключен (решение 2026-12-06), проверяется подключение
    engine = build_one(with_aave(cfg))

    assert {"flash_loan", "gas_spike", "admin_events"} <= set(event_detector_names(engine))


def test_flash_loan_is_off_in_the_real_config_even_with_aave_pools(cfg):
    """Уведомления о флеш-займах не нужны. Пулы Aave на eth остаются — по ним
    работают ликвидации."""
    engine = build_one(with_aave(cfg))

    assert "flash_loan" not in event_detector_names(engine)
    assert "liquidations" in [d.name for d in engine._detectors]


def test_liquidations_detector_and_rollup_need_aave_pools(cfg):
    cfg.root.detectors["flash_loan"].enabled = True     # иначе проверка «без пулов flash_loan нет» была бы пустой
    without = build_one(cfg)
    assert "liquidations" not in [d.name for d in without._detectors]
    assert without._rollup._liquidation_pools == []
    assert "flash_loan" not in event_detector_names(without)

    with_pools = build_one(with_aave(cfg))
    assert "liquidations" in [d.name for d in with_pools._detectors]
    assert with_pools._rollup._liquidation_pools == ["0x" + "aa" * 20]


def test_admin_events_need_protocols(cfg):
    assert "admin_events" not in event_detector_names(build_one(cfg))


def test_gas_spike_works_without_any_addresses(cfg):
    # Сигнал сетевой: ни пулов, ни токенов ему не нужно.
    assert "gas_spike" in event_detector_names(build_one(cfg))


async def test_block_gas_retention(cfg):
    store = await Store.open("sqlite:///:memory:")
    now = 1_800_000_000
    await store.block_gas.add("eth", block_number=1, block_ts=now - 10 * 3600, base_fee_wei=5)
    await store.block_gas.add("eth", block_number=2, block_ts=now - 60, base_fee_wei=7)
    runner = Runner(cfg, store, {"eth": FakeChain(head=1, head_ts=1)}, pipeline=None, stats=RpcStats())

    removed = await runner.cleanup_block_gas(now=now)

    assert removed["eth"] == 1
    assert await store.block_gas.latest("eth") == (2, 7)
    await store.close()


# --- рынок: DexScreener ------------------------------------------------------------------------------

def with_dexscreener(cfg, ds_chain: str | None):
    chain = cfg.chains[0]
    updated = chain.cfg.model_copy(update={"dexscreener_chain": ds_chain})
    cfg.chains[0] = type(chain)(slug=chain.slug, cfg=updated, rpc_http=chain.rpc_http, rpc_ws=[], ingest=chain.ingest)
    return cfg


async def test_dexscreener_client_reaches_enrichment_for_mapped_chain(cfg):
    """Ключ не нужен: клиент поднимается для каждой сети с dexscreener_chain, если есть HTTP-сессия."""
    import aiohttp

    async with aiohttp.ClientSession() as session:
        engine = build_one(with_dexscreener(cfg, "ethereum"), session=session)

        assert engine._ctx.dexscreener is not None
        assert engine._ctx.dexscreener.chain_of("eth") == "ethereum"


async def test_chain_without_dexscreener_mapping_gets_no_client(cfg):
    import aiohttp

    async with aiohttp.ClientSession() as session:
        assert build_one(with_dexscreener(cfg, None), session=session)._ctx.dexscreener is None


def test_dexscreener_needs_an_http_session(cfg):
    assert build_one(with_dexscreener(cfg, "ethereum"), session=None)._ctx.dexscreener is None


def test_production_config_maps_both_chains_to_dexscreener():
    """Идентификаторы проверены живым запросом 2026-09-13: /token-pairs/v1/ethereum/<WETH> и /robinhood/<EMBERCAT>."""
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))

    assert root.chains["eth"].dexscreener_chain == "ethereum"
    assert root.chains["robinhood"].dexscreener_chain == "robinhood"
    assert root.dexscreener.ttl_sec == 600


async def test_missed_mints_need_opensea(cfg):
    """Без ключа или сети в OpenSea спрашивать топ не у кого, а без mint_erc721 нет бакетов минта."""
    import dataclasses

    import aiohttp

    cfg = dataclasses.replace(cfg, opensea_api_key="test-key-not-a-real-one")

    def built(session) -> bool:
        return "missed_mints" in event_detector_names(build_one(cfg, session))

    async with aiohttp.ClientSession() as session:
        cfg.chains[0].cfg.opensea_chain = "ethereum"
        assert built(session) and not built(None)
        cfg.root.detectors["token_mint"].signals = ["mint_erc20"]
        assert not built(session)
        cfg.root.detectors["token_mint"].signals = ["mint_erc721"]
        cfg.chains[0].cfg.opensea_chain = None
        assert not built(session)


def test_config_yaml_looks_for_missed_mints():
    root = RootConfig.model_validate(yaml.safe_load((ROOT / "config.yaml").read_text(encoding="utf-8")))
    section = root.detectors["missed_mints"]

    assert section.enabled and (section.min_volume_eth, section.min_peak_minters) == (0.3, 7)


def test_watchlist_cluster_gets_rpc_for_transaction_facts(cfg):
    """S14 считает покупку NFT на logs-сети по отправителю и value транзакции (решение 2026-12-06: в счёт идут
    минт, покупка и продажа). Без RPC покупка за нативную монету выглядела бы переводом и выпала бы из счёта."""
    engine = build_one(cfg)

    (d,) = [d for d in engine._event_detectors if d.name == "watchlist_cluster"]
    assert d._tx_facts is not None


async def test_robinhood_weth_is_priced_by_the_feed_of_ethereum(cfg):
    """На Robinhood фида нет, и платежи по 0.000001 WETH шли в канал с пометкой «не оценена»."""
    import dataclasses

    from monitor.settings import ChainRuntime
    from tests.test_prices import FakePool as FeedPool

    chains = [ChainRuntime(slug=slug, cfg=cfg.root.chains[slug], rpc_http=["https://rpc"], rpc_ws=[],
                           ingest=frozenset(cfg.root.chains[slug].default_ingest)) for slug in ("eth", "robinhood")]
    store = await Store.open("sqlite:///:memory:")
    try:
        pools = {"eth": FeedPool(answer=1800 * 10**8), "robinhood": None}
        runner = Runner(dataclasses.replace(cfg, chains=chains), store, pools, pipeline=None, stats=RpcStats())
        engine = next(e for e in runner.build_engines(None) if e.chain == "robinhood")
        (det,) = [d for d in engine._event_detectors if d.name == "identical_deposits"]
        weth, usdg = cfg.root.chains["robinhood"].eth_wrappers[0], cfg.root.chains["robinhood"].assets[0].address

        assert await det._usd(weth, 10**12) == pytest.approx(0.0018)
        assert await det._usd(usdg, 10**6) == pytest.approx(1.0)
    finally:
        await store.close()
