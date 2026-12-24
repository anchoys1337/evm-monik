"""S7 fresh_wallet_cluster: кластер свежих кошельков (низкий nonce, возраст < суток) на одном контракте за бакет."""

from __future__ import annotations

from typing import Any

import aiohttp
import pytest

from monitor.alerts.pipeline import SuppressAlert
from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig, DetectorConfig
from monitor.detectors.enrich import EnrichContext, Enricher
from monitor.detectors.fresh_wallets import FreshWalletClusterDetector
from monitor.etherscan import EtherscanClient
from monitor.models import Baseline, Bucket, Event
from monitor.store import Store
from tests.test_enrich import chain_runtime

NOW = 1_800_000_000
HOUR = 3600
C1 = "0x" + "c1" * 20
FUNDER = "0x" + "f0" * 20


def wallet(i: int) -> str:
    return "0x" + f"{i:02x}" * 20


def bucket(value: float, signal: str = "contract_activity", start: int = NOW - 600) -> Bucket:
    return Bucket(chain="eth", contract=C1, signal=signal, bucket_start=start, value=value, events_count=int(value))


class FakeWalletPool:
    """RPC для кошельков: nonce по адресу, всё остальное — как у обычного контракта."""

    def __init__(self, nonces: dict[str, int], code: str = "0x6001"):
        self.nonces = nonces
        self.code = code
        self.calls: list[tuple[str, list]] = []

    async def call(self, method: str, params: list[Any]) -> Any:
        self.calls.append((method, params))
        if method == "eth_getTransactionCount":
            return hex(self.nonces.get(str(params[0]).lower(), 500))
        if method == "eth_getCode":
            return self.code
        if method == "eth_call":
            return "0x"
        raise AssertionError(method)


@pytest.fixture
async def store():
    s = await Store.open("sqlite:///:memory:")
    try:
        yield s
    finally:
        await s.close()


@pytest.fixture
async def session():
    async with aiohttp.ClientSession() as s:
        yield s


@pytest.fixture
def baselines() -> BaselineService:
    return BaselineService(store=None, cfg=BaselineConfig(), bucket_seconds=300,
                           chain_modes={"eth": ChainBaselineConfig()})


def detector(baselines: BaselineService, **cfg) -> FreshWalletClusterDetector:
    return FreshWalletClusterDetector(DetectorConfig(enabled=True, **cfg), baselines, bucket_seconds=300)


def ctx(store: Store, pool: FakeWalletPool, etherscan: EtherscanClient | None = None) -> EnrichContext:
    chain = chain_runtime(etherscan_chain_id=1 if etherscan else None)
    return EnrichContext(chain=chain, store=store, pool=pool, etherscan=etherscan, tx_links=3, bucket_seconds=300,
                         now=lambda: NOW)


async def add_senders(store: Store, senders: list[str], start: int = NOW - 600) -> None:
    await store.events.insert([
        Event("eth", 100 + i, start + i, f"0x{i:064x}", -1, C1, "0xa9059cbb", None, None, None, "0x0", sender, 1)
        for i, sender in enumerate(senders)
    ])


def test_candidate_requires_min_wallets(baselines):
    assert detector(baselines, min_wallets=5).evaluate(bucket(4), None) is None
    assert detector(baselines, min_wallets=5).evaluate(bucket(5), None) is not None


def test_detector_needs_no_baseline(baselines):
    det = detector(baselines, min_wallets=5)

    assert det.needs_baseline is False
    assert det.evaluate(bucket(9), None) is not None      # порог абсолютный, отклонения от истории не требуется


def test_ignores_other_signals(baselines):
    assert detector(baselines, min_wallets=2).evaluate(bucket(50, signal="mint_erc20"), None) is None


async def test_fresh_cluster_alerts_with_count(store, baselines):
    senders = [wallet(i) for i in range(1, 6)]
    await add_senders(store, senders)
    pool = FakeWalletPool({w: 1 for w in senders})
    alert = detector(baselines, min_wallets=5).evaluate(bucket(5), None)

    await detector(baselines, min_wallets=5).enrich(alert, ctx(store, pool))

    assert alert.metric == "fresh_wallets" and alert.value == 5
    assert "5 из 5" in alert.details["Свежих кошельков"]


async def test_established_wallets_suppress_the_alert(store, baselines):
    senders = [wallet(i) for i in range(1, 6)]
    await add_senders(store, senders)
    pool = FakeWalletPool({w: 500 for w in senders})
    alert = detector(baselines, min_wallets=5).evaluate(bucket(5), None)

    with pytest.raises(SuppressAlert):
        await detector(baselines, min_wallets=5).enrich(alert, ctx(store, pool))


async def test_partially_fresh_below_threshold_is_suppressed(store, baselines):
    senders = [wallet(i) for i in range(1, 6)]
    await add_senders(store, senders)
    pool = FakeWalletPool({senders[0]: 1, senders[1]: 2})     # остальные — nonce 500
    alert = detector(baselines, min_wallets=5).evaluate(bucket(5), None)

    with pytest.raises(SuppressAlert):
        await detector(baselines, min_wallets=5).enrich(alert, ctx(store, pool))


async def test_wallet_older_than_a_day_is_not_fresh(store, baselines, fake_http, session):
    senders = [wallet(i) for i in range(1, 4)]
    await add_senders(store, senders)
    for i in range(3):
        age = 2 * 86400 if i == 0 else HOUR       # один кошелёк старый, хотя nonce низкий
        fake_http.queue(200, {"status": "1", "result": [{"timeStamp": str(NOW - age)}]})
    client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
    pool = FakeWalletPool({w: 1 for w in senders})
    alert = detector(baselines, min_wallets=3).evaluate(bucket(3), None)

    with pytest.raises(SuppressAlert):
        await detector(baselines, min_wallets=3).enrich(alert, ctx(store, pool, client))


async def test_checked_wallets_are_capped(store, baselines):
    senders = [wallet(i) for i in range(1, 21)]
    await add_senders(store, senders)
    pool = FakeWalletPool({w: 1 for w in senders})
    alert = detector(baselines, min_wallets=5, max_checked_wallets=8).evaluate(bucket(20), None)

    await detector(baselines, min_wallets=5, max_checked_wallets=8).enrich(alert, ctx(store, pool))

    assert len([c for c in pool.calls if c[0] == "eth_getTransactionCount"]) == 8
    assert alert.value == 8


async def test_common_funder_is_flagged(store, baselines, fake_http, session):
    senders = [wallet(i) for i in range(1, 4)]
    await add_senders(store, senders)
    for w in senders:
        # Один запрос txlist на кошелёк даёт и возраст, и того, кто прислал первые деньги.
        fake_http.queue(200, {"status": "1", "result": [
            {"from": FUNDER, "to": w, "value": "1000", "timeStamp": str(NOW - HOUR)},
        ]})
    client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
    pool = FakeWalletPool({w: 1 for w in senders})
    det = detector(baselines, min_wallets=3, same_funder_min=3)
    alert = det.evaluate(bucket(3), None)

    await det.enrich(alert, ctx(store, pool, client))

    flag = alert.flags["единый источник"]
    assert flag.startswith(FUNDER[:6]) and "3" in flag


async def test_wallet_profile_is_one_request_and_is_cached(store, fake_http, session):
    fake_http.queue(200, {"status": "1", "result": [
        {"from": wallet(1), "to": "0x" + "22" * 20, "value": "0", "timeStamp": "100"},   # исходящая: это не пополнение
        {"from": FUNDER, "to": wallet(1), "value": "5000", "timeStamp": "200"},
    ]})
    client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
    en = Enricher(ctx(store, FakeWalletPool({}), client))

    assert await en.wallet_profile(wallet(1)) == (100, FUNDER, 200)
    assert await en.wallet_profile(wallet(1)) == (100, FUNDER, 200)

    assert len(fake_http.requests) == 1
    q = fake_http.requests[0]["query"]
    assert q["action"] == "txlist" and q["sort"] == "asc" and int(q["offset"]) > 1
    meta = await store.wallets_meta.get("eth", wallet(1))
    assert (meta.first_tx_ts, meta.funder, meta.funded_ts) == (100, FUNDER, 200)


async def test_wallet_without_incoming_funding_still_caches_age(store, fake_http, session):
    fake_http.queue(200, {"status": "1", "result": [{"from": wallet(2), "to": C1, "value": "0", "timeStamp": "300"}]})
    client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
    en = Enricher(ctx(store, FakeWalletPool({}), client))

    assert await en.wallet_profile(wallet(2)) == (300, None, None)
    assert await en.wallet_profile(wallet(2)) == (300, None, None)

    assert len(fake_http.requests) == 1


async def test_wallet_with_high_nonce_is_cached_as_never_fresh(store, baselines):
    senders = [wallet(i) for i in range(1, 6)]
    await add_senders(store, senders)
    pool = FakeWalletPool({w: 500 for w in senders})
    det = detector(baselines, min_wallets=5)
    alert = det.evaluate(bucket(5), None)

    with pytest.raises(SuppressAlert):
        await det.enrich(alert, ctx(store, pool))
    with pytest.raises(SuppressAlert):
        await det.enrich(det.evaluate(bucket(5), None), ctx(store, pool))

    # nonce только растёт: кошелёк, уже переросший порог, свежим не станет — второй раз не спрашиваем.
    assert len([c for c in pool.calls if c[0] == "eth_getTransactionCount"]) == 5
    meta = await store.wallets_meta.get("eth", senders[0])
    assert meta.nonce == 500


async def test_fresh_nonce_is_cached_for_a_short_window(store, baselines):
    senders = [wallet(i) for i in range(1, 6)]
    await add_senders(store, senders)
    pool = FakeWalletPool({w: 1 for w in senders})
    det = detector(baselines, min_wallets=5, nonce_ttl_sec=600)

    await det.enrich(det.evaluate(bucket(5), None), ctx(store, pool))
    await det.enrich(det.evaluate(bucket(5), None), ctx(store, pool))

    # Соседние бакеты одного контракта обычно те же кошельки: в пределах TTL nonce берётся из кэша.
    assert len([c for c in pool.calls if c[0] == "eth_getTransactionCount"]) == 5


async def test_stale_fresh_nonce_is_re_read(store, baselines):
    senders = [wallet(i) for i in range(1, 6)]
    await add_senders(store, senders)
    pool = FakeWalletPool({w: 1 for w in senders})
    det = detector(baselines, min_wallets=5, nonce_ttl_sec=0)

    await det.enrich(det.evaluate(bucket(5), None), ctx(store, pool))
    await det.enrich(det.evaluate(bucket(5), None), ctx(store, pool))

    assert len([c for c in pool.calls if c[0] == "eth_getTransactionCount"]) == 10


async def test_checks_are_budgeted_across_alerts(store, baselines):
    """Бюджет запросов — требование не менее жёсткое, чем срабатывание: детектор молчит, исчерпав окно."""
    contracts = ["0x" + f"{i:02x}" * 20 for i in range(1, 5)]
    senders = [wallet(i) for i in range(10, 30)]
    for contract in contracts:
        await store.events.insert([
            Event("eth", 100 + i, NOW - 600 + i, f"0x{contract[-4:]}{i:060x}", -1, contract, "0xa9059cbb", None, None,
                  None, "0x0", sender, 1)
            for i, sender in enumerate(senders)
        ])
    pool = FakeWalletPool({w: 1 for w in senders})
    det = detector(baselines, min_wallets=5, max_checked_wallets=10, max_checks_per_window=15, nonce_ttl_sec=0)

    alerts = []
    for contract in contracts:
        b = Bucket(chain="eth", contract=contract, signal="contract_activity", bucket_start=NOW - 600, value=20)
        try:
            alert = det.evaluate(b, None)
            await det.enrich(alert, ctx(store, pool))
            alerts.append(alert)
        except SuppressAlert:
            pass

    # 15 запросов в окне: хватает на полторы проверки по 10 кошельков, дальше молчим до следующего окна.
    assert len([c for c in pool.calls if c[0] == "eth_getTransactionCount"]) <= 15
    assert len(alerts) < len(contracts)
