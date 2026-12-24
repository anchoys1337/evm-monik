"""S8 dormant_wallet: проснувшийся кошелёк — исходящих не было больше года, баланс выше порога. Только block path."""

from __future__ import annotations

from typing import Any

import aiohttp
import pytest

from monitor.config_schema import DetectorConfig
from monitor.detectors.dormant_wallet import DormantWalletDetector
from monitor.detectors.enrich import EnrichContext
from monitor.etherscan import EtherscanClient
from monitor.models import Event
from monitor.store import Store
from monitor.topics import topic0
from tests.test_enrich import chain_runtime

NOW = 1_800_000_000
YEAR = 365 * 86400
WHALE = "0x" + "a1" * 20
C1 = "0x" + "c1" * 20
ETH = 10**18


class FakeWalletPool:
    def __init__(self, balances: dict[str, int]):
        self.balances = balances
        self.calls: list[tuple[str, list]] = []

    async def call(self, method: str, params: list[Any]) -> Any:
        self.calls.append((method, params))
        if method == "eth_getBalance":
            return hex(self.balances.get(str(params[0]).lower(), 0))
        if method in ("eth_getCode", "eth_call"):
            return "0x"
        raise AssertionError(method)

    def count(self, method: str) -> int:
        return len([c for c in self.calls if c[0] == method])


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


def tx_event(sender: str, to: str = C1, ts: int = NOW, block: int = 100, tx: str = "0x" + "01" * 32) -> Event:
    return Event("eth", block, ts, tx, -1, to, "0xa9059cbb", None, None, None, "0x0", sender, 1)


def log_event(sender: str, ts: int = NOW, block: int = 100) -> Event:
    return Event("eth", block, ts, "0x" + "02" * 32, 0, C1, topic0("Transfer"), "0x" + sender[2:].rjust(64, "0"),
                 None, None, "0x", None, 0)


def ctx(store: Store, pool: FakeWalletPool, etherscan: EtherscanClient | None) -> EnrichContext:
    return EnrichContext(chain=chain_runtime(etherscan_chain_id=1 if etherscan else None), store=store, pool=pool,
                         etherscan=etherscan, tx_links=3, bucket_seconds=300, now=lambda: NOW)


def etherscan_client(fake_http, session) -> EtherscanClient:
    return EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)


def detector(context: EnrichContext, **cfg) -> DormantWalletDetector:
    """Решение принимается по балансу и Etherscan ещё до алерта, поэтому контекст нужен сразу, а не в enrich."""
    return DormantWalletDetector(DetectorConfig(enabled=True, **cfg), context)


async def test_wakeup_after_two_years_alerts(store, fake_http, session):
    fake_http.queue(200, {"status": "1", "result": [{"from": WHALE, "timeStamp": str(NOW - 2 * YEAR)}]})
    pool = FakeWalletPool({WHALE: 50 * ETH})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)), min_balance_eth=10, dormant_days=365)

    alerts = await det.on_events([tx_event(WHALE)])

    assert len(alerts) == 1
    assert alerts[0].signal == "dormant_wallet" and alerts[0].contract == WHALE
    assert alerts[0].metric == "dormant_days" and alerts[0].value == pytest.approx(730, abs=1)
    assert "50.0" in alerts[0].details["Баланс"]
    assert alerts[0].tx_hashes == ["0x" + "01" * 32]


async def test_small_balance_is_skipped_before_etherscan(store, fake_http, session):
    pool = FakeWalletPool({WHALE: 1 * ETH})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)), min_balance_eth=10)

    alerts = await det.on_events([tx_event(WHALE)])

    assert alerts == []
    assert fake_http.requests == []          # баланс дешевле запроса к Etherscan, поэтому проверяется первым
    assert pool.count("eth_getBalance") == 1


async def test_recently_active_wallet_is_not_dormant(store, fake_http, session):
    fake_http.queue(200, {"status": "1", "result": [{"from": WHALE, "timeStamp": str(NOW - 10 * 86400)}]})
    pool = FakeWalletPool({WHALE: 50 * ETH})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)), min_balance_eth=10)

    assert await det.on_events([tx_event(WHALE)]) == []


async def test_known_recent_activity_is_answered_from_cache(store, fake_http, session):
    await store.wallets_meta.update("eth", WHALE, last_out_ts=NOW - 3600)
    pool = FakeWalletPool({WHALE: 50 * ETH})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)))

    assert await det.on_events([tx_event(WHALE)]) == []
    assert fake_http.requests == []


async def test_wallet_is_not_rechecked_within_recheck_window(store, fake_http, session):
    fake_http.queue(200, {"status": "1", "result": [{"from": WHALE, "timeStamp": str(NOW - 10 * 86400)}]})
    pool = FakeWalletPool({WHALE: 50 * ETH})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)), min_balance_eth=10)

    await det.on_events([tx_event(WHALE)])
    await det.on_events([tx_event(WHALE, ts=NOW + 60, block=101, tx="0x" + "03" * 32)])

    assert len(fake_http.requests) == 1
    assert pool.count("eth_getBalance") == 1


async def test_logs_are_ignored(store, fake_http, session):
    pool = FakeWalletPool({WHALE: 50 * ETH})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)))

    assert await det.on_events([log_event(WHALE)]) == []
    assert pool.calls == []


async def test_checks_per_batch_are_capped(store, fake_http, session):
    wallets = ["0x" + f"{i:02x}" * 20 for i in range(1, 11)]
    pool = FakeWalletPool({w: 50 * ETH for w in wallets})
    det = detector(ctx(store, pool, etherscan_client(fake_http, session)), min_balance_eth=10, max_checks_per_batch=3)
    events = [tx_event(w, block=100 + i, tx=f"0x{i:064x}") for i, w in enumerate(wallets)]
    for _ in range(3):
        fake_http.queue(200, {"status": "1", "result": [{"from": wallets[0], "timeStamp": str(NOW - 10 * 86400)}]})

    await det.on_events(events)

    assert pool.count("eth_getBalance") == 3
    assert len(fake_http.requests) == 3


async def test_no_etherscan_means_detector_is_inactive(store):
    pool = FakeWalletPool({WHALE: 50 * ETH})
    det = detector(ctx(store, pool, None))

    assert det.active is False
    assert await det.on_events([tx_event(WHALE)]) == []
    assert pool.calls == []
