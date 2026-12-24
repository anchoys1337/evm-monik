"""Обогащение при срабатывании: Etherscan V2 с лимитом RPS и кэшем, getCode/name/symbol через RPC, выборка tx."""

from __future__ import annotations

import logging

import asyncio
from typing import Any

import aiohttp
import pytest

from monitor.alerts.pipeline import SuppressAlert
from monitor.config_schema import ChainConfig, DetectorConfig
from monitor.baseline.service import BaselineService
from monitor.config_schema import BaselineConfig, ChainBaselineConfig
from monitor.detectors.contract_activity import ContractActivityDetector
from monitor.detectors.enrich import NAME_SELECTOR, SYMBOL_SELECTOR, EnrichContext, Enricher, decode_abi_string
from monitor.etherscan import EtherscanClient
from monitor.models import Alert, Event
from monitor.rpc.errors import RpcError, RpcErrorKind, RpcUnavailable
from monitor.settings import ChainRuntime
from monitor.store import Store
from monitor.topics import topic0

C1 = "0x" + "11" * 20
WALLET = "0x" + "aa" * 20
TRANSFER = topic0("Transfer")
ZERO = "0x" + "00" * 32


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


# --- Etherscan ------------------------------------------------------------------------------------

class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


async def test_etherscan_verified_query_and_parse(fake_http, session):
    fake_http.queue(200, {"status": "1", "message": "OK", "result": [{"SourceCode": "contract X {}", "ABI": "[]"}]})
    client = EtherscanClient(session, api_key="KEY", base_url=fake_http.url("/v2/api"), rps=100)

    assert await client.is_verified(1, C1) is True
    (req,) = fake_http.requests
    assert req["path"] == "/v2/api"
    assert req["query"] == {"chainid": "1", "module": "contract", "action": "getsourcecode", "address": C1, "apikey": "KEY"}


async def test_etherscan_unverified(fake_http, session):
    fake_http.queue(200, {"status": "1", "message": "OK", "result": [{"SourceCode": "", "ABI": "Contract source code not verified"}]})
    client = EtherscanClient(session, api_key="KEY", base_url=fake_http.url("/v2/api"), rps=100)

    assert await client.is_verified(1, C1) is False


async def test_etherscan_first_tx_ts(fake_http, session):
    fake_http.queue(200, {"status": "1", "message": "OK", "result": [{"timeStamp": "1700000000", "hash": "0x1"}]})
    client = EtherscanClient(session, api_key="KEY", base_url=fake_http.url("/v2/api"), rps=100)

    assert await client.first_tx_ts(1, WALLET) == 1700000000
    q = fake_http.requests[0]["query"]
    assert q["module"] == "account" and q["action"] == "txlist" and q["sort"] == "asc" and q["offset"] == "1"


async def test_etherscan_no_transactions_gives_none(fake_http, session):
    fake_http.queue(200, {"status": "0", "message": "No transactions found", "result": []})
    client = EtherscanClient(session, api_key="KEY", base_url=fake_http.url("/v2/api"), rps=100)

    assert await client.first_tx_ts(1, WALLET) is None


async def test_etherscan_http_error_and_rate_limit_message_give_none(fake_http, session):
    client = EtherscanClient(session, api_key="KEY", base_url=fake_http.url("/v2/api"), rps=100)
    fake_http.queue(502, None)
    assert await client.is_verified(1, C1) is None

    fake_http.queue(200, {"status": "0", "message": "NOTOK", "result": "Max rate limit reached"})
    assert await client.is_verified(1, C1) is None


async def test_etherscan_respects_rps(fake_http, session):
    clock = Clock()
    sleeps: list[float] = []

    async def sleep(s: float) -> None:
        sleeps.append(s)
        clock.now += s

    client = EtherscanClient(session, api_key="KEY", base_url=fake_http.url("/v2/api"), rps=2, clock=clock, sleep=sleep)
    fake_http.queue(200, {"status": "1", "result": [{"SourceCode": "x"}]})
    fake_http.queue(200, {"status": "1", "result": [{"SourceCode": "x"}]})

    await client.is_verified(1, C1)
    await client.is_verified(1, WALLET)

    assert sleeps and abs(sleeps[0] - 0.5) < 1e-6


# --- ABI string -------------------------------------------------------------------------------------

def test_decode_abi_dynamic_string():
    payload = "0x" + "20".rjust(64, "0") + "04".rjust(64, "0") + "50455045".ljust(64, "0")
    assert decode_abi_string(payload) == "PEPE"


def test_decode_abi_string_trims_spaces():
    """name() у Rowdies RH на Robinhood — «Rowdies RH » с пробелом (проверено вызовом): в алерте было «RH  (Rowdies)»."""
    text = "Rowdies RH "
    payload = "0x" + "20".rjust(64, "0") + f"{len(text):x}".rjust(64, "0") + text.encode().hex().ljust(64, "0")
    assert decode_abi_string(payload) == "Rowdies RH"


def test_decode_abi_bytes32_string():
    assert decode_abi_string("0x" + "4d4b52".ljust(64, "0")) == "MKR"


def test_decode_abi_garbage_gives_none():
    assert decode_abi_string("0x") is None
    assert decode_abi_string("0x1234") is None


# --- Enricher ---------------------------------------------------------------------------------------

class FakePool:
    def __init__(self, code: str = "0x6001", name: str = "Pepe", symbol: str = "PEPE", decimals: int | None = 6):
        self.code = code
        self.name = name
        self.symbol = symbol
        self.decimals = decimals
        self.calls: list[tuple[str, list]] = []

    async def call(self, method: str, params: list[Any]) -> Any:
        self.calls.append((method, params))
        if method == "eth_getCode":
            return self.code
        if method == "eth_call":
            selector = params[0]["data"][:10]
            if selector == "0x313ce567":                       # decimals()
                if self.decimals is None:                      # контракт без decimals(): NFT, вызов ревертит
                    raise RpcError(RpcErrorKind.FATAL, method, "fake", "execution reverted")
                return "0x" + f"{self.decimals:064x}"
            text = self.name if selector == "0x06fdde03" else self.symbol
            hex_text = text.encode().hex()
            return "0x" + "20".rjust(64, "0") + f"{len(text):x}".rjust(64, "0") + hex_text.ljust(64, "0")
        if method == "eth_getTransactionByHash":
            return {"hash": params[0], "from": WALLET, "value": "0x1" if params[0].endswith("1") else "0x0"}
        raise AssertionError(method)


def chain_runtime(etherscan_chain_id: int | None = 1) -> ChainRuntime:
    cfg = ChainConfig(chain_id=1, name="Test", block_time_sec=12, poll_interval_sec=12, default_ingest=["logs"],
                      explorer={"tx": "https://e/tx/{}", "address": "https://e/address/{}"},
                      etherscan_chain_id=etherscan_chain_id)
    return ChainRuntime(slug="eth", cfg=cfg, rpc_http=["https://rpc"], rpc_ws=[], ingest=frozenset({"logs"}))


def ctx(store: Store, pool: FakePool, etherscan: EtherscanClient | None = None, chain: ChainRuntime | None = None) -> EnrichContext:
    return EnrichContext(chain=chain or chain_runtime(), store=store, pool=pool, etherscan=etherscan, tx_links=3,
                         bucket_seconds=300, now=lambda: 1_800_000_000)


async def test_token_decimals_is_cached(store):
    pool = FakePool(decimals=8)
    en = Enricher(ctx(store, pool))

    assert await en.token_decimals(C1) == 8
    assert await en.token_decimals(C1) == 8

    assert len([c for c in pool.calls if c[0] == "eth_call"]) == 1


async def test_token_decimals_caches_the_absence_too(store):
    """У NFT decimals() нет, вызов ревертит. Без кэша отказа запрос повторялся бы на каждом алерте."""
    pool = FakePool(decimals=None)
    en = Enricher(ctx(store, pool))

    assert await en.token_decimals(C1) is None
    assert await en.token_decimals(C1) is None

    assert len([c for c in pool.calls if c[0] == "eth_call"]) == 1


async def test_cached_name_with_spaces_is_trimmed(store):
    """Имя с пробелом уже лежит в кэше боевой базы: исправление декодера его не перепишет."""
    await store.contracts_meta.update("eth", C1, name="Rowdies RH ", symbol=" Rowdies")
    pool = FakePool()

    assert await Enricher(ctx(store, pool)).token_meta(C1) == ("Rowdies RH", "Rowdies")
    assert pool.calls == []


class FlakyPool(FakePool):
    """decimals() падает временной ошибкой RPC, а не ревертом."""

    async def call(self, method, params):
        self.calls.append((method, params))
        if method == "eth_call" and params[0]["data"][:10] == "0x313ce567":
            raise RpcError(RpcErrorKind.TRANSIENT, method, "fake", "timeout")
        return "0x"


async def test_token_decimals_does_not_cache_a_transient_failure(store):
    """Иначе одна секунда недоступности RPC навсегда превратила бы токен в «без decimals»."""
    pool = FlakyPool()
    en = Enricher(ctx(store, pool))

    assert await en.token_decimals(C1) is None
    assert await en.token_decimals(C1) is None

    assert len([c for c in pool.calls if c[0] == "eth_call"]) == 2


async def test_has_code_is_cached_in_contracts_meta(store):
    pool = FakePool(code="0x")
    en = Enricher(ctx(store, pool))

    assert await en.has_code(WALLET) is False
    assert await en.has_code(WALLET) is False

    assert len([c for c in pool.calls if c[0] == "eth_getCode"]) == 1
    assert (await store.contracts_meta.get("eth", WALLET)).has_code == 0


class RevertingPool(FakePool):
    async def call(self, method: str, params: list[Any]) -> Any:
        if method == "eth_call":
            self.calls.append((method, params))
            raise RpcError(RpcErrorKind.FATAL, "eth_call", "rpc.example", "execution reverted", 3)
        return await super().call(method, params)


async def test_token_meta_revert_means_no_metadata_and_no_warning(store, caplog):
    pool = RevertingPool()
    en = Enricher(ctx(store, pool))

    with caplog.at_level(logging.DEBUG, logger="monitor.enrich"):
        assert await en.token_meta(C1) == (None, None)
        assert await en.token_meta(C1) == (None, None)

    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(pool.calls) == 2   # name() и symbol() один раз, дальше из кэша


class OutagePool(FakePool):
    """eth_call к выбранным методам упирается в недоступный RPC (все endpoint'ы отказали), пока не снять outage."""

    def __init__(self, failing: set[str]):
        super().__init__()
        self.failing = set(failing)

    async def call(self, method: str, params: list[Any]) -> Any:
        if method == "eth_call" and params[0]["data"][:10] in self.failing:
            self.calls.append((method, params))
            raise RpcUnavailable("[eth] eth_call: нет доступных endpoint'ов")
        return await super().call(method, params)


async def test_token_meta_does_not_cache_an_rpc_outage(store):
    """Отказ RPC на первом алерте по контракту записывал пустые имя и символ навсегда: все следующие алерты шли
    безымянными, хотя name() у контракта есть. Для decimals это уже было учтено, для имени — нет."""
    pool = OutagePool({NAME_SELECTOR, SYMBOL_SELECTOR})
    en = Enricher(ctx(store, pool))

    assert await en.token_meta(C1) == (None, None)
    pool.failing.clear()

    assert await en.token_meta(C1) == ("Pepe", "PEPE")


async def test_token_meta_asks_again_only_for_the_field_that_failed(store):
    pool = OutagePool({SYMBOL_SELECTOR})
    en = Enricher(ctx(store, pool))

    assert await en.token_meta(C1) == ("Pepe", None)
    pool.failing.clear()

    assert await en.token_meta(C1) == ("Pepe", "PEPE")
    assert await en.token_meta(C1) == ("Pepe", "PEPE")
    selectors = [c[1][0]["data"][:10] for c in pool.calls if c[0] == "eth_call"]
    assert selectors.count(NAME_SELECTOR) == 1 and selectors.count(SYMBOL_SELECTOR) == 2


async def test_token_meta_via_eth_call_and_cache(store):
    pool = FakePool()
    en = Enricher(ctx(store, pool))

    assert await en.token_meta(C1) == ("Pepe", "PEPE")
    assert await en.token_meta(C1) == ("Pepe", "PEPE")

    assert len([c for c in pool.calls if c[0] == "eth_call"]) == 2
    meta = await store.contracts_meta.get("eth", C1)
    assert meta.name == "Pepe" and meta.symbol == "PEPE"


async def test_verified_and_age_use_etherscan_with_cache(store, fake_http, session):
    fake_http.queue(200, {"status": "1", "result": [{"SourceCode": "contract"}]})
    fake_http.queue(200, {"status": "1", "result": [{"timeStamp": str(1_800_000_000 - 3 * 86400)}]})
    client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
    en = Enricher(ctx(store, FakePool(), etherscan=client))

    assert await en.verified(C1) is True
    assert await en.age_days(C1) == 3
    assert await en.verified(C1) is True
    assert await en.age_days(C1) == 3

    assert len(fake_http.requests) == 2


async def test_etherscan_unsupported_chain_gives_none(store):
    en = Enricher(ctx(store, FakePool(), etherscan=None, chain=chain_runtime(etherscan_chain_id=None)))

    assert await en.verified(C1) is None
    assert await en.age_days(C1) is None


async def test_sample_txs_and_top_topics_from_events(store):
    await store.events.insert([
        Event("eth", 1, 1000, f"0x{i:064x}", 0, C1, TRANSFER if i % 3 else topic0("Approval"), None, None, None, "0x", None, 0)
        for i in range(9)
    ])
    en = Enricher(ctx(store, FakePool()))

    txs = await en.sample_txs(C1, bucket_start=900, kind=0, limit=4)
    top = await en.top_topics(C1, bucket_start=900, kind=0)

    assert len(txs) == 4 and all(t.startswith("0x") for t in txs)
    assert top[0][0] == TRANSFER and top[0][1] == pytest.approx(6 / 9)
    assert top[1][0] == topic0("Approval")


# --- enrich детекторов ----------------------------------------------------------------------------

def baselines(store: Store) -> BaselineService:
    return BaselineService(store, BaselineConfig(), bucket_seconds=300, chain_modes={"eth": ChainBaselineConfig()})


async def test_activity_enrich_fills_txs_topics_label_and_flags(store, fake_http, session):
    # Топики смешанные: бакет из одной рутины подавляется при обогащении (test_routine_noise.py). Mint_v2 и
    # Burn_v2 в рутину не входят — это события ликвидности, а не оборот.
    topics = [TRANSFER, TRANSFER, topic0("Mint_v2"), topic0("Mint_v2"), topic0("Burn_v2")]
    await store.events.insert([Event("eth", 1, 1000, f"0x{i:064x}", 0, C1, t, None, None, None, "0x", None, 0)
                               for i, t in enumerate(topics)])
    fake_http.queue(200, {"status": "1", "result": [{"SourceCode": "contract"}]})
    fake_http.queue(200, {"status": "1", "result": [{"timeStamp": str(1_800_000_000 - 40 * 86400)}]})
    client = EtherscanClient(session, api_key="K", base_url=fake_http.url("/v2/api"), rps=100)
    det = ContractActivityDetector(DetectorConfig(), baselines(store), activity_mode="logs", bucket_seconds=300)
    alert = Alert(chain="eth", signal="contract_activity", contract=C1, bucket_start=900, metric="unique_tx", value=5)

    await det.enrich(alert, ctx(store, FakePool(), etherscan=client))

    assert len(alert.tx_hashes) == 5
    assert alert.contract_label == "Pepe (PEPE)"
    assert alert.flags["verified"] == "yes" and alert.flags["age"] == "40d"
    assert any("topic0" in k.lower() for k in alert.details)
    assert any(WALLET[:6] in v for v in alert.details.values())  # выборка отправителей


async def test_activity_block_mode_suppresses_eoa_target(store):
    det = ContractActivityDetector(DetectorConfig(), baselines(store), activity_mode="block", bucket_seconds=300)
    alert = Alert(chain="eth", signal="contract_activity", contract=WALLET, bucket_start=900, metric="unique_senders", value=50)

    with pytest.raises(SuppressAlert):
        await det.enrich(alert, ctx(store, FakePool(code="0x")))


async def test_unknown_verification_is_not_shown(store):
    """Без ключа Etherscan (а Robinhood Etherscan не поддерживает вовсе) verified всегда был «n/a»: так в 202 алертах
    из 202 за три дня. Строка без данных — шум, поэтому неизвестное не показывается."""
    alert = Alert(chain="eth", signal="contract_activity", contract=C1, bucket_start=900, metric="m", value=1)

    await Enricher(ctx(store, FakePool())).apply_contract_meta(alert)

    assert alert.flags == {}
