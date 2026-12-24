"""Пул RPC: ротация по ошибкам, unhealthy-таймаут, авто-лимит диапазона eth_getLogs, счётчики."""

from __future__ import annotations

import asyncio
from typing import Any, Callable

import aiohttp
import pytest
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from monitor.config_schema import RpcConfig
from monitor.rpc.endpoint import Endpoint
from monitor.rpc.errors import RpcError, RpcErrorKind, RpcUnavailable
from monitor.rpc.pool import RpcPool
from monitor.rpc.stats import RpcStats


def http_error(status: int) -> aiohttp.ClientResponseError:
    url = URL("https://rpc.example/secret-key")
    info = aiohttp.RequestInfo(url=url, method="POST", headers=CIMultiDictProxy(CIMultiDict()), real_url=url)
    return aiohttp.ClientResponseError(info, (), status=status, message="")


def rpc_error(message: str, code: int = -32000) -> dict:
    return {"jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": message}}


def rpc_result(result: Any) -> dict:
    return {"jsonrpc": "2.0", "id": 1, "result": result}


class FakeTransport:
    """Транспорт endpoint'а: handler(method, params) -> ответ JSON-RPC или исключение."""

    def __init__(self, handler: Callable[[str, list], Any]):
        self.handler = handler
        self.calls: list[tuple[str, list]] = []

    async def __call__(self, method: str, params: list) -> dict:
        self.calls.append((method, params))
        outcome = self.handler(method, params)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


class Clock:
    def __init__(self, now: float = 1000.0):
        self.now = now

    def __call__(self) -> float:
        return self.now


def always(response: Any) -> Callable[[str, list], Any]:
    return lambda method, params: response


async def _no_sleep(seconds: float) -> None:
    return None


def make_pool(handlers: list[Callable[[str, list], Any]], *, cfg: RpcConfig | None = None, clock: Clock | None = None,
              getlogs_max_blocks: int = 1000, sleep=None):
    cfg = cfg or RpcConfig(retries=0)
    clock = clock or Clock()
    stats = RpcStats(clock=clock)
    transports = [FakeTransport(h) for h in handlers]
    endpoints = [
        Endpoint(url=f"https://rpc-{i}.example/key", transport=t, getlogs_max_blocks=getlogs_max_blocks)
        for i, t in enumerate(transports)
    ]
    pool = RpcPool(chain="eth", endpoints=endpoints, cfg=cfg, stats=stats, clock=clock,
                   sleep=sleep or _no_sleep)
    return pool, transports, stats, clock


async def test_call_returns_result_from_primary_endpoint():
    pool, transports, _, _ = make_pool([always(rpc_result("0x10")), always(rpc_result("0x20"))])

    assert await pool.call("eth_blockNumber", []) == "0x10"
    assert len(transports[0].calls) == 1
    assert transports[1].calls == []


async def test_http_429_on_primary_rotates_to_backup():
    pool, transports, _, _ = make_pool([always(http_error(429)), always(rpc_result("0x20"))])

    assert await pool.call("eth_blockNumber", []) == "0x20"
    assert len(transports[0].calls) == 1
    assert len(transports[1].calls) == 1


async def test_timeout_on_primary_rotates_to_backup():
    pool, _, _, _ = make_pool([always(asyncio.TimeoutError()), always(rpc_result("0x20"))])

    assert await pool.call("eth_blockNumber", []) == "0x20"


async def test_json_rpc_rate_limit_error_rotates_to_backup():
    pool, _, _, _ = make_pool([always(rpc_error("rate limit exceeded", -32005)), always(rpc_result("0x20"))])

    assert await pool.call("eth_blockNumber", []) == "0x20"


async def test_error_given_as_plain_string_still_rotates_to_backup():
    """JSON-RPC требует объект, но шлюзы на лимитах отвечают и строкой. Разбор падал с AttributeError: пул не
    переключался на запасной endpoint, не считал ошибку и не ставил endpoint в unhealthy."""
    pool, transports, stats, _ = make_pool([always({"jsonrpc": "2.0", "id": 1, "error": "Too many requests"}),
                                            always(rpc_result("0x20"))])

    assert await pool.call("eth_blockNumber", []) == "0x20"
    assert len(transports[1].calls) == 1


async def test_plain_string_error_keeps_its_text_for_the_log():
    pool, _, _, _ = make_pool([always({"jsonrpc": "2.0", "id": 1, "error": "invalid argument 0"})])

    with pytest.raises(RpcUnavailable) as info:
        await pool.call("eth_blockNumber", [])

    assert "invalid argument 0" in str(info.value)


async def test_fatal_rpc_error_is_raised_without_rotation():
    pool, transports, _, _ = make_pool(
        [always(rpc_error("invalid argument 0", -32602)), always(rpc_result("0x20"))]
    )

    with pytest.raises(RpcError) as info:
        await pool.call("eth_getLogs", [{}])

    assert info.value.kind is RpcErrorKind.FATAL
    assert transports[1].calls == []


async def test_all_endpoints_failing_raises_unavailable():
    pool, _, _, _ = make_pool([always(http_error(429)), always(http_error(503))])

    with pytest.raises(RpcUnavailable):
        await pool.call("eth_blockNumber", [])


async def test_endpoint_becomes_unhealthy_after_n_consecutive_errors_and_is_skipped():
    cfg = RpcConfig(unhealthy_after_errors=2, unhealthy_minutes=5)
    pool, transports, _, _ = make_pool([always(http_error(429)), always(rpc_result("0x20"))], cfg=cfg)

    for _ in range(3):
        assert await pool.call("eth_blockNumber", []) == "0x20"

    # Первые два вызова трогают primary и получают 429; третий идёт сразу в backup.
    assert len(transports[0].calls) == 2
    assert len(transports[1].calls) == 3


async def test_unhealthy_endpoint_is_tried_again_after_cooldown():
    cfg = RpcConfig(unhealthy_after_errors=1, unhealthy_minutes=5)
    clock = Clock()
    pool, transports, _, _ = make_pool([always(http_error(429)), always(rpc_result("0x20"))], cfg=cfg, clock=clock)

    await pool.call("eth_blockNumber", [])
    await pool.call("eth_blockNumber", [])
    assert len(transports[0].calls) == 1

    clock.now += 5 * 60 + 1
    await pool.call("eth_blockNumber", [])
    assert len(transports[0].calls) == 2


async def test_success_resets_consecutive_error_counter():
    cfg = RpcConfig(unhealthy_after_errors=2, unhealthy_minutes=5)
    outcomes = iter([http_error(429), rpc_result("0x1"), http_error(429), rpc_result("0x2")])
    pool, transports, _, _ = make_pool([lambda m, p: next(outcomes), always(rpc_result("0xb"))], cfg=cfg)

    results = [await pool.call("eth_blockNumber", []) for _ in range(4)]

    # Ошибки чередуются с успехами — счётчик подряд идущих ошибок не достигает 2, primary остаётся в работе.
    assert results == ["0xb", "0x1", "0xb", "0x2"]
    assert len(transports[0].calls) == 4


async def test_stats_count_requests_per_endpoint_and_method():
    pool, _, stats, _ = make_pool([always(http_error(429)), always(rpc_result("0x20"))])

    await pool.call("eth_blockNumber", [])
    await pool.call("eth_getBlockByNumber", ["latest", False])

    snap = stats.snapshot()
    assert snap[("eth", "rpc-0.example", "eth_blockNumber")] == (0, 1)
    assert snap[("eth", "rpc-0.example", "eth_getBlockByNumber")] == (0, 1)
    assert snap[("eth", "rpc-1.example", "eth_blockNumber")] == (1, 0)
    assert snap[("eth", "rpc-1.example", "eth_getBlockByNumber")] == (1, 0)


def _logs_handler(max_range: int, error: dict, seen: list):
    def handler(method, params):
        flt = params[0]
        start, end = int(flt["fromBlock"], 16), int(flt["toBlock"], 16)
        seen.append((start, end))
        if end - start + 1 > max_range:
            return error
        return rpc_result([{"blockNumber": hex(b)} for b in range(start, end + 1)])

    return handler


async def test_get_logs_splits_range_by_endpoint_limit():
    seen: list = []
    pool, _, _, _ = make_pool([_logs_handler(10_000, rpc_error("unused"), seen)], getlogs_max_blocks=100)

    logs = await pool.get_logs(1, 250, topics=[["0xaa"]])

    assert seen == [(1, 100), (101, 200), (201, 250)]
    assert [int(l["blockNumber"], 16) for l in logs] == list(range(1, 251))


async def test_get_logs_passes_topics_and_address_filter():
    pool, transports, _, _ = make_pool([always(rpc_result([]))], getlogs_max_blocks=100)

    await pool.get_logs(5, 9, topics=[["0xaa", "0xbb"]], address=["0x" + "1" * 40])

    (_, params), = transports[0].calls
    assert params == [{"fromBlock": "0x5", "toBlock": "0x9", "topics": [["0xaa", "0xbb"]], "address": ["0x" + "1" * 40]}]


async def test_get_logs_halves_and_remembers_limit_on_range_error():
    seen: list = []
    err = rpc_error("block range too large for this endpoint", -32602)   # лимит не назван, подбираем делением
    pool, _, _, _ = make_pool([_logs_handler(200, err, seen)], getlogs_max_blocks=1000)

    logs = await pool.get_logs(1, 300, topics=[["0xaa"]])

    assert len(logs) == 300
    # 1000 -> 500 -> 250 -> 125: первый удачный размер запоминается за endpoint'ом.
    assert pool.endpoints[0].getlogs_max_blocks == 125
    seen.clear()
    await pool.get_logs(1, 300, topics=[["0xaa"]])
    assert seen == [(1, 125), (126, 250), (251, 300)]


async def test_named_limit_is_used_instead_of_halving():
    seen: list = []
    err = rpc_error("eth_getLogs is limited to a 200 blocks range", -32602)
    pool, _, _, _ = make_pool([_logs_handler(200, err, seen)], getlogs_max_blocks=1000)

    await pool.get_logs(1, 300, topics=[["0xaa"]])

    assert pool.endpoints[0].getlogs_max_blocks == 200
    assert seen == [(1, 300), (1, 200), (201, 300)]


async def test_get_logs_too_many_results_splits_without_changing_limit():
    seen: list = []
    err = rpc_error("query returned more than 10000 results", -32005)
    pool, _, _, _ = make_pool([_logs_handler(300, err, seen)], getlogs_max_blocks=1000)

    logs = await pool.get_logs(1, 600, topics=[["0xaa"]])

    assert len(logs) == 600
    assert pool.endpoints[0].getlogs_max_blocks == 1000


async def test_get_logs_single_block_still_too_large_raises():
    seen: list = []
    err = rpc_error("query returned more than 10000 results", -32005)
    pool, _, _, _ = make_pool([_logs_handler(0, err, seen)], getlogs_max_blocks=1000)

    with pytest.raises(RpcError) as info:
        await pool.get_logs(7, 7, topics=[["0xaa"]])

    assert info.value.kind is RpcErrorKind.TOO_MANY_RESULTS


async def test_get_logs_rotates_to_backup_and_uses_its_own_limit():
    seen_backup: list = []
    pool, transports, _, _ = make_pool(
        [always(http_error(429)), _logs_handler(10_000, rpc_error("unused"), seen_backup)], getlogs_max_blocks=1000
    )
    pool.endpoints[1].getlogs_max_blocks = 50

    logs = await pool.get_logs(1, 120, topics=[["0xaa"]])

    assert len(logs) == 120
    assert seen_backup == [(1, 50), (51, 100), (101, 120)]
    assert len(transports[0].calls) == 1


async def test_get_logs_all_endpoints_down_raises_unavailable():
    pool, _, _, _ = make_pool([always(http_error(429)), always(asyncio.TimeoutError())])

    with pytest.raises(RpcUnavailable):
        await pool.get_logs(1, 10, topics=[["0xaa"]])


def test_endpoint_label_is_host_without_path_or_key():
    ep = Endpoint(url="https://eth-mainnet.g.alchemy.com/v2/SECRET", transport=FakeTransport(always(None)), getlogs_max_blocks=1)

    assert ep.label == "eth-mainnet.g.alchemy.com"
    assert "SECRET" not in repr(ep)


async def test_get_logs_treats_unknown_fatal_error_as_split_hint_until_single_block():
    # Провайдеры называют лимит getLogs по-разному; на диапазоне > 1 блока «invalid params» = «сузьте фильтр».
    seen: list = []
    err = rpc_error("some provider-specific limit wording", -32602)
    pool, _, _, _ = make_pool([_logs_handler(20, err, seen)], getlogs_max_blocks=100)

    logs = await pool.get_logs(1, 60, topics=[["0xaa"]])

    assert [int(l["blockNumber"], 16) for l in logs] == list(range(1, 61))
    assert seen == [(1, 60), (1, 30), (1, 15), (16, 30), (31, 45), (46, 60)]


async def test_get_logs_single_block_fatal_is_raised():
    seen: list = []
    err = rpc_error("invalid argument", -32602)
    pool, _, _, _ = make_pool([_logs_handler(0, err, seen)], getlogs_max_blocks=100)

    with pytest.raises(RpcError) as info:
        await pool.get_logs(5, 5, topics=[["0xaa"]])

    assert info.value.kind is RpcErrorKind.FATAL


async def test_single_unhealthy_endpoint_is_still_tried_instead_of_stalling():
    cfg = RpcConfig(unhealthy_after_errors=1, unhealthy_minutes=5, retries=0)
    outcomes = iter([http_error(429), http_error(429), rpc_result("0x9")])
    pool, transports, _, _ = make_pool([lambda m, p: next(outcomes)], cfg=cfg)

    with pytest.raises(RpcUnavailable):
        await pool.call("eth_blockNumber", [])
    with pytest.raises(RpcUnavailable):
        await pool.call("eth_blockNumber", [])          # unhealthy, но других нет — пробуем всё равно
    assert await pool.call("eth_blockNumber", []) == "0x9"
    assert len(transports[0].calls) == 3


async def test_healthy_backup_is_preferred_over_unhealthy_primary():
    cfg = RpcConfig(unhealthy_after_errors=1, unhealthy_minutes=5, retries=0)
    pool, transports, _, _ = make_pool([always(http_error(429)), always(rpc_result("0xb"))], cfg=cfg)

    assert await pool.call("eth_blockNumber", []) == "0xb"
    assert await pool.call("eth_blockNumber", []) == "0xb"
    assert len(transports[0].calls) == 1


@pytest.mark.parametrize(
    "error",
    [
        rpc_error("execution reverted", 3),
        # Alchemy 2026-12-08…10: name() к CREATE2-деплойеру, с повторами пула это три ошибки подряд → unhealthy
        rpc_error("out of gas: invalid operand to an opcode: 550000000", -32003),
    ],
    ids=["revert", "out-of-gas"],
)
async def test_execution_failure_does_not_rotate_or_penalize_endpoint(error):
    cfg = RpcConfig(unhealthy_after_errors=1, unhealthy_minutes=5)

    def primary(method, params):
        return error if method == "eth_call" else rpc_result("0x1")

    pool, transports, _, _ = make_pool([primary, always(rpc_result("0x2"))], cfg=cfg)

    with pytest.raises(RpcError) as info:
        await pool.call("eth_call", [{"to": "0x" + "1" * 40, "data": "0x06fdde03"}, "latest"])
    assert info.value.kind is RpcErrorKind.FATAL

    assert await pool.call("eth_blockNumber", []) == "0x1"   # primary остался здоровым
    assert transports[1].calls == []


def _slow_handler(max_span: int, seen: list):
    """Endpoint, который «не успевает» отдать getLogs шире max_span блоков (таймаут)."""
    def handler(method, params):
        flt = params[0]
        start, end = int(flt["fromBlock"], 16), int(flt["toBlock"], 16)
        seen.append((start, end))
        if end - start + 1 > max_span:
            return asyncio.TimeoutError()
        return rpc_result([{"blockNumber": hex(b)} for b in range(start, end + 1)])

    return handler


async def test_get_logs_timeout_shrinks_endpoint_limit_and_rotates():
    seen: list = []
    pool, transports, _, _ = make_pool([_slow_handler(50, seen), always(rpc_result([]))], getlogs_max_blocks=200)
    primary, backup = pool.endpoints

    await pool.get_logs(1, 200, topics=[["0xaa"]])
    assert seen == [(1, 200)]
    assert primary.getlogs_max_blocks == 100       # таймаут на диапазоне > 1 блока = «сузить», запоминается
    assert len(transports[1].calls) == 1           # остаток отдал backup

    await pool.get_logs(1, 200, topics=[["0xaa"]])
    assert seen[-1] == (1, 100) and primary.getlogs_max_blocks == 50

    seen.clear()
    logs = await pool.get_logs(1, 200, topics=[["0xaa"]])
    assert seen == [(1, 50), (51, 100), (101, 150), (151, 200)]
    assert len(logs) == 200


async def test_get_logs_timeout_on_single_block_is_endpoint_fault():
    cfg = RpcConfig(unhealthy_after_errors=1, unhealthy_minutes=5)
    pool, transports, _, _ = make_pool([always(asyncio.TimeoutError()), always(rpc_result([]))], cfg=cfg,
                                       getlogs_max_blocks=1)

    await pool.get_logs(7, 7, topics=[["0xaa"]])

    assert pool.endpoints[0].getlogs_max_blocks == 1
    assert not pool.endpoints[0].is_healthy(1000.0)
    assert len(transports[1].calls) == 1


async def test_getlogs_limit_grows_back_after_streak_of_full_chunks():
    seen: list = []
    pool, _, _, _ = make_pool([_slow_handler(10_000, seen)], getlogs_max_blocks=200)
    ep = pool.endpoints[0]
    ep.shrink_getlogs_range()
    ep.shrink_getlogs_range()
    assert ep.getlogs_max_blocks == 50

    await pool.get_logs(1, 450, topics=[["0xaa"]])            # 9 полных чанков по 50 — ещё рано
    assert ep.getlogs_max_blocks == 50
    await pool.get_logs(451, 500, topics=[["0xaa"]])          # 10-й — лимит удваивается
    assert ep.getlogs_max_blocks == 100

    for start in range(501, 1501, 100):                       # 10 полных чанков по 100 → обратно к 200, не выше
        await pool.get_logs(start, start + 99, topics=[["0xaa"]])
    assert ep.getlogs_max_blocks == 200
    for start in range(1501, 3501, 200):
        await pool.get_logs(start, start + 199, topics=[["0xaa"]])
    assert ep.getlogs_max_blocks == 200


def _range_error(limit: int) -> dict:
    return rpc_error(f"Under the Free tier plan, you can make eth_getLogs requests with up to a {limit} block range. "
                     f"Upgrade to PAYG for expanded block range.", -32600)


async def test_provider_named_range_limit_is_applied_at_once():
    seen: list = []
    pool, _, _, _ = make_pool([_logs_handler(10, _range_error(10), seen)], getlogs_max_blocks=1000)

    await pool.get_logs(1, 30, topics=[["0xaa"]])

    # Провайдер прямо назвал лимит: подбирать его делением пополам (1000 → 500 → … → 10) незачем.
    assert seen == [(1, 30), (1, 10), (11, 20), (21, 30)]
    assert pool.endpoints[0].getlogs_max_blocks == 10


def test_getlogs_limit_is_the_limit_of_the_endpoint_that_answers_next():
    """Ingest режет пачки по узлу, который ответит на eth_getLogs. Пока основной здоров — по его лимиту, а не по
    узкому запасному (бесплатный Alchemy на robinhood однажды назвал «10 блоков»). Основной ушёл в unhealthy —
    по запасному, иначе пачка превратится в десятки запросов подряд в одной транзакции БД."""
    clock = Clock()
    pool, _, _, _ = make_pool([always(rpc_result([])), always(rpc_result([]))], clock=clock, getlogs_max_blocks=500)
    primary, fallback = pool.endpoints
    fallback.set_getlogs_range(10)

    assert pool.getlogs_limit() == 500
    primary.unhealthy_until = clock.now + 300
    assert pool.getlogs_limit() == 10
    clock.now += 300
    assert pool.getlogs_limit() == 500


async def test_transient_shrink_does_not_go_below_floor():
    seen: list = []
    pool, _, _, _ = make_pool([_slow_handler(0, seen), always(rpc_result([]))], getlogs_max_blocks=200)
    primary = pool.endpoints[0]

    for _ in range(12):
        await pool.get_logs(1, 200, topics=[["0xaa"]])

    # Таймауты ужимают лимит, но не до одного блока: иначе догонка встаёт намертво.
    assert primary.getlogs_max_blocks >= max(1, 200 // 20)


async def test_transient_error_is_retried_on_the_same_endpoint():
    """«Unable to complete request at this time» приходит вперемешку с успехами: одной попытки мало."""
    outcomes = iter([rpc_error("Unable to complete request at this time.", -32001), rpc_result("0x7")])
    slept: list[float] = []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    cfg = RpcConfig(retries=2, retry_backoff_sec=0.5)
    pool, transports, _, _ = make_pool([lambda m, p: next(outcomes)], cfg=cfg, sleep=sleep)

    assert await pool.call("eth_blockNumber", []) == "0x7"
    assert len(transports[0].calls) == 2
    assert slept == [0.5]


async def test_retries_are_bounded():
    cfg = RpcConfig(retries=2, retry_backoff_sec=0)
    pool, transports, _, _ = make_pool([always(rpc_error("Unable to complete request at this time.", -32001))], cfg=cfg)

    with pytest.raises(RpcUnavailable):
        await pool.call("eth_blockNumber", [])

    assert len(transports[0].calls) == 3      # первая попытка и два повтора


async def test_fatal_error_is_not_retried():
    cfg = RpcConfig(retries=2, retry_backoff_sec=0)
    pool, transports, _, _ = make_pool([always(rpc_error("execution reverted", 3))], cfg=cfg)

    with pytest.raises(RpcError):
        await pool.call("eth_call", [{}])

    assert len(transports[0].calls) == 1


async def test_get_logs_retries_a_failing_chunk():
    seen: list = []
    fail_once = {"done": False}

    def handler(method, params):
        flt = params[0]
        start, end = int(flt["fromBlock"], 16), int(flt["toBlock"], 16)
        seen.append((start, end))
        if start == 11 and not fail_once["done"]:
            fail_once["done"] = True
            return rpc_error("Unable to complete request at this time.", -32001)
        return rpc_result([{"blockNumber": hex(b)} for b in range(start, end + 1)])

    cfg = RpcConfig(retries=2, retry_backoff_sec=0)
    pool, _, _, _ = make_pool([handler], cfg=cfg, getlogs_max_blocks=10)

    logs = await pool.get_logs(1, 30, topics=[["0xaa"]])

    assert [int(l["blockNumber"], 16) for l in logs] == list(range(1, 31))
    assert seen.count((11, 20)) == 2
