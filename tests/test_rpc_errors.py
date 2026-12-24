"""Классификация ошибок RPC: что ротирует endpoint, что делит диапазон, что фатально."""

from __future__ import annotations

import asyncio

import aiohttp
import pytest
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from monitor.rpc.errors import RpcErrorKind, classify_exception, classify_rpc_error


def http_error(status: int) -> aiohttp.ClientResponseError:
    url = URL("https://rpc.example/secret-key")
    info = aiohttp.RequestInfo(url=url, method="POST", headers=CIMultiDictProxy(CIMultiDict()), real_url=url)
    return aiohttp.ClientResponseError(info, (), status=status, message="")


@pytest.mark.parametrize(
    "exc,kind",
    [
        (http_error(429), RpcErrorKind.RATE_LIMIT),
        (http_error(503), RpcErrorKind.TRANSIENT),
        (http_error(502), RpcErrorKind.TRANSIENT),
        (http_error(403), RpcErrorKind.TRANSIENT),
        (asyncio.TimeoutError(), RpcErrorKind.TRANSIENT),
        (aiohttp.ClientConnectionError("boom"), RpcErrorKind.TRANSIENT),
        (ValueError("bad json"), RpcErrorKind.TRANSIENT),
    ],
)
def test_exceptions_are_classified(exc, kind):
    assert classify_exception(exc) is kind


@pytest.mark.parametrize(
    "error,kind",
    [
        ({"code": -32005, "message": "query returned more than 10000 results"}, RpcErrorKind.TOO_MANY_RESULTS),
        ({"code": -32000, "message": "Log response size exceeded. This block range should work: [0x1, 0x2]"}, RpcErrorKind.TOO_MANY_RESULTS),
        ({"code": -32602, "message": "eth_getLogs is limited to a 1000 blocks range"}, RpcErrorKind.RANGE_TOO_LARGE),
        ({"code": -32600, "message": "block range is too large"}, RpcErrorKind.RANGE_TOO_LARGE),
        ({"code": -32000, "message": "exceed maximum block range: 5000"}, RpcErrorKind.RANGE_TOO_LARGE),
        # publicnode: без фильтра по адресу разрешает только узкий диапазон — делим, а не роняем endpoint
        ({"code": -32000, "message": "Please specify an address in your request or, to remove restrictions, order a dedicated full node"}, RpcErrorKind.RANGE_TOO_LARGE),
        ({"code": -32029, "message": "Too Many Requests"}, RpcErrorKind.RATE_LIMIT),
        ({"code": -32005, "message": "rate limit exceeded"}, RpcErrorKind.RATE_LIMIT),
        ({"code": -32005, "message": "daily request count exceeded, request rate limited"}, RpcErrorKind.RATE_LIMIT),
        ({"code": -32602, "message": "invalid argument 0: json: cannot unmarshal"}, RpcErrorKind.FATAL),
        ({"code": -32601, "message": "the method eth_foo does not exist/is not available"}, RpcErrorKind.FATAL),
        ({"code": -32603, "message": "internal error"}, RpcErrorKind.TRANSIENT),
        ({"code": -32000, "message": "something odd"}, RpcErrorKind.TRANSIENT),
    ],
)
def test_json_rpc_errors_are_classified(error, kind):
    assert classify_rpc_error(error) is kind


def test_http_403_on_getlogs_is_a_range_problem_not_endpoint_fault():
    # publicnode: topic-only eth_getLogs на широком диапазоне отвечает 403 — делим диапазон, endpoint здоров.
    assert classify_exception(http_error(403), method="eth_getLogs") is RpcErrorKind.RANGE_TOO_LARGE
    assert classify_exception(http_error(403), method="eth_getBlockByNumber") is RpcErrorKind.TRANSIENT
    assert classify_exception(http_error(403)) is RpcErrorKind.TRANSIENT


@pytest.mark.parametrize(
    "message",
    [
        "query returns too many logs, narrow your filter: 20000",   # dRPC
        "query exceeds max results 20000, retry with the range 25890683-25890721",   # dRPC, другая формулировка
        "returned more than 10000 results",
        "Log response size exceeded",
    ],
)
def test_provider_specific_too_many_logs_messages(message):
    assert classify_rpc_error({"code": -32602, "message": message}) is RpcErrorKind.TOO_MANY_RESULTS


@pytest.mark.parametrize(
    "error",
    [
        {"code": 3, "message": "execution reverted"},
        {"code": -32000, "message": "execution reverted: ERC20: transfer amount exceeds balance"},
        {"code": -32000, "message": "Reverted 0x08c379a0"},
    ],
)
def test_execution_revert_is_fatal_not_endpoint_fault(error):
    # Реверт — свойство вызова (name() у контракта без name), а не endpoint'а: ротация и unhealthy не нужны.
    assert classify_rpc_error(error) is RpcErrorKind.FATAL


@pytest.mark.parametrize(
    "error",
    [
        # Alchemy, eth_call name() к CREATE2-деплойеру 0x4e59…956c: он принимает calldata за init code и падает
        # на любом узле. 2026-12-08…10 три таких ответа подряд уводили endpoint в unhealthy.
        {"code": -32003, "message": "out of gas: invalid operand to an opcode: 550000000"},
        {"code": -32003, "message": "out of gas: gas required exceeds: 550000000"},   # reth
        {"code": -32000, "message": "out of gas"},                                   # geth/erigon
        {"code": -32000, "message": "invalid opcode: INVALID"},                      # geth: 0xfe, assert старого Solidity
        {"code": -32000, "message": "stack underflow (0 <=> 2)"},                    # geth
        {"code": -32000, "message": "stack limit reached 1024 (1023)"},              # geth так пишет stack overflow
        {"code": -32000, "message": "invalid jump destination"},                     # geth
        # reth прочие остановки EVM называет именем варианта
        {"code": -32003, "message": "EVM error: InvalidFEOpcode"},
        {"code": -32003, "message": "EVM error: OpcodeNotFound"},
        {"code": -32003, "message": "EVM error: StackUnderflow"},
        {"code": -32003, "message": "EVM error: StackOverflow"},
        {"code": -32003, "message": "EVM error: InvalidJump"},
    ],
)
def test_evm_execution_failure_is_fatal_not_endpoint_fault(error):
    # Как и реверт, сбой исполнения EVM — свойство вызова: другой узел ответит тем же, ротация и unhealthy не нужны.
    assert classify_rpc_error(error) is RpcErrorKind.FATAL


@pytest.mark.parametrize(
    "error",
    [
        # reth тем же префиксом отдаёт и сбой своей БД во время исполнения (EvmCustom, -32603) — это вина узла
        {"code": -32603, "message": "EVM error: database error"},
        # таймаут исполнения (geth и reth): узел перегружен, другой endpoint может успеть
        {"code": -32000, "message": "execution aborted (timeout = 5s)"},
    ],
)
def test_provider_failure_during_execution_stays_transient(error):
    assert classify_rpc_error(error) is RpcErrorKind.TRANSIENT
