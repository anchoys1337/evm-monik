"""HTTP-транспорт RPC: тело ответа читается при любом статусе, поэтому JSON-RPC ошибка не теряется за HTTP 400."""

from __future__ import annotations

import aiohttp
import pytest

from monitor.rpc.endpoint import http_endpoint, parse_range_hint
from monitor.rpc.errors import RpcErrorKind, classify_rpc_error

ALCHEMY_FREE_TIER = ("Under the Free tier plan, you can make eth_getLogs requests with up to a 10 block range. "
                     "Based on your parameters, this block range should work: [0x325e045, 0x325e04e]. "
                     "Upgrade to PAYG for expanded block range.")


@pytest.fixture
async def endpoint(fake_http):
    ep = http_endpoint(fake_http.url("/rpc"), timeout_sec=5, getlogs_max_blocks=2000)
    try:
        yield ep
    finally:
        await ep.close()


async def test_successful_call_returns_result(fake_http, endpoint):
    fake_http.queue(200, {"jsonrpc": "2.0", "id": 1, "result": "0x10"})

    response = await endpoint.transport("eth_blockNumber", [])

    assert response["result"] == "0x10"
    assert fake_http.requests[0]["json"]["method"] == "eth_blockNumber"


async def test_json_rpc_error_behind_http_400_is_returned_not_swallowed(fake_http, endpoint):
    """Alchemy отдаёт лимит диапазона как HTTP 400 с телом: без тела ошибка выглядела бы безымянной."""
    fake_http.queue(400, {"jsonrpc": "2.0", "id": 1, "error": {"code": -32600, "message": ALCHEMY_FREE_TIER}})

    response = await endpoint.transport("eth_getLogs", [{}])

    assert response["error"]["message"] == ALCHEMY_FREE_TIER
    assert classify_rpc_error(response["error"]) is RpcErrorKind.RANGE_TOO_LARGE


async def test_http_error_without_json_body_raises(fake_http, endpoint):
    fake_http.queue(503, None)

    with pytest.raises(aiohttp.ClientResponseError) as info:
        await endpoint.transport("eth_getLogs", [{}])

    assert info.value.status == 503


async def test_rate_limit_status_raises_with_status_preserved(fake_http, endpoint):
    fake_http.queue(429, None)

    with pytest.raises(aiohttp.ClientResponseError) as info:
        await endpoint.transport("eth_blockNumber", [])

    assert info.value.status == 429


async def test_endpoint_label_hides_the_api_key(fake_http, endpoint):
    assert "127.0.0.1" in endpoint.label or "localhost" in endpoint.label
    assert "/rpc" not in endpoint.label


# --- подсказка провайдера о допустимом диапазоне ------------------------------------------------------

@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (ALCHEMY_FREE_TIER, 10),
        ("You can make eth_getLogs requests with up to a 2000 block range", 2000),
        ("eth_getLogs is limited to a 500 block range", 500),
        ("query returned more than 10000 results", None),
        ("Log response size exceeded", None),
    ],
)
def test_parse_range_hint(message, expected):
    assert parse_range_hint(message) == expected


# --- пол при сжатии не должен поднимать лимит ---------------------------------------------------------

def _endpoint(limit: int):
    async def transport(method, params):
        return {"result": []}

    from monitor.rpc.endpoint import Endpoint

    return Endpoint(url="https://rpc.example/key", transport=transport, getlogs_max_blocks=limit)


def test_shrink_stops_at_floor_but_never_raises_the_limit():
    ep = _endpoint(200)

    assert ep.shrink_getlogs_range(floor=25) == 100
    assert ep.shrink_getlogs_range(floor=25) == 50
    assert ep.shrink_getlogs_range(floor=25) == 25
    assert ep.shrink_getlogs_range(floor=25) == 25


def test_floor_does_not_undo_a_limit_named_by_the_provider():
    ep = _endpoint(500)
    ep.set_getlogs_range(10)          # провайдер сказал: не больше 10 блоков

    assert ep.shrink_getlogs_range(floor=25) == 10


def test_provider_capped_limit_is_not_grown_back():
    """Лимит, названный провайдером, не транзиентный: расти обратно нельзя, иначе каждый N-й запрос — отказ."""
    ep = _endpoint(500)
    ep.set_getlogs_range(10)

    for _ in range(50):
        assert ep.note_getlogs_ok(10) is None

    assert ep.getlogs_max_blocks == 10


def test_transient_shrink_still_grows_back():
    ep = _endpoint(200)
    ep.shrink_getlogs_range(floor=25)

    grown = [ep.note_getlogs_ok(100) for _ in range(10)]

    assert grown[-1] == 200
